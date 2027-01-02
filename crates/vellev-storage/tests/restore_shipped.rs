//! A point of a partition's history restored from what was shipped to the
//! backup store (DW-668), into a cluster that has nothing of the old one.

mod common;

use common::*;
use futures::stream::BoxStream;
use vellev_index::clustered::ClusteredIndex;
use vellev_storage::backups::Held;
use vellev_storage::blobs::Created;
use vellev_storage::coordinator::{ClusterId, Lineage, Restore, ShipBase};
use vellev_storage::curve::{Curve, Source};
use vellev_storage::format;
use vellev_storage::format::{decode_head, CollectionId, Head as Stored, Op, SegmentCurve};
use vellev_storage::link::{self, Before, Sum, Timeline};
use vellev_storage::restore_shipped::{assemble, Point};
use vellev_storage::shipper::{Batch, Begin, Shipper};
use vellev_storage::{Decodes, MergeBuilds, MergesEnded, Partition};
use vellev_storage::{Merging, Transfers};

struct Always;

#[async_trait]
impl Held for Always {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    fn still(&self) -> bool {
        true
    }
}

fn lineage() -> Lineage {
    Lineage(uuid::Uuid::from_u128(1))
}

fn cluster_id() -> ClusterId {
    ClusterId(uuid::Uuid::from_u128(2))
}

fn a_backup() -> Arc<dyn Blobs> {
    Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))
}

/// A backup store that creates files of `part_bytes` at most, so that a
/// frame above it is spilled beside its link.
fn backup_of(part_bytes: usize) -> Arc<dyn Blobs> {
    let transfers = Transfers {
        part_bytes,
        ..Transfers::default()
    };
    Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())).transferring(transfers))
}

fn ns(state: &State, objects: &[u8]) -> Vec<Option<i64>> {
    objects
        .iter()
        .map(|object| n_of(state, "notes", *object))
        .collect()
}

/// A partition with a checkpoint at 3 (notes 1 and 2, then a flush), and
/// writes at 4, 5 and 6, each 10 seconds after the one before.
async fn written() -> (Cluster, Writer) {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    writer.flush().await.unwrap();
    for object in 3..=5 {
        cluster.clock.advance(Duration::from_secs(10));
        writer
            .commit(vec![upsert("notes", object, i64::from(object))])
            .await
            .unwrap();
    }
    (cluster, writer)
}

/// Shipping begun at the newest checkpoint, and all that is committed
/// shipped.
async fn shipped(cluster: &Cluster, backup: &Arc<dyn Blobs>) -> Timeline {
    let now = cluster.committed().await.incarnation;
    let rows = cluster
        .coordinator
        .commits_after(&cluster.key, now, LogPosition(0), 1_000)
        .await
        .unwrap();
    let row = rows
        .into_iter()
        .rfind(|row| row.head.0.contains("/manifest/"))
        .expect("a checkpoint");
    let c = &cluster.coordinator;
    c.hold_for_shipping(&cluster.key, now, row.position)
        .await
        .unwrap();
    let base = ShipBase {
        position: row.position,
        checkpoint: row.head.clone(),
        checkpoint_at: row.position,
    };
    c.record_base(&cluster.key, now, &base).await.unwrap();
    let shipper = Shipper::new(
        cluster.blobs.clone(),
        backup.clone(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    let batch = shipper.ship_batch(now, 100).await.unwrap();
    assert!(
        matches!(batch, Batch::Shipped { stalled: None, .. }),
        "{batch:?}"
    );
    shipper.timeline(now)
}

/// The partition of a cluster of nothing, restored to what `assembled` says,
/// and the notes it then holds.
async fn restored(assembled: &vellev_storage::restore_shipped::Assembled) -> Vec<Option<i64>> {
    restored_of(assembled, &[1, 2, 3, 4, 5]).await
}

async fn restored_into_nothing(
    assembled: &vellev_storage::restore_shipped::Assembled,
) -> Vec<Option<i64>> {
    restored_of(assembled, &[1, 2, 3, 4, 5, 6, 7, 8]).await
}

async fn restored_of(
    assembled: &vellev_storage::restore_shipped::Assembled,
    objects: &[u8],
) -> Vec<Option<i64>> {
    let (lost, committed) = put_back(assembled).await;
    let follower = Follower::open(lost.key.clone(), lost.blobs.clone(), &committed)
        .await
        .unwrap();
    follower.partition().read(|state| ns(state, objects))
}

/// A cluster of nothing restored to what `assembled` says, and what it then
/// has committed.
async fn put_back(assembled: &vellev_storage::restore_shipped::Assembled) -> (Cluster, Committed) {
    let lost = Cluster {
        blobs: a_backup(),
        ..Cluster::new().await
    };
    let writer = lost.writer().await;
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = writer
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    ready.commit().await.unwrap();
    let committed = lost.committed().await;
    (lost, committed)
}

#[tokio::test]
async fn the_latest_point_is_put_back_whole_in_a_cluster_that_has_nothing() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(assembled.position, cluster.committed().await.log_position);
    assert_eq!(assembled.newest_shipped, assembled.position);
    assert_eq!(assembled.checkpoint, Some(LogPosition(3)));
    assert_eq!(
        restored(&assembled).await,
        [Some(1), Some(2), Some(3), Some(4), Some(5)]
    );
}

#[tokio::test]
async fn a_position_is_put_back_as_it_was_then() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    for (position, expected) in [
        (3, [Some(1), Some(2), None, None, None]),
        (4, [Some(1), Some(2), Some(3), None, None]),
        (5, [Some(1), Some(2), Some(3), Some(4), None]),
    ] {
        let assembled = assemble(&backup, &timeline, Point::Position(LogPosition(position)))
            .await
            .unwrap();
        assert_eq!(assembled.position, LogPosition(position));
        assert_eq!(restored(&assembled).await, expected, "position {position}");
    }
}

#[tokio::test]
async fn a_moment_is_the_last_commit_at_or_before_it() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let now = cluster.committed().await.incarnation;
    let rows = cluster
        .coordinator
        .commits_after(&cluster.key, now, LogPosition(0), 1_000)
        .await
        .unwrap();
    let at = |position: u64| {
        rows.iter()
            .find(|row| row.position == LogPosition(position))
            .unwrap()
            .at
    };
    // Exactly at a commit, and between two.
    let exactly = assemble(&backup, &timeline, Point::At(at(4)))
        .await
        .unwrap();
    assert_eq!(exactly.position, LogPosition(4));
    let between = at(4) + chrono::Duration::seconds(5);
    let between = assemble(&backup, &timeline, Point::At(between))
        .await
        .unwrap();
    assert_eq!(between.position, LogPosition(4));
    assert_eq!(between.committed_at, at(4));
    // After the last, the last; before the first shipped, none.
    let late = at(6) + chrono::Duration::days(1);
    let late = assemble(&backup, &timeline, Point::At(late)).await.unwrap();
    assert_eq!(late.position, LogPosition(6));
    let early = at(3) - chrono::Duration::seconds(1);
    assert!(assemble(&backup, &timeline, Point::At(early))
        .await
        .is_err());
}

#[tokio::test]
async fn a_point_before_what_was_shipped_or_not_shipped_is_refused() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    // Shipping began at the checkpoint, 3: nothing of 2 is there, and
    // nothing of 7.
    for position in [1, 2, 7] {
        let refused = assemble(&backup, &timeline, Point::Position(LogPosition(position))).await;
        assert!(
            matches!(refused, Err(StorageError::NotShipped { .. })),
            "position {position}: {refused:?}"
        );
    }
}

#[tokio::test]
async fn the_latest_stops_where_the_links_stop_being_unbroken_and_says_what_was_shipped() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    // The link of 5 is lost from the backup store.
    backup.delete(&timeline.link(LogPosition(5))).await.unwrap();
    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(assembled.newest_shipped, LogPosition(6));
    assert_eq!(
        assembled.position,
        LogPosition(4),
        "the last reached unbroken"
    );
    assert_eq!(
        restored(&assembled).await,
        [Some(1), Some(2), Some(3), None, None]
    );
    // A point asked for by name is refused, not moved.
    let asked = assemble(&backup, &timeline, Point::Position(LogPosition(6))).await;
    assert!(
        matches!(
            asked,
            Err(StorageError::Corrupt { .. } | StorageError::Missing { .. })
        ),
        "it was shipped, and its history is damaged: {asked:?}"
    );
}

#[tokio::test]
async fn a_file_that_is_not_what_was_shipped_is_refused_not_restored() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let files = backup
        .list(&format!("{}files/", timeline.prefix()))
        .await
        .unwrap();
    assert!(!files.is_empty());
    for file in &files {
        // Longer, which the format's own checks may not see.
        let mut bytes = backup.get(&file.key).await.unwrap().to_vec();
        bytes.push(0);
        backup.put(&file.key, Bytes::from(bytes)).await.unwrap();
    }
    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    // Read as the source gives them, whole or a part at a time, by the keys
    // they had in the primary, however the file is damaged.
    let prefix = format!("{}files/", timeline.prefix());
    for file in &files {
        let key = file.key.strip_prefix(&prefix).unwrap();
        assert!(assembled.source.get(key).await.is_err(), "{key}");
        let parts: Vec<_> = futures::StreamExt::collect(assembled.source.parts(key)).await;
        assert!(parts.iter().any(|part| part.is_err()), "{key}");
    }
    let lost = Cluster {
        blobs: a_backup(),
        ..Cluster::new().await
    };
    let writer = lost.writer().await;
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let refused = match writer
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
    {
        Ok(ready) => ready.commit().await.map(|_| ()),
        Err(error) => Err(error),
    };
    assert!(
        refused.is_err(),
        "a damaged checkpoint file is not put back"
    );
}

/// An index file damaged in the backup store, here in its version byte, is
/// passed over: the restore goes on without it.
#[tokio::test]
async fn a_damaged_shipped_index_file_does_not_stop_a_restore() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await.merging_with(Merging {
        clustered_above: 4_000,
        ..Merging::default()
    });
    writer.commit(vec![create("notes")]).await.unwrap();
    let rows: Vec<u32> = (1..=4_100).collect();
    for batch in rows.chunks(500) {
        let row = |n: &u32| Mutation::Upsert {
            collection: name("notes"),
            id: ObjectId(uuid::Uuid::from_u128(u128::from(*n))),
            properties: json!({ "n": n }).as_object().unwrap().clone(),
            vector: Some(vec![(*n as f32).cos(), (*n as f32).sin()]),
            only_if_version: None,
        };
        writer
            .commit(batch.iter().map(row).collect())
            .await
            .unwrap();
    }
    writer.flush().await.unwrap();
    // A log after the checkpoint, for the shipper to ship.
    writer.commit(vec![upsert("notes", 1, 1)]).await.unwrap();
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let files = backup
        .list(&format!("{}files/", timeline.prefix()))
        .await
        .unwrap();
    let index = files
        .iter()
        .find(|file| file.key.ends_with(".index"))
        .expect("a shipped index file");
    let mut bytes = backup.get(&index.key).await.unwrap().to_vec();
    bytes[5] = 0xff;
    backup.put(&index.key, Bytes::from(bytes)).await.unwrap();

    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    let (lost, committed) = put_back(&assembled).await;
    let head = &committed.manifest.as_ref().expect("a checkpoint").0;
    let frame = lost.blobs.get(head).await.unwrap();
    let manifest: Manifest = format::decode(head, Kind::Manifest, &frame).unwrap();
    assert!(!manifest.segments.is_empty());
    assert!(manifest
        .segments
        .iter()
        .all(|segment| segment.index.is_none()));
    let follower = Follower::open(lost.key.clone(), lost.blobs.clone(), &committed)
        .await
        .unwrap();
    assert_eq!(
        follower.partition().read(|state| ns(state, &[1, 2, 3])),
        [Some(1), Some(2), Some(3)]
    );
}

/// The largest segment of what `cluster` has committed.
async fn largest(cluster: &Cluster) -> SegmentMeta {
    let committed = cluster.committed().await;
    let head = &committed.manifest.as_ref().expect("a checkpoint").0;
    let frame = cluster.blobs.get(head).await.unwrap();
    let manifest: Manifest = format::decode(head, Kind::Manifest, &frame).unwrap();
    manifest
        .segments
        .into_iter()
        .max_by_key(|segment| segment.rows)
        .expect("a segment")
}

/// A segment whose damaged index a restore passed over gets one again
/// without anything more being written: merges and the rows pass have their
/// chance first.
#[tokio::test]
async fn a_segment_restored_without_its_index_gets_one_again() {
    let clustering = Merging {
        clustered_above: 4_000,
        ..Merging::default()
    };
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await.merging_with(clustering);
    writer.commit(vec![create("notes")]).await.unwrap();
    let rows: Vec<u32> = (1..=4_100).collect();
    for batch in rows.chunks(500) {
        let row = |n: &u32| Mutation::Upsert {
            collection: name("notes"),
            id: ObjectId(uuid::Uuid::from_u128(u128::from(*n))),
            properties: json!({ "n": n }).as_object().unwrap().clone(),
            vector: Some(vec![(*n as f32).cos(), (*n as f32).sin()]),
            only_if_version: None,
        };
        writer
            .commit(batch.iter().map(row).collect())
            .await
            .unwrap();
    }
    writer.flush().await.unwrap();
    // A log after the checkpoint, for the shipper to ship.
    writer.commit(vec![upsert("notes", 1, 1)]).await.unwrap();
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let files = backup
        .list(&format!("{}files/", timeline.prefix()))
        .await
        .unwrap();
    let index = files
        .iter()
        .find(|file| file.key.ends_with(".index"))
        .expect("a shipped index file");
    let mut bytes = backup.get(&index.key).await.unwrap().to_vec();
    bytes[5] = 0xff;
    backup.put(&index.key, Bytes::from(bytes)).await.unwrap();

    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    let lost = Cluster {
        blobs: a_backup(),
        ..Cluster::new().await
    };
    let writer = lost.writer().await.merging_with(clustering);
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = writer
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    ready.commit().await.unwrap();

    let restored = largest(&lost).await;
    assert_eq!(restored.rows, 4_100);
    assert_eq!(restored.index, None, "the damaged index was passed over");

    while writer.merge().await.unwrap().is_some() {}
    while writer.rows_pass().await.unwrap().is_some() {}

    let after = largest(&lost).await;
    assert!(
        after.index.is_some(),
        "the segment still has no index: {after:?}"
    );
}

const CLUSTERED_HERE: usize = 4_000;
const ROWS: u32 = 4_100;

fn clustering() -> Merging {
    Merging {
        clustered_above: CLUSTERED_HERE,
        ..Merging::default()
    }
}

/// A store that can be made to fail on index files, counting those put.
#[derive(Debug)]
struct Flaky {
    inner: Arc<dyn Blobs>,
    fail_index_puts: AtomicBool,
    fail_index_gets: AtomicBool,
    index_puts: AtomicUsize,
    last_index: Mutex<String>,
    hang_index_puts: AtomicBool,
    hung: tokio::sync::Notify,
    /// An index put is never answered, and its write lands a while later,
    /// given up or not.
    late_index_puts: AtomicBool,
    /// An index put is answered with an error, and its write lands a while
    /// later.
    failed_index_puts_that_land: AtomicBool,
    /// Every key read, in the order asked for.
    read: Mutex<Vec<String>>,
    /// A key whose read fails, a while after it is asked for.
    fail_late: Mutex<String>,
    /// An index put's write lands a while later, and the put panics.
    panicking_index_puts_that_land: AtomicBool,
    /// Whether a read of an index file takes a while, how many are under
    /// way, and the most there have been at once.
    slow_index_gets: AtomicBool,
    getting: AtomicUsize,
    most_getting: AtomicUsize,
    /// The put, counted from the last time `puts_seen` was set to nothing,
    /// that is never answered (0 for none): `hung` is told of it.
    stall_nth: AtomicUsize,
    puts_seen: AtomicUsize,
}

impl Flaky {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: a_backup(),
            fail_index_puts: AtomicBool::new(false),
            fail_index_gets: AtomicBool::new(false),
            index_puts: AtomicUsize::new(0),
            last_index: Mutex::default(),
            hang_index_puts: AtomicBool::new(false),
            hung: tokio::sync::Notify::new(),
            late_index_puts: AtomicBool::new(false),
            failed_index_puts_that_land: AtomicBool::new(false),
            read: Mutex::default(),
            fail_late: Mutex::default(),
            panicking_index_puts_that_land: AtomicBool::new(false),
            slow_index_gets: AtomicBool::new(false),
            getting: AtomicUsize::new(0),
            most_getting: AtomicUsize::new(0),
            stall_nth: AtomicUsize::new(0),
            puts_seen: AtomicUsize::new(0),
        })
    }

    fn put_so_far(&self) -> usize {
        self.index_puts.load(Ordering::SeqCst)
    }

    fn refused(key: &str, fail: &AtomicBool) -> vellev_storage::Result<()> {
        if key.ends_with(".index") && fail.load(Ordering::SeqCst) {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Blobs for Flaky {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        let nth = self.stall_nth.load(Ordering::SeqCst);
        if nth != 0 && self.puts_seen.fetch_add(1, Ordering::SeqCst) + 1 == nth {
            self.hung.notify_one();
            std::future::pending::<()>().await;
        }
        if key.ends_with(".index") {
            self.index_puts.fetch_add(1, Ordering::SeqCst);
            *self.last_index.lock().unwrap() = key.to_string();
        }
        Self::refused(key, &self.fail_index_puts)?;
        if key.ends_with(".index") && self.hang_index_puts.load(Ordering::SeqCst) {
            self.hung.notify_one();
            std::future::pending::<()>().await;
        }
        let failed = self.failed_index_puts_that_land.load(Ordering::SeqCst);
        let panics = self.panicking_index_puts_that_land.load(Ordering::SeqCst);
        let lands_late = failed || panics || self.late_index_puts.load(Ordering::SeqCst);
        if key.ends_with(".index") && lands_late {
            let (inner, landing) = (self.inner.clone(), key.to_string());
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(500)).await;
                inner.put(&landing, bytes).await.unwrap();
            });
            assert!(!panics, "an index put panics, as a test asks");
            if failed {
                return Err(StorageError::Blob {
                    key: key.into(),
                    source: "timed out".into(),
                });
            }
            self.hung.notify_one();
            std::future::pending::<()>().await;
            unreachable!("never answered");
        }
        self.inner.put(key, bytes).await
    }
    fn as_written(&self, key: &str) -> bool {
        self.inner.as_written(key)
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, vellev_storage::Result<Bytes>> {
        self.inner.parts(key)
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    fn lists_from_in_key_order(&self) -> bool {
        self.inner.lists_from_in_key_order()
    }
    fn lands_within(&self) -> Duration {
        match self.late_index_puts.load(Ordering::SeqCst)
            || self.failed_index_puts_that_land.load(Ordering::SeqCst)
            || self.panicking_index_puts_that_land.load(Ordering::SeqCst)
        {
            true => Duration::from_secs(2),
            false => self.inner.lands_within(),
        }
    }
    fn keeps_local(&self) -> bool {
        self.inner.keeps_local()
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.read.lock().unwrap().push(key.to_string());
        let late = *self.fail_late.lock().unwrap() == key;
        if late {
            tokio::time::sleep(Duration::from_millis(500)).await;
            return Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        Self::refused(key, &self.fail_index_gets)?;
        if key.ends_with(".index") && self.slow_index_gets.load(Ordering::SeqCst) {
            let under_way = self.getting.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_getting.fetch_max(under_way, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(300)).await;
            self.getting.fetch_sub(1, Ordering::SeqCst);
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Full rows `from` on, flushed into a segment of their own.
async fn a_segment(writer: &Writer, from: u32) {
    let rows: Vec<u32> = (from..from + ROWS).collect();
    for batch in rows.chunks(500) {
        let row = |n: &u32| Mutation::Upsert {
            collection: name("notes"),
            id: ObjectId(uuid::Uuid::from_u128(u128::from(*n))),
            properties: json!({ "n": n }).as_object().unwrap().clone(),
            vector: Some(vec![(*n as f32).cos(), (*n as f32).sin()]),
            only_if_version: None,
        };
        writer
            .commit(batch.iter().map(row).collect())
            .await
            .unwrap();
    }
    writer.flush().await.unwrap();
}

/// One full segment in `cluster`, flushed with its index by the writer given
/// back.
async fn one_segment(cluster: &Cluster) -> Writer {
    let writer = cluster.writer().await.merging_with(clustering());
    writer.commit(vec![create("notes")]).await.unwrap();
    a_segment(&writer, 1).await;
    writer
}

/// A cluster of nothing, its files in `into`, restored from a segment whose
/// shipped index file is damaged, by a writer set up by `set_up`. With
/// `from_questions`, the segment's curve was one made of questions.
async fn restored_without_index(
    into: Arc<dyn Blobs>,
    from_questions: bool,
    set_up: impl FnOnce(Writer) -> Writer,
) -> (Cluster, Writer) {
    restored_without_indexes(into, 1, from_questions, set_up).await
}

/// As [`restored_without_index`], of `segments` full segments.
async fn restored_without_indexes(
    into: Arc<dyn Blobs>,
    segments: u32,
    from_questions: bool,
    set_up: impl FnOnce(Writer) -> Writer,
) -> (Cluster, Writer) {
    let cluster = Cluster::new().await;
    let writer = one_segment(&cluster).await;
    for after in 1..segments {
        a_segment(&writer, after * ROWS + 1).await;
    }
    if from_questions {
        let segment = largest(&cluster).await;
        let built = segment.probes[0].clone();
        let clusters = built.curve.clusters;
        let ranks = (0..500).map(|n| n % clusters).collect();
        let asked = SegmentCurve {
            collection: built.collection,
            band: 0,
            curve: Curve::of(Source::Queries, 50, clusters, ranks).unwrap(),
        };
        writer
            .commit_curves(vec![(segment.key.clone(), asked)])
            .await
            .unwrap()
            .expect("a curve committed");
    }
    // A log after the checkpoint, for the shipper to ship.
    writer.commit(vec![upsert("notes", 1, 1)]).await.unwrap();
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let files = backup
        .list(&format!("{}files/", timeline.prefix()))
        .await
        .unwrap();
    for index in files.iter().filter(|file| file.key.ends_with(".index")) {
        let mut bytes = backup.get(&index.key).await.unwrap().to_vec();
        bytes[5] = 0xff;
        backup.put(&index.key, Bytes::from(bytes)).await.unwrap();
    }

    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    let lost = Cluster {
        blobs: into,
        ..Cluster::new().await
    };
    let writer = set_up(lost.writer().await);
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = writer
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    ready.commit().await.unwrap();
    assert_eq!(largest(&lost).await.index, None);
    assert_eq!(missing(&writer), segments as usize);
    (lost, writer)
}

fn clustered(writer: Writer) -> Writer {
    writer.merging_with(clustering())
}

/// Wait for a repair to have its place in the queue of `builds`.
async fn until_queued(builds: &MergeBuilds) {
    let queued = async {
        while builds.asking() != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let queued = tokio::time::timeout(Duration::from_secs(30), queued).await;
    queued.expect("never queued");
}

/// Two writers whose repairs share the turns of `builds`, each with its
/// cluster and a segment that lacks its index.
async fn two_to_repair(builds: &Arc<MergeBuilds>) -> ((Cluster, Writer), (Cluster, Writer)) {
    let among = builds.clone();
    let first = restored_without_index(a_backup(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    let among = builds.clone();
    let second = restored_without_index(a_backup(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    (first, second)
}

fn missing(writer: &Writer) -> usize {
    writer.partition().figures().index_missing
}

fn notes(writer: &Writer) -> usize {
    writer.partition().read(|state| state.count(&name("notes")))
}

fn held(writer: &Writer, n: u32) -> bool {
    let id = ObjectId(uuid::Uuid::from_u128(u128::from(n)));
    writer
        .partition()
        .read(|state| state.get(&name("notes"), id).is_some())
}

fn deleting(rows: std::ops::RangeInclusive<u32>) -> Vec<Mutation> {
    rows.map(|n| Mutation::Delete {
        collection: name("notes"),
        id: ObjectId(uuid::Uuid::from_u128(u128::from(n))),
        only_if_version: None,
    })
    .collect()
}

#[tokio::test]
async fn a_segment_merged_away_while_its_index_is_built_is_not_brought_back() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let writer = Arc::new(writer);
    let old = largest(&lost).await.key;
    let gate = writer.hold_index_repairs();
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let uploaded = store.last_index.lock().unwrap().clone();
    store.inner.get(&uploaded).await.expect("uploaded");
    // Over half of it dead: a merge writes it anew.
    for batch in deleting(2..=2_101).chunks(500) {
        writer.commit(batch.to_vec()).await.unwrap();
    }
    while writer.merge().await.unwrap().is_some() {}
    assert_ne!(largest(&lost).await.key, old, "it was not merged away");
    let merged = lost.committed().await.log_position;
    gate.release.notify_one();
    assert_eq!(repair.await.unwrap().unwrap(), None);
    assert_eq!(lost.committed().await.log_position, merged);
    // Named by no commit, the upload is deleted, on a task of its own.
    let deleted = async {
        while store.inner.get(&uploaded).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), deleted)
        .await
        .expect("the upload is still there");
    let follower = lost.open().await;
    follower.partition().read(|state| {
        assert!(state.segments().all(|segment| segment.key != old));
        assert_eq!(state.count(&name("notes")), ROWS as usize - 2_100);
    });
    assert_eq!(notes(&writer), ROWS as usize - 2_100);
}

#[tokio::test]
async fn deletes_made_while_an_index_is_built_are_not_lost() {
    let (lost, writer) = restored_without_index(a_backup(), false, clustered).await;
    let writer = Arc::new(writer);
    let gate = writer.hold_index_repairs();
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    writer.commit(deleting(2..=3)).await.unwrap();
    gate.release.notify_one();
    assert!(repair.await.unwrap().unwrap().is_some());
    assert!(largest(&lost).await.index.is_some());
    assert_eq!(missing(&writer), 0);
    assert!(!held(&writer, 2) && !held(&writer, 3) && held(&writer, 4));
    assert_eq!(notes(&writer), ROWS as usize - 2);
    drop(writer);
    let successor = clustered(lost.writer().await);
    assert!(!held(&successor, 2) && !held(&successor, 3) && held(&successor, 4));
    assert_eq!(notes(&successor), ROWS as usize - 2);
    assert_eq!(missing(&successor), 0);
}

#[tokio::test]
async fn a_failed_index_upload_or_build_leaves_the_tenant_whole_and_backs_off() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let before = store.put_so_far();
    store.fail_index_puts.store(true, Ordering::SeqCst);
    writer.rows_pass().await.unwrap_err();
    assert_eq!(store.put_so_far(), before + 1);
    let first = writer.index_repair_waits().expect("a wait");
    assert!(first > Duration::from_secs(50) && first <= Duration::from_secs(60));
    // Not tried again until the wait is over, and the tenant serves.
    assert_eq!(writer.rows_pass().await.unwrap(), None);
    assert_eq!(store.put_so_far(), before + 1);
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    assert_eq!(notes(&writer), ROWS as usize);

    writer.retry_index_repairs();
    writer.rows_pass().await.unwrap_err();
    let second = writer.index_repair_waits().expect("a wait");
    assert!(second > Duration::from_secs(110) && second <= Duration::from_secs(120));

    store.fail_index_puts.store(false, Ordering::SeqCst);
    writer.panic_merges_in_build(true);
    writer.retry_index_repairs();
    writer.rows_pass().await.unwrap_err();
    // The newest file committed is a log by now, after the write above.
    lost.open().await.partition().read(|state| {
        assert!(state.segments().next().is_some());
        assert!(state.segments().all(|segment| segment.index.is_none()));
    });

    writer.panic_merges_in_build(false);
    writer.retry_index_repairs();
    assert!(writer.rows_pass().await.unwrap().is_some());
    assert_eq!(writer.index_repair_waits(), None);
    assert!(largest(&lost).await.index.is_some());
}

/// A repair whose task is aborted at any one of its puts, the index file's
/// or its commit's, leaves the segment with an index file that is named by
/// what is committed and is there, or with none named. Each put in turn is
/// the one never answered, and never lands, until the repair ends with none
/// left to stop at. A put that lands and is then aborted before it is
/// answered is the case of the late puts above.
#[tokio::test]
async fn a_repair_aborted_at_any_put_leaves_its_index_named_and_there_or_not_named() {
    let mut completed = false;
    for nth in 1..=8 {
        let store = Flaky::new();
        let (lost, writer) = restored_without_index(store.clone(), false, clustered).await;
        let damaged = largest(&lost).await.index;
        let writer = Arc::new(writer);
        store.puts_seen.store(0, Ordering::SeqCst);
        store.stall_nth.store(nth, Ordering::SeqCst);
        let repairing = writer.clone();
        let mut repair = tokio::spawn(async move { repairing.rows_pass().await });
        let stalled = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::select! {
                () = store.hung.notified() => true,
                done = &mut repair => {
                    done.unwrap().unwrap();
                    false
                }
            }
        })
        .await
        .expect("the repair neither stalled nor ended");
        if stalled {
            repair.abort();
            assert!(repair.await.unwrap_err().is_cancelled());
        }
        drop(writer);
        let named = largest(&lost).await.index;
        if let Some(name) = &named {
            store
                .inner
                .get(name)
                .await
                .unwrap_or_else(|error| panic!("put {nth}: {name} is named, not there: {error}"));
        }
        if !stalled {
            assert!(
                named.is_some() && named != damaged,
                "a repair that ended did not name a new index file"
            );
            completed = true;
            break;
        }
    }
    assert!(completed, "a repair of more than eight puts");
}

#[tokio::test]
async fn a_node_stopping_before_the_checkpoint_leaves_the_segment_to_be_repaired() {
    let (lost, writer) = restored_without_index(a_backup(), false, clustered).await;
    let writer = Arc::new(writer);
    let gate = writer.hold_index_repairs();
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    repair.abort();
    assert!(repair.await.unwrap_err().is_cancelled());
    drop(writer);
    let successor = clustered(lost.writer().await);
    assert_eq!(largest(&lost).await.index, None);
    assert_eq!(missing(&successor), 1);
    assert_eq!(notes(&successor), ROWS as usize);
    assert!(successor.rows_pass().await.unwrap().is_some());
    assert_eq!(missing(&successor), 0);
}

#[tokio::test]
async fn an_index_over_the_cap_is_left_alone_and_takes_no_turn() {
    let builds = MergeBuilds::new(1);
    let among = builds.clone();
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, move |writer| {
        writer
            .merging_with(Merging {
                build_at_most: 1,
                ..clustering()
            })
            .merging_among(among)
    })
    .await;
    let (put, taken) = (store.put_so_far(), builds.turns_taken());
    let position = lost.committed().await.log_position;
    for _ in 0..3 {
        assert_eq!(writer.rows_pass().await.unwrap(), None);
    }
    assert_eq!(writer.index_repair_waits(), None, "nothing failed");
    // And no round is to be woken for it.
    assert_eq!(writer.index_repair_due_in(), None);
    assert_eq!(store.put_so_far(), put);
    assert_eq!(builds.turns_taken(), taken);
    assert_eq!(lost.committed().await.log_position, position);
    assert_eq!(missing(&writer), 1);
}

#[tokio::test]
async fn a_repair_refused_for_want_of_room_waits_before_it_is_tried_again() {
    let builds = MergeBuilds::new(1);
    let room = Arc::new(RoomFor(AtomicUsize::new(usize::MAX)));
    builds.fitting_in(room.clone());
    let among = builds.clone();
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    let (put, taken) = (store.put_so_far(), builds.turns_taken());
    room.0.store(1, Ordering::SeqCst);
    assert_eq!(writer.rows_pass().await.unwrap(), None);
    let wait = writer.index_repair_waits().expect("a wait");
    assert!(wait > Duration::from_secs(50) && wait <= Duration::from_secs(60));
    // Room again: still not tried until the wait is over.
    room.0.store(usize::MAX, Ordering::SeqCst);
    assert_eq!(writer.rows_pass().await.unwrap(), None);
    assert_eq!(store.put_so_far(), put);
    assert_eq!(builds.turns_taken(), taken);
    assert_eq!(largest(&lost).await.index, None);

    writer.retry_index_repairs();
    assert!(writer.rows_pass().await.unwrap().is_some());
    assert_eq!(missing(&writer), 0);
}

#[tokio::test]
async fn a_read_copy_picks_up_the_index_and_its_curve() {
    let (lost, writer) = restored_without_index(a_backup(), true, clustered).await;
    let restored = largest(&lost).await;
    assert_eq!(restored.probes.len(), 1);
    assert_eq!(restored.probes[0].curve.source, Source::Queries);
    let follower = lost.open().await;
    assert_eq!(follower.partition().read(State::probes).rows, 0);

    assert!(writer.rows_pass().await.unwrap().is_some());
    let repaired = largest(&lost).await;
    assert_eq!(repaired.key, restored.key);
    assert_eq!(repaired.probes.len(), 1);
    assert_eq!(repaired.probes[0].curve.source, Source::Rows);
    follower.catch_up(&lost.committed().await).await.unwrap();
    let probes = follower.partition().read(State::probes);
    assert_eq!((probes.rows, probes.queries, probes.unfit), (1, 0, 0));
}

/// How often `store` was asked for `key`.
fn reads(store: &Flaky, key: &str) -> usize {
    let read = store.read.lock().unwrap();
    read.iter().filter(|read| *read == key).count()
}

#[tokio::test]
async fn a_read_copy_takes_the_index_without_reading_its_segment_again() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let segment = largest(&lost).await.key;
    let follower = lost.open().await;
    let before = reads(&store, &segment);
    assert!(writer.rows_pass().await.unwrap().is_some());
    follower.catch_up(&lost.committed().await).await.unwrap();
    assert_eq!(follower.partition().read(State::probes).rows, 1);
    assert_eq!(reads(&store, &segment), before, "read again");
}

/// Another checkpoint, for a read copy to load.
async fn checkpointed(writer: &Writer, lost: &Cluster, follower: &Follower, n: u8) {
    writer.commit(vec![upsert("notes", n, 1)]).await.unwrap();
    writer.flush().await.unwrap();
    follower.catch_up(&lost.committed().await).await.unwrap();
}

/// Past the first wait before an index file not taken is tried again.
async fn after_the_wait() {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn a_read_copy_that_cannot_read_an_index_keeps_its_segment_and_tries_again() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let segment = largest(&lost).await.key;
    let follower = lost.open().await;
    let before = reads(&store, &segment);
    assert!(writer.rows_pass().await.unwrap().is_some());
    store.fail_index_gets.store(true, Ordering::SeqCst);
    follower.catch_up(&lost.committed().await).await.unwrap();
    assert_eq!(follower.partition().read(State::probes).rows, 0);
    assert_eq!(
        follower
            .partition()
            .read(|state| state.count(&name("notes"))),
        ROWS as usize
    );
    store.fail_index_gets.store(false, Ordering::SeqCst);
    // Not asked for again at once, only after a wait.
    let index = store.last_index.lock().unwrap().clone();
    let asked = reads(&store, &index);
    checkpointed(&writer, &lost, &follower, 2).await;
    assert_eq!(reads(&store, &index), asked, "tried again at once");
    after_the_wait().await;
    checkpointed(&writer, &lost, &follower, 3).await;
    assert_eq!(follower.partition().read(State::probes).rows, 1);
    assert_eq!(reads(&store, &segment), before, "read again");
}

#[tokio::test]
async fn a_load_that_fails_leaves_an_index_to_be_tried_again() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let follower = lost.open().await;
    assert!(writer.rows_pass().await.unwrap().is_some());
    store.fail_index_gets.store(true, Ordering::SeqCst);
    follower.catch_up(&lost.committed().await).await.unwrap();
    assert_eq!(follower.partition().read(State::probes).rows, 0);
    store.fail_index_gets.store(false, Ordering::SeqCst);
    after_the_wait().await;
    // A new segment that cannot be had, once the old one's index was taken.
    writer.commit(vec![upsert("notes", 2, 1)]).await.unwrap();
    writer.flush().await.unwrap();
    let new = lost.open().await.partition().read(|state| {
        let segments = state.segments();
        segments.last().expect("a segment").key.clone()
    });
    *store.fail_late.lock().unwrap() = new;
    follower
        .catch_up(&lost.committed().await)
        .await
        .unwrap_err();
    store.fail_late.lock().unwrap().clear();
    follower.catch_up(&lost.committed().await).await.unwrap();
    assert_eq!(follower.partition().read(State::probes).rows, 1);
}

#[tokio::test]
async fn a_restore_in_place_to_before_a_repair_does_not_hide_a_damaged_index() {
    // The file named is one that cannot be read, or one of other rows.
    for unreadable in [true, false] {
        let store = Flaky::new();
        let cluster = Cluster {
            blobs: store.clone(),
            ..Cluster::new().await
        };
        drop(one_segment(&cluster).await);
        let segment = largest(&cluster).await;
        let named = segment.index.clone().expect("an index");
        let damaged = match unreadable {
            true => Bytes::from_static(b"not an index"),
            false => {
                let whole = store.inner.get(&named).await.unwrap();
                let whole: SegmentIndex = format::decode(&named, Kind::Index, &whole).unwrap();
                let vectors: Vec<[f32; 2]> = (0..4_096)
                    .map(|n| [(n as f32).cos(), (n as f32).sin()])
                    .collect();
                let rows: Vec<(u32, &[f32])> =
                    (0..).zip(&vectors).map(|(n, v)| (n, &v[..])).collect();
                let other = ClusteredIndex::build(Distance::Cosine, &rows).expect("an index");
                let other = SegmentIndex {
                    segment: whole.segment,
                    vectors: vec![(whole.vectors[0].0, Arc::new(other))],
                };
                format::encode(Kind::Index, &other).unwrap()
            }
        };
        store.inner.put(&named, damaged).await.unwrap();
        let writer = clustered(cluster.writer().await);
        assert_eq!(missing(&writer), 1);
        let before = cluster.committed().await;
        assert!(writer.rows_pass().await.unwrap().is_some());
        assert_eq!(missing(&writer), 0);

        let head = before.manifest.expect("a checkpoint");
        writer
            .restore(Some(&head), before.log_position)
            .await
            .unwrap();
        assert_eq!(largest(&cluster).await.index, Some(named.clone()));
        assert_eq!(missing(&writer), 1, "unreadable: {unreadable}");
        assert!(writer.rows_pass().await.unwrap().is_some());
        assert_eq!(missing(&writer), 0);
        assert_ne!(largest(&cluster).await.index, Some(named), "{unreadable}");
        drop(writer);
        let successor = clustered(cluster.writer().await);
        assert_eq!(missing(&successor), 0);
    }
}

/// A segment whose index file a newer release wrote is left to it, and counted
/// as given up on, so that a round is asked for for the one behind it.
#[tokio::test]
async fn a_newer_releases_index_is_set_aside_and_the_segment_behind_it_is_due() {
    let cluster = Cluster::new().await;
    let writer = one_segment(&cluster).await;
    a_segment(&writer, ROWS + 1).await;
    drop(writer);

    let committed = cluster.committed().await;
    let head = committed.manifest.expect("a checkpoint").0;
    let frame = cluster.blobs.get(&head).await.unwrap();
    let manifest: Manifest = format::decode(&head, Kind::Manifest, &frame).unwrap();
    let named: Vec<String> = manifest
        .segments
        .iter()
        .map(|segment| segment.index.clone().expect("an index"))
        .collect();
    assert_eq!(named.len(), 2);
    let older = cluster.blobs.get(&named[0]).await.unwrap();
    let older: SegmentIndex = format::decode(&named[0], Kind::Index, &older).unwrap();
    let newer = format::encode_as(Kind::Index, format::FORMAT_VERSION + 1, &older).unwrap();
    cluster.blobs.put(&named[0], newer).await.unwrap();
    let damaged = Bytes::from_static(b"not an index");
    cluster.blobs.put(&named[1], damaged).await.unwrap();

    let writer = clustered(cluster.writer().await);
    assert_eq!(missing(&writer), 2);
    assert_eq!(writer.rows_pass().await.unwrap(), None);
    assert_eq!(writer.index_repairs_given_up(), 1);
    assert!(writer.index_repair_due(), "the one behind it");

    assert!(writer.rows_pass().await.unwrap().is_some());
    assert_eq!(missing(&writer), 1);
    // All that is missing now is the newer release's to read.
    assert!(!writer.index_repair_due());
    assert_eq!(writer.index_repair_due_in(), None);
}

#[tokio::test]
async fn a_read_copy_takes_no_index_that_is_another_segments() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_indexes(store.clone(), 2, false, clustered).await;
    let follower = lost.open().await;
    assert!(writer.rows_pass().await.unwrap().is_some());
    let first = store.last_index.lock().unwrap().clone();
    assert!(writer.rows_pass().await.unwrap().is_some());
    let second = store.last_index.lock().unwrap().clone();
    let right = store.inner.get(&second).await.unwrap();
    let wrong = store.inner.get(&first).await.unwrap();
    store.inner.put(&second, wrong).await.unwrap();
    follower.catch_up(&lost.committed().await).await.unwrap();
    assert_eq!(follower.partition().read(State::probes).rows, 1);
    store.inner.put(&second, right).await.unwrap();
    after_the_wait().await;
    checkpointed(&writer, &lost, &follower, 2).await;
    assert_eq!(follower.partition().read(State::probes).rows, 2);
}

#[tokio::test]
async fn a_passing_fault_reading_a_named_index_does_not_build_it_again() {
    let store = Flaky::new();
    let cluster = Cluster {
        blobs: store.clone(),
        ..Cluster::new().await
    };
    drop(one_segment(&cluster).await);
    let named = largest(&cluster).await.index.expect("an index");
    store.fail_index_gets.store(true, Ordering::SeqCst);
    let builds = MergeBuilds::new(1);
    let writer = clustered(cluster.writer().await).merging_among(builds.clone());
    assert_eq!(missing(&writer), 1);
    let put = store.put_so_far();
    writer.rows_pass().await.unwrap_err();
    assert_eq!(builds.turns_taken(), 1, "read without a turn");
    assert!(writer.index_repair_waits().is_some());
    assert_eq!(store.put_so_far(), put);

    store.fail_index_gets.store(false, Ordering::SeqCst);
    writer.retry_index_repairs();
    let position = cluster.committed().await.log_position;
    assert_eq!(writer.rows_pass().await.unwrap(), None);
    assert_eq!(missing(&writer), 0);
    assert_eq!(
        store.put_so_far(),
        put,
        "the named file was read, not built"
    );
    assert_eq!(cluster.committed().await.log_position, position);
    assert_eq!(largest(&cluster).await.index, Some(named));
}

#[tokio::test]
async fn a_segment_whose_repair_fails_does_not_hold_up_the_one_behind_it() {
    let (lost, writer) = restored_without_indexes(a_backup(), 2, false, clustered).await;
    writer.panic_merges_in_build(true);
    writer.rows_pass().await.unwrap_err();
    writer.panic_merges_in_build(false);
    // The older one waits; the newer is repaired meanwhile.
    assert!(writer.rows_pass().await.unwrap().is_some());
    assert!(writer.index_repair_waits().is_some());
    assert_eq!(missing(&writer), 1);
    let indexed = |state: &State| {
        let segments = state.segments();
        segments.map(|s| s.index.is_some()).collect::<Vec<_>>()
    };
    // The third is the one row written after the last flush: the restore's
    // commit writes it as a segment of its own, far too few rows to be due
    // an index.
    assert_eq!(
        lost.open().await.partition().read(indexed),
        [false, true, false]
    );
    writer.retry_index_repairs();
    assert!(writer.rows_pass().await.unwrap().is_some());
    assert_eq!(writer.index_repair_waits(), None);
    assert_eq!(missing(&writer), 0);
}

#[tokio::test]
async fn a_repair_keeps_its_turn_until_it_has_committed() {
    let builds = MergeBuilds::new(1);
    let among = builds.clone();
    let (_lost, writer) = restored_without_index(a_backup(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    let writer = Arc::new(writer);
    let gate = writer.hold_index_repairs();
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    assert_eq!(builds.turns_free(), 0);
    gate.release.notify_one();
    assert!(repair.await.unwrap().unwrap().is_some());
    assert_eq!(builds.turns_free(), 1);
}

#[tokio::test]
async fn a_stop_is_heeded_while_a_repair_uploads() {
    let builds = MergeBuilds::new(1);
    let among = builds.clone();
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    let writer = Arc::new(writer);
    let position = lost.committed().await.log_position;
    store.hang_index_puts.store(true, Ordering::SeqCst);
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    store.hung.notified().await;
    assert!(writer.stop_merges());
    let ended = tokio::time::timeout(Duration::from_secs(30), repair).await;
    assert_eq!(ended.expect("not stopped").unwrap().unwrap(), None);
    assert!(writer.index_repair_waits().is_some());
    assert_eq!(lost.committed().await.log_position, position);
    assert_eq!(missing(&writer), 1);
    // Its turn goes once what it uploaded is deleted.
    let freed = async {
        while builds.turns_free() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), freed)
        .await
        .expect("the turn is still held");
}

#[tokio::test]
async fn a_queued_repair_gives_way_to_the_clearing_of_dead_rows() {
    let builds = MergeBuilds::new(1);
    let among = builds.clone();
    let (_first, holding) = restored_without_index(a_backup(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    let among = builds.clone();
    let (lost, writer) = restored_without_index(a_backup(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    // The first holds the one turn at its gate; the second queues for it.
    let gate = holding.hold_index_repairs();
    let holding = Arc::new(holding);
    let repairing = holding.clone();
    let first = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let writer = Arc::new(writer);
    let repairing = writer.clone();
    let queued = tokio::spawn(async move { repairing.rows_pass().await });
    until_queued(&builds).await;
    assert!(!queued.is_finished());
    writer.reclaim_dead();
    let gave_way = tokio::time::timeout(Duration::from_secs(30), queued).await;
    assert_eq!(gave_way.expect("still queued").unwrap().unwrap(), None);
    assert_eq!(largest(&lost).await.index, None);
    gate.release.notify_one();
    assert!(first.await.unwrap().unwrap().is_some());
    assert_eq!(builds.turns_free(), 1, "no turn kept for the one gone");
}

#[tokio::test]
async fn a_sweep_lets_go_of_a_tenant_whose_repair_is_queued_and_keeps_one_committing() {
    let builds = MergeBuilds::new(1);
    let among = builds.clone();
    let (_first, holding) = restored_without_index(a_backup(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    let among = builds.clone();
    let (lost, writer) = restored_without_index(a_backup(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    let gate = holding.hold_index_repairs();
    let holding = Arc::new(holding);
    let repairing = holding.clone();
    let first = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let writer = Arc::new(writer);
    let repairing = writer.clone();
    let queued = tokio::spawn(async move { repairing.rows_pass().await });
    until_queued(&builds).await;
    assert!(!queued.is_finished());
    assert_eq!(
        writer.end_merges_unless_held(),
        MergesEnded::Ended { stopped: true }
    );
    let ended = tokio::time::timeout(Duration::from_secs(30), queued).await;
    assert_eq!(ended.expect("still queued").unwrap().unwrap(), None);
    assert_eq!(largest(&lost).await.index, None);
    assert_eq!(holding.end_merges_unless_held(), MergesEnded::RowsPassing);
    gate.release.notify_one();
    assert!(first.await.unwrap().unwrap().is_some());
}

#[tokio::test]
async fn a_repair_queued_as_the_room_goes_is_not_built() {
    let builds = MergeBuilds::new(1);
    let room = Arc::new(RoomFor(AtomicUsize::new(usize::MAX)));
    builds.fitting_in(room.clone());
    let ((_first, holding), (lost, writer)) = two_to_repair(&builds).await;
    // The first holds the one turn at its gate; the second queues for it.
    let gate = holding.hold_index_repairs();
    let holding = Arc::new(holding);
    let repairing = holding.clone();
    let first = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let writer = Arc::new(writer);
    let repairing = writer.clone();
    let queued = tokio::spawn(async move { repairing.rows_pass().await });
    until_queued(&builds).await;
    assert!(!queued.is_finished());
    room.0.store(1, Ordering::SeqCst);
    gate.release.notify_one();
    assert!(first.await.unwrap().unwrap().is_some());
    assert_eq!(queued.await.unwrap().unwrap(), None);
    assert_eq!(builds.turns_taken(), 2, "it never had its turn");
    assert!(writer.index_repair_waits().is_some());
    assert_eq!(largest(&lost).await.index, None);
    assert_eq!(builds.turns_free(), 1);
}

#[tokio::test]
async fn a_stopped_repair_does_not_hold_up_the_segment_behind_it() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_indexes(store.clone(), 2, false, clustered).await;
    let writer = Arc::new(writer);
    store.hang_index_puts.store(true, Ordering::SeqCst);
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    store.hung.notified().await;
    assert!(writer.stop_merges());
    let ended = tokio::time::timeout(Duration::from_secs(30), repair).await;
    assert_eq!(ended.expect("not stopped").unwrap().unwrap(), None);
    store.hang_index_puts.store(false, Ordering::SeqCst);
    // The older one waits; the newer is repaired at once.
    assert!(writer.rows_pass().await.unwrap().is_some());
    assert!(writer.index_repair_waits().is_some());
    assert_eq!(missing(&writer), 1);
    let indexed = |state: &State| {
        let segments = state.segments();
        segments.map(|s| s.index.is_some()).collect::<Vec<_>>()
    };
    assert_eq!(
        lost.open().await.partition().read(indexed),
        [false, true, false]
    );
}

/// A segment given up on is left to the timed rounds: two whose repairs keep
/// being stopped are not to ask for rounds by turns for ever.
#[tokio::test]
async fn a_segment_given_up_on_once_asks_for_no_more_rounds() {
    let store = Flaky::new();
    let (_lost, writer) = restored_without_indexes(store.clone(), 2, false, clustered).await;
    let writer = Arc::new(writer);
    store.hang_index_puts.store(true, Ordering::SeqCst);
    assert!(writer.index_repair_due());
    for _ in 0..2 {
        let repairing = writer.clone();
        let repair = tokio::spawn(async move { repairing.rows_pass().await });
        store.hung.notified().await;
        assert!(writer.stop_merges());
        let ended = tokio::time::timeout(Duration::from_secs(30), repair).await;
        assert_eq!(ended.expect("not stopped").unwrap().unwrap(), None);
    }
    after_the_wait().await;
    assert_eq!(writer.index_repair_waits(), None, "both waits over");
    assert_eq!(missing(&writer), 2);
    assert!(!writer.index_repair_due());
}

#[tokio::test]
async fn a_repair_whose_lease_is_taken_never_commits() {
    let (lost, writer) = restored_without_index(a_backup(), false, clustered).await;
    let writer = Arc::new(writer);
    let gate = writer.hold_index_repairs();
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let successor = clustered(lost.writer().await);
    let taken = lost.committed().await;
    gate.release.notify_one();
    let outcome = repair.await.unwrap();
    assert!(!matches!(outcome, Ok(Some(_))), "{outcome:?}");
    // Anything the old writer deletes, it deletes on a task of its own.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let committed = lost.committed().await;
    assert_eq!(committed.manifest, taken.manifest, "nothing is published");
    let files = Partition::files(lost.key.clone(), lost.blobs.clone(), &committed);
    for key in files.await.unwrap() {
        lost.blobs.get(&key).await.expect("a file in use");
    }
    assert_eq!(notes(&successor), ROWS as usize);
    assert_eq!(missing(&successor), 1);
    assert!(successor.rows_pass().await.unwrap().is_some());
    assert_eq!(missing(&successor), 0);
}

#[tokio::test]
async fn an_index_commit_of_unclear_outcome_closes_the_writer_and_keeps_the_file() {
    for landed in [true, false] {
        let store = Flaky::new();
        let (lost, writer) = restored_without_index(store.clone(), false, clustered).await;
        drop(writer);
        let unreliable = Arc::new(Unreliable::over(lost.coordinator.clone()));
        let writer = clustered(lost.writer_on(unreliable.clone()).await);
        // The waits for an answer pass at once.
        tokio::time::pause();
        match landed {
            true => unreliable.hang_after_commit.store(true, Ordering::SeqCst),
            false => unreliable
                .refuse_commits
                .store(usize::MAX, Ordering::SeqCst),
        }
        writer.rows_pass().await.unwrap_err();
        assert!(writer.is_closed(), "landed: {landed}");
        unreliable.hang_after_commit.store(false, Ordering::SeqCst);
        unreliable.refuse_commits.store(0, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(60)).await;
        let uploaded = store.last_index.lock().unwrap().clone();
        store
            .inner
            .get(&uploaded)
            .await
            .expect("kept for a later clean");
        tokio::time::resume();
        drop(writer);
        let successor = clustered(lost.writer().await);
        assert_eq!(notes(&successor), ROWS as usize);
        assert!(held(&successor, 1) && held(&successor, ROWS));
        assert_eq!(missing(&successor), usize::from(!landed));
        if !landed {
            assert!(successor.rows_pass().await.unwrap().is_some());
            assert_eq!(missing(&successor), 0);
        }
    }
}

#[tokio::test]
async fn an_upload_given_up_that_lands_all_the_same_is_deleted() {
    let store = Flaky::new();
    let (_lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let writer = Arc::new(writer);
    store.late_index_puts.store(true, Ordering::SeqCst);
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    store.hung.notified().await;
    assert!(writer.stop_merges());
    let ended = tokio::time::timeout(Duration::from_secs(30), repair).await;
    assert_eq!(ended.expect("not stopped").unwrap().unwrap(), None);
    let uploaded = store.last_index.lock().unwrap().clone();
    // Past the write's landing and the second delete.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(store.inner.get(&uploaded).await.is_err(), "left behind");
}

#[tokio::test]
async fn an_upload_that_panicked_and_lands_all_the_same_is_deleted() {
    let store = Flaky::new();
    let (_lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let writer = Arc::new(writer);
    store
        .panicking_index_puts_that_land
        .store(true, Ordering::SeqCst);
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    assert!(repair.await.unwrap_err().is_panic());
    let uploaded = store.last_index.lock().unwrap().clone();
    // Past the write's landing and the second delete.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(store.inner.get(&uploaded).await.is_err(), "left behind");
}

/// A repair past stopping lets the next begin: ending, it leaves the next
/// one's stop to be asked by the clearing of dead rows.
#[tokio::test]
async fn a_repair_that_ends_leaves_the_next_to_be_stopped() {
    let store = Flaky::new();
    let (_lost, writer) = restored_without_indexes(store.clone(), 2, false, clustered).await;
    let writer = Arc::new(writer);
    let gate = writer.hold_index_repairs();
    let repairing = writer.clone();
    let first = tokio::spawn(async move { repairing.indexes_pass(&|| false).await });
    gate.reached.notified().await;
    store.hang_index_puts.store(true, Ordering::SeqCst);
    let repairing = writer.clone();
    let second = tokio::spawn(async move { repairing.indexes_pass(&|| false).await });
    store.hung.notified().await;
    gate.release.notify_one();
    assert!(first.await.unwrap().unwrap().is_some());
    writer.reclaim_dead();
    let ended = tokio::time::timeout(Duration::from_secs(30), second).await;
    assert_eq!(ended.expect("not stopped").unwrap().unwrap(), None);
}

/// A sound file that lacks an index the segment holds is not taken: the
/// segment lacks it, and a repair writes a file with both.
#[tokio::test]
async fn a_file_lacking_an_index_the_segment_holds_is_written_anew() {
    let store = Flaky::new();
    let cluster = Cluster {
        blobs: store.clone(),
        ..Cluster::new().await
    };
    let writer = clustered(cluster.writer().await);
    writer
        .commit(vec![create("notes"), create("other")])
        .await
        .unwrap();
    let rows: Vec<u32> = (1..=ROWS).collect();
    for collection in ["notes", "other"] {
        for batch in rows.chunks(500) {
            let row = |n: &u32| Mutation::Upsert {
                collection: name(collection),
                id: ObjectId(uuid::Uuid::from_u128(u128::from(*n))),
                properties: json!({ "n": n }).as_object().unwrap().clone(),
                vector: Some(vec![(*n as f32).cos(), (*n as f32).sin()]),
                only_if_version: None,
            };
            writer
                .commit(batch.iter().map(row).collect::<Vec<_>>())
                .await
                .unwrap();
        }
    }
    writer.flush().await.unwrap();
    drop(writer);
    let named = largest(&cluster).await.index.expect("an index");
    let whole = store.inner.get(&named).await.unwrap();
    let mut file: SegmentIndex = format::decode(&named, Kind::Index, &whole).unwrap();
    assert_eq!(file.vectors.len(), 2);
    file.vectors.truncate(1);
    let lacking = format::encode(Kind::Index, &file).unwrap();
    store.inner.put(&named, lacking).await.unwrap();

    let writer = clustered(cluster.writer().await);
    assert_eq!(missing(&writer), 1);
    let before = cluster.committed().await;
    assert!(writer.rows_pass().await.unwrap().is_some());
    let head = before.manifest.expect("a checkpoint");
    writer
        .restore(Some(&head), before.log_position)
        .await
        .unwrap();
    assert_eq!(largest(&cluster).await.index, Some(named.clone()));
    assert_eq!(missing(&writer), 1, "the file was taken");
    assert!(writer.rows_pass().await.unwrap().is_some());
    assert_eq!(missing(&writer), 0);
    let renamed = largest(&cluster).await.index.expect("an index");
    assert_ne!(renamed, named);
    let whole = store.inner.get(&renamed).await.unwrap();
    let file: SegmentIndex = format::decode(&renamed, Kind::Index, &whole).unwrap();
    assert_eq!(file.vectors.len(), 2);
}

#[tokio::test]
async fn a_second_failure_in_a_row_waits_two_minutes() {
    let store = Flaky::new();
    let (_lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    store.fail_index_puts.store(true, Ordering::SeqCst);
    writer.rows_pass().await.unwrap_err();
    let wait = writer.index_repair_waits().expect("a wait");
    assert!(wait > Duration::from_secs(50) && wait <= Duration::from_secs(60));
    writer.retry_index_repairs();
    writer.rows_pass().await.unwrap_err();
    let wait = writer.index_repair_waits().expect("a wait");
    assert!(wait > Duration::from_secs(110) && wait <= Duration::from_secs(120));
}

/// A load that takes up the index files of segments it holds asks for no
/// more of them at once than it does of segments it does not.
#[tokio::test]
async fn held_segments_taking_their_index_files_keep_to_the_fetch_limit() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_indexes(store.clone(), 3, false, clustered).await;
    let follower = lost.open().await;
    for _ in 0..3 {
        assert!(writer.rows_pass().await.unwrap().is_some());
    }
    // The spare leaves held elsewhere, so that the load has its own two.
    let spare = Decodes::shared().hold_spare_fetches().await;
    store.slow_index_gets.store(true, Ordering::SeqCst);
    follower.catch_up(&lost.committed().await).await.unwrap();
    drop(spare);
    assert_eq!(follower.partition().read(State::probes).rows, 3);
    assert_eq!(store.most_getting.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn an_upload_that_failed_and_lands_all_the_same_is_deleted() {
    let store = Flaky::new();
    let (_lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    store
        .failed_index_puts_that_land
        .store(true, Ordering::SeqCst);
    writer.rows_pass().await.unwrap_err();
    let uploaded = store.last_index.lock().unwrap().clone();
    // Past the write's landing and the second delete.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(store.inner.get(&uploaded).await.is_err(), "left behind");
}

#[tokio::test]
async fn a_repair_that_gave_way_keeps_its_place_past_a_round_with_nothing_to_merge() {
    let builds = MergeBuilds::new(1);
    let ((_first, holding), (_lost, writer)) = two_to_repair(&builds).await;
    let gate = holding.hold_index_repairs();
    let holding = Arc::new(holding);
    let repairing = holding.clone();
    let first = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let writer = Arc::new(writer);
    let due = Arc::new(AtomicBool::new(false));
    let (repairing, flush_due) = (writer.clone(), due.clone());
    let queued = tokio::spawn(async move {
        repairing
            .indexes_pass(&move || flush_due.load(Ordering::SeqCst))
            .await
    });
    until_queued(&builds).await;
    due.store(true, Ordering::SeqCst);
    assert_eq!(queued.await.unwrap().unwrap(), None);
    assert_eq!(writer.merge().await.unwrap(), None, "nothing to merge");
    assert_eq!(builds.asking(), 1, "its place was given up");
    gate.release.notify_one();
    assert!(first.await.unwrap().unwrap().is_some());
    assert!(writer.indexes_pass(&|| false).await.unwrap().is_some());
    assert_eq!(builds.turns_free(), 1);
}

/// What a node does where its tenant is to make no repair now: a turn kept
/// for one would sit idle.
#[tokio::test]
async fn the_place_a_repair_kept_is_given_up_when_asked() {
    let builds = MergeBuilds::new(1);
    let ((_first, holding), (_lost, writer)) = two_to_repair(&builds).await;
    let gate = holding.hold_index_repairs();
    let holding = Arc::new(holding);
    let repairing = holding.clone();
    let first = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let writer = Arc::new(writer);
    let due = Arc::new(AtomicBool::new(false));
    let (repairing, flush_due) = (writer.clone(), due.clone());
    let queued = tokio::spawn(async move {
        repairing
            .indexes_pass(&move || flush_due.load(Ordering::SeqCst))
            .await
    });
    until_queued(&builds).await;
    due.store(true, Ordering::SeqCst);
    assert_eq!(queued.await.unwrap().unwrap(), None);
    assert_eq!(builds.asking(), 1, "no place kept");
    writer.give_up_repair_place();
    assert_eq!(builds.asking(), 0);
    gate.release.notify_one();
    assert!(first.await.unwrap().unwrap().is_some());
    assert_eq!(builds.turns_free(), 1);
}

#[tokio::test]
async fn a_queued_repair_gives_way_to_a_merge_that_comes_due() {
    let builds = MergeBuilds::new(1);
    let ((_first, holding), (lost, writer)) = two_to_repair(&builds).await;
    let gate = holding.hold_index_repairs();
    let holding = Arc::new(holding);
    let repairing = holding.clone();
    let first = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let writer = Arc::new(writer);
    assert!(!writer.partition().figures().merge_due);
    let repairing = writer.clone();
    let queued = tokio::spawn(async move { repairing.rows_pass().await });
    until_queued(&builds).await;
    assert!(!queued.is_finished());
    // Over half of its segment dead: a merge is due.
    for batch in deleting(2..=2_101).chunks(500) {
        writer.commit(batch.to_vec()).await.unwrap();
    }
    writer.flush().await.unwrap();
    assert!(writer.partition().figures().merge_due);
    let gave_way = tokio::time::timeout(Duration::from_secs(30), queued).await;
    assert_eq!(gave_way.expect("still queued").unwrap().unwrap(), None);
    assert_eq!(writer.index_repair_waits(), None, "nothing failed");
    gate.release.notify_one();
    assert!(first.await.unwrap().unwrap().is_some());
    assert!(writer.merge().await.unwrap().is_some());
    assert_eq!(notes(&writer), ROWS as usize - 2_100);
    assert_eq!(missing(&writer), 0);
    drop(lost);
}

#[tokio::test]
async fn clearing_dead_rows_stops_a_repair_that_is_uploading() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let writer = Arc::new(writer);
    store.hang_index_puts.store(true, Ordering::SeqCst);
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    store.hung.notified().await;
    writer.reclaim_dead();
    let ended = tokio::time::timeout(Duration::from_secs(30), repair).await;
    assert_eq!(ended.expect("not stopped").unwrap().unwrap(), None);
    assert_eq!(largest(&lost).await.index, None);
}

#[tokio::test]
async fn a_repair_under_a_byte_allowance_holds_its_bytes_until_it_has_committed() {
    let builds = MergeBuilds::new(1);
    builds.allow(1 << 30);
    let among = builds.clone();
    let (_lost, writer) = restored_without_index(a_backup(), false, move |writer| {
        clustered(writer).merging_among(among)
    })
    .await;
    let writer = Arc::new(writer);
    let gate = writer.hold_index_repairs();
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    assert!(builds.bytes_taken() > 0, "built with none of the allowance");
    gate.release.notify_one();
    assert!(repair.await.unwrap().unwrap().is_some());
    assert_eq!(builds.bytes_taken(), 0, "held on to");
}

#[tokio::test]
async fn a_writer_restored_in_place_while_its_index_is_repaired_keeps_its_rows() {
    let (lost, writer) = restored_without_index(a_backup(), false, clustered).await;
    let writer = Arc::new(writer);
    let gate = writer.hold_index_repairs();
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let committed = lost.committed().await;
    let head = committed.manifest.expect("a checkpoint");
    let restore = writer.restore(Some(&head), committed.log_position);
    let restored = tokio::time::timeout(Duration::from_secs(60), restore).await;
    restored.expect("the restore waits on the repair").unwrap();
    gate.release.notify_one();
    repair.await.unwrap().unwrap();
    assert_eq!(notes(&writer), ROWS as usize);
    writer.retry_index_repairs();
    while writer.rows_pass().await.unwrap().is_some() {}
    assert_eq!(missing(&writer), 0);
    drop(writer);
    let successor = clustered(lost.writer().await);
    assert_eq!(notes(&successor), ROWS as usize);
    assert_eq!(missing(&successor), 0);
}

#[tokio::test]
async fn an_index_file_from_a_newer_release_is_left_where_it_is() {
    let store = Flaky::new();
    let cluster = Cluster {
        blobs: store.clone(),
        ..Cluster::new().await
    };
    drop(one_segment(&cluster).await);
    let named = largest(&cluster).await.index.expect("an index");
    let newer = format::encode_as(format::Kind::Index, format::FORMAT_VERSION + 1, &0u8).unwrap();
    store.inner.put(&named, newer.clone()).await.unwrap();
    let writer = clustered(cluster.writer().await);
    assert_eq!(missing(&writer), 1);
    let put = store.put_so_far();
    assert_eq!(writer.rows_pass().await.unwrap(), None);
    assert_eq!(writer.index_repair_waits(), None, "no failure");
    assert_eq!(store.put_so_far(), put, "built over");
    assert_eq!(store.inner.get(&named).await.unwrap(), newer);
    assert_eq!(largest(&cluster).await.index, Some(named));
}

#[tokio::test]
async fn nothing_shipped_is_nothing_to_restore() {
    let (cluster, _writer) = written().await;
    let now = cluster.committed().await.incarnation;
    let timeline = Timeline {
        tenant: cluster.key.tenant.clone(),
        lineage: lineage(),
        cluster: cluster_id(),
        incarnation: now,
        partition: cluster.key.partition,
    };
    let refused = assemble(&a_backup(), &timeline, Point::Latest).await;
    assert!(
        matches!(refused, Err(StorageError::NotShipped { .. })),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_spilled_frame_that_is_not_what_its_link_sums_is_refused() {
    let (cluster, _writer) = written().await;
    let backup = backup_of(1000);
    let timeline = shipped(&cluster, &backup).await;
    let frames = backup
        .list(&format!("{}frames/", timeline.prefix()))
        .await
        .unwrap();
    assert!(!frames.is_empty(), "frames are spilled at this size");
    for frame in &frames {
        let mut bytes = backup.get(&frame.key).await.unwrap().to_vec();
        bytes.push(0);
        backup.put(&frame.key, Bytes::from(bytes)).await.unwrap();
    }
    let refused = assemble(&backup, &timeline, Point::Position(LogPosition(6))).await;
    assert!(refused.is_err(), "{refused:?}");
}

#[tokio::test]
async fn a_link_that_names_another_commit_before_it_is_refused() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let key = timeline.link(LogPosition(6));
    let mut link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
    let before = link.header.before.clone().unwrap();
    link.header.before = Some(Before {
        sum: Sum::of(b"another commit"),
        ..before
    });
    let frame = link.frame.clone();
    backup
        .put(&key, link::encode(&link.header, frame.as_deref()).unwrap())
        .await
        .unwrap();
    assert!(
        assemble(&backup, &timeline, Point::Position(LogPosition(6)))
            .await
            .is_err()
    );
    // The newest unbroken is then the one before.
    let latest = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(latest.position, LogPosition(5));
}

/// A store that records every key it is asked for, and can refuse the
/// reads of the keys containing `refusing`, as a store that is failing
/// would.
#[derive(Debug)]
struct Spy {
    inner: Arc<dyn Blobs>,
    asked: Mutex<Vec<String>>,
    refusing: Mutex<Option<String>>,
}

impl Spy {
    fn of(inner: &Arc<dyn Blobs>) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            asked: Mutex::default(),
            refusing: Mutex::default(),
        })
    }
}

#[async_trait]
impl Blobs for Spy {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.asked.lock().unwrap().push(key.to_string());
        let refused = self.refusing.lock().unwrap().clone();
        if refused.is_some_and(|refused| key.contains(&refused)) {
            return Err(StorageError::Blob {
                key: key.to_string(),
                source: "connection reset".into(),
            });
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_failing_store_is_an_error_not_an_older_point() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let spy = Spy::of(&backup);
    *spy.refusing.lock().unwrap() = Some("00000000000000000006.link".into());
    let store: Arc<dyn Blobs> = spy;
    let refused = assemble(&store, &timeline, Point::Latest).await;
    assert!(
        matches!(refused, Err(StorageError::Blob { .. })),
        "the newest could not be read: {refused:?}"
    );
}

#[tokio::test]
async fn a_stray_file_among_the_links_is_not_a_position_shipped() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let prefix = format!("{}links/", timeline.prefix());
    for name in ["99.link", "+7.link", "00000000000000000099.link.bak"] {
        backup
            .put(&format!("{prefix}{name}"), Bytes::from_static(b"stray"))
            .await
            .unwrap();
    }
    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(assembled.position, LogPosition(6));
    assert_eq!(assembled.newest_shipped, LogPosition(6));
}

#[tokio::test]
async fn a_checkpoint_that_says_it_replays_from_far_below_is_refused_before_it_is_walked() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    // The checkpoint at 3 is made to say it replays a log from position 1.
    let key = timeline.link(LogPosition(3));
    let mut link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
    // And to follow a commit that was not shipped, as a link in the middle of
    // a timeline does.
    link.header.before = Some(Before {
        position: LogPosition(2),
        sum: Sum::of(b"two"),
    });
    let frame = link.frame.clone().expect("inline");
    let format::Head::Manifest(mut manifest) =
        format::decode_head(&link.header.key, &frame).unwrap()
    else {
        panic!("a checkpoint")
    };
    manifest.replay = vec!["a-log".into()];
    manifest.replay_after = LogPosition(0);
    let forged = format::encode(Kind::Manifest, &manifest).unwrap();
    link.header.sum = link::Sum::of(&forged);
    link.header.size = forged.len() as u64;
    backup
        .put(&key, link::encode(&link.header, Some(&forged)).unwrap())
        .await
        .unwrap();

    let spy = Spy::of(&backup);
    let store: Arc<dyn Blobs> = spy.clone();
    let refused = assemble(&store, &timeline, Point::Position(LogPosition(3))).await;
    assert!(refused.is_err(), "{refused:?}");
    let asked = spy.asked.lock().unwrap().clone();
    assert!(
        asked
            .iter()
            .all(|key| !key.ends_with("00000000000000000002.link")
                && !key.ends_with("00000000000000000001.link")),
        "no link below the checkpoint is fetched on its say-so: {asked:?}"
    );
}

/// What was shipped, the history 3 to 6 of `written`, with positions 4 and
/// 5 lost: the link at 6 starts the run again, and declares them.
async fn shipped_with_a_gap(
    gap_after: u64,
) -> (Arc<dyn Blobs>, Timeline, Vec<chrono::DateTime<chrono::Utc>>) {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let mut times = Vec::new();
    for position in 3..=6 {
        let key = timeline.link(LogPosition(position));
        let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
        times.push(link.header.committed_at);
    }
    let key = timeline.link(LogPosition(6));
    let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
    let header = link::Header {
        before: None,
        gap: Some(link::Gap {
            after: LogPosition(gap_after),
        }),
        ..link.header
    };
    let bytes = link::encode(&header, link.frame.as_deref()).unwrap();
    backup.put(&key, bytes).await.unwrap();
    for position in [4, 5] {
        backup
            .delete(&timeline.link(LogPosition(position)))
            .await
            .unwrap();
    }
    (backup, timeline, times)
}

#[tokio::test]
async fn a_position_that_was_committed_and_lost_is_told_as_lost_and_nothing_is_restored_across_it()
{
    let (backup, timeline, _) = shipped_with_a_gap(3).await;
    let told = |error: StorageError| match error {
        StorageError::NotShipped { reason } => reason,
        other => panic!("{other:?}"),
    };
    for lost in [4, 5] {
        let refused = assemble(&backup, &timeline, Point::Position(LogPosition(lost))).await;
        let reason = told(refused.unwrap_err());
        assert!(
            reason.contains("committed and lost") && reason.contains("positions 4 to 5"),
            "{lost}: {reason}"
        );
    }
    // The link that declares them rests on what was lost.
    let across = assemble(&backup, &timeline, Point::Position(LogPosition(6))).await;
    let reason = told(across.unwrap_err());
    assert!(reason.contains("positions 4 to 5"), "{reason}");
    // What was shipped before them is as restorable as it was.
    let before = assemble(&backup, &timeline, Point::Position(LogPosition(3)))
        .await
        .unwrap();
    assert_eq!(before.position, LogPosition(3));
    // The latest is the newest that does not rest on them, and says what
    // was shipped beyond it.
    let latest = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(latest.position, LogPosition(3));
    assert_eq!(latest.newest_shipped, LogPosition(6));
}

#[tokio::test]
async fn a_moment_where_commits_were_lost_is_refused_and_one_at_the_last_before_them_is_not() {
    let (backup, timeline, times) = shipped_with_a_gap(3).await;
    // The commit at 3 was made at `times[0]`, 4 and 5 (lost) after it.
    let at = |moment| assemble(&backup, &timeline, Point::At(moment));
    let exactly = at(times[0]).await.unwrap();
    assert_eq!(exactly.position, LogPosition(3));
    let between = at(times[0] + chrono::Duration::seconds(5)).await;
    assert!(
        matches!(between, Err(StorageError::NotShipped { ref reason }) if reason.contains("positions 4 to 5")),
        "{between:?}"
    );
}

#[tokio::test]
async fn a_gap_that_names_a_position_that_was_shipped_is_refused() {
    // 2 is not the newest shipped below 6, which is 3: it would name 3 as lost.
    let (backup, timeline, _) = shipped_with_a_gap(2).await;
    let refused = assemble(&backup, &timeline, Point::Position(LogPosition(6))).await;
    assert!(
        matches!(refused, Err(StorageError::Corrupt { ref reason, .. }) if reason.contains("was shipped below it")),
        "{refused:?}"
    );
}

#[tokio::test]
async fn the_latest_is_not_an_older_point_where_the_newest_link_is_of_a_version_not_read() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let key = timeline.link(LogPosition(6));
    let mut newer = backup.get(&key).await.unwrap().to_vec();
    newer[4..6].copy_from_slice(&(link::LINK_VERSION + 1).to_le_bytes());
    backup.put(&key, newer.into()).await.unwrap();
    // Told as what it is, not looked past to the position before it, which
    // would be told as the newest.
    let refused = assemble(&backup, &timeline, Point::Latest).await;
    assert!(
        matches!(refused, Err(StorageError::UnsupportedVersion { .. })),
        "{refused:?}"
    );
}

/// `cluster` with a primary store that has lost everything it held, the
/// coordinator still saying what is committed.
fn primary_lost(cluster: &Cluster) -> Cluster {
    Cluster {
        key: cluster.key.clone(),
        blobs: a_backup(),
        clock: cluster.clock.clone(),
        coordinator: cluster.coordinator.clone(),
    }
}

#[tokio::test]
async fn a_partition_whose_primary_files_are_lost_is_put_back_from_what_was_shipped() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let committed = cluster.committed().await;
    let lost = primary_lost(&cluster);

    // An ordinary open cannot: what is committed is not there.
    let (lease, at) = lost.lease().await;
    let opened = Writer::open(lost.blobs.clone(), lost.coordinator.clone(), lease, &at).await;
    assert!(opened.is_err(), "nothing to load");

    let (lease, at) = lost.lease().await;
    let writer = Writer::open_lost(
        lost.blobs.clone(),
        lost.coordinator.clone(),
        lease,
        &at,
        lost.clock.clone(),
    )
    .await
    .unwrap();
    // Nothing but a restore from another store is allowed of it: a write
    // on what it does not hold would commit on top of what is committed.
    // A collection made would be committed, on what is not there.
    let closed = |outcome: &str, error: Option<StorageError>| {
        assert!(
            matches!(error, Some(StorageError::Closed)),
            "{outcome}: {error:?}"
        )
    };
    closed("commit", writer.commit(vec![create("other")]).await.err());
    closed("flush", writer.flush().await.err());
    closed("merge", writer.merge().await.err());
    closed("clean", writer.clean(Duration::ZERO).await.err());
    closed("restore", writer.restore(None, LogPosition(1)).await.err());
    let now = lost.committed().await;
    assert_eq!(
        (now.log_position, now.manifest),
        (committed.log_position, committed.manifest.clone()),
        "nothing was committed"
    );

    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = writer
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    let restored = ready.commit().await.unwrap();
    assert_eq!(
        restored,
        LogPosition(committed.log_position.0 + 1),
        "a commit after the one the lost store had"
    );

    // What a node with nothing but the new files reads.
    let follower = Follower::open(
        lost.key.clone(),
        lost.blobs.clone(),
        &lost.committed().await,
    )
    .await
    .unwrap();
    let held = follower
        .partition()
        .read(|state| ns(state, &[1, 2, 3, 4, 5]));
    assert_eq!(held, [Some(1), Some(2), Some(3), Some(4), Some(5)]);

    // The writer is a writer like any other from then on.
    writer.commit(vec![upsert("notes", 6, 6)]).await.unwrap();
    writer.flush().await.unwrap();
}

/// The collection made by what `cluster` committed last.
async fn made_last(cluster: &Cluster) -> CollectionId {
    let key = cluster.committed().await.manifest.expect("a commit").0;
    let frame = cluster.blobs.get(&key).await.unwrap();
    let Ok(Stored::Log(log)) = decode_head(&key, &frame) else {
        panic!("{key} is no log");
    };
    let made = log.ops.iter().find_map(|op| match op {
        Op::CreateCollection { id, .. } => Some(*id),
        _ => None,
    });
    made.expect("a collection made")
}

/// DW-1383: a collection made after what was shipped, and lost with the
/// store, is not in the backup the tenant is put back from: its id is not
/// given out again all the same.
#[tokio::test]
async fn a_restore_of_lost_files_gives_out_no_collection_id_made_in_what_was_lost() {
    let (cluster, writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    writer.commit(vec![create("lost")]).await.unwrap();
    let lost_id = made_last(&cluster).await;

    let lost = primary_lost(&cluster);
    let (lease, at) = lost.lease().await;
    let writer = Writer::open_lost(
        lost.blobs.clone(),
        lost.coordinator.clone(),
        lease,
        &at,
        lost.clock.clone(),
    )
    .await
    .unwrap();
    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = writer
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    ready.commit().await.unwrap();

    writer.commit(vec![create("after")]).await.unwrap();
    let after = made_last(&lost).await;
    assert!(after > lost_id, "{after:?} given out, {lost_id:?} lost");
}

/// A run that starts again with every commit shipped declares nothing: the
/// positions are in links, and a gap over none is no link at all.
#[tokio::test]
async fn a_run_started_again_with_nothing_lost_between_declares_no_gap() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let now = cluster.committed().await.incarnation;
    let committed = cluster.committed().await.log_position;
    assert_eq!(committed, LogPosition(6), "all of it shipped");
    let lost = primary_lost(&cluster);
    let (lease, at) = lost.lease().await;
    let reopened = Writer::open_lost(
        lost.blobs.clone(),
        lost.coordinator.clone(),
        lease,
        &at,
        lost.clock.clone(),
    )
    .await
    .unwrap();
    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = reopened
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    let restored = ready.commit().await.unwrap();
    assert_eq!(restored, LogPosition(7), "on the one committed");
    let shipper = Shipper::new(
        lost.blobs.clone(),
        backup.clone(),
        lost.coordinator.clone(),
        lost.key.clone(),
        lineage(),
        cluster_id(),
    );
    assert!(matches!(
        shipper.rebase(now, restored).await.unwrap(),
        Begin::Based(_)
    ));
    let batch = shipper.ship_batch(now, 100).await.unwrap();
    assert!(
        matches!(batch, Batch::Shipped { stalled: None, .. }),
        "{batch:?}"
    );
    let key = timeline.link(LogPosition(7));
    let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
    assert_eq!(link.header.gap, None);
    assert_eq!(link.header.before, None);
    // Written as version 1, as any link that declares nothing is.
    assert_eq!(backup.get(&key).await.unwrap()[4..6], 1u16.to_le_bytes());
    let latest = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(latest.position, LogPosition(7));
}

/// The run is based at the checkpoint the restore made, and not at a newer
/// one made since, as when the node stopped before it was based and was
/// asked again later: the commits after the restore's are in the primary
/// and are shipped, not declared lost.
#[tokio::test]
async fn a_run_is_based_at_the_restores_checkpoint_and_not_at_a_newer_one() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let now = cluster.committed().await.incarnation;
    let committed = cluster.committed().await.log_position;
    assert_eq!(committed, LogPosition(6), "all of it shipped");
    let lost = primary_lost(&cluster);
    let (lease, at) = lost.lease().await;
    let reopened = Writer::open_lost(
        lost.blobs.clone(),
        lost.coordinator.clone(),
        lease,
        &at,
        lost.clock.clone(),
    )
    .await
    .unwrap();
    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = reopened
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    let restored = ready.commit().await.unwrap();
    assert_eq!(restored, LogPosition(7), "on the one committed");
    let shipper = Shipper::new(
        lost.blobs.clone(),
        backup.clone(),
        lost.coordinator.clone(),
        lost.key.clone(),
        lineage(),
        cluster_id(),
    );
    // A commit, and a checkpoint of it, made before the run is based.
    reopened.commit(vec![upsert("notes", 8, 8)]).await.unwrap();
    reopened.flush().await.unwrap();
    let newest = lost.committed().await.log_position;
    assert!(newest > restored, "{newest:?}");
    let based = shipper.rebase(now, restored).await.unwrap();
    assert!(
        matches!(&based, Begin::Based(base) if base.checkpoint_at == restored),
        "{based:?}"
    );
    let batch = shipper.ship_batch(now, 100).await.unwrap();
    assert!(
        matches!(batch, Batch::Shipped { stalled: None, .. }),
        "{batch:?}"
    );
    // Every commit from the restore's on is linked, none declared lost.
    let latest = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(latest.position, newest);
    for position in [restored, LogPosition(restored.0 + 1), newest] {
        let key = timeline.link(position);
        let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
        assert_eq!(link.header.gap, None, "{position:?}");
    }
}

#[tokio::test]
async fn shipping_goes_on_from_the_restore_over_the_commits_that_were_lost() {
    let (cluster, writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let now = cluster.committed().await.incarnation;
    // Two more commits that are never shipped, and then the store is lost.
    writer.commit(vec![upsert("notes", 6, 6)]).await.unwrap();
    writer.commit(vec![upsert("notes", 7, 7)]).await.unwrap();
    let committed = cluster.committed().await.log_position;
    assert_eq!(committed, LogPosition(8));
    let lost = primary_lost(&cluster);
    let (lease, at) = lost.lease().await;
    let reopened = Writer::open_lost(
        lost.blobs.clone(),
        lost.coordinator.clone(),
        lease,
        &at,
        lost.clock.clone(),
    )
    .await
    .unwrap();
    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(assembled.position, LogPosition(6), "all that was shipped");
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = reopened
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    let restored = ready.commit().await.unwrap();
    assert_eq!(restored, LogPosition(9));

    // The run, as it stood, has commits it can never ship: the files are
    // gone. Based again at the restore's checkpoint, it ships on from there.
    let shipper = Shipper::new(
        lost.blobs.clone(),
        backup.clone(),
        lost.coordinator.clone(),
        lost.key.clone(),
        lineage(),
        cluster_id(),
    );
    let rebased = shipper.rebase(now, restored).await.unwrap();
    assert!(
        matches!(&rebased, Begin::Based(base) if base.checkpoint_at == restored),
        "{rebased:?}"
    );
    assert!(matches!(
        shipper.rebase(now, restored).await.unwrap(),
        Begin::Already(_)
    ));
    reopened.commit(vec![upsert("notes", 8, 8)]).await.unwrap();
    let batch = shipper.ship_batch(now, 100).await.unwrap();
    assert!(
        matches!(batch, Batch::Shipped { stalled: None, .. }),
        "{batch:?}"
    );

    // What was shipped before the gap is as restorable as it was; the gap
    // is not a point; the latest is past it.
    let before = assemble(&backup, &timeline, Point::Position(LogPosition(5)))
        .await
        .unwrap();
    assert_eq!(before.position, LogPosition(5));
    // The restore's checkpoint declares what was lost, and the link of 10,
    // on it, declares nothing.
    let declared = |position: u64| {
        let (backup, timeline) = (backup.clone(), timeline.clone());
        async move {
            let key = timeline.link(LogPosition(position));
            let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
            (link.header.gap, link.header.before)
        }
    };
    let (gap, before_it) = declared(9).await;
    assert_eq!(
        gap,
        Some(link::Gap {
            after: LogPosition(6)
        })
    );
    assert_eq!(before_it, None);
    assert_eq!(declared(10).await.0, None);
    assert_eq!(declared(6).await.0, None);
    for gap in [7, 8] {
        let refused = assemble(&backup, &timeline, Point::Position(LogPosition(gap))).await;
        assert!(
            matches!(&refused, Err(StorageError::NotShipped { reason })
                if reason.contains("positions 7 to 8")),
            "{gap}: {refused:?}"
        );
    }
    // The checkpoint itself holds all that was restored.
    let at_the_gap = assemble(&backup, &timeline, Point::Position(LogPosition(9)))
        .await
        .unwrap();
    assert_eq!(at_the_gap.position, LogPosition(9));
    let latest = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(latest.position, LogPosition(10));
    assert_eq!(
        restored_into_nothing(&latest).await,
        [
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            Some(5),
            None,
            None,
            Some(8)
        ]
    );
}

/// Link `position`'s commit time set to `at`, as the clock of a restored
/// database that is behind would have dated it.
async fn dated(
    backup: &Arc<dyn Blobs>,
    timeline: &Timeline,
    position: u64,
    at: chrono::DateTime<chrono::Utc>,
) {
    let key = timeline.link(LogPosition(position));
    let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
    let header = link::Header {
        committed_at: at,
        ..link.header
    };
    let bytes = link::encode(&header, link.frame.as_deref()).unwrap();
    backup.put(&key, bytes).await.unwrap();
}

/// A moment asked for after a restore whose database clock was behind:
/// shipped positions 3 to 7, a break after 3 and before 6, the commits of 4
/// and 5 made before the restore and lost, 6 and 7 made after it, by a clock
/// that was behind. By the clocks of the links:
///
/// | position | time     | history                    |
/// |----------|----------|----------------------------|
/// | 3        | 10:00:00 | shared                     |
/// | 4        | 10:01:00 | lost                       |
/// | 5        | 10:02:00 | lost                       |
/// | 6        | 10:00:30 | new, the run's base        |
/// | 7        | 10:00:50 | new                        |
///
/// Asked for 10:00:40, the restore may not settle on position 3: commits
/// were lost after it, and those of the new history that are at or before
/// the moment are not what the halving over the times finds. It is refused,
/// as a moment where commits were lost is.
#[tokio::test]
async fn a_moment_after_a_break_with_the_clock_behind_is_not_put_back_as_the_commit_before_it() {
    let (cluster, writer) = written().await;
    writer.commit(vec![upsert("notes", 6, 6)]).await.unwrap();
    assert_eq!(cluster.committed().await.log_position, LogPosition(7));
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let at = |seconds: i64| {
        chrono::Utc
            .with_ymd_and_hms(2026, 12, 28, 10, 0, 0)
            .unwrap()
            + chrono::Duration::seconds(seconds)
    };
    for (position, seconds) in [(3, 0), (4, 60), (5, 120), (6, 30), (7, 50)] {
        dated(&backup, &timeline, position, at(seconds)).await;
    }
    vellev_storage::breaks::put(
        &backup,
        &timeline,
        vellev_storage::breaks::Break {
            after: LogPosition(3),
            before: LogPosition(6),
        },
    )
    .await
    .unwrap();

    // At the commit before the break, it is that commit.
    let exactly = assemble(&backup, &timeline, Point::At(at(0)))
        .await
        .unwrap();
    assert_eq!(exactly.position, LogPosition(3));
    // After it, by the clock of the new history, it is not position 3.
    let asked = assemble(&backup, &timeline, Point::At(at(40))).await;
    assert!(
        matches!(asked, Err(StorageError::NotShipped { .. })),
        "{:?}",
        asked.map(|assembled| assembled.position)
    );
}

/// A break put on the timeline.
async fn broken(backup: &Arc<dyn Blobs>, timeline: &Timeline, after: u64, before: u64) {
    vellev_storage::breaks::put(
        backup,
        timeline,
        vellev_storage::breaks::Break {
            after: LogPosition(after),
            before: LogPosition(before),
        },
    )
    .await
    .unwrap();
}

fn told(error: StorageError) -> String {
    match error {
        StorageError::NotShipped { reason } => reason,
        other => panic!("{other:?}"),
    }
}

/// The link at the break's `after` is gone from the store. The first link at
/// or above the break's `before`, the new base at 7 (dated 10:00:30), is dated
/// before the moment, 10:00:40, and that is what refuses it: the search
/// settles on 3, below the break, and with no link at `after` nothing says the
/// moment is before the histories parted (DW-1285). Positions 3, 5 and 7 are
/// shipped; the break is after 4 and before 6.
#[tokio::test]
async fn a_moment_below_a_break_whose_after_has_no_link_is_refused() {
    let (cluster, writer) = written().await;
    writer.commit(vec![upsert("notes", 6, 6)]).await.unwrap();
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let at = |seconds: i64| {
        chrono::Utc
            .with_ymd_and_hms(2026, 12, 28, 10, 0, 0)
            .unwrap()
            + chrono::Duration::seconds(seconds)
    };
    for (position, seconds) in [(3, 0), (5, 120), (7, 30)] {
        dated(&backup, &timeline, position, at(seconds)).await;
    }
    for gone in [4, 6] {
        backup
            .delete(&timeline.link(LogPosition(gone)))
            .await
            .unwrap();
    }
    broken(&backup, &timeline, 4, 6).await;
    let asked = assemble(&backup, &timeline, Point::At(at(40))).await;
    assert!(
        matches!(asked, Err(StorageError::NotShipped { .. })),
        "{:?}",
        asked.map(|assembled| assembled.position)
    );
}

/// A break is settled before a hole above a moment (DW-668). Positions 3 (the
/// checkpoint), 4, 6 and 7 are shipped and 5 is gone, with a break after 5 and
/// before 7. Dated 3 at :00, 4 at :10, 6 at :100 and 7 at :30, and asked for
/// :40. The halving over 3, 4, 6, 7 (dated :00, :10, :100, :30): the middle is
/// 6, at :100, after the moment, so the top is 6's place; then 4, at :10, is
/// at or before it, so it settles above 4 and reaches 4, with 6 as the next
/// link. `unbroken` does not refuse it: nothing is at 5, so no moment is known
/// to be before the histories parted, but the first link at or above 7 is
/// dated :30, and the moment is not before it. The check of the breaks does:
/// 4 is at or below 5, and that link is at or before the moment, so the moment
/// is in the lost history or the new, and it is refused in the break's words.
/// The hole at 5, with the log at 4 below it, is not told as a lost file.
#[tokio::test]
async fn a_moment_a_break_refuses_is_not_told_as_a_hole_above_it() {
    let (cluster, writer) = written().await;
    writer.commit(vec![upsert("notes", 6, 6)]).await.unwrap();
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    for (position, seconds) in [(3, 0), (4, 10), (6, 100), (7, 30)] {
        dated(&backup, &timeline, position, ten_oclock(seconds)).await;
    }
    backup.delete(&timeline.link(LogPosition(5))).await.unwrap();
    broken(&backup, &timeline, 5, 7).await;
    let reason = told(
        assemble(&backup, &timeline, Point::At(ten_oclock(40)))
            .await
            .unwrap_err(),
    );
    assert!(reason.contains("is not covered"), "{reason}");
    assert!(!reason.contains("cleared or lost"), "{reason}");
}

/// A moment asked for while nothing is shipped from the break's `before` on
/// is refused, and the refusal names no position that has no link (DW-1285).
#[tokio::test]
async fn a_moment_after_a_break_that_nothing_is_shipped_after_is_refused_naming_no_missing_link() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let at = |seconds: i64| {
        chrono::Utc
            .with_ymd_and_hms(2026, 12, 28, 10, 0, 0)
            .unwrap()
            + chrono::Duration::seconds(seconds)
    };
    dated(&backup, &timeline, 3, at(0)).await;
    broken(&backup, &timeline, 3, 9).await;
    let reason = told(
        assemble(&backup, &timeline, Point::At(at(500)))
            .await
            .unwrap_err(),
    );
    assert!(
        reason.contains("nothing is shipped from position 9"),
        "{reason}"
    );
    assert!(!reason.contains("position 9 and later"), "{reason}");
    // Asked for by name, a lost position is refused the same way.
    let reason = told(
        assemble(&backup, &timeline, Point::Position(LogPosition(5)))
            .await
            .unwrap_err(),
    );
    assert!(
        reason.contains("nothing is shipped from position 9"),
        "{reason}"
    );
}

/// The latest with nothing shipped yet from the newest break's `before`
/// says what can be asked for: stepping down under an earlier break whose
/// lost run holds the newest's `after` (DW-1285).
#[tokio::test]
async fn the_latest_under_two_breaks_names_the_position_below_the_earlier_one() {
    let (cluster, writer) = written().await;
    writer.commit(vec![upsert("notes", 6, 6)]).await.unwrap();
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    broken(&backup, &timeline, 3, 6).await;
    broken(&backup, &timeline, 5, 9).await;
    let reason = told(
        assemble(&backup, &timeline, Point::Latest)
            .await
            .unwrap_err(),
    );
    assert!(reason.contains("position 3 can be asked for"), "{reason}");
    assert!(!reason.contains("position 5 can be asked for"), "{reason}");
}

/// A clock so far behind that the new history's base is dated before the
/// commit at the break's `after`: positions 3 to 7, a break after 4 and before
/// 6, so that 3 is a link below it.
///
/// | position | time     | history              |
/// |----------|----------|----------------------|
/// | 3        | 10:00:00 | shared               |
/// | 4        | 10:01:00 | shared, the `after`  |
/// | 5        | 10:02:00 | lost                 |
/// | 6        | 10:00:30 | new, the run's base  |
/// | 7        | 10:00:50 | new                  |
///
/// A moment of 10:00:40 is at or before the commit at 4 and at or after the
/// new base: which history it is in cannot be told, and the halving settles
/// on 3, an older state than the base's. It is refused (DW-1285). 10:00:20 is
/// before the base, and is still position 3.
#[tokio::test]
async fn a_moment_the_new_base_is_dated_before_is_refused_though_it_is_before_the_commit_at_after()
{
    let (cluster, writer) = written().await;
    writer.commit(vec![upsert("notes", 6, 6)]).await.unwrap();
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let at = |seconds: i64| {
        chrono::Utc
            .with_ymd_and_hms(2026, 12, 28, 10, 0, 0)
            .unwrap()
            + chrono::Duration::seconds(seconds)
    };
    for (position, seconds) in [(3, 0), (4, 60), (5, 120), (6, 30), (7, 50)] {
        dated(&backup, &timeline, position, at(seconds)).await;
    }
    broken(&backup, &timeline, 4, 6).await;
    let before_the_base = assemble(&backup, &timeline, Point::At(at(20)))
        .await
        .unwrap();
    assert_eq!(before_the_base.position, LogPosition(3));
    let asked = assemble(&backup, &timeline, Point::At(at(40))).await;
    assert!(
        matches!(asked, Err(StorageError::NotShipped { .. })),
        "{:?}",
        asked.map(|assembled| assembled.position)
    );
}

/// The links of the clock-behind history of the tests above, and four commits
/// more: positions 3 to 10, dated as `seconds` says from 10:00:00.
async fn shipped_to_ten(seconds: [i64; 8]) -> (Arc<dyn Blobs>, Timeline) {
    let (cluster, writer) = written().await;
    for object in 6..=9 {
        writer
            .commit(vec![upsert("notes", object, i64::from(object))])
            .await
            .unwrap();
    }
    assert_eq!(cluster.committed().await.log_position, LogPosition(10));
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    for (position, seconds) in (3..=10).zip(seconds) {
        dated(&backup, &timeline, position, ten_oclock(seconds)).await;
    }
    (backup, timeline)
}

fn ten_oclock(seconds: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::Utc
        .with_ymd_and_hms(2026, 12, 28, 10, 0, 0)
        .unwrap()
        + chrono::Duration::seconds(seconds)
}

/// The refusal is only where the halving settles at or below the break's
/// `after`: with the new history's links after the base, a moment between the
/// base's time and the commit at `after` that settles on the new history is
/// answered from it. Positions 3 to 10, a break after 4 and before 6; 3 to 5
/// at :00, :60, :120, the base 6 at :30, then 7, 8, 9 and 10 at :50, :55, :58
/// and :59. Asked for :52, the halving lands on 7, the new history's answer.
#[tokio::test]
async fn a_moment_the_halving_settles_on_the_new_history_is_answered_from_it() {
    let (backup, timeline) = shipped_to_ten([0, 60, 120, 30, 50, 55, 58, 59]).await;
    broken(&backup, &timeline, 4, 6).await;
    let asked = assemble(&backup, &timeline, Point::At(ten_oclock(52)))
        .await
        .unwrap();
    assert_eq!(asked.position, LogPosition(7));
}

/// Two breaks, the older ambiguous and the newer sound: a check of the last
/// break alone would answer position 3. Breaks after 4 / before 6 and after 8 /
/// before 10; 3 to 10 at :00, :60, :120, :30, :50, :55, :200 (lost) and :100.
/// Asked for :40, the halving lands on 3, and the older break refuses it; :20,
/// before the older base, is still 3.
#[tokio::test]
async fn an_older_break_that_is_ambiguous_refuses_though_the_newer_is_sound() {
    let (backup, timeline) = shipped_to_ten([0, 60, 120, 30, 50, 55, 200, 100]).await;
    broken(&backup, &timeline, 4, 6).await;
    broken(&backup, &timeline, 8, 10).await;
    let before_the_base = assemble(&backup, &timeline, Point::At(ten_oclock(20)))
        .await
        .unwrap();
    assert_eq!(before_the_base.position, LogPosition(3));
    let asked = assemble(&backup, &timeline, Point::At(ten_oclock(40))).await;
    assert!(
        matches!(asked, Err(StorageError::NotShipped { .. })),
        "{:?}",
        asked.map(|assembled| assembled.position)
    );
}

/// A moment before the commit of the oldest link shipped is refused, and the
/// message says that, and that a position can be asked for.
#[tokio::test]
async fn a_moment_before_the_oldest_link_is_refused_saying_so() {
    let (backup, timeline) = shipped_to_ten([0, 10, 20, 30, 40, 50, 60, 70]).await;
    let reason = told(
        assemble(&backup, &timeline, Point::At(ten_oclock(-1)))
            .await
            .unwrap_err(),
    );
    assert!(
        reason.contains("before the commit of the oldest link shipped")
            && reason.contains("a position can be asked for"),
        "{reason}"
    );
}

/// Past `wait`, as the clock of the tests is moved on.
async fn after(wait: Duration) {
    tokio::time::pause();
    tokio::time::advance(wait + Duration::from_secs(1)).await;
    tokio::time::resume();
}

/// A repair the memory line keeps stopping is not built again every minute:
/// each stop in a row waits twice as long as the one before, as a failure does.
#[tokio::test]
async fn a_repair_stopped_again_and_again_waits_longer_each_time() {
    let store = Flaky::new();
    let (_lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let writer = Arc::new(writer);
    store.hang_index_puts.store(true, Ordering::SeqCst);
    let mut waits = Vec::new();
    for _ in 0..3 {
        let repairing = writer.clone();
        let repair = tokio::spawn(async move { repairing.rows_pass().await });
        store.hung.notified().await;
        assert!(writer.stop_merges());
        let ended = tokio::time::timeout(Duration::from_secs(30), repair).await;
        assert_eq!(ended.expect("not stopped").unwrap().unwrap(), None);
        let wait = writer.index_repair_waits().expect("it waits");
        waits.push(wait);
        after(wait).await;
    }
    let within = |wait: Duration, most: u64| {
        let most = Duration::from_secs(most);
        wait <= most && wait > most - Duration::from_secs(10)
    };
    assert!(
        within(waits[0], 60),
        "the first stop waits a minute: {waits:?}"
    );
    assert!(
        within(waits[1], 120),
        "the second stop waits twice as long: {waits:?}"
    );
    assert!(
        within(waits[2], 240),
        "the third stop waits twice as long again: {waits:?}"
    );
    // No failure was counted: the stops are counted apart.
    assert_eq!(missing(&writer), 1);
}

/// A segment set aside for a newer release's file is looked at again once its
/// entry names another file, as after a restore in place.
#[tokio::test]
async fn a_segment_set_aside_for_a_newer_file_is_looked_at_again_once_its_entry_names_another() {
    let store = Flaky::new();
    let cluster = Cluster {
        blobs: store.clone(),
        ..Cluster::new().await
    };
    drop(one_segment(&cluster).await);
    let first = largest(&cluster).await.index.expect("an index");
    store
        .inner
        .put(&first, Bytes::from_static(b"not an index"))
        .await
        .unwrap();
    let before = cluster.committed().await;
    let writer = clustered(cluster.writer().await);
    assert!(writer.rows_pass().await.unwrap().is_some());
    let second = largest(&cluster).await.index.expect("an index");
    assert_ne!(second, first);
    drop(writer);
    let newer = format::encode_as(format::Kind::Index, format::FORMAT_VERSION + 1, &0u8).unwrap();
    store.inner.put(&second, newer).await.unwrap();

    let writer = clustered(cluster.writer().await);
    assert_eq!(missing(&writer), 1);
    assert_eq!(writer.rows_pass().await.unwrap(), None);
    assert_eq!(writer.index_repairs_given_up(), 1);
    assert_eq!(writer.index_repair_due_in(), None, "set aside");

    let head = before.manifest.expect("a checkpoint");
    writer
        .restore(Some(&head), before.log_position)
        .await
        .unwrap();
    assert_eq!(largest(&cluster).await.index, Some(first));
    assert_eq!(missing(&writer), 1);
    assert!(
        writer.rows_pass().await.unwrap().is_some(),
        "the segment is looked at again"
    );
    assert_eq!(missing(&writer), 0);
}

/// The index file a repair has uploaded and not yet committed is named by no
/// manifest, and is of a position below a checkpoint made meanwhile, so a
/// clean with no grace would delete it but for the repair's keeping it. (Were
/// no checkpoint made, its position would not be below the one cleaned to, and
/// the clean would leave it whether or not it was kept.)
#[tokio::test]
async fn a_clean_leaves_the_index_file_a_repair_has_uploaded_and_not_yet_committed() {
    let store = Flaky::new();
    let (lost, writer) = restored_without_index(store.clone(), false, clustered).await;
    let index_files = || async {
        let listed = lost.blobs.list("").await.unwrap();
        let keys: Vec<String> = listed.into_iter().map(|file| file.key).collect();
        keys.into_iter()
            .filter(|key| key.ends_with(".index"))
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = index_files().await;
    let writer = Arc::new(writer);
    let gate = writer.hold_index_repairs();
    let repairing = writer.clone();
    let repair = tokio::spawn(async move { repairing.rows_pass().await });
    gate.reached.notified().await;
    let uploaded: Vec<String> = index_files().await.difference(&before).cloned().collect();
    assert_eq!(uploaded.len(), 1, "{uploaded:?}");
    let uploaded = &uploaded[0];

    // A checkpoint past the file's position, made while the repair waits.
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    let flushed = tokio::time::timeout(Duration::from_secs(60), writer.flush()).await;
    flushed.expect("a flush waits on the repair").unwrap();
    writer.clean(Duration::ZERO).await.unwrap();
    assert!(
        index_files().await.contains(uploaded),
        "the clean deleted the file the repair uploaded"
    );

    gate.release.notify_one();
    assert!(repair.await.unwrap().unwrap().is_some());
    assert!(index_files().await.contains(uploaded));
    assert_eq!(largest(&lost).await.index.as_ref(), Some(uploaded));
}

// ---------------------------------------------------------------------------
// A history whose old logs were cleared (DW-668). Nothing clears logs today,
// so these tests clear them as the planned clean-up would: the links of logs
// below a start `S`, and the frames spilled beside them, and nothing else.
// Every link of a checkpoint and every file stays. Where a test says what a
// restore gave before the clean-up, that is the answer it must still give for
// what the clean-up leaves whole.

const NINE: [u8; 9] = [1, 2, 3, 4, 5, 6, 7, 8, 9];
const TEN: [u8; 10] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];

/// What a restore holds of `objects` when notes 1 to `count` were written.
fn notes_to(count: usize, objects: &[u8]) -> Vec<Option<i64>> {
    objects
        .iter()
        .map(|object| (usize::from(*object) <= count).then_some(i64::from(*object)))
        .collect()
}

/// Ten seconds on, and then a commit of note `object`.
async fn write_note(cluster: &Cluster, writer: &Writer, object: u8) {
    cluster.clock.advance(Duration::from_secs(10));
    writer
        .commit(vec![upsert("notes", object, i64::from(object))])
        .await
        .unwrap();
}

/// Ten seconds on, and then a checkpoint.
async fn checkpoint(cluster: &Cluster, writer: &Writer) -> LogPosition {
    cluster.clock.advance(Duration::from_secs(10));
    writer.flush().await.unwrap()
}

/// How many notes are held at each position of [`a_checkpointed_history`].
const NOTES_A: [usize; 13] = [0, 1, 2, 2, 3, 4, 4, 5, 6, 7, 7, 8, 9];

fn notes_a(position: u64) -> usize {
    NOTES_A[position as usize]
}

/// A partition of three checkpoints, each ten seconds after the commit before
/// it: 1 makes the collection and writes note 1, 2 writes note 2, 3 is a
/// checkpoint; 4 and 5 write notes 3 and 4, 6 is a checkpoint; 7 to 9 write
/// notes 5 to 7, 10 is a checkpoint; 11 and 12 write notes 8 and 9.
async fn a_checkpointed_history() -> (Cluster, Writer) {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    write_note(&cluster, &writer, 2).await;
    assert_eq!(checkpoint(&cluster, &writer).await, LogPosition(3));
    for object in [3, 4] {
        write_note(&cluster, &writer, object).await;
    }
    assert_eq!(checkpoint(&cluster, &writer).await, LogPosition(6));
    for object in [5, 6, 7] {
        write_note(&cluster, &writer, object).await;
    }
    assert_eq!(checkpoint(&cluster, &writer).await, LogPosition(10));
    for object in [8, 9] {
        write_note(&cluster, &writer, object).await;
    }
    assert_eq!(cluster.committed().await.log_position, LogPosition(12));
    (cluster, writer)
}

/// A checkpoint built while two commits went on, which it replays: flushing
/// is held at its segment until `during` are committed.
async fn flushed_while_writing(
    cluster: &Cluster,
    paused: &Paused,
    stored: &mut tokio::sync::mpsc::UnboundedReceiver<&'static str>,
    writer: &Arc<Writer>,
    during: [u8; 2],
) -> LogPosition {
    cluster.clock.advance(Duration::from_secs(10));
    paused.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    loop {
        match stored.recv().await {
            Some("stored") => break,
            Some(_) => {}
            None => panic!("the flush never stored its segment"),
        }
    }
    paused.armed.store(false, Ordering::SeqCst);
    for object in during {
        write_note(cluster, writer, object).await;
    }
    // The checkpoint is committed as the flush ends, and the coordinator takes
    // the time of a commit as it is made: without this it would share the time
    // of the last commit it replays, and a moment at that commit would be
    // rightly answered with the checkpoint.
    cluster.clock.advance(Duration::from_secs(10));
    paused.release.notify_one();
    flushing.await.unwrap().unwrap()
}

/// How many notes are held at each position of [`replaying`].
const NOTES_B: [usize; 14] = [0, 1, 2, 2, 3, 4, 5, 5, 6, 7, 8, 9, 9, 10];

/// A partition whose checkpoints at 7 and 12 replay logs, as a checkpoint
/// built while commits go on does: 1 makes the collection and writes note 1,
/// 2 writes note 2, 3 is a checkpoint, 4 writes note 3; the checkpoint at 7 was
/// built from 4 while 5 and 6 (notes 4 and 5) were committed, and replays
/// them; 8 and 9 write notes 6 and 7; the checkpoint at 12 was built from 9
/// while 10 and 11 (notes 8 and 9) were committed, and replays them; 13 writes
/// note 10. The receiver of the store's events is given back, to be kept for
/// as long as the store is used: it reports each listing, and a store with no
/// one listening fails on it.
async fn replaying() -> (Cluster, tokio::sync::mpsc::UnboundedReceiver<&'static str>) {
    let mut cluster = Cluster::new().await;
    let (paused, mut stored) = Paused::new(&mut cluster, "/segment/");
    let writer = Arc::new(cluster.writer().await);
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    write_note(&cluster, &writer, 2).await;
    assert_eq!(checkpoint(&cluster, &writer).await, LogPosition(3));
    write_note(&cluster, &writer, 3).await;
    let seven = flushed_while_writing(&cluster, &paused, &mut stored, &writer, [4, 5]).await;
    assert_eq!(seven, LogPosition(7));
    write_note(&cluster, &writer, 6).await;
    write_note(&cluster, &writer, 7).await;
    let twelve = flushed_while_writing(&cluster, &paused, &mut stored, &writer, [8, 9]).await;
    assert_eq!(twelve, LogPosition(12));
    write_note(&cluster, &writer, 10).await;
    assert_eq!(cluster.committed().await.log_position, LogPosition(13));
    (cluster, stored)
}

/// Shipping begun at the checkpoint at `base`, and all that is committed
/// shipped.
async fn shipped_from(cluster: &Cluster, backup: &Arc<dyn Blobs>, base: u64) -> Timeline {
    shipped_from_inlining(cluster, backup, base, None).await
}

/// As [`shipped_from`], with every frame, of a log and of a checkpoint,
/// spilled beside its link, in a store that creates far more than a link's
/// header.
async fn shipped_spilled(cluster: &Cluster, backup: &Arc<dyn Blobs>, base: u64) -> Timeline {
    shipped_from_inlining(cluster, backup, base, Some(0)).await
}

async fn shipped_from_inlining(
    cluster: &Cluster,
    backup: &Arc<dyn Blobs>,
    base: u64,
    inlining: Option<usize>,
) -> Timeline {
    let now = cluster.committed().await.incarnation;
    let rows = cluster
        .coordinator
        .commits_after(&cluster.key, now, LogPosition(0), 1_000)
        .await
        .unwrap();
    let row = rows
        .into_iter()
        .find(|row| row.position == LogPosition(base) && row.head.0.contains("/manifest/"))
        .expect("a checkpoint at the base");
    let c = &cluster.coordinator;
    c.hold_for_shipping(&cluster.key, now, row.position)
        .await
        .unwrap();
    let shipping = ShipBase {
        position: row.position,
        checkpoint: row.head.clone(),
        checkpoint_at: row.position,
    };
    c.record_base(&cluster.key, now, &shipping).await.unwrap();
    let shipper = Shipper::new(
        cluster.blobs.clone(),
        backup.clone(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    let shipper = match inlining {
        Some(bytes) => shipper.inlining_at_most(bytes),
        None => shipper,
    };
    let batch = shipper.ship_batch(now, 100).await.unwrap();
    assert!(
        matches!(batch, Batch::Shipped { stalled: None, .. }),
        "{batch:?}"
    );
    shipper.timeline(now)
}

/// When each of `positions` was committed, by its link.
async fn commit_times(
    backup: &Arc<dyn Blobs>,
    timeline: &Timeline,
    positions: std::ops::RangeInclusive<u64>,
) -> BTreeMap<u64, chrono::DateTime<chrono::Utc>> {
    let mut times = BTreeMap::new();
    for position in positions {
        let key = timeline.link(LogPosition(position));
        let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
        times.insert(position, link.header.committed_at);
    }
    times
}

/// What the planned clean-up removes: the link of each of `positions`, every
/// one a log, and the frame beside it where that is spilled. Nothing else.
/// How many frames were spilled.
async fn cleared(backup: &Arc<dyn Blobs>, timeline: &Timeline, positions: &[u64]) -> usize {
    let mut spilled = 0;
    for position in positions {
        let key = timeline.link(LogPosition(*position));
        let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
        assert!(
            matches!(link.header.head, link::Head::Log),
            "position {position} is a checkpoint, which a clean-up keeps"
        );
        if matches!(link.header.body, link::Body::Spilled) {
            backup
                .delete(&timeline.frame(&link.header.key))
                .await
                .unwrap();
            spilled += 1;
        }
        backup.delete(&key).await.unwrap();
    }
    spilled
}

/// The reason of a refusal as not shipped; anything else, a state restored or
/// another error, fails the test saying which.
fn said_not_shipped(
    what: &str,
    asked: vellev_storage::Result<vellev_storage::restore_shipped::Assembled>,
) -> String {
    match asked {
        Err(StorageError::NotShipped { reason }) => reason,
        Err(other) => panic!("{what}: wanted a refusal as not shipped, got the error {other:?}"),
        Ok(assembled) => panic!(
            "{what}: wanted a refusal as not shipped, got position {} restored",
            assembled.position.0
        ),
    }
}

/// What `assemble` says of `point`: the position it restores, or the kind of
/// its refusal.
async fn answer(
    backup: &Arc<dyn Blobs>,
    timeline: &Timeline,
    point: Point,
) -> Result<u64, &'static str> {
    match assemble(backup, timeline, point).await {
        Ok(assembled) => Ok(assembled.position.0),
        Err(StorageError::NotShipped { .. }) => Err("not shipped"),
        Err(StorageError::Missing { .. }) => Err("missing"),
        Err(StorageError::Corrupt { .. }) => Err("corrupt"),
        Err(_) => Err("another error"),
    }
}

/// A partition whose primary was lost, restored to the newest that was
/// shipped, and the run based again at what the restore committed.
struct Restarted {
    writer: Writer,
    shipper: Shipper,
    incarnation: vellev_storage::coordinator::Incarnation,
    restored: LogPosition,
}

impl Restarted {
    async fn ship_on(&self) {
        let batch = self
            .shipper
            .ship_batch(self.incarnation, 100)
            .await
            .unwrap();
        assert!(
            matches!(batch, Batch::Shipped { stalled: None, .. }),
            "{batch:?}"
        );
    }
}

/// A minute passes, the primary is lost, the newest shipped is put back as a
/// commit of the new primary, and the run is based again at it.
async fn restarted(cluster: &Cluster, backup: &Arc<dyn Blobs>, timeline: &Timeline) -> Restarted {
    let incarnation = cluster.committed().await.incarnation;
    cluster.clock.advance(Duration::from_secs(60));
    let lost = primary_lost(cluster);
    let (lease, at) = lost.lease().await;
    let writer = Writer::open_lost(
        lost.blobs.clone(),
        lost.coordinator.clone(),
        lease,
        &at,
        lost.clock.clone(),
    )
    .await
    .unwrap();
    let assembled = assemble(backup, timeline, Point::Latest).await.unwrap();
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = writer
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    let restored = ready.commit().await.unwrap();
    let shipper = Shipper::new(
        lost.blobs.clone(),
        backup.clone(),
        lost.coordinator.clone(),
        lost.key.clone(),
        lineage(),
        cluster_id(),
    );
    let based = shipper.rebase(incarnation, restored).await.unwrap();
    assert!(
        matches!(&based, Begin::Based(base) if base.checkpoint_at == restored),
        "{based:?}"
    );
    Restarted {
        writer,
        shipper,
        incarnation,
        restored,
    }
}

/// 1. By moment, a cleared log between (17.8). The checkpoints at 3, 6 and 10
/// are kept and the logs between them are cleared, as a clean-up to `S` = 10
/// does. A moment after the commit at 6 is in history that was cleared, and
/// the checkpoint at 6 is not its last commit: it may not be answered with it.
/// The link at 10, the next, names a commit before it, 9, that is gone.
#[tokio::test]
async fn a_moment_after_a_kept_checkpoint_whose_logs_were_cleared_is_refused_not_answered_with_it()
{
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_spilled(&cluster, &backup, 3).await;
    let at = commit_times(&backup, &timeline, 3..=12).await;
    let between = at[&8] + chrono::Duration::seconds(5);

    // Whole, the last commit at that moment is 8, and that is restored.
    let whole = assemble(&backup, &timeline, Point::At(between))
        .await
        .unwrap();
    assert_eq!(whole.position, LogPosition(8));
    assert_eq!(
        restored_of(&whole, &NINE).await,
        notes_to(notes_a(8), &NINE)
    );

    let spilled = cleared(&backup, &timeline, &[4, 5, 7, 8, 9]).await;
    assert!(spilled > 0, "the frames of logs were spilled, and are gone");

    for (what, moment) in [
        ("at 7", at[&7]),
        ("between 8 and 9", between),
        ("at 9", at[&9]),
        ("after 9", at[&9] + chrono::Duration::seconds(5)),
    ] {
        let reason = said_not_shipped(what, assemble(&backup, &timeline, Point::At(moment)).await);
        assert!(reason.contains("cleared or lost"), "{what}: {reason}");
    }

    // What the clean-up leaves whole is answered as it was: a kept checkpoint
    // that replays nothing by its own position, and what is at or above 10.
    for position in [3, 6, 10, 11, 12] {
        let kept = assemble(&backup, &timeline, Point::Position(LogPosition(position)))
            .await
            .unwrap();
        assert_eq!(
            restored_of(&kept, &NINE).await,
            notes_to(notes_a(position), &NINE),
            "position {position}"
        );
    }
    let above = assemble(
        &backup,
        &timeline,
        Point::At(at[&11] + chrono::Duration::seconds(5)),
    )
    .await
    .unwrap();
    assert_eq!(above.position, LogPosition(11));
}

/// 2. By moment, a run that starts again with no gap (17.12 A). Restore at 6,
/// a new base at 7 whose link names nothing before it and declares no gap, the
/// logs 4 to 6 cleared, the checkpoint at 3 kept. A moment between 6 and 7 may
/// not be answered with the checkpoint at 3: `next.before` is `None` and there
/// is no gap, so nothing in the link at 7 says 4 to 6 were committed.
#[tokio::test]
async fn a_moment_between_a_restores_last_commit_and_the_base_after_it_is_refused_once_logs_are_cleared(
) {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let restarted = restarted(&cluster, &backup, &timeline).await;
    assert_eq!(restarted.restored, LogPosition(7));
    cluster.clock.advance(Duration::from_secs(10));
    restarted
        .writer
        .commit(vec![upsert("notes", 6, 6)])
        .await
        .unwrap();
    restarted.ship_on().await;
    let key = timeline.link(LogPosition(7));
    let base = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
    assert_eq!((base.header.before, base.header.gap), (None, None));

    let at = commit_times(&backup, &timeline, 3..=8).await;
    let between = at[&6] + chrono::Duration::seconds(5);
    assert!(between < at[&7], "a minute passed before the restore");
    // Whole, the last commit at that moment is 6.
    let whole = assemble(&backup, &timeline, Point::At(between))
        .await
        .unwrap();
    assert_eq!(whole.position, LogPosition(6));
    assert_eq!(
        restored_of(&whole, &[1, 2, 3, 4, 5, 6]).await,
        notes_to(5, &[1, 2, 3, 4, 5, 6])
    );

    cleared(&backup, &timeline, &[4, 5, 6]).await;
    let reason = said_not_shipped(
        "a moment between 6 and 7",
        assemble(&backup, &timeline, Point::At(between)).await,
    );
    assert!(reason.contains("cleared or lost"), "{reason}");

    // The checkpoint at 3 by its position, and the run from 7, are as they were.
    let kept = assemble(&backup, &timeline, Point::Position(LogPosition(3)))
        .await
        .unwrap();
    assert_eq!(
        restored_of(&kept, &[1, 2, 3, 4, 5, 6]).await,
        notes_to(2, &[1, 2, 3, 4, 5, 6])
    );
    let latest = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(latest.position, LogPosition(8));
}

/// 3. By position, a kept checkpoint that replays cleared logs (17.12 B). The
/// checkpoint at 7 was built while 5 and 6 were committed, and replays them;
/// they are cleared with the rest below `S` = 10. Its state is not there to be
/// had: it is refused as not shipped, as history cleared, not reported as a
/// link missing or damaged.
#[tokio::test]
async fn a_kept_checkpoint_that_replays_cleared_logs_is_refused_by_position_as_cleared() {
    let (cluster, _stored) = replaying().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;

    let whole = assemble(&backup, &timeline, Point::Position(LogPosition(7)))
        .await
        .unwrap();
    assert_eq!(whole.checkpoint, Some(LogPosition(7)));
    assert_eq!(restored_of(&whole, &TEN).await, notes_to(NOTES_B[7], &TEN));

    cleared(&backup, &timeline, &[4, 5, 6, 8, 9]).await;
    let reason = said_not_shipped(
        "position 7",
        assemble(&backup, &timeline, Point::Position(LogPosition(7))).await,
    );
    assert!(reason.contains("cleared or lost"), "{reason}");

    // A kept checkpoint that replays nothing is answered.
    let empty = assemble(&backup, &timeline, Point::Position(LogPosition(3)))
        .await
        .unwrap();
    assert_eq!(restored_of(&empty, &TEN).await, notes_to(NOTES_B[3], &TEN));
}

/// Two commits of one time: a moment at that time is answered with the later,
/// the last commit at or before it. The coordinator takes a commit's time as
/// it is made, and the shipper refuses only a time that goes back.
#[tokio::test]
async fn a_moment_at_the_time_two_commits_share_is_answered_with_the_later() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    assert_eq!(checkpoint(&cluster, &writer).await, LogPosition(2));
    write_note(&cluster, &writer, 2).await;
    // No time passes: 3 and 4 are committed at one time.
    writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();
    write_note(&cluster, &writer, 4).await;
    assert_eq!(checkpoint(&cluster, &writer).await, LogPosition(6));
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 2).await;
    let at = commit_times(&backup, &timeline, 2..=6).await;
    assert_eq!(at[&3], at[&4], "two commits of one time");
    assert!(at[&4] < at[&5], "and a later one of another");
    let later = assemble(&backup, &timeline, Point::At(at[&3]))
        .await
        .unwrap();
    assert_eq!(later.position, LogPosition(4));
    assert_eq!(restored_of(&later, &NINE).await, notes_to(3, &NINE));
}

/// 4. Inside what the oldest whole checkpoint replays (17.12 B). The
/// checkpoint at 12 replays 10 and 11, which are kept, so `S` = 10 and it is
/// whole. The walk from 10 or 11 goes below 10, to a log that was cleared. By
/// position, or by a moment at or between the two, they are refused as
/// cleared, not reported as a link missing. What is at or above 12 is
/// answered.
#[tokio::test]
async fn what_the_oldest_whole_checkpoint_replays_is_refused_as_cleared_by_position_and_by_moment()
{
    let (cluster, _stored) = replaying().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    let at = commit_times(&backup, &timeline, 3..=13).await;
    assert!(
        at[&11] < at[&12],
        "the checkpoint at 12 is committed after the log at 11, not at its time"
    );

    cleared(&backup, &timeline, &[4, 5, 6, 8, 9]).await;
    for position in [10, 11] {
        let reason = said_not_shipped(
            &format!("position {position}"),
            assemble(&backup, &timeline, Point::Position(LogPosition(position))).await,
        );
        assert!(
            reason.contains("cleared or lost"),
            "position {position}: {reason}"
        );
    }
    for (what, moment) in [
        ("at 10", at[&10]),
        ("between 10 and 11", at[&10] + chrono::Duration::seconds(5)),
        ("at 11", at[&11]),
        ("between 11 and 12", at[&11] + chrono::Duration::seconds(5)),
    ] {
        let reason = said_not_shipped(what, assemble(&backup, &timeline, Point::At(moment)).await);
        assert!(reason.contains("cleared or lost"), "{what}: {reason}");
    }

    // The checkpoint that replays them, and what is after it, are answered.
    for position in [12, 13] {
        let kept = assemble(&backup, &timeline, Point::Position(LogPosition(position)))
            .await
            .unwrap();
        assert_eq!(
            restored_of(&kept, &TEN).await,
            notes_to(NOTES_B[position as usize], &TEN),
            "position {position}"
        );
    }
    let latest = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(latest.position, LogPosition(13));
    assert_eq!(
        restored_of(&latest, &TEN).await,
        notes_to(NOTES_B[13], &TEN)
    );
}

/// 5. A kept base whose gap names a log that was cleared (17.12 B). Commits 7
/// and 8 were lost with the primary; the run was based again at the restore's
/// checkpoint, 9, which declares a gap after 6. Once `S` has moved above it
/// (the checkpoint at 12), the logs 4 to 6 and 10 to 11 are cleared, and the
/// gap guard no longer keeps 6. The walk then finds 3 as the newest link below
/// 9, not 6: today that is told as a damaged link. It is history that was
/// cleared, and refused as not shipped.
#[tokio::test]
async fn a_kept_base_whose_gap_names_a_cleared_log_is_refused_as_cleared_not_as_damaged() {
    let (cluster, writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    writer.commit(vec![upsert("notes", 6, 6)]).await.unwrap();
    writer.commit(vec![upsert("notes", 7, 7)]).await.unwrap();
    let restarted = restarted(&cluster, &backup, &timeline).await;
    assert_eq!(restarted.restored, LogPosition(9));
    for object in [8, 9] {
        restarted
            .writer
            .commit(vec![upsert("notes", object, i64::from(object))])
            .await
            .unwrap();
    }
    assert_eq!(
        restarted.writer.flush().await.unwrap(),
        LogPosition(12),
        "the checkpoint that becomes the floor"
    );
    restarted
        .writer
        .commit(vec![upsert("notes", 10, 10)])
        .await
        .unwrap();
    restarted.ship_on().await;
    let key = timeline.link(LogPosition(9));
    let base = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
    assert_eq!(
        base.header.gap,
        Some(link::Gap {
            after: LogPosition(6)
        })
    );

    // Whole, the base at 9 is answered, with what the restore put back.
    let whole = assemble(&backup, &timeline, Point::Position(LogPosition(9)))
        .await
        .unwrap();
    assert_eq!(whole.position, LogPosition(9));
    assert_eq!(restored_of(&whole, &TEN).await, notes_to(5, &TEN));

    cleared(&backup, &timeline, &[4, 5, 6, 10, 11]).await;
    let reason = said_not_shipped(
        "position 9",
        assemble(&backup, &timeline, Point::Position(LogPosition(9))).await,
    );
    assert!(reason.contains("cleared or lost"), "{reason}");

    // The floor and what follows it are answered.
    let latest = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(latest.position, LogPosition(13));
}

/// 6. Nothing is refused that is answered today, on a whole history (every
/// position, a moment at and after each commit, `Latest`), with the states
/// restored.
#[tokio::test]
async fn nothing_is_refused_of_a_whole_history_that_is_answered_today() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    let at = commit_times(&backup, &timeline, 3..=12).await;
    for position in 1..=13u64 {
        let expected = match (3..=12).contains(&position) {
            true => Ok(position),
            false => Err("not shipped"),
        };
        assert_eq!(
            answer(&backup, &timeline, Point::Position(LogPosition(position))).await,
            expected,
            "position {position}"
        );
    }
    for position in 3..=12u64 {
        for (what, moment) in [
            ("at", at[&position]),
            ("after", at[&position] + chrono::Duration::seconds(5)),
        ] {
            assert_eq!(
                answer(&backup, &timeline, Point::At(moment)).await,
                Ok(position),
                "a moment {what} the commit at {position}"
            );
        }
    }
    assert_eq!(
        answer(
            &backup,
            &timeline,
            Point::At(at[&3] - chrono::Duration::seconds(1))
        )
        .await,
        Err("not shipped")
    );
    assert_eq!(answer(&backup, &timeline, Point::Latest).await, Ok(12));
    for position in 3..=12u64 {
        let assembled = assemble(&backup, &timeline, Point::Position(LogPosition(position)))
            .await
            .unwrap();
        assert_eq!(
            restored_of(&assembled, &NINE).await,
            notes_to(notes_a(position), &NINE),
            "position {position}"
        );
    }
}

/// 6, with a gap: `shipped_with_a_gap`, the link at 6 starting the run again
/// and declaring 4 and 5 lost.
#[tokio::test]
async fn nothing_is_refused_of_a_history_with_a_gap_that_is_answered_today() {
    let (backup, timeline, times) = shipped_with_a_gap(3).await;
    for (position, expected) in [
        (1, Err("not shipped")),
        (2, Err("not shipped")),
        (3, Ok(3)),
        (4, Err("not shipped")),
        (5, Err("not shipped")),
        (6, Err("not shipped")),
        (7, Err("not shipped")),
    ] {
        assert_eq!(
            answer(&backup, &timeline, Point::Position(LogPosition(position))).await,
            expected,
            "position {position}"
        );
    }
    let five = chrono::Duration::seconds(5);
    for (what, moment, expected) in [
        ("at 3", times[0], Ok(3)),
        ("after 3", times[0] + five, Err("not shipped")),
        ("at 6", times[3], Err("not shipped")),
        ("after 6", times[3] + five, Err("not shipped")),
        (
            "before 3",
            times[0] - chrono::Duration::seconds(1),
            Err("not shipped"),
        ),
    ] {
        assert_eq!(
            answer(&backup, &timeline, Point::At(moment)).await,
            expected,
            "a moment {what}"
        );
    }
    assert_eq!(answer(&backup, &timeline, Point::Latest).await, Ok(3));
}

/// 6, with a break after 4 and before 7: 5 and 6 are refused as where the
/// histories parted, and so is a moment after the commit at 4 and before the
/// new base.
#[tokio::test]
async fn nothing_is_refused_of_a_history_with_a_break_that_is_answered_today() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    let at = commit_times(&backup, &timeline, 3..=12).await;
    broken(&backup, &timeline, 4, 7).await;
    for position in 1..=13u64 {
        let expected = match position {
            3 | 4 | 7..=12 => Ok(position),
            _ => Err("not shipped"),
        };
        assert_eq!(
            answer(&backup, &timeline, Point::Position(LogPosition(position))).await,
            expected,
            "position {position}"
        );
    }
    let five = chrono::Duration::seconds(5);
    for position in 3..=12u64 {
        for (what, moment) in [("at", at[&position]), ("after", at[&position] + five)] {
            let expected = match (position, what) {
                (3, _) | (4, "at") | (7..=12, _) => Ok(position),
                _ => Err("not shipped"),
            };
            assert_eq!(
                answer(&backup, &timeline, Point::At(moment)).await,
                expected,
                "a moment {what} the commit at {position}"
            );
        }
    }
    assert_eq!(answer(&backup, &timeline, Point::Latest).await, Ok(12));
}

/// 6, with a base that directly follows the run before it: a restore at 6, the
/// base at 7, nothing lost, no gap and no break.
#[tokio::test]
async fn nothing_is_refused_of_a_run_whose_base_follows_the_run_before_that_is_answered_today() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let restarted = restarted(&cluster, &backup, &timeline).await;
    assert_eq!(restarted.restored, LogPosition(7));
    cluster.clock.advance(Duration::from_secs(10));
    restarted
        .writer
        .commit(vec![upsert("notes", 6, 6)])
        .await
        .unwrap();
    restarted.ship_on().await;
    let at = commit_times(&backup, &timeline, 3..=8).await;
    for position in 1..=9u64 {
        let expected = match (3..=8).contains(&position) {
            true => Ok(position),
            false => Err("not shipped"),
        };
        assert_eq!(
            answer(&backup, &timeline, Point::Position(LogPosition(position))).await,
            expected,
            "position {position}"
        );
    }
    for position in 3..=8u64 {
        for (what, moment) in [
            ("at", at[&position]),
            ("after", at[&position] + chrono::Duration::seconds(5)),
        ] {
            assert_eq!(
                answer(&backup, &timeline, Point::At(moment)).await,
                Ok(position),
                "a moment {what} the commit at {position}"
            );
        }
    }
    assert_eq!(answer(&backup, &timeline, Point::Latest).await, Ok(8));
    for (position, count) in [(6, 5), (7, 5), (8, 6)] {
        let assembled = assemble(&backup, &timeline, Point::Position(LogPosition(position)))
            .await
            .unwrap();
        assert_eq!(
            restored_of(&assembled, &[1, 2, 3, 4, 5, 6]).await,
            notes_to(count, &[1, 2, 3, 4, 5, 6]),
            "position {position}"
        );
    }
}

/// 7. Real damage is told as damage. A clean-up only ever leaves a state in
/// which every log below some position is gone and every log at or above it
/// is there. A log link lost with another log link present below it is not
/// that: it is not explained as cleared, by position or by a moment. Here 8 is
/// lost from a history that was never cleared, and 7 is there.
#[tokio::test]
async fn a_log_lost_from_a_history_that_was_not_cleared_is_told_as_lost_not_as_cleared() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    let at = commit_times(&backup, &timeline, 3..=12).await;
    backup.delete(&timeline.link(LogPosition(8))).await.unwrap();

    // Above it, the walk reaches the hole: a link missing, as today.
    assert_eq!(
        answer(&backup, &timeline, Point::Position(LogPosition(9))).await,
        Err("missing")
    );
    // A moment in it: the last commit then was 8, which cannot be had, and 7
    // is not given for it. It is told as the link that is missing.
    let moment = at[&8] + chrono::Duration::seconds(5);
    let asked = assemble(&backup, &timeline, Point::At(moment)).await;
    match asked {
        Err(StorageError::Missing { key }) => {
            assert_eq!(key, timeline.link(LogPosition(8)));
        }
        Err(other) => panic!("wanted the link at 8 told as missing, got {other:?}"),
        Ok(assembled) => panic!(
            "wanted the link at 8 told as missing, got position {} restored",
            assembled.position.0
        ),
    }
    // What is not above the hole is answered as it was.
    assert_eq!(
        answer(&backup, &timeline, Point::Position(LogPosition(7))).await,
        Ok(7)
    );
}

/// 7, a file. A clean-up deletes no file: one lost from a history that was
/// cleared is a lost file, told as missing when it is read, and the point
/// asked for is answered as before.
#[tokio::test]
async fn a_checkpoint_file_lost_from_a_cleared_history_is_still_told_as_missing() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    cleared(&backup, &timeline, &[4, 5, 7, 8, 9]).await;
    let key = timeline.link(LogPosition(6));
    let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
    let file = link.header.files.first().expect("a file of the checkpoint");
    backup.delete(&timeline.file(&file.key)).await.unwrap();

    let assembled = assemble(&backup, &timeline, Point::Position(LogPosition(6)))
        .await
        .unwrap();
    assert_eq!(assembled.position, LogPosition(6));
    let read = assembled.source.get(&file.key).await;
    assert!(
        matches!(read, Err(StorageError::Missing { .. })),
        "{read:?}"
    );
}

// ---------------------------------------------------------------------------
// The cases the first tests left out, as settled for the fix: when a link
// is gone, the links present below it say whether it was cleared (no log
// among them: "cleared or lost") or lost (a log is there: the link is told
// as missing).

/// The object an error told as missing, or what came instead.
fn missing_key(
    what: &str,
    asked: vellev_storage::Result<vellev_storage::restore_shipped::Assembled>,
) -> String {
    match asked {
        Err(StorageError::Missing { key }) => key,
        Err(other) => panic!("{what}: wanted an object told as missing, got the error {other:?}"),
        Ok(assembled) => panic!(
            "{what}: wanted an object told as missing, got position {} restored",
            assembled.position.0
        ),
    }
}

/// The history of the fifth test: commits 7 and 8 lost with the primary, the
/// run based again at 9, which declares a gap after 6, and then 10 and 11
/// (logs), a checkpoint at 12 and a log at 13. The original cluster and
/// writer are given back, to be kept for as long as the history is used.
async fn gapped() -> (Cluster, Writer, Arc<dyn Blobs>, Timeline, Restarted) {
    let (cluster, writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    writer.commit(vec![upsert("notes", 6, 6)]).await.unwrap();
    writer.commit(vec![upsert("notes", 7, 7)]).await.unwrap();
    let restarted = restarted(&cluster, &backup, &timeline).await;
    assert_eq!(restarted.restored, LogPosition(9));
    for object in [8, 9] {
        restarted
            .writer
            .commit(vec![upsert("notes", object, i64::from(object))])
            .await
            .unwrap();
    }
    assert_eq!(restarted.writer.flush().await.unwrap(), LogPosition(12));
    restarted
        .writer
        .commit(vec![upsert("notes", 10, 10)])
        .await
        .unwrap();
    restarted.ship_on().await;
    (cluster, writer, backup, timeline, restarted)
}

/// 8. The second hole (1b, point 4). The base at 9 declares 7 and 8 lost
/// after 6. With 4 to 6 cleared, a moment after the commit at 6 and before the
/// base reaches the checkpoint at 3, and 7 is not 3 + 1: the gap check passes
/// and position 3 was restored without a word. Whole, the same moment is
/// refused for the declared gap.
#[tokio::test]
async fn a_moment_after_a_base_whose_gap_log_was_cleared_is_refused_not_answered_with_the_checkpoint_below(
) {
    let (_cluster, _writer, backup, timeline, _restarted) = gapped().await;
    let at = commit_times(&backup, &timeline, 3..=6).await;
    let moment = at[&6] + chrono::Duration::seconds(5);
    let whole = said_not_shipped(
        "whole",
        assemble(&backup, &timeline, Point::At(moment)).await,
    );
    assert!(whole.contains("positions 7 to 8"), "{whole}");

    cleared(&backup, &timeline, &[4, 5, 6, 10, 11]).await;
    let reason = said_not_shipped(
        "cleared",
        assemble(&backup, &timeline, Point::At(moment)).await,
    );
    assert!(reason.contains("cleared or lost"), "{reason}");
}

/// 9. The same hole with no clearing: the log at the gap's `after` alone is
/// lost, with logs below it. A moment after the commit at 6 is not answered
/// with 5: it is told as the link at 6 missing.
#[tokio::test]
async fn the_log_a_base_declares_its_gap_after_being_lost_is_told_as_lost_not_answered_with_the_link_below(
) {
    let (_cluster, _writer, backup, timeline, _restarted) = gapped().await;
    let at = commit_times(&backup, &timeline, 3..=6).await;
    let moment = at[&6] + chrono::Duration::seconds(5);
    backup.delete(&timeline.link(LogPosition(6))).await.unwrap();
    let key = missing_key(
        "a moment after the lost log",
        assemble(&backup, &timeline, Point::At(moment)).await,
    );
    assert_eq!(key, timeline.link(LogPosition(6)));
}

/// 10. A moment exactly at a kept checkpoint that replays nothing is answered
/// with it, after the clearing (1b, point 5).
#[tokio::test]
async fn a_moment_exactly_at_a_kept_checkpoint_that_replays_nothing_is_answered_with_it() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_spilled(&cluster, &backup, 3).await;
    let at = commit_times(&backup, &timeline, 3..=12).await;
    cleared(&backup, &timeline, &[4, 5, 7, 8, 9]).await;
    let kept = assemble(&backup, &timeline, Point::At(at[&6]))
        .await
        .unwrap();
    assert_eq!(kept.position, LogPosition(6));
    assert_eq!(restored_of(&kept, &NINE).await, notes_to(notes_a(6), &NINE));
}

/// 11. A moment exactly at a kept checkpoint that replays cleared logs is
/// refused (1b, point 5): its own state is not there to be had.
#[tokio::test]
async fn a_moment_exactly_at_a_kept_checkpoint_that_replays_cleared_logs_is_refused() {
    let (cluster, _stored) = replaying().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    let at = commit_times(&backup, &timeline, 3..=13).await;
    assert!(
        at[&6] < at[&7],
        "the checkpoint at 7 is committed after the log at 6, not at its time"
    );
    cleared(&backup, &timeline, &[4, 5, 6, 8, 9]).await;
    let reason = said_not_shipped(
        "a moment at 7",
        assemble(&backup, &timeline, Point::At(at[&7])).await,
    );
    assert!(reason.contains("cleared or lost"), "{reason}");
}

/// The frame spilled beside the link at `position` is gone, the link is not.
/// The key of the frame, which is what was deleted.
async fn frame_gone(backup: &Arc<dyn Blobs>, timeline: &Timeline, position: u64) -> String {
    let key = timeline.link(LogPosition(position));
    let link = link::decode(&key, &backup.get(&key).await.unwrap()).unwrap();
    assert!(
        matches!(link.header.body, link::Body::Spilled),
        "the frame at {position} is spilled, as the shipper was told"
    );
    let frame = timeline.frame(&link.header.key);
    backup.delete(&frame).await.unwrap();
    frame
}

/// 12. A spilled log frame gone with its link there, as a clean-up cut between
/// its two deletes leaves it (1b, point 6), with no log present below it: it
/// is refused as cleared or lost.
#[tokio::test]
async fn a_spilled_log_frame_gone_with_no_log_below_it_is_refused_as_cleared_or_lost() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_spilled(&cluster, &backup, 3).await;
    cleared(&backup, &timeline, &[4, 5, 7, 8, 9]).await;
    frame_gone(&backup, &timeline, 11).await;
    let reason = said_not_shipped(
        "position 11",
        assemble(&backup, &timeline, Point::Position(LogPosition(11))).await,
    );
    assert!(reason.contains("cleared or lost"), "{reason}");
}

/// 13. The same with a log present below it: told as lost, as the store says
/// it, naming the frame that is gone and not the link that is there.
#[tokio::test]
async fn a_spilled_log_frame_gone_with_a_log_below_it_is_told_as_lost() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_spilled(&cluster, &backup, 3).await;
    let frame = frame_gone(&backup, &timeline, 8).await;
    let key = missing_key(
        "position 8",
        assemble(&backup, &timeline, Point::Position(LogPosition(8))).await,
    );
    assert_eq!(key, frame);
}

/// 14. A checkpoint's spilled frame gone is missing, whether or not the
/// history was cleared: a clean-up never deletes one.
#[tokio::test]
async fn a_checkpoints_spilled_frame_gone_is_told_as_missing_cleared_or_not() {
    for clear in [false, true] {
        let (cluster, _writer) = a_checkpointed_history().await;
        let backup = a_backup();
        let timeline = shipped_spilled(&cluster, &backup, 3).await;
        if clear {
            cleared(&backup, &timeline, &[4, 5, 7, 8, 9]).await;
        }
        let frame = frame_gone(&backup, &timeline, 6).await;
        let key = missing_key(
            &format!("position 6, cleared: {clear}"),
            assemble(&backup, &timeline, Point::Position(LogPosition(6))).await,
        );
        assert_eq!(key, frame, "cleared: {clear}");
    }
}

/// 15. The first log after the oldest checkpoint lost, nothing cleared:
/// position 5 cannot be had, and it is told as cleared or lost, as nothing
/// below says which.
#[tokio::test]
async fn the_first_log_after_the_oldest_checkpoint_lost_is_refused_as_cleared_or_lost() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    backup.delete(&timeline.link(LogPosition(4))).await.unwrap();
    let reason = said_not_shipped(
        "position 5",
        assemble(&backup, &timeline, Point::Position(LogPosition(5))).await,
    );
    assert!(reason.contains("cleared or lost"), "{reason}");
}

/// 16. An unreadable link just below the hole: the error is returned as it
/// is, and does not say cleared. 8 is lost, and the store refuses 7.
#[tokio::test]
async fn an_unreadable_link_below_a_hole_is_returned_as_it_is_and_not_called_cleared() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    backup.delete(&timeline.link(LogPosition(8))).await.unwrap();
    let spy = Spy::of(&backup);
    *spy.refusing.lock().unwrap() = Some("00000000000000000007.link".into());
    let store: Arc<dyn Blobs> = spy;
    let asked = assemble(&store, &timeline, Point::Position(LogPosition(9))).await;
    match asked {
        Err(error @ StorageError::Blob { .. }) => {
            assert!(!error.to_string().contains("cleared"), "{error}");
        }
        other => panic!("wanted the store's error as it is, got {other:?}"),
    }
}

/// 17. `Latest` with 11 lost from a whole history restores 10, as today.
#[tokio::test]
async fn the_latest_with_a_log_lost_near_the_top_is_the_newest_before_it_as_today() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    backup
        .delete(&timeline.link(LogPosition(11)))
        .await
        .unwrap();
    let latest = assemble(&backup, &timeline, Point::Latest).await.unwrap();
    assert_eq!(latest.position, LogPosition(10));
    assert_eq!(latest.newest_shipped, LogPosition(12));
    assert_eq!(
        restored_of(&latest, &NINE).await,
        notes_to(notes_a(10), &NINE)
    );
}

/// The position `assemble` of `point` answers, and how many times it reads
/// the link at 10.
async fn reads_of_link_ten(
    backup: &Arc<dyn Blobs>,
    timeline: &Timeline,
    point: Point,
) -> (LogPosition, usize) {
    let spy = Spy::of(backup);
    let store: Arc<dyn Blobs> = spy.clone();
    let answered = assemble(&store, timeline, point).await.unwrap().position;
    let key = timeline.link(LogPosition(10));
    let asked = spy.asked.lock().unwrap();
    (answered, asked.iter().filter(|read| **read == key).count())
}

/// 17b. `Latest` looks for no hole. With the link at 11 lost, the newest try,
/// 12, is refused for it, and 10 is the answer. By the code, `Latest` reads
/// the link at 10 once, when it walks down from 10; `Position(10)` reads it
/// once too. Were `Latest` told of holes, the try at 12 would read the links
/// below 11, newest first, and the link at 10 a second time.
#[tokio::test]
async fn the_latest_reads_no_link_more_for_a_hole_than_the_position_it_reaches() {
    let (cluster, _writer) = a_checkpointed_history().await;
    let backup = a_backup();
    let timeline = shipped_from(&cluster, &backup, 3).await;
    backup
        .delete(&timeline.link(LogPosition(11)))
        .await
        .unwrap();
    let (answered, latest) = reads_of_link_ten(&backup, &timeline, Point::Latest).await;
    assert_eq!(answered, LogPosition(10));
    let (answered, by_position) =
        reads_of_link_ten(&backup, &timeline, Point::Position(LogPosition(10))).await;
    assert_eq!(answered, LogPosition(10));
    assert_eq!((latest, by_position), (1, 1));
}

/// 18. The log a base's gap names is lost, with logs below it, and the base is
/// asked for by position: told as missing, naming the link at 6, and not as
/// damaged. Before, the gap check said the base declared positions lost after
/// 6 while 5 was the newest shipped below it, and it was `Corrupt`.
#[tokio::test]
async fn the_log_a_base_declares_its_gap_after_being_lost_is_told_as_lost_by_position() {
    let (_cluster, _writer, backup, timeline, _restarted) = gapped().await;
    backup.delete(&timeline.link(LogPosition(6))).await.unwrap();
    let key = missing_key(
        "position 9",
        assemble(&backup, &timeline, Point::Position(LogPosition(9))).await,
    );
    assert_eq!(key, timeline.link(LogPosition(6)));
}

/// 19. A base that declares no gap, the link just before it lost, with a log
/// below. The history of
/// `nothing_is_refused_of_a_run_whose_base_follows_the_run_before_that_is_answered_today`:
/// based again at 7, and the link at 6 deleted. A moment five seconds after the
/// commit at 6 is after the commit at 5, the newest link below the hole, and
/// before the base's (a minute on). The base says nothing is lost before it,
/// and names nothing, so the commit before it is 6, which has no link: told as
/// missing, naming it, and not answered with 5.
#[tokio::test]
async fn a_base_that_declares_no_gap_with_the_link_before_it_lost_is_told_as_lost() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let timeline = shipped(&cluster, &backup).await;
    let restarted = restarted(&cluster, &backup, &timeline).await;
    assert_eq!(restarted.restored, LogPosition(7));
    // The base is shipped before its link is read.
    restarted.ship_on().await;
    let key = timeline.link(LogPosition(7));
    let base = link::decode(&key, &backup.get(&key).await.unwrap())
        .unwrap()
        .header;
    assert_eq!(base.gap, None, "the base at 7 declares no gap");
    assert!(
        base.before.is_none(),
        "the base at 7 names no commit before"
    );
    let at = commit_times(&backup, &timeline, 3..=6).await;
    backup.delete(&timeline.link(LogPosition(6))).await.unwrap();
    let moment = at[&6] + chrono::Duration::seconds(5);
    let key = missing_key(
        "a moment after the lost link",
        assemble(&backup, &timeline, Point::At(moment)).await,
    );
    assert_eq!(key, timeline.link(LogPosition(6)));
}

/// A history made by hand for the limit of 32 links: `a_checkpointed_history`, then
/// `k` times a log and a checkpoint, then two logs, at `h` and `h + 1`. Every
/// log between 12 and `h` is cleared, 12 is left, and the link at `h` is lost.
/// A clean-up that deletes the lowest first never leaves this: the log at 12
/// would go before the ones above it. Returns `h`.
async fn far_hole(k: u64) -> (Cluster, Writer, Arc<dyn Blobs>, Timeline, u64) {
    let (cluster, writer) = a_checkpointed_history().await;
    let mut position = 12;
    for step in 0..k {
        // Notes 20 and up, each its own.
        write_note(&cluster, &writer, 20 + u8::try_from(step).unwrap()).await;
        assert_eq!(
            cluster.committed().await.log_position,
            LogPosition(position + 1)
        );
        assert_eq!(
            checkpoint(&cluster, &writer).await,
            LogPosition(position + 2)
        );
        position += 2;
    }
    let h = position + 1;
    for (expected, object) in [(h, 100), (h + 1, 101)] {
        write_note(&cluster, &writer, object).await;
        assert_eq!(
            cluster.committed().await.log_position,
            LogPosition(expected)
        );
    }
    let backup = a_backup();
    // One batch of 100 holds 3 to h + 1, at most 78 links.
    let timeline = shipped_from(&cluster, &backup, 3).await;
    commit_times(&backup, &timeline, 3..=h + 1).await;
    let logs: Vec<u64> = (13..h).step_by(2).collect();
    cleared(&backup, &timeline, &logs).await;
    backup.delete(&timeline.link(LogPosition(h))).await.unwrap();
    (cluster, writer, backup, timeline, h)
}

/// 20a. The log at 12 is the 32nd link below the hole at `h` (31 checkpoints
/// lie between): found, so told as missing, naming the link at `h`.
#[tokio::test]
async fn a_log_the_32nd_link_below_a_hole_is_found_and_the_hole_is_told_as_lost() {
    let (_cluster, _writer, backup, timeline, h) = far_hole(31).await;
    let key = missing_key(
        "the position above the hole",
        assemble(&backup, &timeline, Point::Position(LogPosition(h + 1))).await,
    );
    assert_eq!(key, timeline.link(LogPosition(h)));
}

/// 20b. With one checkpoint more it is the 33rd, and is not read: refused as
/// cleared or lost. Before, `Missing`.
#[tokio::test]
async fn a_log_the_33rd_link_below_a_hole_is_not_found_and_the_hole_is_told_as_cleared_or_lost() {
    let (_cluster, _writer, backup, timeline, h) = far_hole(32).await;
    let reason = said_not_shipped(
        "the position above the hole",
        assemble(&backup, &timeline, Point::Position(LogPosition(h + 1))).await,
    );
    assert!(reason.contains("cleared or lost"), "{reason}");
}
