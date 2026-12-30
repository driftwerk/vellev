//! A point of a partition's history restored from what was shipped to the
//! backup store (DW-668), into a cluster that has nothing of the old one.

mod common;

use common::*;
use vellev_storage::backups::Held;
use vellev_storage::coordinator::{ClusterId, Lineage, Restore, ShipBase};
use vellev_storage::format;
use vellev_storage::link::{self, Before, Sum, Timeline};
use vellev_storage::restore_shipped::{assemble, Point};
use vellev_storage::shipper::{Batch, Begin, Shipper};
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
    let writer = Writer::open_lost(lost.blobs.clone(), lost.coordinator.clone(), lease, &at)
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
    let reopened = Writer::open_lost(lost.blobs.clone(), lost.coordinator.clone(), lease, &at)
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
    let reopened = Writer::open_lost(lost.blobs.clone(), lost.coordinator.clone(), lease, &at)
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
    let reopened = Writer::open_lost(lost.blobs.clone(), lost.coordinator.clone(), lease, &at)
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
