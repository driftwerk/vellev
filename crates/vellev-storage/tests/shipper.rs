//! Continuous backup's shipper (DW-668, S2): a partition's commits shipped
//! to a backup store as links, from the rows of its commits, with each
//! checkpoint's files before its link.

mod common;

use common::*;
use vellev_storage::blobs::Created;
use vellev_storage::breaks::{self, Break};
use vellev_storage::chain;
use vellev_storage::coordinator::{ClusterId, Lineage, ShipBase};
use vellev_storage::format::{decode_head, Head as Stored};
use vellev_storage::link::{self, Body, Header, Link, Timeline};
use vellev_storage::shipper::{replay_in_place, replay_start, Batch, Begin, Idle, Shipper, Stall};
use vellev_storage::Transfers;

fn lineage() -> Lineage {
    Lineage(uuid::Uuid::from_u128(1))
}

fn cluster_id() -> ClusterId {
    ClusterId(uuid::Uuid::from_u128(2))
}

/// A backup store that creates files of `part_bytes` at most.
fn backup_of(part_bytes: usize) -> Arc<dyn Blobs> {
    let transfers = Transfers {
        part_bytes,
        ..Transfers::default()
    };
    Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())).transferring(transfers))
}

fn a_backup() -> Arc<dyn Blobs> {
    backup_of(Transfers::default().part_bytes)
}

/// A partition with a checkpoint at 3 (notes 1 and 2, then a flush), and
/// two writes after it, at 4 and 5.
async fn written() -> (Cluster, Writer) {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();
    writer.commit(vec![upsert("notes", 4, 4)]).await.unwrap();
    (cluster, writer)
}

/// The newest checkpoint committed, and its position.
async fn newest_checkpoint(cluster: &Cluster) -> (LogPosition, ManifestRef) {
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
    (row.position, row.head)
}

/// Shipping begun as bootstrap begins it: held, then based where the
/// newest checkpoint's restore starts (none of these replay anything).
async fn begun(cluster: &Cluster) -> ShipBase {
    let now = cluster.committed().await.incarnation;
    let (at, checkpoint) = newest_checkpoint(cluster).await;
    let c = &cluster.coordinator;
    c.hold_for_shipping(&cluster.key, now, at).await.unwrap();
    let base = ShipBase {
        position: at,
        checkpoint,
        checkpoint_at: at,
    };
    c.record_base(&cluster.key, now, &base).await.unwrap();
    base
}

fn shipper_of(cluster: &Cluster, backup: &Arc<dyn Blobs>) -> Shipper {
    Shipper::new(
        cluster.blobs.clone(),
        backup.clone(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    )
}

async fn ship(shipper: &Shipper, cluster: &Cluster, limit: usize) -> Batch {
    let now = cluster.committed().await.incarnation;
    shipper.ship_batch(now, limit).await.unwrap()
}

/// Every link in `backup` of `timeline`, by position.
async fn links(backup: &Arc<dyn Blobs>, timeline: &Timeline) -> BTreeMap<LogPosition, Link> {
    let listed = backup
        .list(&format!("{}links/", timeline.prefix()))
        .await
        .unwrap();
    let mut links = BTreeMap::new();
    for file in listed {
        let link = link::decode(&file.key, &backup.get(&file.key).await.unwrap()).unwrap();
        links.insert(link.header.position, link);
    }
    links
}

#[tokio::test]
async fn a_run_is_shipped_from_its_base_each_commit_a_link_of_its_row_and_frame() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let committed = cluster.committed().await;
    let shipped = ship(&shipper, &cluster, 100).await;
    assert_eq!(
        shipped,
        Batch::Shipped {
            through: Some(committed.log_position),
            stalled: None
        }
    );
    let now = committed.incarnation;
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.shipped, Some(committed.log_position));

    let timeline = shipper.timeline(now);
    let links = links(&backup, &timeline).await;
    let rows = cluster
        .coordinator
        .commits_after(&cluster.key, now, LogPosition(base.position.0 - 1), 100)
        .await
        .unwrap();
    assert_eq!(
        links.keys().copied().collect::<Vec<_>>(),
        rows.iter().map(|row| row.position).collect::<Vec<_>>()
    );
    let mut before: Option<(LogPosition, link::Sum)> = None;
    for row in &rows {
        let link = &links[&row.position];
        let header = &link.header;
        // The head the row names, byte for byte, at the time its row was made.
        let frame = cluster.blobs.get(&row.head.0).await.unwrap();
        assert_eq!(link.frame.as_deref(), Some(&frame[..]));
        assert_eq!(header.key, row.head.0);
        assert_eq!(header.committed_at, row.at);
        assert_eq!(header.body, Body::Inline);
        assert_eq!(
            header.before.as_ref().map(|b| (b.position, b.sum.clone())),
            before
        );
        before = Some((header.position, header.sum.clone()));
        // A checkpoint's files there before it, as summed.
        for needed in &header.files {
            let copy = backup.get(&timeline.file(&needed.key)).await.unwrap();
            assert_eq!(copy.len() as u64, needed.size);
            assert_eq!(link::Sum::of(&copy), needed.sum);
            assert_eq!(copy, cluster.blobs.get(&needed.key).await.unwrap());
        }
    }
    assert!(
        links[&base.position].header.files.len() >= 2,
        "a checkpoint's files"
    );
    // What restoring the newest commit needs is all there.
    let headers: BTreeMap<_, _> = links
        .iter()
        .map(|(at, link)| (*at, link.header.clone()))
        .collect();
    let checkpoint = chain::checkpoint_for(&headers, committed.log_position)
        .unwrap()
        .unwrap();
    let Ok(Stored::Manifest(manifest)) = decode_head(
        &checkpoint.key,
        links[&checkpoint.position].frame.as_ref().unwrap(),
    ) else {
        panic!("a manifest")
    };
    let needed = chain::needed(&headers, committed.log_position, Some(&manifest)).unwrap();
    assert_eq!(needed.checkpoint, Some(base.position));
}

#[tokio::test]
async fn a_run_is_shipped_a_batch_at_a_time_each_going_on_from_what_the_last_shipped() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let first = ship(&shipper, &cluster, 1).await;
    assert_eq!(
        first,
        Batch::Shipped {
            through: Some(base.position),
            stalled: None
        }
    );
    let second = ship(&shipper, &cluster, 1).await;
    let next = LogPosition(base.position.0 + 1);
    assert_eq!(
        second,
        Batch::Shipped {
            through: Some(next),
            stalled: None
        }
    );
    let now = cluster.committed().await.incarnation;
    let links = links(&backup, &shipper.timeline(now)).await;
    let before = links[&next].header.before.clone().unwrap();
    assert_eq!(before.position, base.position);
    assert_eq!(before.sum, links[&base.position].header.sum);
    // Nothing more past what is committed: shipped through nothing.
    ship(&shipper, &cluster, 100).await;
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: None,
            stalled: None
        }
    );
}

#[tokio::test]
async fn nothing_is_shipped_without_a_base_of_this_incarnation_or_once_stalled() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let now = cluster.committed().await.incarnation;
    assert_eq!(
        shipper.ship_batch(now, 10).await.unwrap(),
        Batch::Idle(Idle::NotShipping)
    );
    let base = begun(&cluster).await;
    let other = Incarnation(now.0 + 1);
    assert_eq!(
        shipper.ship_batch(other, 10).await.unwrap(),
        Batch::Idle(Idle::OtherIncarnation)
    );
    cluster
        .coordinator
        .stall_shipping(&cluster.key, now, base.position, None, None, "for a test")
        .await
        .unwrap();
    assert_eq!(
        shipper.ship_batch(now, 10).await.unwrap(),
        Batch::Idle(Idle::Stalled("for a test".into()))
    );
    assert!(backup.list("").await.unwrap().is_empty());
}

/// The link the shipper would make at `position`, made by a first
/// shipper into a store of its own, noting nothing, and read back.
async fn link_at(cluster: &Cluster, position: LogPosition) -> Link {
    let elsewhere = a_backup();
    let (first, unnoting) = shipper_over_rows(cluster, &elsewhere);
    unnoting.unnoted.store(true, Ordering::SeqCst);
    ship(&first, cluster, 100).await;
    let now = cluster.committed().await.incarnation;
    links(&elsewhere, &first.timeline(now))
        .await
        .remove(&position)
        .unwrap()
}

/// `header` with `frame`, put at its position's link in `backup`.
async fn put_link(backup: &Arc<dyn Blobs>, header: &Header, frame: Option<&[u8]>) {
    let at = Timeline::of(header).link(header.position);
    let made = backup
        .put_new(&at, link::encode(header, frame).unwrap())
        .await
        .unwrap();
    assert_eq!(made, Created::Written);
}

#[tokio::test]
async fn a_link_already_there_of_the_same_commit_is_shipped_and_one_of_another_stalls() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let next = LogPosition(base.position.0 + 1);
    let same = link_at(&cluster, next).await;
    // The same commit, shipped already, as by a shipper that crashed
    // before it noted it: shipped.
    let backup = a_backup();
    put_link(&backup, &same.header, same.frame.as_deref()).await;
    let shipper = shipper_of(&cluster, &backup);
    let committed = cluster.committed().await.log_position;
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(committed),
            stalled: None
        }
    );
    // Another commit at that position: a fork, the run stopped before it.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let mut other = link_at(&cluster, next).await.header;
    other.committed_at += chrono::Duration::microseconds(1);
    let backup = a_backup();
    put_link(
        &backup,
        &other,
        link_at(&cluster, next).await.frame.as_deref(),
    )
    .await;
    let shipper = shipper_of(&cluster, &backup);
    let stalled = ship(&shipper, &cluster, 100).await;
    let fork = Stall::Fork {
        position: next,
        fields: vec!["committed_at"],
    };
    assert_eq!(
        stalled,
        Batch::Shipped {
            through: Some(base.position),
            stalled: Some(fork.clone())
        }
    );
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.shipped, Some(base.position));
    assert_eq!(shipping.stalled, Some(fork.to_string()));
}

#[tokio::test]
async fn at_its_base_a_run_takes_a_link_that_differs_only_in_the_commit_before_it_and_no_more() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let mine = link_at(&cluster, base.position).await;
    // An older run's link of the same commit, which knew the commit
    // before it: tolerated at the base.
    let mut older = mine.header.clone();
    older.before = Some(link::Before {
        position: LogPosition(base.position.0 - 1),
        sum: link::Sum::of(b"the commit before"),
    });
    let backup = a_backup();
    put_link(&backup, &older, mine.frame.as_deref()).await;
    let shipper = shipper_of(&cluster, &backup);
    let committed = cluster.committed().await.log_position;
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(committed),
            stalled: None
        }
    );

    // One that differs in more, at the base: another commit, a fork, its
    // fields named.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let mine = link_at(&cluster, base.position).await;
    let mut another = mine.header.clone();
    another.committed_at += chrono::Duration::microseconds(1);
    let backup = a_backup();
    put_link(&backup, &another, mine.frame.as_deref()).await;
    let shipper = shipper_of(&cluster, &backup);
    let stalled = Stall::Fork {
        position: base.position,
        fields: vec!["committed_at"],
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: None,
            stalled: Some(stalled)
        }
    );
}

/// A store that creates nothing: every create refused before it is sent.
#[derive(Debug)]
struct Uncreating(Arc<dyn Blobs>);

#[async_trait]
impl Blobs for Uncreating {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.0.put(key, bytes).await
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.0.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.0.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.0.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.0.delete(key).await
    }
}

#[tokio::test]
async fn a_store_that_creates_nothing_stops_this_node_and_leaves_the_run_unstalled() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup: Arc<dyn Blobs> = Arc::new(Uncreating(a_backup()));
    let shipper = shipper_of(&cluster, &backup);
    match ship(&shipper, &cluster, 100).await {
        Batch::Stopped {
            through: None,
            why: Stall::NotCreated { position, .. },
        } => {
            assert_eq!(position, base.position)
        }
        other => panic!("{other:?}"),
    }
    // This node's verdict, not the run's: the run is not stalled.
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.stalled, None);
}

#[tokio::test]
async fn a_head_missing_or_damaged_in_the_primary_stalls_the_run_where_it_is() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let now = cluster.committed().await.incarnation;
    let rows = cluster
        .coordinator
        .commits_after(&cluster.key, now, base.position, 10)
        .await
        .unwrap();
    let after = &rows[0];
    cluster.blobs.delete(&after.head.0).await.unwrap();
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let missing = Stall::PrimaryMissing {
        key: after.head.0.clone(),
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(base.position),
            stalled: Some(missing)
        }
    );

    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let rows = cluster
        .coordinator
        .commits_after(&cluster.key, now, base.position, 10)
        .await
        .unwrap();
    let after = &rows[0];
    cluster
        .blobs
        .put(&after.head.0, Bytes::from_static(b"not a frame"))
        .await
        .unwrap();
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    match ship(&shipper, &cluster, 100).await {
        Batch::Shipped {
            through: Some(through),
            stalled: Some(Stall::Corrupt { key, .. }),
        } => {
            assert_eq!(through, base.position);
            assert_eq!(key, after.head.0);
        }
        other => panic!("{other:?}"),
    }
}

/// A store that fails every put of a key holding `failing`, as a store
/// that cannot be reached for it does.
#[derive(Debug)]
struct Failing {
    inner: Arc<dyn Blobs>,
    failing: &'static str,
}

impl Failing {
    fn failed(&self, key: &str) -> Option<StorageError> {
        key.contains(self.failing).then(|| StorageError::Blob {
            key: key.into(),
            source: "the store failed".into(),
        })
    }
}

#[async_trait]
impl Blobs for Failing {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        match self.failed(key) {
            Some(error) => Err(error),
            None => self.inner.put(key, bytes).await,
        }
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        match self.failed(key) {
            Some(error) => Err(error),
            None => self.inner.put_new(key, bytes).await,
        }
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        match self.failed(key) {
            Some(error) => Err(error),
            None => self.inner.put_parts(key, parts).await,
        }
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_checkpoints_link_is_made_only_once_its_files_are_there() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let inner = a_backup();
    let failing: Arc<dyn Blobs> = Arc::new(Failing {
        inner: inner.clone(),
        failing: "/files/",
    });
    let shipper = shipper_of(&cluster, &failing);
    let error = cluster.committed().await;
    assert!(shipper.ship_batch(error.incarnation, 100).await.is_err());
    // Nothing of the checkpoint linked, and nothing noted shipped.
    assert!(inner
        .list(&format!(
            "{}links/",
            shipper.timeline(error.incarnation).prefix()
        ))
        .await
        .unwrap()
        .is_empty());
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!((shipping.shipped, shipping.stalled), (None, None));
    // Once it can be reached, the run goes on from its base.
    let shipper_again = Shipper::new(
        cluster.blobs.clone(),
        inner.clone(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    let shipped = ship(&shipper_again, &cluster, 100).await;
    assert_eq!(
        shipped,
        Batch::Shipped {
            through: Some(error.log_position),
            stalled: None
        }
    );
    assert!(base.position <= error.log_position);
}

#[tokio::test]
async fn a_store_failing_part_way_ends_the_batch_with_what_it_shipped_noted() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let now = cluster.committed().await.incarnation;
    let inner = a_backup();
    let next = format!("links/{:020}.link", base.position.0 + 1);
    let failing: Arc<dyn Blobs> = Arc::new(Failing {
        inner: inner.clone(),
        failing: Box::leak(next.into_boxed_str()),
    });
    let shipper = shipper_of(&cluster, &failing);
    assert!(shipper.ship_batch(now, 100).await.is_err());
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(
        (shipping.shipped, shipping.stalled),
        (Some(base.position), None)
    );
}

#[tokio::test]
async fn the_link_of_what_was_shipped_gone_from_the_backup_store_stalls_the_run() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    ship(&shipper, &cluster, 1).await;
    let now = cluster.committed().await.incarnation;
    backup
        .delete(&shipper.timeline(now).link(base.position))
        .await
        .unwrap();
    let missing = Stall::LinkMissing {
        position: base.position,
    };
    assert_eq!(
        ship(&shipper, &cluster, 10).await,
        Batch::Shipped {
            through: None,
            stalled: Some(missing)
        }
    );
}

#[tokio::test]
async fn a_stale_shipper_of_a_run_since_re_based_ships_nothing_more_and_stalls_nothing() {
    let (cluster, writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    let stale = shipper_of(&cluster, &backup);
    ship(&stale, &cluster, 1).await;
    // A newer checkpoint, and the run re-based on it.
    writer.flush().await.unwrap();
    let now = cluster.committed().await.incarnation;
    let (at, checkpoint) = newest_checkpoint(&cluster).await;
    let raised = ShipBase {
        position: at,
        checkpoint,
        checkpoint_at: at,
    };
    cluster
        .coordinator
        .record_base(&cluster.key, now, &raised)
        .await
        .unwrap();
    assert!(at > base.position);
    // The stale shipper reads the run afresh: it ships the new run, from
    // its base, not the old one's.
    let shipped = ship(&stale, &cluster, 100).await;
    assert_eq!(
        shipped,
        Batch::Shipped {
            through: Some(at),
            stalled: None
        }
    );
}

#[tokio::test]
async fn a_stale_shipper_whose_rows_were_forgotten_since_links_nothing_on_its_stale_base() {
    // A run shipped to its base, at 3, as a stale shipper last read it; then
    // a checkpoint at 6, and the run shipped on to 5 by the shipper now
    // holding it, so the logs at 4 and 5 are below shipping's floor and
    // forgotten.
    let (cluster, writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    let live = shipper_of(&cluster, &backup);
    ship(&live, &cluster, 1).await;
    let seen = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(seen.shipped, Some(base.position));
    writer.flush().await.unwrap();
    let after = rows_after(&cluster, &base).await;
    let (logs, checkpoint) = (&after[..2], &after[2]);
    assert!(checkpoint.head.0.contains("/manifest/"), "{checkpoint:?}");
    ship(&live, &cluster, 2).await;
    // Every commit but the newest passes out of the window.
    cluster.clock.advance(Duration::from_secs(1));
    let forgot = cluster
        .coordinator
        .forget_history(&cluster.key, Duration::ZERO)
        .await
        .unwrap();
    assert!(forgot >= 2, "forgot {forgot}");
    // The row at what was shipped, 5, is kept (DW-1350), and the one below it
    // goes.
    assert_eq!(
        rows_after(&cluster, &base).await,
        vec![logs[1].clone(), checkpoint.clone()]
    );
    // The stale shipper, going on from the run as it saw it, is given what
    // is kept after its base: it links nothing on it.
    let (stale, rows) = shipper_over_rows(&cluster, &backup);
    *rows.shipping_once.lock().unwrap() = Some(seen);
    let now = cluster.committed().await.incarnation;
    // Refused at its read, as its run has shipped since.
    let shipped = stale.ship_batch(now, 100).await;
    assert!(
        matches!(
            &shipped,
            Err(StorageError::Coordinator(CoordinatorError::ShippedSince {
                seen: Some(seen),
                shipped: Some(shipped),
                ..
            })) if *seen == base.position && *shipped == logs[1].position
        ),
        "{shipped:?}"
    );
    assert!(!links(&backup, &stale.timeline(now))
        .await
        .contains_key(&checkpoint.position));
    // And the run ships on, the checkpoint made on the commit before it.
    assert_eq!(
        ship(&live, &cluster, 100).await,
        Batch::Shipped {
            through: Some(checkpoint.position),
            stalled: None
        }
    );
    let links = links(&backup, &live.timeline(now)).await;
    let before = links[&checkpoint.position].header.before.clone().unwrap();
    assert_eq!(before.position, logs[1].position);
}

/// The shipper of `cluster` over a coordinator whose commit rows the test
/// gives, and that coordinator.
fn shipper_over_rows(cluster: &Cluster, backup: &Arc<dyn Blobs>) -> (Shipper, Arc<Unreliable>) {
    let rows = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let shipper = Shipper::new(
        cluster.blobs.clone(),
        backup.clone(),
        rows.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    (shipper, rows)
}

/// The commit rows of `cluster` after its base.
async fn rows_after(cluster: &Cluster, base: &ShipBase) -> Vec<RestorePoint> {
    let now = cluster.committed().await.incarnation;
    cluster
        .coordinator
        .commits_after(&cluster.key, now, base.position, 10)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_run_whose_base_has_no_row_stalls_before_shipping_anything() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    let (shipper, rows) = shipper_over_rows(&cluster, &backup);
    rows.rows.lock().unwrap().insert(base.position, None);
    let stalled = Stall::BaseRowMissing {
        position: base.position,
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: None,
            stalled: Some(stalled)
        }
    );
    assert!(backup.list("").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_row_naming_another_positions_head_or_none_of_the_partitions_stalls_the_run() {
    for named in ["another position", "another partition"] {
        let (cluster, _writer) = written().await;
        let base = begun(&cluster).await;
        let after = rows_after(&cluster, &base).await;
        let backup = a_backup();
        let (shipper, rows) = shipper_over_rows(&cluster, &backup);
        let mut row = after[1].clone();
        row.head = match named {
            "another position" => after[0].head.clone(),
            _ => ManifestRef(row.head.0.replace("tenant-a", "tenant-b")),
        };
        rows.rows
            .lock()
            .unwrap()
            .insert(row.position, Some(row.clone()));
        let stalled = Stall::NotTheRowsHead {
            position: row.position,
        };
        assert_eq!(
            ship(&shipper, &cluster, 100).await,
            Batch::Shipped {
                through: Some(after[0].position),
                stalled: Some(stalled)
            },
            "{named}"
        );
    }
}

#[tokio::test]
async fn a_log_skipping_a_position_or_made_on_another_head_stalls_the_run() {
    // A row gone from between two logs: the later one skips it.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let after = rows_after(&cluster, &base).await;
    let backup = a_backup();
    let (shipper, rows) = shipper_over_rows(&cluster, &backup);
    rows.rows.lock().unwrap().insert(after[0].position, None);
    let stalled = Stall::NotTheRowsHead {
        position: after[1].position,
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(base.position),
            stalled: Some(stalled)
        }
    );

    // A log of the right position, made on another head than the row's
    // before it.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let after = rows_after(&cluster, &base).await;
    let log = LogSegment {
        position: after[1].position,
        prev: Some(after[0].head.0.replace(".log", "-other.log")),
        ops: Vec::new(),
        answered: Vec::new(),
    };
    cluster
        .blobs
        .put(&after[1].head.0, format::encode(Kind::Log, &log).unwrap())
        .await
        .unwrap();
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let stalled = Stall::NotTheRowsHead {
        position: after[1].position,
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(after[0].position),
            stalled: Some(stalled)
        }
    );

    // Another position's frame under the row's head.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let after = rows_after(&cluster, &base).await;
    let frame = cluster.blobs.get(&after[0].head.0).await.unwrap();
    cluster.blobs.put(&after[1].head.0, frame).await.unwrap();
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let stalled = Stall::NotTheRowsHead {
        position: after[1].position,
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(after[0].position),
            stalled: Some(stalled)
        }
    );
}

#[tokio::test]
async fn a_commit_made_before_the_one_before_it_stalls_the_run() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let after = rows_after(&cluster, &base).await;
    let backup = a_backup();
    let (shipper, rows) = shipper_over_rows(&cluster, &backup);
    let mut row = after[1].clone();
    row.at = after[0].at - chrono::Duration::microseconds(1);
    rows.rows
        .lock()
        .unwrap()
        .insert(row.position, Some(row.clone()));
    let stalled = Stall::TimeWentBack {
        position: row.position,
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(after[0].position),
            stalled: Some(stalled)
        }
    );

    // Against the commit a batch before shipped, read from its link.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let after = rows_after(&cluster, &base).await;
    let backup = a_backup();
    let (shipper, rows) = shipper_over_rows(&cluster, &backup);
    ship(&shipper, &cluster, 1).await;
    let mut row = after[0].clone();
    row.at = after[0].at - chrono::Duration::days(1);
    rows.rows
        .lock()
        .unwrap()
        .insert(row.position, Some(row.clone()));
    let stalled = Stall::TimeWentBack {
        position: row.position,
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: None,
            stalled: Some(stalled)
        }
    );
}

/// A store that answers so many creates `AlreadyThere` with nothing there,
/// as a 409 for another create of the key, under way and failed since.
#[derive(Debug)]
struct FalselyThere {
    inner: Arc<dyn Blobs>,
    creates: AtomicUsize,
}

#[async_trait]
impl Blobs for FalselyThere {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        let falsely = self
            .creates
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |more| {
                more.checked_sub(1)
            });
        match falsely {
            Ok(_) => Ok(Created::AlreadyThere),
            Err(_) => self.inner.put_new(key, bytes).await,
        }
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_link_said_to_be_there_and_not_there_when_read_is_created_again_a_few_times() {
    // Twice said there, and then made.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let inner = a_backup();
    let falsely: Arc<dyn Blobs> = Arc::new(FalselyThere {
        inner: inner.clone(),
        creates: AtomicUsize::new(2),
    });
    let shipper = shipper_of(&cluster, &falsely);
    let committed = cluster.committed().await;
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(committed.log_position),
            stalled: None
        }
    );
    let timeline = shipper.timeline(committed.incarnation);
    assert!(inner.get(&timeline.link(base.position)).await.is_ok());

    // Said there every time it is asked: the batch ends, the outcome
    // unknown, nothing noted and nothing stalled.
    let (cluster, _writer) = written().await;
    begun(&cluster).await;
    let falsely: Arc<dyn Blobs> = Arc::new(FalselyThere {
        inner: a_backup(),
        creates: AtomicUsize::new(usize::MAX),
    });
    let shipper = shipper_of(&cluster, &falsely);
    let now = cluster.committed().await.incarnation;
    assert!(shipper.ship_batch(now, 100).await.is_err());
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!((shipping.shipped, shipping.stalled), (None, None));
}

#[tokio::test]
async fn a_checkpoint_after_a_skip_is_made_on_the_row_before_it_not_the_position_before() {
    // A checkpoint whose position skips past the row before it, as a
    // restore's does: here the log before it, gone from the rows.
    let (cluster, writer) = written().await;
    let base = begun(&cluster).await;
    writer.flush().await.unwrap();
    let after = rows_after(&cluster, &base).await;
    let (skipped, checkpoint) = (&after[1], &after[2]);
    assert!(checkpoint.head.0.contains("/manifest/"), "{checkpoint:?}");
    let backup = a_backup();
    let (shipper, rows) = shipper_over_rows(&cluster, &backup);
    rows.rows.lock().unwrap().insert(skipped.position, None);
    let shipped = ship(&shipper, &cluster, 100).await;
    let through = Some(checkpoint.position);
    assert_eq!(
        shipped,
        Batch::Shipped {
            through,
            stalled: None
        }
    );
    let now = cluster.committed().await.incarnation;
    let links = links(&backup, &shipper.timeline(now)).await;
    assert!(!links.contains_key(&skipped.position));
    let before = links[&checkpoint.position].header.before.clone().unwrap();
    assert_eq!(before.position, after[0].position);
    assert_eq!(before.sum, links[&after[0].position].header.sum);
}

/// A partition as [`written`] makes it, in a primary store that reads and
/// writes files `part_bytes` at a time, with a log at 4 of 200 writes,
/// too large to go inline in [`a_small_backup`].
async fn written_large(part_bytes: usize) -> (Cluster, Writer) {
    let transfers = Transfers {
        part_bytes,
        ..Transfers::default()
    };
    let cluster = Cluster {
        blobs: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())).transferring(transfers)),
        ..Cluster::new().await
    };
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    writer.flush().await.unwrap();
    let many = (0..200u8).map(|n| upsert("notes", n, n.into())).collect();
    writer.commit(many).await.unwrap();
    writer.commit(vec![upsert("notes", 201, 1)]).await.unwrap();
    (cluster, writer)
}

/// A backup store that creates files of 1 KiB at most: a checkpoint's
/// link, or a large log's, with its frame, is larger; a small log's is not.
fn a_small_backup() -> Arc<dyn Blobs> {
    backup_of(1024)
}

/// The log of 200 writes [`written_large`] makes, its row.
async fn the_large_log(cluster: &Cluster, base: &ShipBase) -> RestorePoint {
    let after = rows_after(cluster, base).await;
    after[0].clone()
}

#[tokio::test]
async fn a_frame_too_large_to_go_inline_is_spilled_first_and_then_linked() {
    let (cluster, _writer) = written_large(64).await;
    let base = begun(&cluster).await;
    let backup = a_small_backup();
    let shipper = shipper_of(&cluster, &backup);
    let committed = cluster.committed().await;
    let shipped = ship(&shipper, &cluster, 100).await;
    let through = Some(committed.log_position);
    assert_eq!(
        shipped,
        Batch::Shipped {
            through,
            stalled: None
        }
    );
    let timeline = shipper.timeline(committed.incarnation);
    let links = links(&backup, &timeline).await;
    let large = the_large_log(&cluster, &base).await;
    let small = LogPosition(large.position.0 + 1);
    // The checkpoint, from memory, and the large log, a part at a time,
    // spilled; the small log inline.
    let bodies: Vec<_> = [base.position, large.position, small]
        .iter()
        .map(|at| links.get(at).map(|link| link.header.body))
        .collect();
    let bodies: Vec<_> = bodies.into_iter().flatten().collect();
    assert_eq!(bodies, [Body::Spilled, Body::Spilled, Body::Inline]);
    for at in [base.position, large.position] {
        let link = &links[&at];
        assert_eq!(link.frame, None);
        let spilled = backup.get(&timeline.frame(&link.header.key)).await.unwrap();
        assert_eq!(spilled, cluster.blobs.get(&link.header.key).await.unwrap());
        assert_eq!(link::Sum::of(&spilled), link.header.sum);
        assert_eq!(spilled.len() as u64, link.header.size);
    }
    assert!(links[&base.position].header.files.len() >= 2);
    assert_eq!(
        links[&large.position]
            .header
            .before
            .as_ref()
            .unwrap()
            .position,
        base.position
    );
    // Restoring the newest commit needs what is there, the checkpoint
    // read from its spilled frame.
    let headers: BTreeMap<_, _> = links
        .iter()
        .map(|(at, link)| (*at, link.header.clone()))
        .collect();
    let checkpoint = &links[&base.position].header;
    let frame = backup.get(&timeline.frame(&checkpoint.key)).await.unwrap();
    let Ok(Stored::Manifest(manifest)) = decode_head(&checkpoint.key, &frame) else {
        panic!("a manifest")
    };
    let needed = chain::needed(&headers, committed.log_position, Some(&manifest)).unwrap();
    assert_eq!(needed.checkpoint, Some(base.position));
}

#[tokio::test]
async fn a_link_too_large_for_the_store_even_spilled_stops_this_node_and_leaves_the_run_unstalled()
{
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup = backup_of(256);
    let shipper = shipper_of(&cluster, &backup);
    match ship(&shipper, &cluster, 100).await {
        Batch::Stopped {
            through: None,
            why: Stall::NotCreated { position, why },
        } => {
            assert_eq!(position, base.position);
            assert!(why.contains("header"), "{why}");
        }
        other => panic!("{other:?}"),
    }
    // This node's verdict, not the run's: the run is not stalled.
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.stalled, None);
}

#[tokio::test]
async fn a_spill_that_fails_makes_no_link_and_ends_the_batch() {
    let (cluster, _writer) = written_large(64).await;
    let base = begun(&cluster).await;
    let inner = a_small_backup();
    let failing: Arc<dyn Blobs> = Arc::new(Failing {
        inner: inner.clone(),
        failing: "/frames/",
    });
    let shipper = shipper_of(&cluster, &failing);
    let now = cluster.committed().await.incarnation;
    assert!(shipper.ship_batch(now, 100).await.is_err());
    let timeline = shipper.timeline(now);
    assert!(inner
        .list(&format!("{}links/", timeline.prefix()))
        .await
        .unwrap()
        .is_empty());
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!((shipping.shipped, shipping.stalled), (None, None));
    assert!(base.position > LogPosition(0));
}

/// `frame` put under the large log's key in the primary of `cluster`.
async fn the_large_log_made(cluster: &Cluster, base: &ShipBase, frame: Bytes) -> RestorePoint {
    let large = the_large_log(cluster, base).await;
    cluster.blobs.put(&large.head.0, frame).await.unwrap();
    large
}

/// The large log of `cluster`, decoded.
async fn the_large_log_decoded(cluster: &Cluster, base: &ShipBase) -> LogSegment {
    let large = the_large_log(cluster, base).await;
    let frame = cluster.blobs.get(&large.head.0).await.unwrap();
    match decode_head(&large.head.0, &frame).unwrap() {
        Stored::Log(log) => log,
        Stored::Manifest(_) => panic!("a log"),
    }
}

#[tokio::test]
async fn a_spilled_log_whose_checksum_fails_stalls_the_run_and_is_neither_linked_nor_left() {
    let (cluster, _writer) = written_large(64).await;
    let base = begun(&cluster).await;
    let large = the_large_log(&cluster, &base).await;
    let mut frame = cluster.blobs.get(&large.head.0).await.unwrap().to_vec();
    let last = frame.len() - 1;
    frame[last] ^= 0xff;
    the_large_log_made(&cluster, &base, frame.into()).await;
    let backup = a_small_backup();
    let shipper = shipper_of(&cluster, &backup);
    match ship(&shipper, &cluster, 100).await {
        Batch::Shipped {
            through,
            stalled: Some(Stall::Corrupt { key, .. }),
        } => {
            assert_eq!(through, Some(base.position));
            assert_eq!(key, large.head.0);
        }
        other => panic!("{other:?}"),
    }
    let timeline = shipper.timeline(cluster.committed().await.incarnation);
    assert!(backup.get(&timeline.link(large.position)).await.is_err());
    assert!(backup.get(&timeline.frame(&large.head.0)).await.is_err());
}

#[tokio::test]
async fn a_spilled_log_of_another_position_or_made_on_another_head_stalls_the_run() {
    for broken in ["position", "prev"] {
        let (cluster, _writer) = written_large(64).await;
        let base = begun(&cluster).await;
        let mut log = the_large_log_decoded(&cluster, &base).await;
        match broken {
            "position" => log.position = LogPosition(log.position.0 + 5),
            _ => log.prev = Some(format!("{}-other", log.prev.unwrap())),
        }
        let frame = format::encode(Kind::Log, &log).unwrap();
        let large = the_large_log_made(&cluster, &base, frame).await;
        let backup = a_small_backup();
        let shipper = shipper_of(&cluster, &backup);
        let stalled = Stall::NotTheRowsHead {
            position: large.position,
        };
        assert_eq!(
            ship(&shipper, &cluster, 100).await,
            Batch::Shipped {
                through: Some(base.position),
                stalled: Some(stalled)
            },
            "{broken}"
        );
        let timeline = shipper.timeline(cluster.committed().await.incarnation);
        assert!(
            backup.get(&timeline.link(large.position)).await.is_err(),
            "{broken}"
        );
    }
}

#[tokio::test]
async fn a_commit_spilled_by_one_shipper_and_inline_by_another_is_one_commit() {
    let (cluster, _writer) = written_large(64).await;
    let base = begun(&cluster).await;
    let large = the_large_log(&cluster, &base).await;
    // Shipped spilled, into a small store, noting nothing.
    let small = a_small_backup();
    let (spilling, unnoting) = shipper_over_rows(&cluster, &small);
    unnoting.unnoted.store(true, Ordering::SeqCst);
    ship(&spilling, &cluster, 100).await;
    // And again, as by a shipper that crashed before noting it: the same
    // frames put again, and the same links found there.
    let committed = cluster.committed().await.log_position;
    assert_eq!(
        ship(&spilling, &cluster, 100).await,
        Batch::Shipped {
            through: Some(committed),
            stalled: None
        }
    );
    let now = cluster.committed().await.incarnation;
    let spilled = links(&small, &spilling.timeline(now))
        .await
        .remove(&large.position)
        .unwrap();
    assert_eq!(spilled.header.body, Body::Spilled);
    // That link in a store a shipper would ship it inline to: the same
    // commit, shipped.
    let backup = a_backup();
    put_link(&backup, &spilled.header, None).await;
    let shipper = shipper_of(&cluster, &backup);
    let committed = cluster.committed().await.log_position;
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(committed),
            stalled: None
        }
    );
}

#[tokio::test]
async fn above_its_base_a_link_that_differs_only_in_the_commit_before_it_is_a_fork() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let next = LogPosition(base.position.0 + 1);
    let mine = link_at(&cluster, next).await;
    let mut other = mine.header.clone();
    other.before = None;
    let backup = a_backup();
    put_link(&backup, &other, mine.frame.as_deref()).await;
    let shipper = shipper_of(&cluster, &backup);
    let fork = Stall::Fork {
        position: next,
        fields: vec!["before"],
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(base.position),
            stalled: Some(fork)
        }
    );
}

/// A primary store that fails every read of a key holding `failing` as a
/// store that cannot be reached for it does: not as one without the file.
#[derive(Debug)]
struct Unreadable {
    inner: Arc<dyn Blobs>,
    failing: &'static str,
}

#[async_trait]
impl Blobs for Unreadable {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.contains(self.failing) {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "the store could not be reached".into(),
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
async fn a_primary_that_cannot_be_read_ends_the_batch_and_stalls_nothing() {
    for failing in ["/log/", "/manifest/", "/segment/"] {
        let (cluster, _writer) = written().await;
        begun(&cluster).await;
        let backup = a_backup();
        let primary: Arc<dyn Blobs> = Arc::new(Unreadable {
            inner: cluster.blobs.clone(),
            failing,
        });
        let shipper = Shipper::new(
            primary,
            backup.clone(),
            cluster.coordinator.clone(),
            cluster.key.clone(),
            lineage(),
            cluster_id(),
        );
        let now = cluster.committed().await.incarnation;
        let failed = shipper.ship_batch(now, 100).await;
        assert!(
            matches!(failed, Err(StorageError::Blob { .. })),
            "{failing}: {failed:?}"
        );
        let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
        assert_eq!(shipping.stalled, None, "{failing}");
    }
}

#[tokio::test]
async fn a_run_re_based_during_a_batch_is_neither_noted_nor_stalled_by_it() {
    for stalling in [false, true] {
        let (cluster, writer) = written().await;
        let base = begun(&cluster).await;
        writer.flush().await.unwrap();
        let now = cluster.committed().await.incarnation;
        let (at, checkpoint) = newest_checkpoint(&cluster).await;
        let raised = ShipBase {
            position: at,
            checkpoint,
            checkpoint_at: at,
        };
        let backup = a_backup();
        let (batch, rows) = shipper_over_rows(&cluster, &backup);
        // The run is re-based as the batch reads its rows: just after.
        *rows.re_base.lock().unwrap() = Some(raised.clone());
        let after = rows_after(&cluster, &base).await;
        if stalling {
            // And the batch would stall: a row it reads names no head.
            let mut row = after[1].clone();
            row.head = after[0].head.clone();
            rows.rows.lock().unwrap().insert(row.position, Some(row));
        }
        let refused = batch.ship_batch(now, 100).await;
        assert!(
            matches!(
                refused,
                Err(StorageError::Coordinator(
                    CoordinatorError::OtherBase { .. }
                ))
            ),
            "{stalling}: {refused:?}"
        );
        // Refused at its note or its stall, not at its read: it linked
        // from its base, up to the row it stalls at, if it does.
        let made: Vec<_> = links(&backup, &batch.timeline(now))
            .await
            .into_keys()
            .collect();
        assert!(made.contains(&base.position), "{stalling}: {made:?}");
        assert_eq!(
            made.contains(&after[1].position),
            !stalling,
            "{stalling}: {made:?}"
        );
        let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
        assert_eq!(shipping.base, Some(raised.clone()), "{stalling}");
        assert_eq!(
            (shipping.shipped, shipping.stalled),
            (None, None),
            "{stalling}"
        );
        // What the batch left in the store, the new run takes as its own.
        let shipper = shipper_of(&cluster, &backup);
        let committed = cluster.committed().await.log_position;
        assert_eq!(
            ship(&shipper, &cluster, 100).await,
            Batch::Shipped {
                through: Some(committed),
                stalled: None
            },
            "{stalling}"
        );
    }
}

/// How much of a file has come from the primary and not yet gone into
/// the backup store's upload: the most, ever.
#[derive(Debug, Default)]
struct InFlight {
    yielded: AtomicUsize,
    consumed: AtomicUsize,
    most: AtomicUsize,
}

/// A primary store that hands a file over `chunk` bytes at a time, each
/// only when it is asked for, noting how much is in flight before each.
#[derive(Debug)]
struct Chunked {
    inner: Arc<dyn Blobs>,
    chunk: usize,
    flight: Arc<InFlight>,
}

#[async_trait]
impl Blobs for Chunked {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    fn parts<'a>(
        &'a self,
        key: &'a str,
    ) -> futures::stream::BoxStream<'a, vellev_storage::Result<Bytes>> {
        use futures::StreamExt;
        let (chunk, flight) = (self.chunk, self.flight.clone());
        futures::stream::once(self.inner.get(key))
            .flat_map(move |file| {
                let flight = flight.clone();
                // A file of its own: what came of one before, read whole
                // for a link inline, is not in flight with this one.
                let came = flight.yielded.load(Ordering::SeqCst);
                flight.consumed.store(came, Ordering::SeqCst);
                let chunks: Vec<vellev_storage::Result<Bytes>> = match file {
                    Ok(file) => (0..file.len())
                        .step_by(chunk)
                        .map(|at| Ok(file.slice(at..(at + chunk).min(file.len()))))
                        .collect(),
                    Err(error) => vec![Err(error)],
                };
                futures::stream::iter(chunks).map(move |part| {
                    let (yielded, consumed) = (&flight.yielded, &flight.consumed);
                    let now = yielded.load(Ordering::SeqCst) - consumed.load(Ordering::SeqCst);
                    flight.most.fetch_max(now, Ordering::SeqCst);
                    if let Ok(part) = &part {
                        yielded.fetch_add(part.len(), Ordering::SeqCst);
                    }
                    part
                })
            })
            .boxed()
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// A backup store whose upload takes a part at a time, counting each as
/// consumed as it takes it.
#[derive(Debug)]
struct Pulling {
    inner: Arc<dyn Blobs>,
    flight: Arc<InFlight>,
}

#[async_trait]
impl Blobs for Pulling {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        use futures::StreamExt;
        let flight = self.flight.clone();
        let taken = parts.map(move |part| {
            if let Ok(part) = &part {
                flight.consumed.fetch_add(part.len(), Ordering::SeqCst);
            }
            part
        });
        self.inner.put_parts(key, taken.boxed()).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_large_log_is_spilled_as_it_comes_never_held_whole() {
    let (cluster, _writer) = written_large(64).await;
    let base = begun(&cluster).await;
    // The large log made larger: its writes twelve times over, 256 KiB or
    // so, at its own position and on its own head.
    let mut log = the_large_log_decoded(&cluster, &base).await;
    let ops = log.ops.clone();
    for _ in 0..11 {
        log.ops.extend(ops.iter().cloned());
    }
    let frame = format::encode(Kind::Log, &log).unwrap();
    assert!(frame.len() > 200 * 1024, "{}", frame.len());
    let large = the_large_log_made(&cluster, &base, frame.clone()).await;
    let flight = Arc::new(InFlight::default());
    let primary: Arc<dyn Blobs> = Arc::new(Chunked {
        inner: cluster.blobs.clone(),
        chunk: 1024,
        flight: flight.clone(),
    });
    let inner = backup_of(4096);
    let backup: Arc<dyn Blobs> = Arc::new(Pulling {
        inner: inner.clone(),
        flight: flight.clone(),
    });
    let shipper = Shipper::new(
        primary,
        backup,
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    let committed = cluster.committed().await;
    let shipped = ship(&shipper, &cluster, 100).await;
    let through = Some(committed.log_position);
    assert_eq!(
        shipped,
        Batch::Shipped {
            through,
            stalled: None
        }
    );
    // Spilled whole, and never more than a few parts of it in flight.
    let timeline = shipper.timeline(committed.incarnation);
    let link = links(&inner, &timeline)
        .await
        .remove(&large.position)
        .unwrap();
    assert_eq!(link.header.body, Body::Spilled);
    assert_eq!(
        inner.get(&timeline.frame(&large.head.0)).await.unwrap(),
        frame
    );
    let most = flight.most.load(Ordering::SeqCst);
    assert!(most <= 4 * 1024, "{most} bytes in flight");
}

/// A backup store whose uploads of keys holding `failing` land, and are
/// answered as failed.
#[derive(Debug)]
struct LandsThenFails {
    inner: Arc<dyn Blobs>,
    failing: &'static str,
}

#[async_trait]
impl Blobs for LandsThenFails {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await?;
        match key.contains(self.failing) {
            true => Err(StorageError::Blob {
                key: key.into(),
                source: "its answer was lost".into(),
            }),
            false => Ok(()),
        }
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_log_spill_refused_or_landed_and_failed_makes_no_link_and_ends_the_batch() {
    for landed in [false, true] {
        let (cluster, _writer) = written_large(64).await;
        let base = begun(&cluster).await;
        let large = the_large_log(&cluster, &base).await;
        let inner = a_small_backup();
        let failing = Box::leak(large.head.0.clone().into_boxed_str());
        let backup: Arc<dyn Blobs> = match landed {
            false => Arc::new(Failing {
                inner: inner.clone(),
                failing,
            }),
            true => Arc::new(LandsThenFails {
                inner: inner.clone(),
                failing,
            }),
        };
        let shipper = shipper_of(&cluster, &backup);
        let now = cluster.committed().await.incarnation;
        assert!(shipper.ship_batch(now, 100).await.is_err(), "{landed}");
        let timeline = shipper.timeline(now);
        assert!(
            inner.get(&timeline.link(large.position)).await.is_err(),
            "{landed}"
        );
        let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
        assert_eq!(
            (shipping.shipped, shipping.stalled),
            (Some(base.position), None),
            "{landed}"
        );
    }
}

#[tokio::test]
async fn a_shipper_that_read_the_run_before_it_shipped_on_never_stalls_it() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    // A shipper reads the run, nothing shipped, and its rows; just after,
    // the run is noted shipped to its base by the shipper now holding it.
    let (stale, rows) = shipper_over_rows(&cluster, &backup);
    *rows.shipped_on.lock().unwrap() = Some(base.position);
    // And the shipper would stall the run: a row it reads names no head.
    let after = rows_after(&cluster, &base).await;
    let mut row = after[1].clone();
    row.head = after[0].head.clone();
    rows.rows.lock().unwrap().insert(row.position, Some(row));
    let now = cluster.committed().await.incarnation;
    let refused = stale.ship_batch(now, 100).await;
    assert!(
        matches!(
            &refused,
            Err(StorageError::Coordinator(
                CoordinatorError::ShippedSince { seen: None, shipped: Some(shipped), .. }
            )) if *shipped == base.position
        ),
        "{refused:?}"
    );
    // Refused at its stall, not at its read: it linked up to the row.
    let made: Vec<_> = links(&backup, &stale.timeline(now))
        .await
        .into_keys()
        .collect();
    assert_eq!(made, vec![base.position, after[0].position]);
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(
        (shipping.shipped, shipping.stalled),
        (Some(base.position), None)
    );
}

/// A backup store that counts its listings from a key, and fails every
/// whole listing: a shipper never lists.
#[derive(Debug)]
struct Counted {
    inner: Arc<dyn Blobs>,
    listed_from: AtomicUsize,
}

impl Counted {
    fn over(inner: Arc<dyn Blobs>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            listed_from: AtomicUsize::new(0),
        })
    }

    fn listed(&self) -> usize {
        self.listed_from.swap(0, Ordering::SeqCst)
    }
}

#[async_trait]
impl Blobs for Counted {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        Err(StorageError::Blob {
            key: prefix.into(),
            source: "a shipper never lists".into(),
        })
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.listed_from.fetch_add(1, Ordering::SeqCst);
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_shipper_checks_what_is_past_the_committed_position_once_a_run_and_never_lists() {
    let (cluster, writer) = written().await;
    begun(&cluster).await;
    let counted = Counted::over(a_backup());
    let backup: Arc<dyn Blobs> = counted.clone();
    let shipper = shipper_of(&cluster, &backup);
    // Its first batch of the run checks, asking past the committed position
    // and for a first break (DW-1139), and its next do not. The first
    // link of a run also asks the store whether there is a link below it,
    // to declare the positions between as lost if there are (DW-1031): a
    // run with none below asks once. Only the first link of a run does.
    ship(&shipper, &cluster, 1).await;
    assert_eq!(counted.listed(), 3);
    let committed = cluster.committed().await.log_position;
    let shipped = ship(&shipper, &cluster, 100).await;
    assert_eq!(
        shipped,
        Batch::Shipped {
            through: Some(committed),
            stalled: None
        }
    );
    assert_eq!(counted.listed(), 0);
    // A run re-based on a newer checkpoint is checked again.
    writer.flush().await.unwrap();
    let now = cluster.committed().await.incarnation;
    let (at, checkpoint) = newest_checkpoint(&cluster).await;
    let raised = ShipBase {
        position: at,
        checkpoint,
        checkpoint_at: at,
    };
    cluster
        .coordinator
        .record_base(&cluster.key, now, &raised)
        .await
        .unwrap();
    ship(&shipper, &cluster, 100).await;
    // The check, and the asks that find the newest link below the new base:
    // one for whether there is any, and one more here for the one position
    // between it and the base. They grow with the positions between, and
    // are asked once, for the run's first link.
    assert_eq!(counted.listed(), 4);
    // And so is a run another shipper takes over, as on a handover: it
    // resumes after a link shipped and asks nothing about below.
    let taken_over = shipper_of(&cluster, &backup);
    ship(&taken_over, &cluster, 100).await;
    assert_eq!(counted.listed(), 2);
}

/// A backup store whose `n`th request to list from a key (counting from
/// zero, over its life) is refused as `refusal` says, and every other is
/// answered: the first of a run's batch is the check past the committed
/// position, the second the ask for a first break, the third the ask that
/// finds what is below.
#[derive(Debug)]
struct ListRefused {
    inner: Arc<dyn Blobs>,
    asked: AtomicUsize,
    nth: usize,
    not_listed: bool,
}

#[async_trait]
impl Blobs for ListRefused {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        if self.asked.fetch_add(1, Ordering::SeqCst) == self.nth {
            return Err(match self.not_listed {
                true => StorageError::NotListed {
                    prefix: prefix.into(),
                    reason: "this store does not list from a key".into(),
                },
                false => StorageError::Blob {
                    key: prefix.into(),
                    source: "the listing failed".into(),
                },
            });
        }
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// A run shipped to the last commit and then based again two commits on,
/// over those two, whose links are not made: positions 6 and 7 lie between
/// the last link and the new base at 8. Returns the store, the links
/// before, and the new base's position.
async fn a_run_started_again_over_two_positions(
    cluster: &Cluster,
    writer: &Writer,
) -> (Arc<dyn Blobs>, LogPosition, LogPosition) {
    let base = begun(cluster).await;
    let inner = a_backup();
    let shipper = shipper_of(cluster, &inner);
    ship(&shipper, cluster, 100).await;
    let shipped = cluster.committed().await.log_position;
    assert_eq!(shipped, LogPosition(5));
    assert!(base.position < shipped);
    writer.commit(vec![upsert("notes", 7, 7)]).await.unwrap();
    writer.commit(vec![upsert("notes", 8, 8)]).await.unwrap();
    writer.flush().await.unwrap();
    let now = cluster.committed().await.incarnation;
    let (at, checkpoint) = newest_checkpoint(cluster).await;
    assert_eq!(at, LogPosition(8));
    let raised = ShipBase {
        position: at,
        checkpoint,
        checkpoint_at: at,
    };
    cluster
        .coordinator
        .record_base(&cluster.key, now, &raised)
        .await
        .unwrap();
    (inner, shipped, at)
}

#[tokio::test]
async fn a_run_started_again_declares_the_positions_between_and_a_failed_ask_is_retried_not_read_as_none(
) {
    let (cluster, writer) = written().await;
    let (inner, shipped, at) = a_run_started_again_over_two_positions(&cluster, &writer).await;
    let now = cluster.committed().await.incarnation;
    let timeline = shipper_of(&cluster, &inner).timeline(now);
    // The ask for what is below fails: the batch is an error, nothing is
    // linked at the base, the run is not stalled, and no link is made
    // without the gap it must declare.
    let refusing = Arc::new(ListRefused {
        inner: inner.clone(),
        asked: AtomicUsize::new(0),
        nth: 2,
        not_listed: false,
    });
    let backup: Arc<dyn Blobs> = refusing.clone();
    let shipper = shipper_of(&cluster, &backup);
    assert!(shipper.ship_batch(now, 100).await.is_err());
    assert!(inner.get(&timeline.link(at)).await.is_err(), "no link made");
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.stalled, None);
    // Asked again, it is answered, and the link declares what lies between.
    let batch = shipper.ship_batch(now, 100).await.unwrap();
    assert!(
        matches!(batch, Batch::Shipped { stalled: None, .. }),
        "{batch:?}"
    );
    let made = links(&inner, &timeline).await;
    let first = &made[&at].header;
    assert_eq!(first.before, None);
    assert_eq!(first.gap, Some(link::Gap { after: shipped }));
    assert_eq!(
        first.gap.unwrap().lost(at),
        Some((LogPosition(6), LogPosition(7)))
    );
    // Links above it declare nothing; those below are as they were.
    assert!(made
        .range(..=shipped)
        .all(|(_, link)| link.header.gap.is_none()));
}

#[tokio::test]
async fn a_store_that_cannot_say_what_is_below_stops_this_node_and_no_link_is_made_without_the_gap()
{
    let (cluster, writer) = written().await;
    let (inner, _shipped, at) = a_run_started_again_over_two_positions(&cluster, &writer).await;
    let now = cluster.committed().await.incarnation;
    let timeline = shipper_of(&cluster, &inner).timeline(now);
    let backup: Arc<dyn Blobs> = Arc::new(ListRefused {
        inner: inner.clone(),
        asked: AtomicUsize::new(0),
        nth: 2,
        not_listed: true,
    });
    let shipper = shipper_of(&cluster, &backup);
    match shipper.ship_batch(now, 100).await.unwrap() {
        Batch::Stopped {
            through: None,
            why: Stall::NotListed { .. },
        } => {}
        other => panic!("{other:?}"),
    }
    assert!(inner.get(&timeline.link(at)).await.is_err(), "no link made");
    // This node's verdict, not the run's.
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.stalled, None);
}

#[tokio::test]
async fn a_run_with_no_link_below_it_declares_no_gap_and_is_version_1() {
    let (cluster, _writer) = written().await;
    begun(&cluster).await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    ship(&shipper, &cluster, 100).await;
    let now = cluster.committed().await.incarnation;
    let timeline = shipper.timeline(now);
    let made = links(&backup, &timeline).await;
    assert!(!made.is_empty());
    assert!(made.values().all(|link| link.header.gap.is_none()));
    for position in made.keys() {
        let bytes = backup.get(&timeline.link(*position)).await.unwrap();
        assert_eq!(bytes[4..6], 1u16.to_le_bytes(), "{position:?}");
    }
}

#[tokio::test]
async fn the_newest_link_below_a_position_is_found_among_strays_pages_and_gaps() {
    let (cluster, _writer) = written().await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let timeline = shipper.timeline(cluster.committed().await.incarnation);
    let put = |at: u64| {
        let (backup, key) = (backup.clone(), timeline.link(LogPosition(at)));
        async move { backup.put(&key, Bytes::from_static(b"link")).await.unwrap() }
    };
    let below = |at: u64| shipper.newest_link_below(&timeline, LogPosition(at));
    assert_eq!(below(100).await.unwrap(), None, "no link at all");
    for at in [1, 2, 3, 17, 18, 40, 41, 200] {
        put(at).await;
    }
    // Files among the links that are not a link's key: more than a page of
    // them between 41 and 200, and one before the first.
    let links = format!("{}links/", timeline.prefix());
    for stray in 0..40 {
        let key = format!("{links}{:020}.tmp{stray}", 100 + stray);
        backup.put(&key, Bytes::from_static(b"x")).await.unwrap();
    }
    backup
        .put(&format!("{links}README"), Bytes::from_static(b"x"))
        .await
        .unwrap();
    for (position, newest) in [
        (201, Some(200)),
        (200, Some(41)),
        (100, Some(41)),
        (42, Some(41)),
        (41, Some(40)),
        (40, Some(18)),
        (18, Some(17)),
        (17, Some(3)),
        (4, Some(3)),
        (3, Some(2)),
        (2, Some(1)),
        (1, None),
        (0, None),
    ] {
        assert_eq!(
            below(position).await.unwrap(),
            newest.map(LogPosition),
            "below {position}"
        );
    }
}

/// A store that lists as one on local disk does: the files after a key, any
/// `limit` of them, in no order (here the worst: the greatest, greatest
/// first).
#[derive(Debug)]
struct Unordered(Arc<dyn Blobs>);

#[async_trait]
impl Blobs for Unordered {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.0.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.0.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        let mut all = self.0.list_from(prefix, after, usize::MAX).await?;
        all.reverse();
        all.truncate(limit);
        Ok(all)
    }
    fn lists_from_in_key_order(&self) -> bool {
        false
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.0.delete(key).await
    }
}

#[tokio::test]
async fn the_newest_link_below_a_position_is_found_on_a_store_that_lists_in_no_order() {
    let (cluster, _writer) = written().await;
    let inner = a_backup();
    let unordered: Arc<dyn Blobs> = Arc::new(Unordered(inner.clone()));
    let shipper = shipper_of(&cluster, &unordered);
    let timeline = shipper.timeline(cluster.committed().await.incarnation);
    // More links than a page, so that a page of any of them is not the least.
    for at in [1, 2, 3].into_iter().chain(20..=60).chain([200]) {
        inner
            .put(&timeline.link(LogPosition(at)), Bytes::from_static(b"link"))
            .await
            .unwrap();
    }
    for (position, newest) in [
        (201, Some(200)),
        (100, Some(60)),
        (41, Some(40)),
        (21, Some(20)),
        (20, Some(3)),
        (4, Some(3)),
        (2, Some(1)),
        (1, None),
    ] {
        assert_eq!(
            shipper
                .newest_link_below(&timeline, LogPosition(position))
                .await
                .unwrap(),
            newest.map(LogPosition),
            "below {position}"
        );
    }
}

/// A backup store that deletes `victim` just before its `nth` request to
/// list from a key: a link gone between two asks.
#[derive(Debug)]
struct Vanishing {
    inner: Arc<dyn Blobs>,
    asked: AtomicUsize,
    nth: usize,
    victim: String,
}

#[async_trait]
impl Blobs for Vanishing {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        if self.asked.fetch_add(1, Ordering::SeqCst) == self.nth {
            self.inner.delete(&self.victim).await?;
        }
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn links_that_change_while_the_newest_below_is_looked_for_are_an_error_not_an_answer() {
    let (cluster, _writer) = written().await;
    let inner = a_backup();
    let timeline = shipper_of(&cluster, &inner).timeline(cluster.committed().await.incarnation);
    for at in [1, 8] {
        inner
            .put(&timeline.link(LogPosition(at)), Bytes::from_static(b"link"))
            .await
            .unwrap();
    }
    // Looking below 10: 1 is the first; the link at 8 is seen by the third
    // ask and gone by the fourth.
    let vanishing: Arc<dyn Blobs> = Arc::new(Vanishing {
        inner: inner.clone(),
        asked: AtomicUsize::new(0),
        nth: 3,
        victim: timeline.link(LogPosition(8)),
    });
    let shipper = shipper_of(&cluster, &vanishing);
    let looked = shipper.newest_link_below(&timeline, LogPosition(10)).await;
    assert!(
        matches!(&looked, Err(StorageError::Blob { .. })),
        "{looked:?}"
    );
    // Asked again with the links as they are, it is answered.
    let looked = shipper.newest_link_below(&timeline, LogPosition(10)).await;
    assert_eq!(looked.unwrap(), Some(LogPosition(1)));
}

#[tokio::test]
async fn a_stall_names_a_lost_head_only_where_a_log_or_a_checkpoint_is_what_is_missing() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let shipper = shipper_of(&cluster, &a_backup());
    let said = |key: &str| format!("{key} is committed and not in the primary store");
    let checkpoint = base.checkpoint.0.clone();
    let after = rows_after(&cluster, &base).await;
    let log = after[0].head.0.clone();
    assert_eq!(
        shipper.missing_head_in(&said(&checkpoint)),
        Some(base.checkpoint_at)
    );
    assert_eq!(
        shipper.missing_head_in(&said(&log)),
        Some(after[0].position)
    );
    // A file a checkpoint needs is missing for other reasons.
    let segment = checkpoint
        .replace("/manifest/", "/segment/")
        .replace(".manifest", ".segment");
    assert_eq!(shipper.missing_head_in(&said(&segment)), None);
    let vectors = segment
        .replace("/segment/", "/vectors/")
        .replace(".segment", ".vectors");
    assert_eq!(shipper.missing_head_in(&said(&vectors)), None);
    // Another partition's, another stall, and no stall.
    let other = log.replacen("/0/", "/7/", 1);
    assert_eq!(shipper.missing_head_in(&said(&other)), None);
    assert_eq!(
        shipper.missing_head_in("fork: the link at position 3"),
        None
    );
    assert_eq!(shipper.missing_head_in(""), None);
}

#[tokio::test]
async fn a_link_past_the_committed_position_stalls_a_run_on_its_first_batch_naming_t8() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let committed = cluster.committed().await;
    // The link of a commit past what the coordinator says is committed,
    // as after it was put back to an older state of its own.
    let past = LogPosition(committed.log_position.0 + 1);
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let at = shipper.timeline(committed.incarnation).link(past);
    backup
        .put(&at, Bytes::from_static(b"a link"))
        .await
        .unwrap();
    match ship(&shipper, &cluster, 100).await {
        Batch::Shipped {
            through: None,
            stalled: Some(stall),
        } => {
            assert_eq!(
                stall,
                Stall::StoreAhead {
                    key: at.clone(),
                    committed: committed.log_position
                }
            );
            assert!(stall.to_string().contains("T8"), "{stall}");
        }
        other => panic!("{other:?}"),
    }
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert!(shipping.stalled.unwrap().contains("T8"));
    assert!(backup
        .get(&shipper.timeline(committed.incarnation).link(base.position))
        .await
        .is_err());

    // Anything at all past it, a link by its name or not.
    let (cluster, _writer) = written().await;
    begun(&cluster).await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let now = cluster.committed().await;
    let stray = format!("{}links/zz", shipper.timeline(now.incarnation).prefix());
    backup.put(&stray, Bytes::from_static(b"?")).await.unwrap();
    let stalled = Stall::StoreAhead {
        key: stray,
        committed: now.log_position,
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: None,
            stalled: Some(stalled)
        }
    );
}

#[tokio::test]
async fn a_link_at_the_committed_position_or_committed_since_it_was_read_is_not_past_it() {
    // At the committed position: shipped already, and not past it.
    let (cluster, _writer) = written().await;
    begun(&cluster).await;
    let committed = cluster.committed().await.log_position;
    let there = link_at(&cluster, committed).await;
    let backup = a_backup();
    put_link(&backup, &there.header, there.frame.as_deref()).await;
    let shipper = shipper_of(&cluster, &backup);
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(committed),
            stalled: None
        }
    );
    // Committed after the position was first read: read again before the
    // link is taken for one past it.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let committed = cluster.committed().await.log_position;
    let there = link_at(&cluster, committed).await;
    let backup = a_backup();
    put_link(&backup, &there.header, there.frame.as_deref()).await;
    let (shipper, rows) = shipper_over_rows(&cluster, &backup);
    *rows.committed_once.lock().unwrap() = Some(base.position);
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(committed),
            stalled: None
        }
    );
}

#[tokio::test]
async fn a_store_that_cannot_say_what_is_past_a_key_stops_this_node_and_leaves_the_run_unstalled() {
    let (cluster, _writer) = written().await;
    begun(&cluster).await;
    #[derive(Debug)]
    struct Unlisting(Arc<dyn Blobs>);
    #[async_trait]
    impl Blobs for Unlisting {
        async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
            self.0.put(key, bytes).await
        }
        async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
            self.0.get(key).await
        }
        async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
            self.0.list(prefix).await
        }
        async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
            self.0.delete(key).await
        }
    }
    let backup: Arc<dyn Blobs> = Arc::new(Unlisting(a_backup()));
    let shipper = shipper_of(&cluster, &backup);
    match ship(&shipper, &cluster, 100).await {
        Batch::Stopped {
            through: None,
            why: Stall::NotListed { .. },
        } => {}
        other => panic!("{other:?}"),
    }
    // This node's verdict, not the run's: the run is not stalled.
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.stalled, None);
}

#[tokio::test]
async fn after_a_handover_a_run_is_shipped_again_from_what_was_noted_its_links_found_the_same() {
    // The old node ships the whole run, and notes none of it: its notes
    // lost, as when it lost its hold.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    let (old, unnoting) = shipper_over_rows(&cluster, &backup);
    unnoting.unnoted.store(true, Ordering::SeqCst);
    let committed = cluster.committed().await;
    ship(&old, &cluster, 100).await;
    let shipped = links(&backup, &old.timeline(committed.incarnation)).await;
    assert_eq!(shipped.keys().next_back(), Some(&committed.log_position));
    // The new node's shipper: nothing past the committed position, so no
    // stall; the base and every link after it shipped again, found there
    // and the same.
    let new = shipper_of(&cluster, &backup);
    assert_eq!(
        ship(&new, &cluster, 100).await,
        Batch::Shipped {
            through: Some(committed.log_position),
            stalled: None
        }
    );
    let again = links(&backup, &new.timeline(committed.incarnation)).await;
    assert_eq!(again, shipped);
    assert!(again.contains_key(&base.position));
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(
        (shipping.shipped, shipping.stalled),
        (Some(committed.log_position), None)
    );
}

/// A backup store that refuses, before sending anything, to create the
/// link at one position, as a store too small for it does.
#[derive(Debug)]
struct RefusingAt {
    inner: Arc<dyn Blobs>,
    at: String,
}

#[async_trait]
impl Blobs for RefusingAt {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        if key.ends_with(&self.at) {
            return Err(StorageError::NotCreated {
                key: key.into(),
                reason: "too large for this store".into(),
            });
        }
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_node_stopped_by_its_own_store_notes_what_it_shipped_first() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let next = LogPosition(base.position.0 + 1);
    let refused = LogPosition(base.position.0 + 2);
    let backup: Arc<dyn Blobs> = Arc::new(RefusingAt {
        inner: a_backup(),
        at: format!("{:020}.link", refused.0),
    });
    let shipper = shipper_of(&cluster, &backup);
    match ship(&shipper, &cluster, 100).await {
        Batch::Stopped {
            through,
            why: Stall::NotCreated { position, .. },
        } => {
            assert_eq!((through, position), (Some(next), refused));
        }
        other => panic!("{other:?}"),
    }
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!((shipping.shipped, shipping.stalled), (Some(next), None));
}

/// `frame` made to say it is of a format version past any this release
/// reads, its checksum made again so that only its version is new.
fn of_a_newer_format(frame: &[u8]) -> Bytes {
    let mut newer = frame.to_vec();
    // Past the newest this release reads, whatever format it was written in.
    let version = vellev_storage::format::FORMAT_VERSION + 1;
    newer[5..7].copy_from_slice(&version.to_le_bytes());
    let mut crc = crc32fast::Hasher::new();
    crc.update(&newer[4..15]);
    crc.update(&newer[19..]);
    newer[15..19].copy_from_slice(&crc.finalize().to_le_bytes());
    Bytes::from(newer)
}

/// `link` made to say it is of a link version past any this release reads.
fn of_a_newer_link(link: &[u8]) -> Bytes {
    let mut newer = link.to_vec();
    let version = link::LINK_VERSION + 1;
    newer[4..6].copy_from_slice(&version.to_le_bytes());
    Bytes::from(newer)
}

#[tokio::test]
async fn a_head_or_a_link_of_a_newer_version_stops_this_node_and_leaves_the_run_unstalled() {
    for newer in ["head", "shipped link", "link there"] {
        let (cluster, _writer) = written().await;
        let base = begun(&cluster).await;
        let backup = a_backup();
        let shipper = shipper_of(&cluster, &backup);
        let now = cluster.committed().await.incarnation;
        let timeline = shipper.timeline(now);
        let after = rows_after(&cluster, &base).await;
        let key = match newer {
            // A head written by a newer release, after a rollback.
            "head" => {
                let frame = cluster.blobs.get(&after[0].head.0).await.unwrap();
                cluster
                    .blobs
                    .put(&after[0].head.0, of_a_newer_format(&frame))
                    .await
                    .unwrap();
                after[0].head.0.clone()
            }
            // The link of what was shipped, rewritten as by a newer release.
            "shipped link" => {
                ship(&shipper, &cluster, 1).await;
                let at = timeline.link(base.position);
                let link = backup.get(&at).await.unwrap();
                backup.put(&at, of_a_newer_link(&link)).await.unwrap();
                at
            }
            // A link a newer release created where this one would.
            _ => {
                let there = link_at(&cluster, base.position).await;
                let at = timeline.link(base.position);
                let link = link::encode(&there.header, there.frame.as_deref()).unwrap();
                backup.put(&at, of_a_newer_link(&link)).await.unwrap();
                at
            }
        };
        let shipper = shipper_of(&cluster, &backup);
        match ship(&shipper, &cluster, 100).await {
            Batch::Stopped {
                why: Stall::NewerVersion { key: found, .. },
                ..
            } => assert_eq!(found, key, "{newer}"),
            other => panic!("{newer}: {other:?}"),
        }
        let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
        assert_eq!(shipping.stalled, None, "{newer}");
    }
}

#[tokio::test]
async fn a_head_missing_from_the_primary_stalls_the_run_and_a_node_whose_cache_lost_it_reads_on() {
    // Missing from the primary store itself: the run's stall, so that a
    // file lost to every node is seen as such.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let after = rows_after(&cluster, &base).await;
    cluster.blobs.delete(&after[0].head.0).await.unwrap();
    let shipper = shipper_of(&cluster, &a_backup());
    let missing = Stall::PrimaryMissing {
        key: after[0].head.0.clone(),
    };
    let stalled = Batch::Shipped {
        through: Some(base.position),
        stalled: Some(missing.clone()),
    };
    assert_eq!(ship(&shipper, &cluster, 100).await, stalled);
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.stalled, Some(missing.to_string()));
    // A node whose cache of the primary has lost its copy, from its own
    // disk: it reads the file from the store, and ships.
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let dir = tempfile::tempdir().unwrap();
    let cached = Arc::new(CachedBlobs::new(cluster.blobs.clone(), dir.path()));
    let after = rows_after(&cluster, &base).await;
    cached.get(&after[0].head.0).await.unwrap();
    std::fs::remove_dir_all(dir.path()).unwrap();
    std::fs::create_dir_all(dir.path()).unwrap();
    let primary: Arc<dyn Blobs> = cached;
    let shipper = Shipper::new(
        primary,
        a_backup(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    let committed = cluster.committed().await.log_position;
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(committed),
            stalled: None
        }
    );
}

/// A store that counts the puts of each key, as one billed by the request
/// does.
#[derive(Debug)]
struct Counting {
    inner: Arc<dyn Blobs>,
    puts: std::sync::Mutex<BTreeMap<String, usize>>,
}

impl Counting {
    fn counted(&self, key: &str) {
        *self.puts.lock().unwrap().entry(key.into()).or_default() += 1;
    }
}

#[async_trait]
impl Blobs for Counting {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.counted(key);
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.counted(key);
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// DW-692: a checkpoint lists every segment there is, so a run that copied
/// a file for one checkpoint copied it again for each after, and a store
/// billed by the request was paid for the same bytes at every flush.
#[tokio::test]
async fn a_file_a_run_has_copied_is_not_copied_again_for_the_next_checkpoint() {
    let (cluster, writer) = written().await;
    begun(&cluster).await;
    let inner = a_backup();
    let counting = Arc::new(Counting {
        inner: inner.clone(),
        puts: Default::default(),
    });
    let backup: Arc<dyn Blobs> = counting.clone();
    let shipper = shipper_of(&cluster, &backup);
    for round in 5..8u8 {
        writer
            .commit(vec![upsert("notes", round, i64::from(round))])
            .await
            .unwrap();
        writer.flush().await.unwrap();
        ship(&shipper, &cluster, 100).await;
    }
    let puts = counting.puts.lock().unwrap().clone();
    let files: Vec<_> = puts
        .iter()
        .filter(|(key, _)| key.contains("/files/"))
        .collect();
    assert!(files.len() >= 3, "each flush made a file: {files:?}");
    let again: Vec<_> = files.iter().filter(|(_, times)| **times > 1).collect();
    assert!(again.is_empty(), "copied more than once: {again:?}");
    // Each checkpoint's link still names its files, each there, of its size.
    let now = cluster.committed().await.incarnation;
    let timeline = shipper.timeline(now);
    let mut listed = 0;
    for link in links(&inner, &timeline).await.values() {
        for needed in &link.header.files {
            let held = inner.get(&timeline.file(&needed.key)).await.unwrap();
            assert_eq!(held.len() as u64, needed.size, "{}", needed.key);
            listed += 1;
        }
    }
    assert!(listed >= 3, "the links name the files they need");
}

/// DW-692: a checkpoint file is read as a frame as it is copied, so that a
/// link is never made over one that does not hold together: the run
/// stalls on it, and what had been copied of it is not left in the backup
/// store.
#[tokio::test]
async fn a_checkpoint_file_that_is_not_a_whole_frame_is_never_linked_over() {
    for damage in ["flipped", "truncated", "version"] {
        let (cluster, writer) = written().await;
        let base = begun(&cluster).await;
        let before = cluster.blobs.list("").await.unwrap();
        writer.commit(vec![upsert("notes", 5, 5)]).await.unwrap();
        writer.flush().await.unwrap();
        let fresh: Vec<_> = cluster
            .blobs
            .list("")
            .await
            .unwrap()
            .into_iter()
            .map(|file| file.key)
            .filter(|key| key.contains("/segment/"))
            .filter(|key| !before.iter().any(|file| &file.key == key))
            .collect();
        assert_eq!(fresh.len(), 1, "the flush wrote one segment: {fresh:?}");
        let key = &fresh[0];
        let bytes = cluster.blobs.get(key).await.unwrap();
        let damaged = match damage {
            "flipped" => {
                let mut bytes = bytes.to_vec();
                let last = bytes.len() - 1;
                bytes[last] ^= 0xff;
                Bytes::from(bytes)
            }
            // Read before the sum, it would say a newer release wrote it.
            "version" => {
                let mut bytes = bytes.to_vec();
                bytes[5] = 0xff;
                Bytes::from(bytes)
            }
            _ => bytes.slice(..bytes.len() - 1),
        };
        cluster.blobs.put(key, damaged).await.unwrap();

        let backup = a_backup();
        let shipper = shipper_of(&cluster, &backup);
        let corrupt = || vellev_storage::shipper::stalls_taken()[4];
        let counted = corrupt();
        let batch = ship(&shipper, &cluster, 100).await;
        assert!(corrupt() > counted, "{damage}: the stall is counted");
        match &batch {
            Batch::Shipped {
                stalled: Some(Stall::Corrupt { key: named, .. }),
                ..
            } => assert_eq!(named, key, "{damage}"),
            other => panic!("{damage}: {other:?}"),
        }
        let now = cluster.committed().await.incarnation;
        let timeline = shipper.timeline(now);
        let committed = cluster.committed().await.log_position;
        assert!(
            !links(&backup, &timeline).await.contains_key(&committed),
            "{damage}: no link is made over the corrupt file"
        );
        assert_eq!(
            backup.list(&timeline.file(key)).await.unwrap(),
            [],
            "{damage}: nothing of it is left in the backup store"
        );
        let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
        assert!(shipping.stalled.is_some(), "{damage}: the run is stalled");
        assert_eq!(
            ship(&shipper, &cluster, 100).await,
            Batch::Idle(Idle::Stalled(shipping.stalled.unwrap())),
            "{damage}: it ships no more"
        );
        drop(base);
    }
}

// ---- Beginning shipping (DW-668): the hold, then a base, recorded --------

async fn begin(shipper: &Shipper, cluster: &Cluster) -> Begin {
    let now = cluster.committed().await.incarnation;
    shipper.begin(now).await.unwrap()
}

#[tokio::test]
async fn beginning_holds_the_rows_then_bases_at_the_newest_checkpoint_and_the_run_ships_on_from_it()
{
    let (cluster, _writer) = written().await;
    let (at, checkpoint) = newest_checkpoint(&cluster).await;
    let shipper = shipper_of(&cluster, &a_backup());
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!((shipping.hold_from, shipping.base.clone()), (None, None));

    let begun = begin(&shipper, &cluster).await;
    let base = ShipBase {
        position: at,
        checkpoint,
        checkpoint_at: at,
    };
    assert_eq!(begun, Begin::Based(base.clone()));
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.base, Some(base.clone()));
    assert_eq!(shipping.cap, Some(at), "held at the checkpoint found");
    assert!(shipping.hold_from.is_some_and(|from| from <= at));

    // And the run ships from it, to a chain a restore can walk.
    let committed = cluster.committed().await;
    let batch = ship(&shipper, &cluster, 100).await;
    assert_eq!(
        batch,
        Batch::Shipped {
            through: Some(committed.log_position),
            stalled: None
        }
    );
}

#[tokio::test]
async fn beginning_again_or_from_two_shippers_at_once_gives_the_one_base() {
    let (cluster, _writer) = written().await;
    let (one, other) = (
        shipper_of(&cluster, &a_backup()),
        shipper_of(&cluster, &a_backup()),
    );
    let now = cluster.committed().await.incarnation;
    let (a, b) = tokio::join!(one.begin(now), other.begin(now));
    let (a, b) = (a.unwrap(), b.unwrap());
    let based = |begun: &Begin| match begun {
        Begin::Based(base) | Begin::Already(base) => base.clone(),
        other => panic!("{other:?}"),
    };
    assert_eq!(based(&a), based(&b), "{a:?} {b:?}");
    let again = begin(&one, &cluster).await;
    assert_eq!(again, Begin::Already(based(&a)));
}

#[tokio::test]
async fn a_partition_with_no_checkpoint_is_held_and_waits_for_a_flush() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    let shipper = shipper_of(&cluster, &a_backup());
    assert_eq!(begin(&shipper, &cluster).await, Begin::NeedsFlush);
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.base, None);
    assert_eq!(
        shipping.cap,
        Some(LogPosition(0)),
        "held with no checkpoint"
    );
    assert!(shipping.hold_from.is_some());

    writer.flush().await.unwrap();
    let begun = begin(&shipper, &cluster).await;
    let (at, _) = newest_checkpoint(&cluster).await;
    assert!(
        matches!(&begun, Begin::Based(base) if base.checkpoint_at == at),
        "{begun:?}"
    );
}

#[tokio::test]
async fn a_checkpoint_whose_manifest_is_gone_is_skipped_but_one_that_cannot_be_read_ends_the_attempt(
) {
    let (cluster, writer) = written().await;
    let (first_at, first) = newest_checkpoint(&cluster).await;
    // Held at the first checkpoint, then a newer one is made.
    let holder = shipper_of(&cluster, &a_backup());
    let now = cluster.committed().await.incarnation;
    cluster
        .coordinator
        .hold_for_shipping(&cluster.key, now, first_at)
        .await
        .unwrap();
    writer.commit(vec![upsert("notes", 5, 5)]).await.unwrap();
    writer.flush().await.unwrap();
    let (second_at, second) = newest_checkpoint(&cluster).await;
    assert!(second_at > first_at);

    // The newer manifest cannot be read: the attempt ends, nothing based.
    let unreadable: Arc<dyn Blobs> = Arc::new(Unreadable {
        inner: cluster.blobs.clone(),
        failing: Box::leak(second.0.clone().into_boxed_str()),
    });
    let failing = Shipper::new(
        unreadable,
        a_backup(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    let failed = failing.begin(now).await;
    assert!(
        matches!(failed, Err(StorageError::Blob { .. })),
        "{failed:?}"
    );
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.base, None, "no base recorded on a failed read");
    assert_eq!(
        shipping.cap,
        Some(first_at),
        "held at the newest checkpoint when it began, though no base was recorded"
    );

    // Gone, as a clean deletes it: the one before is used.
    cluster.blobs.delete(&second.0).await.unwrap();
    let begun = holder.begin(now).await.unwrap();
    assert_eq!(
        begun,
        Begin::Based(ShipBase {
            position: first_at,
            checkpoint: first,
            checkpoint_at: first_at,
        })
    );
}

#[tokio::test]
async fn a_run_that_replays_logs_starts_at_the_first_it_replays() {
    let manifest = |replay: Vec<String>, replay_after: u64| vellev_storage::format::Manifest {
        position: LogPosition(20),
        prev: None,
        next_collection_id: 1,
        collections: vec![],
        left_out: Vec::new(),
        segments: vec![],
        replay,
        replay_after: LogPosition(replay_after),
        answered: vec![],
    };
    assert_eq!(replay_start(&manifest(vec![], 0)), LogPosition(20));
    assert!(replay_in_place(&manifest(vec![], 0)));
    // Replaying 15 to 19 before a checkpoint at 20: in place; one short or
    // one over, or at the end of the positions, not.
    let logs = |n: usize| (0..n).map(|n| format!("log{n}")).collect::<Vec<_>>();
    assert!(replay_in_place(&manifest(logs(5), 14)));
    assert!(!replay_in_place(&manifest(logs(4), 14)));
    assert!(!replay_in_place(&manifest(logs(6), 14)));
    assert!(!replay_in_place(&manifest(logs(2), u64::MAX)));
    assert_eq!(
        replay_start(&manifest(logs(2), u64::MAX)),
        LogPosition(u64::MAX)
    );
    assert_eq!(
        replay_start(&manifest(vec!["a".into(), "b".into()], 14)),
        LogPosition(15)
    );
}

#[tokio::test]
async fn a_partition_of_another_incarnation_is_left_alone() {
    let (cluster, _writer) = written().await;
    let shipper = shipper_of(&cluster, &a_backup());
    let now = cluster.committed().await.incarnation;
    let other = vellev_storage::coordinator::Incarnation(now.0 + 1);
    let begun = shipper.begin(other).await.unwrap();
    assert_eq!(begun, Begin::Idle(Idle::OtherIncarnation));
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.hold_from, None, "nothing taken");
}

/// A store that serves each file once and refuses it after, for the keys
/// containing `of`.
#[derive(Debug)]
struct ReadOnce {
    inner: Arc<dyn Blobs>,
    of: &'static str,
    read: std::sync::Mutex<std::collections::HashSet<String>>,
}

#[async_trait]
impl Blobs for ReadOnce {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.contains(self.of) && !self.read.lock().unwrap().insert(key.to_string()) {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "the store could not be reached".into(),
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
async fn the_hold_is_taken_at_the_newest_checkpoint_before_a_base_is_chosen() {
    let (cluster, _writer) = written().await;
    let (at, _) = newest_checkpoint(&cluster).await;
    let primary: Arc<dyn Blobs> = Arc::new(ReadOnce {
        inner: cluster.blobs.clone(),
        of: "/manifest/",
        read: Default::default(),
    });
    let shipper = Shipper::new(
        primary,
        a_backup(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    let now = cluster.committed().await.incarnation;
    let failed = shipper.begin(now).await;
    assert!(
        matches!(failed, Err(StorageError::Blob { .. })),
        "{failed:?}"
    );
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(shipping.base, None);
    assert_eq!(
        shipping.cap,
        Some(at),
        "held where the head's walk found it"
    );
    assert!(shipping.hold_from.is_some());
}

/// A break past a run's base: the batch that reaches it ships up to it and
/// stalls, whichever of the run's batches that is (DW-1139).
#[tokio::test]
async fn each_batch_of_a_run_is_held_to_the_breaks() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let now = cluster.committed().await.incarnation;
    let made = Break {
        after: base.position,
        before: LogPosition(base.position.0 + 100),
    };
    breaks::put(&backup, &shipper.timeline(now), made)
        .await
        .unwrap();
    ship(&shipper, &cluster, 1).await;
    ship(&shipper, &cluster, 100).await;
    let run = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    let why = run.stalled.expect("stalled");
    assert!(why.starts_with("break: "), "{why}");
    assert_eq!(run.shipped, Some(base.position));
    let linked = links(&backup, &shipper.timeline(now)).await;
    assert_eq!(
        linked.keys().copied().collect::<Vec<_>>(),
        vec![base.position]
    );
}

/// A run this shipper has shipped, then based again inside a break: nothing
/// of it is shipped, however long ago the run was said to have shipped none
/// or some (DW-1139).
#[tokio::test]
async fn a_run_based_again_into_a_break_is_not_shipped() {
    let (cluster, writer) = written().await;
    begun(&cluster).await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    ship(&shipper, &cluster, 100).await;
    let shipped = cluster.committed().await.log_position;
    writer.commit(vec![upsert("notes", 7, 7)]).await.unwrap();
    writer.flush().await.unwrap();
    let now = cluster.committed().await.incarnation;
    let (at, checkpoint) = newest_checkpoint(&cluster).await;
    let made = Break {
        after: shipped,
        before: LogPosition(at.0 + 5),
    };
    breaks::put(&backup, &shipper.timeline(now), made)
        .await
        .unwrap();
    let raised = ShipBase {
        position: at,
        checkpoint,
        checkpoint_at: at,
    };
    cluster
        .coordinator
        .record_base(&cluster.key, now, &raised)
        .await
        .unwrap();
    ship(&shipper, &cluster, 100).await;
    let run = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    let why = run.stalled.expect("stalled");
    assert!(why.starts_with("break: "), "{why}");
    assert_eq!(run.shipped, None);
    let linked = links(&backup, &shipper.timeline(now)).await;
    assert!(!linked.contains_key(&at), "{:?}", linked.keys());
}

/// A batch that meets a break part-way records what it shipped before it, in
/// one step with the stall (DW-1139).
#[tokio::test]
async fn a_batch_that_meets_a_break_part_way_records_what_it_shipped() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    let now = cluster.committed().await.incarnation;
    let made = Break {
        after: base.position,
        before: LogPosition(base.position.0 + 100),
    };
    breaks::put(&backup, &shipper.timeline(now), made)
        .await
        .unwrap();
    let stall = Stall::InBreak {
        position: LogPosition(base.position.0 + 1),
        after: made.after,
        before: made.before,
    };
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(base.position),
            stalled: Some(stall)
        }
    );
    let run = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(run.shipped, Some(base.position));
    assert!(run.stalled.is_some());
}

/// A backup store that refuses to list under `breaks/`, as `not_listed`
/// says, and answers every other request.
#[derive(Debug)]
struct BreaksRefused {
    inner: Arc<dyn Blobs>,
    not_listed: bool,
}

#[async_trait]
impl Blobs for BreaksRefused {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        if !prefix.ends_with("breaks/") {
            return self.inner.list_from(prefix, after, limit).await;
        }
        Err(match self.not_listed {
            true => StorageError::NotListed {
                prefix: prefix.into(),
                reason: "this store does not list from a key".into(),
            },
            false => StorageError::Blob {
                key: prefix.into(),
                source: "the listing failed".into(),
            },
        })
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// The ask for a first break fails: the batch is an error with nothing
/// linked, not a run of a timeline with no break (DW-1139).
#[tokio::test]
async fn a_failed_ask_for_a_break_is_not_read_as_none() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let inner = a_backup();
    let refusing: Arc<dyn Blobs> = Arc::new(BreaksRefused {
        inner: inner.clone(),
        not_listed: false,
    });
    let shipper = shipper_of(&cluster, &refusing);
    let now = cluster.committed().await.incarnation;
    assert!(shipper.ship_batch(now, 100).await.is_err());
    let at = shipper.timeline(now).link(base.position);
    assert!(inner.get(&at).await.is_err(), "no link made");
    let run = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(run.stalled, None);
}

/// A store that cannot list from a key, met at the ask for a first break:
/// this node's verdict, so it stops, with the run not stalled and nothing
/// linked (DW-1139).
#[tokio::test]
async fn a_store_that_cannot_say_whether_there_is_a_break_stops_this_node() {
    let (cluster, _writer) = written().await;
    let base = begun(&cluster).await;
    let inner = a_backup();
    let refusing: Arc<dyn Blobs> = Arc::new(BreaksRefused {
        inner: inner.clone(),
        not_listed: true,
    });
    let shipper = shipper_of(&cluster, &refusing);
    let now = cluster.committed().await.incarnation;
    match shipper.ship_batch(now, 100).await.unwrap() {
        Batch::Stopped {
            through: None,
            why: Stall::NotListed { .. },
        } => {}
        other => panic!("{other:?}"),
    }
    let at = shipper.timeline(now).link(base.position);
    assert!(inner.get(&at).await.is_err(), "no link made");
    let run = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    assert_eq!(run.stalled, None);
}

/// A run that has shipped the commits at 4 and 5 of [`written`], with a
/// checkpoint committed at 6 after them, not yet shipped. The shipper's
/// first batch of the run has been made, so it does not ask again what the
/// backup store holds past what is committed.
///
/// With `lost`, the link at 5 is of another commit than the one the database
/// has at 5: the shipper noted 5 of a history the database has since left,
/// having been restored to an earlier time (to 4, say) and written on from
/// there, past 5, while the shipper ran (DW-1350). The test makes the state
/// that leaves, not the restore: its positions 4 and 5 are those of the
/// history the database has, and the link at 5 is of the history it lost.
async fn a_run_at_5_and_a_checkpoint_at_6(
    lost: bool,
) -> (Cluster, Arc<dyn Blobs>, Shipper, Timeline) {
    let (cluster, writer) = written().await;
    begun(&cluster).await;
    writer.flush().await.unwrap();
    let backup = a_backup();
    let shipper = shipper_of(&cluster, &backup);
    ship(&shipper, &cluster, 1).await;
    let shipped = ship(&shipper, &cluster, 2).await;
    assert_eq!(
        shipped,
        Batch::Shipped {
            through: Some(LogPosition(5)),
            stalled: None
        },
        "the run ships 4 and 5 and leaves the checkpoint at 6"
    );
    let now = cluster.committed().await.incarnation;
    let timeline = shipper.timeline(now);
    if lost {
        let link = links(&backup, &timeline)
            .await
            .remove(&LogPosition(5))
            .unwrap();
        // Another commit at 5, made by another writer: a log of the same
        // position and generation under another name, a moment before the
        // one the database has.
        let row = cluster
            .coordinator
            .commits_after(&cluster.key, now, LogPosition(4), 1)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(row.position, LogPosition(5));
        let other = Author {
            generation: link.header.generation,
            writer: uuid::Uuid::from_u128(0x10570),
        };
        let key = Layout(&cluster.key).log(LogPosition(5), &other);
        assert_ne!(
            key, row.head.0,
            "the link is of a commit the database lacks"
        );
        let header = Header {
            key,
            committed_at: link.header.committed_at - chrono::Duration::microseconds(1),
            ..link.header
        };
        backup.delete(&timeline.link(LogPosition(5))).await.unwrap();
        put_link(&backup, &header, link.frame.as_deref()).await;
    }
    (cluster, backup, shipper, timeline)
}

/// A checkpoint is linked on the link before it, which says only what the
/// commit before it was. Where that link is of a history the database has
/// left, the checkpoint is not linked on it, and the run stalls: a link on a
/// lost history would read as shipped, and the status as well (DW-1350).
#[tokio::test]
async fn a_checkpoint_is_not_linked_on_a_link_of_a_history_the_database_has_left() {
    let (cluster, backup, shipper, timeline) = a_run_at_5_and_a_checkpoint_at_6(true).await;
    let batch = ship(&shipper, &cluster, 100).await;
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    let linked = links(&backup, &timeline).await;
    assert!(
        !linked.contains_key(&LogPosition(6)),
        "no link is made at 6, on the link at 5 of another history: {batch:?}"
    );
    assert!(
        shipping
            .stalled
            .as_deref()
            .is_some_and(|why| why.starts_with("lost: the link at position 5")),
        "the run stalls at the checkpoint at 6, for the link at 5: {batch:?} {:?}",
        shipping.stalled
    );
    assert_eq!(shipping.shipped, Some(LogPosition(5)));

    // And a restart can tell where the histories parted: at 4, not at 5.
    let now = cluster.committed().await.incarnation;
    let committed = cluster.committed().await.log_position;
    let why = shipping.stalled.unwrap();
    let parted = shipper
        .parting(now, committed, shipping.shipped, &why)
        .await
        .unwrap()
        .expect("where the histories parted is told");
    assert_eq!(parted.shared, LogPosition(4), "parted below the lost link");
    assert_eq!(parted.newest, LogPosition(5));
}

/// The database has no commit at what the run says is shipped: its history
/// was restored past the position, or its row was forgotten by a node of a
/// release that kept rows from the commit after what was shipped. A
/// checkpoint is not linked on it, the run stalls in other words than for
/// another head, and a restart can still tell where the histories parted.
#[tokio::test]
async fn a_checkpoint_is_not_linked_on_a_commit_the_database_has_no_row_of() {
    let (cluster, writer) = written().await;
    begun(&cluster).await;
    writer.flush().await.unwrap();
    let backup = a_backup();
    let (shipper, rows) = shipper_over_rows(&cluster, &backup);
    ship(&shipper, &cluster, 1).await;
    ship(&shipper, &cluster, 2).await;
    rows.rows.lock().unwrap().insert(LogPosition(5), None);
    let batch = ship(&shipper, &cluster, 100).await;
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    let now = cluster.committed().await.incarnation;
    let timeline = shipper.timeline(now);
    let linked = links(&backup, &timeline).await;
    assert!(
        !linked.contains_key(&LogPosition(6)),
        "no link is made at 6, on a link the database has no commit of: {batch:?}"
    );
    let why = shipping.stalled.clone().unwrap_or_default();
    assert!(
        why.starts_with("lost: no commit at position 5"),
        "the run stalls for the missing commit, not for another head: {why:?}"
    );
    let committed = cluster.committed().await.log_position;
    let parted = shipper
        .parting(now, committed, shipping.shipped, &why)
        .await
        .unwrap()
        .expect("where the histories parted is told");
    assert_eq!(parted.shared, LogPosition(4));
}

/// The limit, pinned (DW-1350): a run whose row at what it shipped was
/// forgotten by a node of an earlier release, and the rows below it too,
/// stalls at its checkpoint for the missing commit, and a restart is refused,
/// as no row is kept to tell where the histories parted. The double gives no
/// row below the checkpoint, so the refusal is the one for no row kept.
#[tokio::test]
async fn a_run_whose_rows_an_earlier_release_forgot_stalls_and_is_refused_a_restart() {
    let (cluster, writer) = written().await;
    begun(&cluster).await;
    writer.flush().await.unwrap();
    let backup = a_backup();
    let (shipper, rows) = shipper_over_rows(&cluster, &backup);
    ship(&shipper, &cluster, 1).await;
    ship(&shipper, &cluster, 2).await;
    for at in 1..=5 {
        rows.rows.lock().unwrap().insert(LogPosition(at), None);
    }
    ship(&shipper, &cluster, 100).await;
    let shipping = cluster.coordinator.shipping(&cluster.key).await.unwrap();
    let why = shipping.stalled.clone().unwrap_or_default();
    assert!(
        why.starts_with("lost: no commit at position 5"),
        "the run stalls for the missing commit: {why:?}"
    );
    let now = cluster.committed().await.incarnation;
    let committed = cluster.committed().await.log_position;
    let refused = shipper
        .parting(now, committed, shipping.shipped, &why)
        .await
        .unwrap();
    let refused = refused.expect_err("no row is kept to tell where the histories parted");
    assert!(refused.contains("no commit row is kept"), "{refused}");
}

/// A run that sat idle past a restore window as short as can be, its
/// checkpoint next, is sound, and ships it: the row of what it shipped is
/// kept, whatever the window.
#[tokio::test]
async fn a_sound_run_idle_past_a_very_short_window_ships_the_checkpoint_next() {
    let (cluster, backup, shipper, timeline) = a_run_at_5_and_a_checkpoint_at_6(false).await;
    cluster.clock.advance(Duration::from_secs(60 * 60));
    let forgot = cluster
        .coordinator
        .forget_history(&cluster.key, Duration::ZERO)
        .await
        .unwrap();
    assert!(forgot >= 1, "forgot {forgot}");
    let now = cluster.committed().await.incarnation;
    let kept = cluster
        .coordinator
        .commits_after(&cluster.key, now, LogPosition(0), 100)
        .await
        .unwrap();
    let kept: Vec<u64> = kept.iter().map(|row| row.position.0).collect();
    assert_eq!(kept, [5, 6], "the row at 5, shipped, is kept");
    assert_eq!(
        ship(&shipper, &cluster, 100).await,
        Batch::Shipped {
            through: Some(LogPosition(6)),
            stalled: None
        },
        "the checkpoint is shipped"
    );
    let linked = links(&backup, &timeline).await;
    let before = linked[&LogPosition(6)].header.before.clone().unwrap();
    assert_eq!(before.position, LogPosition(5));
}

/// What must stay true beside it: a checkpoint after a sound run is linked on
/// the row before it, whether that is the position before it or, where a
/// restore's commit skipped positions, one further back.
#[tokio::test]
async fn a_checkpoint_after_a_sound_run_is_linked_on_the_commit_before_it_skips_or_not() {
    let (cluster, backup, shipper, timeline) = a_run_at_5_and_a_checkpoint_at_6(false).await;
    let shipped = ship(&shipper, &cluster, 100).await;
    assert_eq!(
        shipped,
        Batch::Shipped {
            through: Some(LogPosition(6)),
            stalled: None
        },
        "the checkpoint at 6 is shipped"
    );
    let linked = links(&backup, &timeline).await;
    let before = linked[&LogPosition(6)].header.before.clone().unwrap();
    assert_eq!(before.position, LogPosition(5));
    assert_eq!(before.sum, linked[&LogPosition(5)].header.sum);

    // The same where the position before the checkpoint is skipped: the
    // commit at 5 is not in the rows, and the checkpoint is made on 4.
    let (cluster, writer) = written().await;
    begun(&cluster).await;
    writer.flush().await.unwrap();
    let backup = a_backup();
    let (shipper, rows) = shipper_over_rows(&cluster, &backup);
    rows.rows.lock().unwrap().insert(LogPosition(5), None);
    ship(&shipper, &cluster, 1).await;
    ship(&shipper, &cluster, 1).await;
    let shipped = ship(&shipper, &cluster, 100).await;
    assert_eq!(
        shipped,
        Batch::Shipped {
            through: Some(LogPosition(6)),
            stalled: None
        },
        "the checkpoint after a skipped position is shipped"
    );
    let now = cluster.committed().await.incarnation;
    let linked = links(&backup, &shipper.timeline(now)).await;
    assert!(!linked.contains_key(&LogPosition(5)));
    let before = linked[&LogPosition(6)].header.before.clone().unwrap();
    assert_eq!(before.position, LogPosition(4));
    assert_eq!(before.sum, linked[&LogPosition(4)].header.sum);
}
