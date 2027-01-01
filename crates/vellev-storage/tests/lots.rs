//! An open that replays more than it may hold builds segments as it goes and
//! commits them once (DW-1052).

mod common;

use common::*;
use std::sync::atomic::AtomicU64;
use vellev_storage::coordinator::{Committed, LogPosition};
use vellev_storage::{Batch, Follower};

/// Every live object of `notes` and its `n`.
fn seen(state: &State) -> Vec<(ObjectId, i64)> {
    let mut seen: Vec<_> = state
        .scan(&name("notes"))
        .map(|live| match live.object.properties["n"] {
            Value::Int(n) => (live.id(), n),
            ref other => panic!("{other:?}"),
        })
        .collect();
    seen.sort();
    seen
}

async fn manifest(cluster: &Cluster) -> Manifest {
    let head = cluster.committed().await.manifest.unwrap().0;
    let bytes = cluster.blobs.get(&head).await.unwrap();
    format::decode(&head, Kind::Manifest, &bytes).unwrap()
}

/// Rows written, replaced and deleted, each commit a log of its own, with
/// later commits changing rows that earlier ones wrote.
async fn write(writer: &Writer) {
    writer.commit(vec![create("notes")]).await.unwrap();
    for n in 1..=40 {
        writer
            .commit(vec![upsert("notes", n, i64::from(n))])
            .await
            .unwrap();
    }
    for n in 1..=10 {
        writer
            .commit(vec![upsert("notes", n, i64::from(n) + 100)])
            .await
            .unwrap();
        writer.commit(vec![delete("notes", n + 10)]).await.unwrap();
    }
    // Deleted and written again, and a row replaced a second time.
    writer
        .commit(vec![upsert("notes", 11, 211), upsert("notes", 1, 201)])
        .await
        .unwrap();
}

async fn open_in_lots(cluster: &Cluster, lot_bytes: usize) -> Result<Writer, StorageError> {
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    Writer::open_in_lots(
        cluster.blobs.clone(),
        coordinator,
        lease,
        &committed,
        lot_bytes,
        |writer| writer,
    )
    .await
}

/// What a writer holds unflushed once it has applied everything.
async fn whole(cluster: &Cluster) -> (usize, Vec<(ObjectId, i64)>) {
    let writer = cluster.writer().await;
    let partition = writer.partition();
    (partition.read(State::unflushed_bytes), partition.read(seen))
}

/// The open ends with its rows in segments and little of them in memory,
/// every update and delete across the lots applied, and one checkpoint that
/// a reader loads the same rows from.
async fn opened_in_lots(cluster: &Cluster, rows: usize) {
    let lot = whole(cluster).await.0 / 6;
    opened_in_lots_of(cluster, rows, lot).await;
}

/// As [`opened_in_lots`], in lots of `lot` bytes.
async fn opened_in_lots_of(cluster: &Cluster, rows: usize, lot: usize) {
    let (held, expected) = whole(cluster).await;
    assert_eq!(expected.len(), rows);
    let before = cluster.committed().await.log_position;

    let writer = open_in_lots(cluster, lot).await.unwrap();

    let partition = writer.partition();
    assert!(
        partition.read(State::unflushed_bytes) < held / 2,
        "{} of {held} bytes are still unflushed",
        partition.read(State::unflushed_bytes)
    );
    assert_eq!(partition.read(seen), expected);
    let manifest = manifest(cluster).await;
    assert!(manifest.segments.len() > 2, "{}", manifest.segments.len());
    assert_eq!(manifest.replay, Vec::<String>::new());
    assert_eq!(manifest.position.0, before.0 + 1, "one commit");
    assert_eq!(cluster.open().await.partition().read(seen), expected);

    writer.commit(vec![upsert("notes", 50, 50)]).await.unwrap();
    writer.clean(Duration::ZERO).await.unwrap();
    let reopened = cluster.writer().await;
    assert_eq!(reopened.partition().read(seen).len(), expected.len() + 1);
}

#[tokio::test]
async fn an_open_with_much_to_replay_flushes_in_lots_and_commits_once() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    opened_in_lots(&cluster, 31).await;
}

/// A backlog of 32 live rows behind a checkpoint that replays 40 logs.
/// Keep what comes with the cluster for as long as it is used: its listings
/// are reported there.
async fn checkpoint_replaying() -> (Cluster, impl Sized) {
    let mut cluster = Cluster::new().await;
    let (paused, mut stored) = Paused::new(&mut cluster, "/segment/");
    let writer = Arc::new(cluster.writer().await);
    writer.commit(vec![create("notes")]).await.unwrap();
    writer.commit(vec![upsert("notes", 60, 1)]).await.unwrap();
    paused.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    assert_eq!(stored.recv().await, Some("stored"));
    paused.armed.store(false, Ordering::SeqCst);
    // Committed while the flush builds, so that its checkpoint replays them.
    for n in 1..=40 {
        writer
            .commit(vec![upsert("notes", n, i64::from(n))])
            .await
            .unwrap();
    }
    paused.release.notify_one();
    flushing.await.unwrap().unwrap();
    assert_eq!(manifest(&cluster).await.replay.len(), 40);
    for n in 1..=10 {
        writer
            .commit(vec![upsert("notes", n, i64::from(n) + 100)])
            .await
            .unwrap();
        writer.commit(vec![delete("notes", n + 10)]).await.unwrap();
    }
    writer.commit(vec![upsert("notes", 11, 211)]).await.unwrap();
    (cluster, stored)
}

#[tokio::test]
async fn the_logs_a_checkpoint_replays_are_flushed_in_lots_too() {
    // Those rows and the one the checkpoint's segment holds.
    let (cluster, _stored) = checkpoint_replaying().await;
    opened_in_lots(&cluster, 32).await;
}

/// The checkpoint's manifest is not counted against a lot, so one larger than
/// a whole lot changes nothing of how the logs it replays are applied.
#[tokio::test]
async fn a_replay_in_lots_goes_on_past_a_manifest_larger_than_a_lot() {
    let (cluster, _stored) = checkpoint_replaying().await;
    let head = cluster.committed().await.manifest.unwrap().0;
    let manifest = cluster.blobs.get(&head).await.unwrap().len();
    // Stored compressed, it is small: the lot is made smaller still.
    let lot = manifest / 2;

    opened_in_lots_of(&cluster, 32, lot).await;
}

#[tokio::test]
async fn an_open_with_little_to_replay_commits_nothing() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    let before = cluster.committed().await.log_position;

    let writer = open_in_lots(&cluster, held * 4).await.unwrap();

    assert_eq!(writer.partition().read(seen), expected);
    assert_eq!(writer.partition().read(State::unflushed_bytes), held);
    assert_eq!(cluster.committed().await.log_position, before);
}

/// Stores a number of segment files, then fails every one after, or with
/// `hang` never answers, as for a node killed there.
#[derive(Debug)]
struct Cut {
    inner: Arc<dyn Blobs>,
    /// What the key of a file counted and then refused holds.
    part: &'static str,
    left: AtomicUsize,
    hang: bool,
    reached: tokio::sync::Notify,
}

#[async_trait]
impl Blobs for Cut {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        let taken = self
            .left
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(usize::from(key.contains(self.part)))
            });
        if taken.is_err() {
            self.reached.notify_one();
            if self.hang {
                std::future::pending::<()>().await;
            }
            return Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// How many files the partition has in the store.
async fn files(cluster: &Cluster) -> usize {
    let prefix = Layout(&cluster.key).prefix();
    cluster.blobs.list(&prefix).await.unwrap().len()
}

/// The flush that commits fails to upload its segment: the lots built before
/// it, which nothing names, go with it.
#[tokio::test]
async fn an_open_whose_commit_fails_leaves_no_segment_behind() {
    // How many segments the open stores, from one that succeeds.
    let other = Cluster::new().await;
    write(&other.writer().await).await;
    let (held, _) = whole(&other).await;
    open_in_lots(&other, held / 6).await.unwrap();
    let segments = manifest(&other).await.segments.len();

    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let before = files(&cluster).await;
    let cut = Arc::new(Cut {
        inner: cluster.blobs.clone(),
        part: "/segment/",
        left: AtomicUsize::new(segments - 1),
        hang: false,
        reached: Default::default(),
    });
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    let opened = Writer::open_in_lots(cut, coordinator, lease, &committed, held / 6, |w| w).await;

    assert!(opened.is_err());
    // What a dropped upload deletes, it deletes on a task of its own.
    for _ in 0..1000 {
        if files(&cluster).await == before {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(files(&cluster).await, before);
}

/// What a writer with little to replay has waiting is timed, though it was
/// set up before anything was replayed.
#[tokio::test]
async fn replayed_rows_count_toward_when_a_flush_is_due() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    let writer = Writer::open_in_lots(
        cluster.blobs.clone(),
        coordinator,
        lease,
        &committed,
        usize::MAX,
        |writer| writer.flushing_due_at(10, 1000),
    )
    .await
    .unwrap();
    assert_eq!(writer.waits_open().flush_due.len(), 1);
}

/// An open cut off between two lots commits nothing, and the next opens to
/// the same rows.
async fn cut_between_lots(hang: bool) {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    let before = cluster.committed().await;
    let cut = Arc::new(Cut {
        inner: cluster.blobs.clone(),
        part: "/segment/",
        left: AtomicUsize::new(2),
        hang,
        reached: Default::default(),
    });
    let (lease, committed) = cluster.lease().await;
    let (blobs, coordinator) = (cut.clone(), cluster.coordinator.clone());
    let opening = tokio::spawn(async move {
        Writer::open_in_lots(blobs, coordinator, lease, &committed, held / 6, |w| w).await
    });
    cut.reached.notified().await;
    if hang {
        opening.abort();
        assert!(opening.await.unwrap_err().is_cancelled());
    } else {
        assert!(opening.await.unwrap().is_err());
    }
    let after = cluster.committed().await;
    assert_eq!(after.log_position, before.log_position);
    assert_eq!(after.manifest, before.manifest);

    let writer = open_in_lots(&cluster, held / 6).await.unwrap();
    assert_eq!(writer.partition().read(seen), expected);
}

#[tokio::test]
async fn an_open_that_fails_between_lots_leaves_the_partition_as_it_was() {
    cut_between_lots(false).await;
}

#[tokio::test]
async fn an_open_given_up_between_lots_leaves_the_partition_as_it_was() {
    cut_between_lots(true).await;
}

/// Counts the logs read, and how many had been when the first segment was
/// stored.
#[derive(Debug)]
struct Counted {
    inner: Arc<dyn Blobs>,
    logs: AtomicUsize,
    at_first_segment: AtomicUsize,
}

#[async_trait]
impl Blobs for Counted {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/segment/") {
            let logs = self.logs.load(Ordering::SeqCst);
            // Only the first one is noted.
            let _ =
                self.at_first_segment
                    .compare_exchange(0, logs, Ordering::SeqCst, Ordering::SeqCst);
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.contains("/log/") {
            self.logs.fetch_add(1, Ordering::SeqCst);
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

/// With logs each larger than what may be held, the replay reads them one at
/// a time: not a number of them ahead, however large they are.
#[tokio::test]
async fn an_open_reads_no_further_ahead_than_it_may_hold() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    for n in 1..=30 {
        writer
            .commit(vec![upsert("notes", n, i64::from(n))])
            .await
            .unwrap();
    }
    let counted = Arc::new(Counted {
        inner: cluster.blobs.clone(),
        logs: AtomicUsize::new(0),
        at_first_segment: AtomicUsize::new(0),
    });
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    Writer::open_in_lots(counted.clone(), coordinator, lease, &committed, 1, |w| w)
        .await
        .unwrap();

    // Each of the 31 logs is read once on the walk back from the head and
    // once as it is applied; the first segment holds the second log's row.
    let at_first = counted.at_first_segment.load(Ordering::SeqCst);
    assert!(
        at_first <= 31 + 3,
        "{at_first} logs read by the first segment"
    );
}

/// How many logs had been read as each segment was stored.
#[derive(Debug)]
struct Traced {
    inner: Arc<dyn Blobs>,
    logs: AtomicUsize,
    at_segments: std::sync::Mutex<Vec<usize>>,
}

#[async_trait]
impl Blobs for Traced {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/segment/") {
            let logs = self.logs.load(Ordering::SeqCst);
            self.at_segments.lock().unwrap().push(logs);
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.contains("/log/") {
            self.logs.fetch_add(1, Ordering::SeqCst);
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

/// DW-1214. What a replay in lots comes to on a checkpoint and the logs
/// after it, held exactly, for a move of its loop to leave unchanged. With a
/// lot of one byte and one row a log: a segment for each log, each log read
/// by the walk back and again as it is applied, and none read ahead of the
/// one applied.
#[tokio::test]
async fn a_replay_in_lots_builds_reads_and_commits_exactly_as_before() {
    const LOGS: usize = 12;
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    writer.commit(vec![upsert("notes", 60, 1)]).await.unwrap();
    writer.flush().await.unwrap();
    for n in 1..=LOGS {
        let n = n as u8;
        writer
            .commit(vec![upsert("notes", n, i64::from(n))])
            .await
            .unwrap();
    }
    let (_, expected) = whole(&cluster).await;
    let before = cluster.committed().await.log_position;
    let traced = Arc::new(Traced {
        inner: cluster.blobs.clone(),
        logs: AtomicUsize::new(0),
        at_segments: Default::default(),
    });

    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    let writer = Writer::open_in_lots(traced.clone(), coordinator, lease, &committed, 1, |w| w)
        .await
        .unwrap();

    let at_segments = traced.at_segments.lock().unwrap().clone();
    assert_eq!(at_segments.len(), LOGS, "{at_segments:?}");
    for (lot, logs) in at_segments.iter().enumerate() {
        // The walk back read them all; then one for each applied.
        assert!(*logs <= LOGS + lot + 1, "{at_segments:?}");
    }
    assert_eq!(traced.logs.load(Ordering::SeqCst), 2 * LOGS);
    assert_eq!(writer.partition().read(seen), expected);
    assert_eq!(writer.partition().read(State::unflushed), 0);
    let manifest = manifest(&cluster).await;
    assert_eq!(manifest.segments.len(), LOGS + 1);
    assert_eq!(manifest.replay, Vec::<String>::new());
    assert_eq!(manifest.position.0, before.0 + 1, "one commit");
}

/// What a copy of `cluster` holds, loaded in parts of `part`, or whole.
async fn copy_held(
    cluster: &Cluster,
    committed: &Committed,
    part: Option<usize>,
) -> (Vec<(ObjectId, i64)>, usize, usize, LogPosition) {
    let gone = Arc::new(tokio::sync::watch::Sender::new(()));
    let (key, blobs) = (cluster.key.clone(), cluster.blobs.clone());
    let coordinator = cluster.coordinator.clone();
    let copy = Follower::open_closing(key, blobs, coordinator, committed, part, &gone)
        .await
        .unwrap();
    let copy = copy.partition();
    (
        copy.read(seen),
        copy.read(State::unflushed),
        copy.read(State::unflushed_bytes),
        copy.read(State::position),
    )
}

/// That parts of a byte, where every log is read again, and parts that hold
/// every log both come to what a whole load does.
async fn loaded_alike(cluster: &Cluster) {
    let committed = cluster.committed().await;
    let whole = copy_held(cluster, &committed, None).await;
    for part in [1, 1 << 30] {
        let parts = copy_held(cluster, &committed, Some(part)).await;
        assert_eq!(parts, whole, "parts of {part}");
    }
}

/// DW-1214. A copy loaded in parts over a checkpoint, with logs of the
/// checkpoint's own to replay, holds what one loaded whole holds: with
/// nothing committed after it, and with later logs that change its rows.
#[tokio::test]
async fn a_copy_loaded_in_parts_over_a_checkpoint_holds_what_a_whole_load_does() {
    let mut cluster = Cluster::new().await;
    let (paused, mut stored) = Paused::new(&mut cluster, "/segment/");
    let writer = Arc::new(cluster.writer().await);
    writer.commit(vec![create("notes")]).await.unwrap();
    writer.commit(vec![upsert("notes", 60, 1)]).await.unwrap();
    writer.commit(vec![upsert("notes", 61, 1)]).await.unwrap();
    paused.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    assert_eq!(stored.recv().await, Some("stored"));
    paused.armed.store(false, Ordering::SeqCst);
    for n in 1..=40 {
        writer
            .commit(vec![upsert("notes", n, i64::from(n))])
            .await
            .unwrap();
    }
    paused.release.notify_one();
    flushing.await.unwrap().unwrap();
    assert_eq!(manifest(&cluster).await.replay.len(), 40);
    loaded_alike(&cluster).await;

    for n in 1..=10 {
        writer
            .commit(vec![upsert("notes", n, i64::from(n) + 100)])
            .await
            .unwrap();
        writer.commit(vec![delete("notes", n + 10)]).await.unwrap();
    }
    // And to the rows in the flushed segment.
    writer.commit(vec![upsert("notes", 60, 101)]).await.unwrap();
    writer.commit(vec![delete("notes", 61)]).await.unwrap();
    loaded_alike(&cluster).await;
}

/// The most log reads under way at once, each taking a while.
#[derive(Debug)]
struct Together {
    inner: Arc<dyn Blobs>,
    now: AtomicUsize,
    most: AtomicUsize,
}

#[async_trait]
impl Blobs for Together {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if !key.contains("/log/") {
            return self.inner.get(key).await;
        }
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(20)).await;
        self.now.fetch_sub(1, Ordering::SeqCst);
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Small logs that a checkpoint replays are read many at once, as an open
/// that holds everything reads them.
#[tokio::test]
async fn small_logs_a_checkpoint_replays_are_read_many_at_once() {
    let mut cluster = Cluster::new().await;
    let (paused, mut stored) = Paused::new(&mut cluster, "/segment/");
    let writer = Arc::new(cluster.writer().await);
    writer.commit(vec![create("notes")]).await.unwrap();
    writer.commit(vec![upsert("notes", 60, 1)]).await.unwrap();
    paused.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    assert_eq!(stored.recv().await, Some("stored"));
    paused.armed.store(false, Ordering::SeqCst);
    for n in 1..=50 {
        writer
            .commit(vec![upsert("notes", n, i64::from(n))])
            .await
            .unwrap();
    }
    paused.release.notify_one();
    flushing.await.unwrap().unwrap();
    assert_eq!(manifest(&cluster).await.replay.len(), 50);

    let together = Arc::new(Together {
        inner: cluster.blobs.clone(),
        now: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
    });
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    Writer::open_in_lots(
        together.clone(),
        coordinator,
        lease,
        &committed,
        64 << 20,
        |w| w,
    )
    .await
    .unwrap();

    let most = together.most.load(Ordering::SeqCst);
    assert!(most >= 32, "{most} logs read at once of 50");
}

/// The most bytes of logs under way at once.
#[derive(Debug)]
struct Weighed {
    inner: Arc<dyn Blobs>,
    now: AtomicUsize,
    most: AtomicUsize,
}

#[async_trait]
impl Blobs for Weighed {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        let bytes = self.inner.get(key).await?;
        if key.contains("/log/") {
            let now = self.now.fetch_add(bytes.len(), Ordering::SeqCst) + bytes.len();
            self.most.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            self.now.fetch_sub(bytes.len(), Ordering::SeqCst);
        }
        Ok(bytes)
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Small logs and then large ones, listed by a checkpoint: what is read ahead
/// is held to a quarter of a lot by what each log is, not by what the logs
/// before it were.
#[tokio::test]
async fn large_logs_after_small_ones_are_not_read_ahead_past_the_bound() {
    let mut cluster = Cluster::new().await;
    let (paused, mut stored) = Paused::new(&mut cluster, "/segment/");
    let writer = Arc::new(cluster.writer().await);
    writer.commit(vec![create("notes")]).await.unwrap();
    writer.commit(vec![upsert("notes", 60, 1)]).await.unwrap();
    paused.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    assert_eq!(stored.recv().await, Some("stored"));
    paused.armed.store(false, Ordering::SeqCst);
    for n in 1..=40 {
        writer
            .commit(vec![upsert("notes", n, i64::from(n))])
            .await
            .unwrap();
    }
    for n in 41..=50 {
        let mut large = upsert("notes", n, i64::from(n));
        if let Mutation::Upsert { properties, .. } = &mut large {
            properties.insert("title".into(), "x".repeat(100 << 10).into());
        }
        writer.commit(vec![large]).await.unwrap();
    }
    paused.release.notify_one();
    flushing.await.unwrap().unwrap();

    let weighed = Arc::new(Weighed {
        inner: cluster.blobs.clone(),
        now: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
    });
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    Writer::open_in_lots(
        weighed.clone(),
        coordinator,
        lease,
        &committed,
        1 << 20,
        |w| w,
    )
    .await
    .unwrap();

    let most = weighed.most.load(Ordering::SeqCst);
    assert!(most <= 256 << 10, "{most} bytes of logs read at once");
}

/// Large logs after the head, which the walk back fetches together: what is
/// under way at once is held to a lot, or one log.
#[tokio::test]
async fn the_walk_back_reads_no_more_than_a_lot_of_large_logs_at_once() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    for n in 1..=12 {
        let mut large = upsert("notes", n, i64::from(n));
        if let Mutation::Upsert { properties, .. } = &mut large {
            properties.insert("title".into(), "x".repeat(100 << 10).into());
        }
        writer.commit(vec![large]).await.unwrap();
    }
    let weighed = Arc::new(Weighed {
        inner: cluster.blobs.clone(),
        now: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
    });
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    Writer::open_in_lots(
        weighed.clone(),
        coordinator,
        lease,
        &committed,
        256 << 10,
        |w| w,
    )
    .await
    .unwrap();

    let most = weighed.most.load(Ordering::SeqCst);
    assert!(most <= 256 << 10, "{most} bytes of logs read at once");
}

/// An open in lots by way of `blobs` and `coordinator`.
async fn open_by(
    cluster: &Cluster,
    blobs: Arc<dyn Blobs>,
    coordinator: Arc<dyn Coordinator>,
    lot_bytes: usize,
) -> Result<Writer, StorageError> {
    let (lease, committed) = cluster.lease().await;
    Writer::open_in_lots(blobs, coordinator, lease, &committed, lot_bytes, |w| w).await
}

/// A store that refuses every upload of a file whose key holds `part`.
fn refusing(cluster: &Cluster, part: &'static str) -> Arc<Cut> {
    Arc::new(Cut {
        inner: cluster.blobs.clone(),
        part,
        left: AtomicUsize::new(0),
        hang: false,
        reached: Default::default(),
    })
}

/// A backlog under a lot uploads nothing as it opens, so it opens while the
/// store refuses uploads. One over a lot does not, and opens with nothing
/// lost once they work.
#[tokio::test]
async fn only_a_backlog_over_a_lot_needs_uploads_to_open() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    let coordinator = cluster.coordinator.clone();
    let cut = refusing(&cluster, "/segment/");

    let under = open_by(&cluster, cut.clone(), coordinator.clone(), held * 4).await;
    assert_eq!(under.unwrap().partition().read(seen), expected);

    let over = open_by(&cluster, cut, coordinator, held / 6).await;
    assert!(matches!(over, Err(StorageError::Blob { .. })));
    let writer = open_in_lots(&cluster, held / 6).await.unwrap();
    assert_eq!(writer.partition().read(seen), expected);
}

/// The manifest of what was replayed cannot be stored: nothing is committed
/// and every row is there to the next open. The segments built are left for
/// the cleaner, as a flush leaves them once its commit is to be tried.
#[tokio::test]
async fn an_open_that_cannot_store_its_manifest_commits_nothing() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    let before = cluster.committed().await.log_position;
    let files_before = keys(&cluster).await;
    let coordinator = cluster.coordinator.clone();

    let opened = open_by(
        &cluster,
        refusing(&cluster, "/manifest/"),
        coordinator,
        held / 6,
    )
    .await;

    assert!(opened.is_err());
    assert_eq!(cluster.committed().await.log_position, before);
    let left: Vec<String> = keys(&cluster)
        .await
        .difference(&files_before)
        .cloned()
        .collect();
    assert!(left.iter().any(|key| key.contains("/segment/")));
    let writer = open_in_lots(&cluster, held / 6).await.unwrap();
    assert_eq!(writer.partition().read(seen), expected);

    // A clean after later checkpoints takes what the failed open left.
    for n in 50..52 {
        writer.commit(vec![upsert("notes", n, 1)]).await.unwrap();
        writer.flush().await.unwrap();
    }
    cluster.clock.advance(Duration::from_secs(60 * 60));
    writer.clean(Duration::ZERO).await.unwrap();
    let now = keys(&cluster).await;
    let kept: Vec<&String> = left.iter().filter(|key| now.contains(*key)).collect();
    assert!(kept.is_empty(), "{kept:?}");
}

/// The keys of the partition's files.
async fn keys(cluster: &Cluster) -> std::collections::BTreeSet<String> {
    let prefix = Layout(&cluster.key).prefix();
    let listed = cluster.blobs.list(&prefix).await.unwrap();
    listed.into_iter().map(|file| file.key).collect()
}

/// An open whose lease another node takes before its commit is refused, and
/// commits nothing.
#[tokio::test]
async fn an_open_that_lost_its_lease_commits_nothing() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    let (lease, committed) = cluster.lease().await;
    cluster.lease().await;
    let before = cluster.committed().await.log_position;

    let opened = Writer::open_in_lots(
        cluster.blobs.clone(),
        cluster.coordinator.clone(),
        lease,
        &committed,
        held / 6,
        |w| w,
    )
    .await;

    let refused = format!("{:?}", opened.err());
    assert!(refused.contains("Fenced"), "{refused}");
    assert_eq!(cluster.committed().await.log_position, before);
    let writer = open_in_lots(&cluster, held / 6).await.unwrap();
    assert_eq!(writer.partition().read(seen), expected);
}

/// A commit never answered is given up by the writer itself, after its tries,
/// and nothing of it lands.
#[tokio::test]
async fn an_open_whose_commit_is_never_answered_gives_up_of_itself() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    let before = cluster.committed().await.log_position;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    unreliable.unanswered.store(true, Ordering::SeqCst);

    let opening = open_by(&cluster, cluster.blobs.clone(), unreliable, held / 6);
    let opened = tokio::time::timeout(Duration::from_secs(120), opening).await;

    assert!(matches!(opened, Ok(Err(_))), "the writer never gave up");
    assert_eq!(cluster.committed().await.log_position, before);
    let writer = open_in_lots(&cluster, held / 6).await.unwrap();
    assert_eq!(writer.partition().read(seen), expected);
}

/// Wait until something is committed past `before`.
async fn committed_past(cluster: &Cluster, before: LogPosition) {
    let passed = async {
        while cluster.committed().await.log_position == before {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(120), passed)
        .await
        .expect("nothing was committed past it in 120 s");
}

/// Wait until a commit has been asked of `coordinator` and left unanswered.
async fn asked(coordinator: &Unreliable) {
    let asked = async {
        while coordinator.asked_unanswered.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(120), asked)
        .await
        .expect("no commit was asked for in 120 s");
}

/// The one commit of an open in lots is refused; or the open is given up
/// with it unanswered, or as soon as it is seen to have landed: every row is
/// there to the next open, whether or not it landed. (The writer giving up of
/// itself is below.)
#[tokio::test]
async fn an_open_whose_commit_is_not_answered_loses_no_row() {
    for case in ["refused", "unanswered", "landed"] {
        let cluster = Cluster::new().await;
        write(&cluster.writer().await).await;
        let (held, expected) = whole(&cluster).await;
        let before = cluster.committed().await.log_position;
        let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
        let (unanswered, lands) = (case == "unanswered", case == "landed");
        match case {
            "refused" => unreliable.refuse_commits.store(1000, Ordering::SeqCst),
            "unanswered" => unreliable.unanswered.store(true, Ordering::SeqCst),
            _ => unreliable.hang_after_commit.store(true, Ordering::SeqCst),
        }

        let opening = open_by(
            &cluster,
            cluster.blobs.clone(),
            unreliable.clone(),
            held / 6,
        );
        // Given up as soon as what the case is of is seen.
        let opened = tokio::select! {
            opened = opening => Some(opened),
            () = asked(&unreliable), if unanswered => None,
            () = committed_past(&cluster, before), if lands => None,
        };

        match case {
            "refused" => assert!(matches!(opened, Some(Err(_))), "{case}"),
            _ => assert!(opened.is_none(), "{case}: it ended of itself"),
        }
        let after = cluster.committed().await.log_position;
        assert_eq!(after.0, before.0 + u64::from(lands), "{case}");
        // Anything deleted by the open given up would be by now.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let writer = open_in_lots(&cluster, held / 6).await.unwrap();
        assert_eq!(writer.partition().read(seen), expected, "{case}");
    }
}

/// Log reads under way while a segment goes up.
#[derive(Debug)]
struct Polled {
    inner: Arc<dyn Blobs>,
    reading: AtomicUsize,
    left_waiting: AtomicUsize,
}

#[async_trait]
impl Blobs for Polled {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/segment/") {
            tokio::time::sleep(Duration::from_millis(200)).await;
            self.left_waiting
                .fetch_max(self.reading.load(Ordering::SeqCst), Ordering::SeqCst);
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if !key.contains("/log/") {
            return self.inner.get(key).await;
        }
        self.reading.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let bytes = self.inner.get(key).await;
        self.reading.fetch_sub(1, Ordering::SeqCst);
        bytes
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Reads started ahead go on while a segment is built and stored: one left
/// unpolled would be given up by a store that bounds how long it may take.
#[tokio::test]
async fn reads_started_ahead_go_on_while_a_segment_goes_up() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    let polled = Arc::new(Polled {
        inner: cluster.blobs.clone(),
        reading: AtomicUsize::new(0),
        left_waiting: AtomicUsize::new(0),
    });
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    let writer = Writer::open_in_lots(
        polled.clone(),
        coordinator,
        lease,
        &committed,
        held / 3,
        |w| w,
    )
    .await
    .unwrap();

    assert_eq!(writer.partition().read(seen), expected);
    assert_eq!(polled.left_waiting.load(Ordering::SeqCst), 0);
}

/// The walk back keeps no more than a lot of what the logs take decoded,
/// which is past what they are stored as.
#[tokio::test]
async fn the_walk_back_counts_what_it_keeps_as_decoded() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    for n in 1..=40 {
        let mut long = upsert("notes", n, i64::from(n));
        if let Mutation::Upsert { properties, .. } = &mut long {
            properties.insert("title".into(), "x".repeat(2000).into());
        }
        writer.commit(vec![long]).await.unwrap();
    }
    let prefix = Layout(&cluster.key).prefix();
    let files = cluster.blobs.list(&prefix).await.unwrap();
    let mut stored = 0;
    for file in files.iter().filter(|file| file.key.contains("/log/")) {
        stored += cluster.blobs.get(&file.key).await.unwrap().len();
    }
    let counted = Arc::new(Counted {
        inner: cluster.blobs.clone(),
        logs: AtomicUsize::new(0),
        at_first_segment: AtomicUsize::new(0),
    });
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    Writer::open_in_lots(
        counted.clone(),
        coordinator,
        lease,
        &committed,
        stored + 1,
        |w| w,
    )
    .await
    .unwrap();

    // 41 logs: any read a second time was not kept by the walk.
    let read = counted.logs.load(Ordering::SeqCst);
    assert!(read > 41, "{read} log reads: every log was kept decoded");
}

/// A collection dropped, a property added and a request answered part way
/// through the log are as they were once it is replayed in lots.
#[tokio::test]
async fn drops_new_properties_and_requests_answered_hold_across_lots() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), create("other")])
        .await
        .unwrap();
    for n in 1..=10 {
        writer
            .commit(vec![upsert("notes", n, 1), upsert("other", n, 1)])
            .await
            .unwrap();
    }
    let request = RequestId::generate();
    let named = Batch {
        request: Some(request),
        mutations: vec![upsert("notes", 11, 1)],
    };
    writer
        .commit_batches(vec![named], Default::default())
        .await
        .unwrap();
    writer
        .commit(vec![
            Mutation::DropCollection(name("other")),
            Mutation::AddProperty {
                collection: name("notes"),
                property: Property::new("reviewed", DataType::Bool),
            },
        ])
        .await
        .unwrap();
    for n in 12..=40 {
        writer.commit(vec![upsert("notes", n, 1)]).await.unwrap();
    }
    let (held, expected) = whole(&cluster).await;

    let writer = open_in_lots(&cluster, held / 6).await.unwrap();

    let state = |partition: &State| (seen(partition), partition.answered(request));
    let (rows, answered) = writer.partition().read(state);
    assert_eq!(rows, expected);
    assert!(answered);
    writer
        .commit(vec![create("other")])
        .await
        .expect("the dropped collection is gone");
    let mut reviewed = upsert("notes", 41, 1);
    if let Mutation::Upsert { properties, .. } = &mut reviewed {
        properties.insert("reviewed".into(), true.into());
    }
    writer
        .commit(vec![reviewed])
        .await
        .expect("the property is there");

    // And as the store has it, to a node that did none of this.
    let reloaded = cluster.writer().await;
    let (rows, answered) = reloaded.partition().read(state);
    assert_eq!(rows.len(), expected.len() + 1);
    assert!(answered);
    reloaded
        .commit(vec![upsert("other", 1, 1)])
        .await
        .expect("the collection made again is there");
}

/// A store as a node sees it that is killed as it puts its second segment:
/// that put fails, and nothing it asks for afterwards is done, so that what
/// the open would delete as it fails stays, as after a kill.
#[derive(Debug)]
struct Killed {
    inner: Arc<dyn Blobs>,
    segments: AtomicUsize,
    dead: AtomicBool,
}

impl Killed {
    fn alive(&self, key: &str) -> vellev_storage::Result<()> {
        match self.dead.load(Ordering::SeqCst) {
            false => Ok(()),
            true => Err(StorageError::Blob {
                key: key.into(),
                source: "the node was killed".into(),
            }),
        }
    }
}

#[async_trait]
impl Blobs for Killed {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/segment/") && self.segments.fetch_add(1, Ordering::SeqCst) >= 1 {
            self.dead.store(true, Ordering::SeqCst);
        }
        self.alive(key)?;
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.alive(key)?;
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.alive(prefix)?;
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.alive(key)?;
        self.inner.delete(key).await
    }
}

async fn open_on(
    cluster: &Cluster,
    blobs: Arc<dyn Blobs>,
    lot_bytes: usize,
) -> Result<Writer, StorageError> {
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    Writer::open_in_lots(blobs, coordinator, lease, &committed, lot_bytes, |w| w).await
}

/// Whether an open in lots of `lot_bytes` ends in the node's death.
async fn killed_opening(cluster: &Cluster, lot_bytes: usize) -> bool {
    let node = Arc::new(Killed {
        inner: cluster.blobs.clone(),
        segments: AtomicUsize::new(0),
        dead: AtomicBool::new(false),
    });
    open_on(cluster, node.clone(), lot_bytes).await.is_err() && node.dead.load(Ordering::SeqCst)
}

/// How many of the partition's files are of `kind`.
async fn files_of(cluster: &Cluster, kind: &str) -> usize {
    let prefix = Layout(&cluster.key).prefix();
    let listed = cluster.blobs.list(&prefix).await.unwrap();
    let kind = format!("/{kind}/");
    listed
        .iter()
        .filter(|file| file.key.contains(&kind))
        .count()
}

/// A backlog that three nodes died building lots of is replayed with none,
/// so that a node killed again and again adds no more files.
#[tokio::test]
async fn a_backlog_three_nodes_died_on_is_replayed_without_lots() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    for attempt in 1..=3 {
        assert!(
            killed_opening(&cluster, held / 6).await,
            "attempt {attempt}"
        );
        assert_eq!(files_of(&cluster, "segment").await, attempt);
    }
    for attempt in 4..=5 {
        assert!(
            !killed_opening(&cluster, held / 6).await,
            "attempt {attempt}"
        );
        assert_eq!(files_of(&cluster, "segment").await, 3, "attempt {attempt}");
    }
    let writer = open_in_lots(&cluster, held / 6).await.unwrap();
    assert_eq!(writer.partition().read(seen), expected);
}

/// Deaths on a node with less memory do not count against one with more,
/// and its commit removes what told of them.
#[tokio::test]
async fn a_node_with_more_memory_builds_lots_again() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    for _ in 0..3 {
        assert!(killed_opening(&cluster, held / 6).await);
    }
    assert_eq!(files_of(&cluster, "replay").await, 3);
    let before = cluster.committed().await.log_position;

    let writer = open_in_lots(&cluster, held / 3).await.unwrap();

    assert_eq!(writer.partition().read(seen), expected);
    assert_eq!(cluster.committed().await.log_position.0, before.0 + 1);
    assert_eq!(files_of(&cluster, "replay").await, 0);
}

/// The lots a killed node left go with the next clean past the commit that
/// follows them.
#[tokio::test]
async fn the_lots_a_killed_node_left_are_cleaned_after_a_commit() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, _) = whole(&cluster).await;
    assert!(killed_opening(&cluster, held / 6).await);
    assert_eq!(files_of(&cluster, "replay").await, 1);

    let writer = open_in_lots(&cluster, held / 6).await.unwrap();

    assert_eq!(files_of(&cluster, "replay").await, 0);
    let listed = manifest(&cluster).await.segments.len();
    assert_eq!(files_of(&cluster, "segment").await, listed + 1);
    writer.commit(vec![upsert("notes", 50, 50)]).await.unwrap();
    writer.clean(Duration::ZERO).await.unwrap();
    assert_eq!(files_of(&cluster, "segment").await, listed);
}

/// A node still replaying as another takes the partition over fails, and
/// neither is kept from anything by what the other noted.
#[tokio::test]
async fn an_open_taken_over_part_way_holds_up_no_other() {
    let mut cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    let (paused, mut stored) = Paused::new(&mut cluster, "/segment/");
    let cluster = Arc::new(cluster);
    paused.armed.store(true, Ordering::SeqCst);
    let first = tokio::spawn({
        let cluster = cluster.clone();
        async move { open_in_lots(&cluster, held / 6).await.map(|_| ()) }
    });
    // The listings of its notes come before it.
    while stored.recv().await.expect("the first open stored no lot") != "stored" {}
    paused.armed.store(false, Ordering::SeqCst);

    let second = open_in_lots(&cluster, held / 6).await.unwrap();

    paused.release.notify_one();
    assert!(first.await.unwrap().is_err());
    assert_eq!(second.partition().read(seen), expected);
    assert_eq!(files_of(&cluster, "replay").await, 0);
}

/// A store that fails, or never answers, whatever is asked of the notes of
/// attempts.
#[derive(Debug)]
struct Unnoted {
    inner: Arc<dyn Blobs>,
    hang: bool,
}

impl Unnoted {
    async fn asked(&self, key: &str) -> vellev_storage::Result<()> {
        if !key.contains("/replay/") {
            return Ok(());
        }
        if self.hang {
            std::future::pending::<()>().await;
        }
        Err(StorageError::Blob {
            key: key.into(),
            source: "connection reset".into(),
        })
    }
}

#[async_trait]
impl Blobs for Unnoted {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.asked(key).await?;
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.asked(key).await?;
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.asked(prefix).await?;
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.asked(key).await?;
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn an_attempt_that_cannot_be_noted_stops_no_open() {
    for hang in [false, true] {
        let cluster = Cluster::new().await;
        write(&cluster.writer().await).await;
        let (held, expected) = whole(&cluster).await;
        let store = Arc::new(Unnoted {
            inner: cluster.blobs.clone(),
            hang,
        });
        let opening = open_on(&cluster, store, held / 6);

        let writer = tokio::time::timeout(Duration::from_secs(60), opening)
            .await
            .expect("the open waited on a note")
            .unwrap();

        assert_eq!(writer.partition().read(seen), expected);
        assert!(manifest(&cluster).await.segments.len() > 2);
    }
}

/// A store that gives the files named as written `by` earlier than they were.
#[derive(Debug)]
struct Aged {
    inner: Arc<dyn Blobs>,
    old: Vec<String>,
    by: Duration,
}

#[async_trait]
impl Blobs for Aged {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        let mut listed = self.inner.list(prefix).await?;
        for file in &mut listed {
            if self.old.contains(&file.key) {
                file.modified -= self.by;
            }
        }
        Ok(listed)
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// A note of a death counts for a day: three stops that had nothing to do
/// with the backlog, a deploy each, switch lots off for no longer.
#[tokio::test]
async fn a_death_noted_over_a_day_ago_counts_no_more() {
    for (hours, lots) in [(23, false), (25, true)] {
        let cluster = Cluster::new().await;
        write(&cluster.writer().await).await;
        let (held, expected) = whole(&cluster).await;
        for _ in 0..3 {
            assert!(killed_opening(&cluster, held / 6).await);
        }
        let prefix = Layout(&cluster.key).prefix();
        let listed = cluster.blobs.list(&prefix).await.unwrap();
        let notes = listed.into_iter().map(|file| file.key);
        let store = Arc::new(Aged {
            inner: cluster.blobs.clone(),
            old: notes.filter(|key| key.contains("/replay/")).collect(),
            by: Duration::from_secs(hours * 60 * 60),
        });
        let before = cluster.committed().await.log_position;
        let off = Arc::new(AtomicU64::new(0));
        let (lease, committed) = cluster.lease().await;
        let coordinator = cluster.coordinator.clone();

        let writer = Writer::open_in_lots(store, coordinator, lease, &committed, held / 6, |w| {
            w.counting_lots_off(off.clone())
        })
        .await
        .unwrap();

        assert_eq!(writer.partition().read(seen), expected);
        let after = cluster.committed().await.log_position;
        assert_eq!(after.0 > before.0, lots, "noted {hours} hours ago");
        assert_eq!(off.load(Ordering::SeqCst), u64::from(!lots));
    }
}

/// A store that deletes no note, as for a node that dies before it deletes
/// what it wrote.
#[derive(Debug)]
struct Undeleting(Arc<dyn Blobs>);

#[async_trait]
impl Blobs for Undeleting {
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
        if key.contains("/replay/") {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "the node was killed".into(),
            });
        }
        self.0.delete(key).await
    }
}

/// What an open with lots off leaves behind, should it die before deleting
/// it, is no note of a death: it renews no day.
#[tokio::test]
async fn an_open_with_lots_off_leaves_nothing_that_counts() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    for _ in 0..3 {
        assert!(killed_opening(&cluster, held / 6).await);
    }
    let prefix = Layout(&cluster.key).prefix();
    let listed = cluster.blobs.list(&prefix).await.unwrap();
    let notes = listed.into_iter().map(|file| file.key);
    let first = notes.filter(|key| key.contains("/replay/")).take(1);
    let old = first.collect::<Vec<_>>();
    let undeleting = Arc::new(Undeleting(cluster.blobs.clone()));
    open_on(&cluster, undeleting, held / 6).await.unwrap();
    assert_eq!(files_of(&cluster, "replay").await, 4);
    let before = cluster.committed().await.log_position;
    // One of the three is now over a day old: two count.
    let store = Arc::new(Aged {
        inner: cluster.blobs.clone(),
        old,
        by: Duration::from_secs(25 * 60 * 60),
    });

    let writer = open_on(&cluster, store, held / 6).await.unwrap();

    assert_eq!(writer.partition().read(seen), expected);
    assert!(cluster.committed().await.log_position.0 > before.0);
}

/// Opens `cluster` in lots of `lot_bytes`, counting in `off` a replay with
/// none.
async fn open_counting(
    cluster: &Cluster,
    coordinator: Arc<dyn Coordinator>,
    blobs: Arc<dyn Blobs>,
    lot_bytes: usize,
    off: &Arc<AtomicU64>,
) -> Result<Writer, StorageError> {
    let (lease, committed) = cluster.lease().await;
    Writer::open_in_lots(blobs, coordinator, lease, &committed, lot_bytes, |w| {
        w.counting_lots_off(off.clone())
    })
    .await
}

/// After failed opens, the next one still builds lots and commits them.
async fn builds_lots_still(cluster: &Cluster, lot_bytes: usize, expected: &[(ObjectId, i64)]) {
    let before = cluster.committed().await.log_position;
    let off = Arc::new(AtomicU64::new(0));
    let (coordinator, blobs) = (cluster.coordinator.clone(), cluster.blobs.clone());

    let writer = open_counting(cluster, coordinator, blobs, lot_bytes, &off)
        .await
        .unwrap();

    assert_eq!(off.load(Ordering::SeqCst), 0);
    assert!(cluster.committed().await.log_position.0 > before.0);
    assert_eq!(writer.partition().read(seen), expected);
}

/// Only an open whose node died counts toward switching lots off. One that
/// fails at its manifest is handled: it leaves no note, though it leaves the
/// files it uploaded. Lots off would have the next open replay with no bound
/// on its memory, for a fault of the store that has passed.
#[tokio::test]
async fn opens_that_fail_at_the_manifest_upload_do_not_switch_lots_off() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    for _ in 0..3 {
        let store = refusing(&cluster, "/manifest/");
        assert!(open_on(&cluster, store, held / 6).await.is_err());
        assert_eq!(files_of(&cluster, "replay").await, 0);
    }
    assert!(files_of(&cluster, "segment").await > 0, "no lot was kept");

    builds_lots_still(&cluster, held / 6, &expected).await;
}

/// Nor does one whose commit fails.
#[tokio::test]
async fn opens_whose_commit_fails_do_not_switch_lots_off() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    for _ in 0..3 {
        unreliable.refuse_commits.store(100, Ordering::SeqCst);
        let (coordinator, blobs) = (unreliable.clone(), cluster.blobs.clone());
        let off = Arc::default();
        let failed = open_counting(&cluster, coordinator, blobs, held / 6, &off).await;
        assert!(failed.is_err());
        assert_eq!(files_of(&cluster, "replay").await, 0);
    }
    assert!(files_of(&cluster, "segment").await > 0, "no lot was kept");

    builds_lots_still(&cluster, held / 6, &expected).await;
}

/// A commit that landed, its answer lost, is handled as any other failure:
/// it leaves no note of its own. It has moved the head, so the notes of
/// opens killed before it count for nothing, and a clean deletes them.
#[tokio::test]
async fn a_commit_whose_answer_was_lost_leaves_no_note_of_its_own() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, _) = whole(&cluster).await;
    for _ in 0..2 {
        assert!(killed_opening(&cluster, held / 6).await);
    }
    let before = cluster.committed().await.log_position;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    unreliable.lose_responses.store(100, Ordering::SeqCst);
    let blobs = cluster.blobs.clone();
    let off = Arc::default();
    let lost = open_counting(&cluster, unreliable, blobs, held / 6, &off).await;
    assert!(
        cluster.committed().await.log_position.0 > before.0,
        "it did not land"
    );
    assert_eq!(files_of(&cluster, "replay").await, 2, "{:?}", lost.err());

    let writer = cluster.writer().await;
    writer
        .commit(vec![upsert("notes", 250, 250)])
        .await
        .unwrap();
    writer.clean(Duration::ZERO).await.unwrap();

    assert_eq!(files_of(&cluster, "replay").await, 0);
}

/// A clean deletes the notes of heads passed, and none of the head there is.
#[tokio::test]
async fn a_clean_deletes_the_notes_of_older_heads_alone() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, _) = whole(&cluster).await;
    for _ in 0..3 {
        assert!(killed_opening(&cluster, held / 6).await);
    }
    // With lots off: it commits nothing, and leaves no note.
    let writer = open_on(&cluster, cluster.blobs.clone(), held / 6)
        .await
        .unwrap();
    writer.clean(Duration::ZERO).await.unwrap();
    assert_eq!(files_of(&cluster, "replay").await, 3, "the current head's");

    writer
        .commit(vec![upsert("notes", 250, 250)])
        .await
        .unwrap();
    writer.clean(Duration::ZERO).await.unwrap();

    assert_eq!(files_of(&cluster, "replay").await, 0);
}
