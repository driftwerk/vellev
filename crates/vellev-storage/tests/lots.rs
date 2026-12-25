//! An open that replays more than it may hold builds segments as it goes and
//! commits them once (DW-1052).

mod common;

use common::*;
use vellev_storage::Batch;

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
    let (held, expected) = whole(cluster).await;
    assert_eq!(expected.len(), rows);
    let before = cluster.committed().await.log_position;

    let writer = open_in_lots(cluster, held / 6).await.unwrap();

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

#[tokio::test]
async fn the_logs_a_checkpoint_replays_are_flushed_in_lots_too() {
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
    // Those rows and the one the checkpoint's segment holds.
    opened_in_lots(&cluster, 32).await;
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
                left.checked_sub(usize::from(key.contains("/segment/")))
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

/// Open in lots on a store that takes `stored` segments and then refuses them.
async fn open_uploads_refused(
    cluster: &Cluster,
    stored: usize,
    lot_bytes: usize,
    whole_at_most: usize,
) -> Result<Writer, StorageError> {
    let cut = Arc::new(Cut {
        inner: cluster.blobs.clone(),
        left: AtomicUsize::new(stored),
        hang: false,
        reached: Default::default(),
    });
    let (lease, committed) = cluster.lease().await;
    let coordinator = cluster.coordinator.clone();
    Writer::open_in_lots_holding(
        cut,
        coordinator,
        lease,
        &committed,
        lot_bytes,
        whole_at_most,
        |writer| writer,
    )
    .await
}

/// With the store refusing uploads from the first segment or after some, a
/// backlog small enough is held whole: it is read, and nothing is committed.
#[tokio::test]
async fn an_open_that_cannot_upload_holds_a_small_backlog_whole() {
    for stored in [0, 2] {
        let cluster = Cluster::new().await;
        write(&cluster.writer().await).await;
        let (held, expected) = whole(&cluster).await;
        let before = cluster.committed().await;

        let writer = open_uploads_refused(&cluster, stored, held / 6, held * 4)
            .await
            .unwrap();

        assert_eq!(writer.partition().read(seen), expected);
        let after = cluster.committed().await;
        assert_eq!(after.log_position, before.log_position);
        assert_eq!(after.manifest, before.manifest);
    }
}

/// A backlog too large to hold is refused while uploads fail, and opens with
/// nothing lost once they work.
#[tokio::test]
async fn an_open_that_cannot_upload_refuses_a_large_backlog_until_it_can() {
    let cluster = Cluster::new().await;
    write(&cluster.writer().await).await;
    let (held, expected) = whole(&cluster).await;

    let refused = open_uploads_refused(&cluster, 0, held / 6, held / 4).await;
    assert!(matches!(refused, Err(StorageError::Blob { .. })));

    let writer = open_in_lots(&cluster, held / 6).await.unwrap();
    assert_eq!(writer.partition().read(seen), expected);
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
}

/// A backlog whose first logs take little decoded for what they are stored
/// as, and whose later ones far more: the estimate made at the first lot is
/// well under what it takes, and holding it whole is given up on the way.
#[tokio::test]
async fn an_open_holding_it_whole_stops_when_it_takes_more_than_reckoned() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    for n in 1..=10 {
        let mut plain = upsert("notes", n, i64::from(n));
        if let Mutation::Upsert { properties, .. } = &mut plain {
            properties.insert("title".into(), "x".repeat(2000).into());
        }
        writer.commit(vec![plain]).await.unwrap();
    }
    for n in 11..=20 {
        let mut dense = upsert("notes", n, i64::from(n));
        if let Mutation::Upsert { properties, .. } = &mut dense {
            properties.insert("tags".into(), vec![""; 500].into());
        }
        writer.commit(vec![dense]).await.unwrap();
    }
    let (held, _) = whole(&cluster).await;

    let refused = open_uploads_refused(&cluster, 0, 16 << 10, held / 2).await;

    assert!(matches!(refused, Err(StorageError::Blob { .. })));
}
