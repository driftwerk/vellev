//! An open that replays more than it may hold builds segments as it goes and
//! commits them once (DW-1052).

mod common;

use common::*;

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
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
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
