//! What a copy that loads again is counted as (node memory note, M6b): as it
//! reads a checkpoint, not as it replays logs it has no checkpoint for.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::AtomicU64;

use common::*;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use vellev_storage::account::{note, Account, Loads, FLOOR};
use vellev_storage::{Batch, Embedded, Follower, Writer};

struct Noting;

// SAFETY: every call goes to the system's allocator as it came.
unsafe impl GlobalAlloc for Noting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        note(-(layout.size() as isize));
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static NOTING: Noting = Noting;

/// The account of the last load `loads` counted.
fn last(loads: &Loads) -> Arc<Mutex<Option<Arc<Account>>>> {
    let last = Arc::new(Mutex::new(None));
    let told = last.clone();
    loads.watch(move |account| *told.lock().unwrap() = Some(account));
    last
}

/// What a fresh open of what is committed holds.
async fn fresh(cluster: &Cluster) -> isize {
    let committed = cluster.committed().await;
    let account = Account::new();
    let open = Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
    let follower = account.of(open).await.unwrap();
    let held = account.held();
    drop(follower);
    held
}

/// Commit so many requests that the checkpoint's record of those answered
/// is far more than an account's floor.
async fn many_requests(writer: &Writer) {
    for n in 0..3_000 {
        let batch = Batch {
            request: Some(RequestId::generate()),
            mutations: vec![upsert("docs", (n % 200) as u8, n)],
        };
        let answers = writer.commit_batches(vec![batch], Embedded::new()).await;
        answers.unwrap().pop().unwrap().unwrap();
    }
}

/// A load again is held to what it holds as a first load is: what it reads
/// its checkpoint from is no less its own.
#[tokio::test]
async fn a_load_again_is_not_counted_under_what_it_holds() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("docs")]).await.unwrap();
    let committed = cluster.committed().await;
    let follower = Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed)
        .await
        .unwrap();
    let loads = Arc::new(Loads::default());
    follower.loading_into(loads.clone());
    let account = last(&loads);
    many_requests(&writer).await;
    writer.flush().await.unwrap();

    follower.catch_up(&cluster.committed().await).await.unwrap();
    let said = account.lock().unwrap().take().expect("counted").held();
    let holds = fresh(&cluster).await;
    println!("said {said} holds {holds}");
    assert!(
        said >= holds - FLOOR as isize,
        "caught up: {said} counted, {holds} held"
    );
}

/// The most `loads` said as a file whose name has `of` in it was read.
#[derive(Debug)]
struct Sampled {
    inner: Arc<dyn Blobs>,
    loads: Arc<Loads>,
    of: Mutex<&'static str>,
    most: AtomicU64,
}

#[async_trait]
impl Blobs for Sampled {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.contains(*self.of.lock().unwrap()) {
            let said = self.loads.loading().unwrap_or(0);
            self.most.fetch_max(said, Ordering::SeqCst);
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
async fn a_copy_loading_a_checkpoint_again_is_counted_and_one_replaying_logs_is_not() {
    let cluster = Cluster::new().await;
    let loads = Arc::new(Loads::default());
    let blobs = Arc::new(Sampled {
        inner: cluster.blobs.clone(),
        loads: loads.clone(),
        of: Mutex::new(".log"),
        most: AtomicU64::new(0),
    });
    let writer = cluster.writer().await;
    writer.commit(vec![create("docs")]).await.unwrap();
    let committed = cluster.committed().await;
    let follower = Follower::open(cluster.key.clone(), blobs.clone(), &committed)
        .await
        .unwrap();
    follower.loading_into(loads.clone());

    writer.commit(vec![upsert("docs", 1, 1)]).await.unwrap();
    blobs.most.store(0, Ordering::SeqCst);
    follower.catch_up(&cluster.committed().await).await.unwrap();
    assert_eq!(blobs.most.load(Ordering::SeqCst), 0);

    writer.commit(vec![upsert("docs", 2, 2)]).await.unwrap();
    writer.flush().await.unwrap();
    *blobs.of.lock().unwrap() = ".segment";
    follower.catch_up(&cluster.committed().await).await.unwrap();
    assert!(blobs.most.load(Ordering::SeqCst) > FLOOR);
    assert_eq!(loads.loading(), Some(0));
}

/// A restore loads what it goes back to before it puts it back: that load
/// is counted from its first read.
#[tokio::test]
async fn what_a_restore_loads_to_go_back_to_is_counted() {
    let cluster = Cluster::new().await;
    let loads = Arc::new(Loads::default());
    let blobs = Arc::new(Sampled {
        inner: cluster.blobs.clone(),
        loads: loads.clone(),
        of: Mutex::new(".log"),
        most: AtomicU64::new(0),
    });
    let (lease, committed) = cluster.lease().await;
    let writer = Writer::open(
        blobs.clone(),
        cluster.coordinator.clone(),
        lease,
        &committed,
    )
    .await
    .unwrap()
    .loading_into(loads.clone());
    writer.commit(vec![create("docs")]).await.unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("docs", 1, 1)]).await.unwrap();
    let then = cluster.committed().await;
    writer.commit(vec![upsert("docs", 2, 2)]).await.unwrap();

    blobs.most.store(0, Ordering::SeqCst);
    let restored = writer.restore(then.manifest.as_ref(), then.log_position);
    restored.await.unwrap();
    assert!(blobs.most.load(Ordering::SeqCst) > FLOOR);
}

const KEPT: usize = 1 << 20;

/// A store that keeps [`KEPT`] bytes of its own at each read, as one opening
/// connections keeps them.
#[derive(Debug, Default)]
struct Pooling {
    inner: InMemory,
    keeping: AtomicBool,
    kept: Mutex<Vec<Vec<u8>>>,
    /// Reads still to answer with a stream that holds [`KEPT`] bytes and
    /// then fails, as a connection dropped mid-answer does.
    failing: AtomicUsize,
}

impl std::fmt::Display for Pooling {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Pooling")
    }
}

#[async_trait]
impl ObjectStore for Pooling {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if self.keeping.load(Ordering::SeqCst) {
            self.kept.lock().unwrap().push(vec![0; KEPT]);
        }
        let found = self.inner.get_opts(location, options).await?;
        let fail = self
            .failing
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        if fail.is_err() {
            return Ok(found);
        }
        let (meta, range, attributes) = (found.meta, found.range, found.attributes);
        let holds = vec![0u8; KEPT];
        let failed = futures::stream::once(async move {
            drop(holds);
            Err(object_store::Error::Generic {
                store: "Pooling",
                source: "the connection was dropped".into(),
            })
        });
        // Held by the stream until it is dropped, unread or read.
        let held = vec![0u8; KEPT];
        let failed = futures::StreamExt::map(failed, move |answer| {
            let _ = &held;
            answer
        });
        Ok(GetResult {
            payload: GetResultPayload::Stream(Box::pin(failed)),
            meta,
            range,
            attributes,
        })
    }
    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }
    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// What an open through `commits` is booked with.
async fn opened_through(cluster: &Cluster, commits: Arc<Unreliable>) -> isize {
    let committed = cluster.committed().await;
    let account = Account::new();
    let key = cluster.key.clone();
    let open = Follower::open_through(key, cluster.blobs.clone(), commits, &committed);
    let follower = account.of(open).await.unwrap();
    let held = account.held();
    drop(follower);
    held
}

/// A cluster with logs to replay past a checkpoint, over `store`.
async fn with_logs(store: Arc<Pooling>) -> Cluster {
    let mut cluster = Cluster::new().await;
    cluster.blobs = Arc::new(ObjectBlobs::new(store));
    let writer = cluster.writer().await;
    writer.commit(vec![create("docs")]).await.unwrap();
    writer.flush().await.unwrap();
    for n in 0..20 {
        writer.commit(vec![upsert("docs", n, 1)]).await.unwrap();
    }
    cluster
}

/// What the store keeps for itself as it is read is its own, not the load's.
#[tokio::test]
async fn what_the_store_keeps_for_itself_is_no_loads() {
    let store = Arc::new(Pooling::default());
    let cluster = with_logs(store.clone()).await;
    let commits = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let plain = opened_through(&cluster, commits.clone()).await;
    store.keeping.store(true, Ordering::SeqCst);
    let pooled = opened_through(&cluster, commits).await;
    assert!(!store.kept.lock().unwrap().is_empty(), "nothing read");
    assert!(
        pooled <= plain + FLOOR as isize,
        "{pooled} booked, {plain} without the store's own"
    );
}

/// As [`what_the_store_keeps_for_itself_is_no_loads`], of the coordinator.
#[tokio::test]
async fn what_the_coordinator_keeps_for_itself_is_no_loads() {
    let cluster = with_logs(Arc::new(Pooling::default())).await;
    let commits = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let plain = opened_through(&cluster, commits.clone()).await;
    commits.keeps.store(KEPT, Ordering::SeqCst);
    let pooled = opened_through(&cluster, commits.clone()).await;
    assert!(
        !commits.kept.lock().unwrap().is_empty(),
        "no commits listed"
    );
    assert!(
        pooled <= plain + FLOOR as isize,
        "{pooled} booked, {plain} without the coordinator's own"
    );
}

/// A read that fails part way and is asked for again takes nothing off the
/// load's count that was never on it.
#[tokio::test]
async fn a_read_that_failed_part_way_takes_nothing_off_the_count() {
    let store = Arc::new(Pooling::default());
    let cluster = with_logs(store.clone()).await;
    let commits = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let plain = opened_through(&cluster, commits.clone()).await;
    store.failing.store(1, Ordering::SeqCst);
    let retried = opened_through(&cluster, commits).await;
    assert_eq!(store.failing.load(Ordering::SeqCst), 0, "no read failed");
    assert!(
        retried >= plain - FLOOR as isize,
        "{retried} booked after a failed read, {plain} without"
    );
}
