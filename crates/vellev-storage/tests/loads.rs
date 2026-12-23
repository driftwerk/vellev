//! What a copy that loads again is counted as (node memory note, M6b): as it
//! reads a checkpoint, not as it replays logs it has no checkpoint for.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::AtomicU64;

use common::*;
use vellev_storage::account::{note, Loads};
use vellev_storage::Follower;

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
    assert!(blobs.most.load(Ordering::SeqCst) > 0);
    assert_eq!(loads.loading(), Some(0));
}
