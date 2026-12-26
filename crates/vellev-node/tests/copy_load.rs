//! A read copy's load in parts that fails after some of it is applied
//! (DW-1214).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::task::JoinHandle;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, NodeError, Settings};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator};
use vellev_storage::Mutation;

/// The bound on unflushed rows of the nodes that read: a lot is a quarter of
/// it, and a load fetches a quarter of a lot ahead.
const BOUND: usize = 128 * 1024;
/// How many writes of one small row, each a log of its own.
const SMALL: u128 = 40;
/// The log whose second read fails: the walk back reads it first, and then
/// the load, which has by then applied a run of logs before it.
const FAILS: &str = "/log/00000000000000000025-";
/// The log after it, fetched while that one is.
const AFTER: &str = "/log/00000000000000000026-";

#[derive(Debug, Clone, Copy)]
enum How {
    /// The read of the file fails.
    Fetch,
    /// The file read is not one that decodes.
    Decode,
}

/// A store in which the second read of one log fails, once let to, and the
/// second read of another can be made to block its thread, so that nothing
/// stops the task that makes it.
#[derive(Debug)]
struct Store {
    inner: ObjectBlobs,
    reads: Mutex<HashMap<String, usize>>,
    fails: Mutex<Option<How>>,
    failing: AtomicBool,
    let_fail: tokio::sync::watch::Sender<bool>,
    sticks: AtomicBool,
    stuck: AtomicBool,
}

impl Store {
    /// How often the log whose name has `part` has been read.
    fn reads(&self, part: &str) -> usize {
        let reads = self.reads.lock().unwrap();
        let found = reads.iter().find(|(key, _)| key.contains(part));
        found.map_or(0, |(_, reads)| *reads)
    }
}

#[async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        let nth = {
            let mut reads = self.reads.lock().unwrap();
            let reads = reads.entry(key.into()).or_default();
            *reads += 1;
            *reads
        };
        let fails = *self.fails.lock().unwrap();
        if let (Some(how), 2, true) = (fails, nth, key.contains(FAILS)) {
            self.failing.store(true, Ordering::SeqCst);
            let mut let_fail = self.let_fail.subscribe();
            let_fail.wait_for(|fail| *fail).await.unwrap();
            return match how {
                How::Fetch => Err(vellev_storage::StorageError::Blob {
                    key: key.into(),
                    source: "connection reset".into(),
                }),
                How::Decode => Ok(Bytes::from_static(b"no log at all")),
            };
        }
        if nth == 2 && key.contains(AFTER) && self.sticks.load(Ordering::SeqCst) {
            self.stuck.store(true, Ordering::SeqCst);
            while self.sticks.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        self.inner.get(key).await
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Lets the blocked read go as the test ends, however it ends: a thread left
/// blocked would keep the runtime from shutting down.
struct Unstick(Arc<Store>);

impl Drop for Unstick {
    fn drop(&mut self) {
        self.0.sticks.store(false, Ordering::SeqCst);
    }
}

struct Shared {
    coordinator: Arc<dyn Coordinator>,
    store: Arc<Store>,
}

impl Shared {
    /// Tenant `acme`, written by a node with no bound and given up: a log
    /// that creates its collection, [`SMALL`] of one small row, and a last
    /// of one row so large that the walk back keeps no log.
    async fn written() -> Self {
        let shared = Self {
            coordinator: Arc::new(MemoryCoordinator::default()),
            store: Arc::new(Store {
                inner: ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new())),
                reads: Mutex::default(),
                fails: Mutex::default(),
                failing: AtomicBool::new(false),
                let_fail: tokio::sync::watch::Sender::new(false),
                sticks: AtomicBool::new(false),
                stuck: AtomicBool::new(false),
            }),
        };
        let node = shared.node(None);
        node.create_tenant(&tenant()).await.unwrap();
        let held = node.tenant(&tenant()).await.unwrap();
        held.write(vec![notes()]).await.unwrap();
        for n in 0..SMALL {
            held.write(vec![note(n, "a note")]).await.unwrap();
        }
        let large = "word ".repeat(13_000);
        held.write(vec![note(SMALL, &large)]).await.unwrap();
        node.shutdown().await;
        shared.store.reads.lock().unwrap().clear();
        shared
    }

    fn node(&self, unflushed_bytes: Option<usize>) -> Node {
        self.node_with(unflushed_bytes, |_| {})
    }

    fn node_with(&self, unflushed_bytes: Option<usize>, told: impl FnOnce(&mut Settings)) -> Node {
        let mut settings = Settings {
            warm: None,
            purge_after: Duration::ZERO,
            unflushed_bytes,
            ..Settings::new(NodeId::generate("node"))
        };
        told(&mut settings);
        Node::new(
            self.coordinator.clone(),
            self.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    }

    /// Three reads of `acme` waiting on one load that fails as `how`: each
    /// is told what failed, and one that asks afterwards is answered from a
    /// copy loaded afresh, with every row.
    async fn all_told(how: How, told: &str) {
        let shared = Self::written().await;
        let node = shared.node(Some(BOUND));
        *shared.store.fails.lock().unwrap() = Some(how);
        let reads = [reading(&node), reading(&node), reading(&node)];
        until("the load did not come to the log", || {
            shared.store.failing.load(Ordering::SeqCst)
        })
        .await;
        a_while().await;
        shared.store.let_fail.send_replace(true);
        for read in reads {
            let error = within("a waiting read", read).await.unwrap().unwrap_err();
            assert!(error.contains(told), "{error}");
        }
        assert_eq!(shared.store.reads(FAILS), 2, "loaded again");
        assert_eq!(node.opens().copies, 0);
        let rows = within("a later read", reading(&node))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows, SMALL as usize + 1);
        assert_eq!(shared.store.reads(FAILS), 4, "not loaded afresh");
    }
}

fn tenant() -> TenantId {
    TenantId::new("acme").unwrap()
}

fn notes() -> Mutation {
    Mutation::CreateCollection(Box::new(Collection {
        name: CollectionName::new("notes").unwrap(),
        properties: vec![Property::new("title", DataType::Text).searchable()],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "stand-in".into(),
            dimensions: 2,
            query_prefix: None,
            document_prefix: None,
            properties: vec![],
        },
        distance: Distance::Cosine,
        bm25: Bm25::default(),
        access_rule: None,
        backup: true,
    }))
}

fn note(n: u128, title: &str) -> Mutation {
    Mutation::Upsert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        properties: serde_json::json!({ "title": title })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0, 0.0]),
        only_if_version: None,
    }
}

/// A read of `acme`, on a task: how many rows it sees, or what it is told.
fn reading(node: &Node) -> JoinHandle<Result<usize, String>> {
    let node = node.clone();
    tokio::spawn(async move {
        let read = node.reader(&tenant(), Freshness::Eventual).await;
        let read = read.map_err(|error| error.to_string())?;
        let notes = CollectionName::new("notes").unwrap();
        Ok(read.read(|state| state.count(&notes)))
    })
}

async fn within<T>(what: &str, work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), work)
        .await
        .unwrap_or_else(|_| panic!("{what} within 30 s"))
}

async fn until(what: &str, holds: impl Fn() -> bool) {
    within(what, async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// Long enough for what nothing holds up to have ended.
async fn a_while() {
    tokio::time::sleep(Duration::from_millis(1_500)).await;
}

#[tokio::test]
async fn reads_are_all_told_of_a_log_that_is_not_fetched_part_way() {
    Shared::all_told(How::Fetch, "connection reset").await;
}

#[tokio::test]
async fn reads_are_all_told_of_a_log_that_does_not_decode_part_way() {
    Shared::all_told(How::Decode, "00000000000000000025-").await;
}

/// The load fails while the fetch of a later log, on a thread nothing can
/// stop, still holds what the load had built. A writer waits for that to be
/// freed, so that its replay does not run beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_waits_until_what_a_failed_load_held_is_freed() {
    let shared = Shared::written().await;
    let node = shared.node(Some(BOUND));
    let _unstick = Unstick(shared.store.clone());
    *shared.store.fails.lock().unwrap() = Some(How::Fetch);
    shared.store.sticks.store(true, Ordering::SeqCst);
    let read = reading(&node);
    until("the load did not come to the two logs", || {
        shared.store.failing.load(Ordering::SeqCst) && shared.store.stuck.load(Ordering::SeqCst)
    })
    .await;
    let writer = tokio::spawn({
        let node = node.clone();
        async move { node.tenant(&tenant()).await.map(|_| ()) }
    });
    until("the writer did not come to the copy", || {
        node.replay_marks() == 1
    })
    .await;
    shared.store.let_fail.send_replace(true);
    let error = within("the read", read).await.unwrap().unwrap_err();
    assert!(error.contains("connection reset"), "{error}");
    a_while().await;
    assert!(
        !writer.is_finished(),
        "the writer replayed beside what the failed load holds"
    );
    shared.store.sticks.store(false, Ordering::SeqCst);
    within("the open", writer).await.unwrap().unwrap();
}

/// A read of `acme` that has failed with the fetch of a later log still
/// stuck, holding what its load had built.
async fn failed_and_still_held(shared: &Shared, node: &Node) {
    *shared.store.fails.lock().unwrap() = Some(How::Fetch);
    shared.store.sticks.store(true, Ordering::SeqCst);
    let read = reading(node);
    until("the load did not come to the two logs", || {
        shared.store.failing.load(Ordering::SeqCst) && shared.store.stuck.load(Ordering::SeqCst)
    })
    .await;
    shared.store.let_fail.send_replace(true);
    let error = within("the read", read).await.unwrap().unwrap_err();
    assert!(error.contains("connection reset"), "{error}");
}

/// A writer that comes once the read has been told, when the failed opening
/// is let go of, waits all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_that_comes_after_a_failed_load_waits_for_what_it_held() {
    let shared = Shared::written().await;
    let node = shared.node(Some(BOUND));
    let _unstick = Unstick(shared.store.clone());
    failed_and_still_held(&shared, &node).await;
    let writer = tokio::spawn({
        let node = node.clone();
        async move { node.tenant(&tenant()).await.map(|_| ()) }
    });
    // One that did not wait may have come and gone.
    until("the writer did not come to the copy", || {
        node.replay_marks() == 1 || writer.is_finished()
    })
    .await;
    a_while().await;
    assert!(
        !writer.is_finished(),
        "the writer replayed beside what the failed load holds"
    );
    shared.store.sticks.store(false, Ordering::SeqCst);
    within("the open", writer).await.unwrap().unwrap();
}

/// Held past the writer's bound, it gives up and is told to try again, and
/// gets in once what the load held is freed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_gives_up_on_what_a_failed_load_holds_past_its_bound() {
    let shared = Shared::written().await;
    let node = shared.node_with(Some(BOUND), |told| {
        told.copy_let_go_within = Duration::from_millis(500);
    });
    let _unstick = Unstick(shared.store.clone());
    failed_and_still_held(&shared, &node).await;
    let refused = within("the open", node.tenant(&tenant())).await.err();
    assert!(
        matches!(
            refused,
            Some(NodeError::CopyHeld { wait, .. }) if wait == Duration::from_secs(5)
        ),
        "{refused:?}"
    );
    assert_eq!(node.opens_given_up_for_a_copy(), 1);
    shared.store.sticks.store(false, Ordering::SeqCst);
    a_while().await;
    within("the next open", node.tenant(&tenant()))
        .await
        .unwrap();
}
