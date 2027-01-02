//! What the tests of the hard line share: the store that holds a put, the
//! measure a test sets, and the nodes and tenants they make.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::sync::Notify;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{AnonBytes, HardLine, MergesStopped, Node, Settings, Tenant};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator};
use vellev_storage::{Holding, MergeBuilds, Mutation, State};

pub const NOTES: u128 = 10;

pub fn tenant(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

pub fn notes() -> Mutation {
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

pub fn note(n: u128) -> Mutation {
    Mutation::Upsert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        properties: serde_json::json!({ "title": format!("note {n} of a few") })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0, n as f32]),
        only_if_version: None,
    }
}

/// A hold of a tenant's next put of an index file: how many puts have come to
/// it, and what lets the held one go on.
#[derive(Clone, Debug)]
pub struct IndexHold {
    pub reached: Arc<AtomicU64>,
    pub release: Arc<Notify>,
}

/// A store that holds the next put of each tenant named by [`Self::hold`].
#[derive(Debug)]
pub struct HeldPuts {
    inner: Arc<dyn Blobs>,
    holds: Mutex<HashMap<String, Arc<Notify>>>,
    /// The next put of an index file of each tenant named by
    /// [`Self::hold_index`]: how many have come to it, and its release.
    index_holds: Mutex<HashMap<String, IndexHold>>,
    /// How many listings have been asked for, as a clean asks.
    pub listings: AtomicU64,
}

impl HeldPuts {
    pub fn new() -> Arc<Self> {
        let inner: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        Arc::new(Self {
            inner,
            holds: Mutex::default(),
            index_holds: Mutex::default(),
            listings: AtomicU64::new(0),
        })
    }

    /// Hold `tenant`'s next put of an index file until the notify given back
    /// is told, counting it, in what is given back, when it comes to be held.
    pub fn hold_index(&self, tenant: &str) -> IndexHold {
        let held = IndexHold {
            reached: Arc::new(AtomicU64::new(0)),
            release: Arc::new(Notify::new()),
        };
        self.index_holds
            .lock()
            .unwrap()
            .insert(tenant.into(), held.clone());
        held
    }

    /// Hold `tenant`'s next put until the notify given back is told.
    pub fn hold(&self, tenant: &str) -> Arc<Notify> {
        let release = Arc::new(Notify::new());
        self.holds
            .lock()
            .unwrap()
            .insert(tenant.into(), release.clone());
        release
    }
}

#[async_trait::async_trait]
impl Blobs for HeldPuts {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        let tenant = key.split('/').next().unwrap_or_default();
        let held = self.holds.lock().unwrap().remove(tenant);
        if let Some(release) = held {
            release.notified().await;
        }
        if key.ends_with(".index") {
            let index = self.index_holds.lock().unwrap().remove(tenant);
            if let Some(IndexHold { reached, release }) = index {
                reached.fetch_add(1, Ordering::SeqCst);
                release.notified().await;
            }
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.listings.fetch_add(1, Ordering::SeqCst);
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// The line under which a test keeps the memory it measures, or over it.
pub const AT: u64 = 10_000;
/// What the memory is past the line with nothing else said.
pub const OVER: u64 = AT + 1;

/// A measure the test sets: `base`, and `each` for every build under way.
#[derive(Debug, Default)]
pub struct Measure {
    pub base: AtomicU64,
    pub each: AtomicU64,
    pub builds: OnceLock<Arc<MergeBuilds>>,
}

impl Measure {
    pub fn says(&self, bytes: u64) {
        self.base.store(bytes, Ordering::SeqCst);
    }

    pub fn now(&self) -> u64 {
        let builds = self.builds.get().map_or(0, |builds| builds.under_way());
        self.base.load(Ordering::SeqCst) + self.each.load(Ordering::SeqCst) * builds as u64
    }
}

impl AnonBytes for Measure {
    fn anon(&self) -> Option<u64> {
        Some(self.now())
    }
}

/// A node on `blobs` that flushes every `flush_rows` rows, with a line at
/// [`AT`] on `measure` whose stops are `settle` apart.
pub fn node_with(
    blobs: Arc<dyn Blobs>,
    measure: &Arc<Measure>,
    settle: Duration,
    set: impl FnOnce(&mut Settings),
) -> Node {
    let coordinator = Arc::new(MemoryCoordinator::default());
    node_on(coordinator, blobs, measure, settle, set)
}

/// As [`node_with`], on `coordinator`.
pub fn node_on(
    coordinator: Arc<dyn Coordinator>,
    blobs: Arc<dyn Blobs>,
    measure: &Arc<Measure>,
    settle: Duration,
    set: impl FnOnce(&mut Settings),
) -> Node {
    let mut settings = Settings {
        warm: None,
        flush_rows: NOTES as usize,
        tenant_idle: Duration::from_secs(60 * 60),
        hard_line: Some(HardLine {
            writes_at: u64::MAX,
            merges_under: u64::MAX,
            at: AT,
            rise: 500,
            every: Duration::from_secs(1),
            settle,
            anon: measure.clone(),
        }),
        ..Settings::new(NodeId::generate("node"))
    };
    set(&mut settings);
    let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
    let node = Node::new(coordinator, blobs, embedders, settings);
    let _ = measure.builds.set(node.merge_builds().clone());
    node
}

pub async fn within<T>(limit: u64, what: &str, work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(limit), work)
        .await
        .unwrap_or_else(|_| panic!("{what} within {limit} s"))
}

pub async fn until(limit: u64, what: &str, holds: impl Fn() -> bool) {
    within(limit, what, async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// Tenant `name` with four flushes' worth of notes, each flushed by the
/// node: its round then merges them. Not held after.
pub async fn four_flushes(node: &Node, name: &str) {
    node.create_tenant(&tenant(name)).await.unwrap();
    flushed_four_times(&node.tenant(&tenant(name)).await.unwrap()).await;
}

/// `held` given four flushes' worth of notes, each flushed by its node.
pub async fn flushed_four_times(held: &Tenant) {
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        let flushed = || held.read(State::unflushed) == 0;
        until(30, "the node never flushed the tenant", flushed).await;
    }
}

/// Tenants "b" then "a", each merge planned and held, "b"'s first: the one
/// planned last is not the last by name.
pub async fn two_planned(node: &Node, holding: Holding) {
    node.merge_builds().hold(Some(holding));
    for (held, name) in [(1, "b"), (2, "a")] {
        four_flushes(node, name).await;
        until(30, "the merge never came to build", || {
            node.merge_builds().held() == held
        })
        .await;
    }
}

pub fn segments(tenant: &Tenant) -> usize {
    tenant.read(|state| state.segments().count())
}

pub fn open_tenants(node: &Node) -> Vec<String> {
    let figures = node.tenant_figures();
    let mut open: Vec<String> = figures.iter().map(|(id, _)| id.to_string()).collect();
    open.sort();
    open
}

pub fn line_stops(node: &Node) -> u64 {
    node.merges().hard_line_stops
}

pub fn counted_as_let_go(stops: u64) -> MergesStopped {
    MergesStopped {
        let_go: stops,
        ..MergesStopped::default()
    }
}
