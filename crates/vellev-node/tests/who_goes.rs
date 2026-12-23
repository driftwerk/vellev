//! Who a sweep lets go (M7b PR 5b): a tenant none of whose merges has
//! planned, whose building lock is free, goes; its merge queued for a turn
//! is stopped at the take, counted once, and none begins on it after; so is
//! one that holds its turn and has not yet marked its plan, which plans with
//! no lock. A tenant whose merge has planned is kept, whatever its tasks are doing.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{KeptBySweeps, MergesStopped, Node, Settings, Tenant};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator};
use vellev_storage::{Holding, Mutation, State, MERGE_BUILDS};

const NOTES: u128 = 10;

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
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

fn note(n: u128) -> Mutation {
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

/// A store that holds the next put of each tenant named by [`Self::hold`].
#[derive(Debug)]
struct HeldPuts {
    inner: Arc<dyn Blobs>,
    holds: Mutex<HashMap<String, Arc<Notify>>>,
}

impl HeldPuts {
    fn new() -> Arc<Self> {
        let inner: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        Arc::new(Self {
            inner,
            holds: Mutex::default(),
        })
    }

    /// Hold `tenant`'s next put until the notify given back is told.
    fn hold(&self, tenant: &str) -> Arc<Notify> {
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
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// A node on `blobs` that flushes every `NOTES` rows and lets a tenant go
/// after a second unused, and no sooner than a sweep asked for here.
fn node_on(blobs: Arc<dyn Blobs>) -> Node {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
    let settings = Settings {
        warm: None,
        flush_rows: NOTES as usize,
        tenant_idle: Duration::from_secs(1),
        ..Settings::new(NodeId::generate("node"))
    };
    Node::new(
        coordinator,
        blobs,
        Arc::new(Embedders::new(EmbedSettings::default())),
        settings,
    )
}

async fn within<T>(limit: u64, what: &str, work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(limit), work)
        .await
        .unwrap_or_else(|_| panic!("{what} within {limit} s"))
}

async fn until(limit: u64, what: &str, holds: impl Fn() -> bool) {
    within(limit, what, async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// Tenant `name` with four flushes' worth of notes, each flushed by the
/// node: its round then merges them. Not held after.
async fn four_flushes(node: &Node, name: &str) {
    node.create_tenant(&tenant(name)).await.unwrap();
    flushed_four_times(&node.tenant(&tenant(name)).await.unwrap()).await;
}

/// `held` given four flushes' worth of notes, each flushed by its node.
async fn flushed_four_times(held: &Tenant) {
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        let flushed = || held.read(State::unflushed) == 0;
        until(30, "the node never flushed the tenant", flushed).await;
    }
}

/// `node`'s merge builds all held at their start by tenants "a0", "a1",
/// ...: every turn taken, and each of them planned.
async fn every_turn_taken(node: &Node) {
    let builds = node.merge_builds();
    builds.hold(Some(Holding::UntilLetGo));
    for held in 0..MERGE_BUILDS {
        four_flushes(node, &format!("a{held}")).await;
    }
    until(30, "the builds never held every turn", || {
        builds.held() == MERGE_BUILDS
    })
    .await;
}

/// Tenant "b", its merge queued for a turn among those all taken, and three
/// notes unflushed, so that letting it go flushes: its next put held until
/// the notify given back is told.
async fn queued_for_a_turn(node: &Node, store: &HeldPuts) -> Arc<Notify> {
    four_flushes(node, "b").await;
    let b = node.tenant(&tenant("b")).await.unwrap();
    b.write((100..103).map(note).collect::<Vec<Mutation>>())
        .await
        .unwrap();
    drop(b);
    until(30, "b's merge never queued for a turn", || {
        node.merge_builds().asking() == 1
    })
    .await;
    store.hold("b")
}

/// Every tenant unused for longer than a sweep keeps one regardless.
async fn unused_long_enough() {
    tokio::time::sleep(Duration::from_millis(1_200)).await;
}

/// M7-R10: a merge queued for a turn when its tenant is taken is stopped
/// there, counted once as `let_go` while the let-go's flush is yet held, and
/// takes no turn once one is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_queued_for_a_turn_is_stopped_at_the_take_and_takes_none() {
    let store = HeldPuts::new();
    let node = node_on(store.clone());
    every_turn_taken(&node).await;
    let b_put = queued_for_a_turn(&node, &store).await;
    let b_key = node
        .tenant(&tenant("b"))
        .await
        .unwrap()
        .partition()
        .key()
        .clone();
    unused_long_enough().await;
    let sweeping = tokio::spawn({
        let node = node.clone();
        async move { node.sweep_now().await }
    });
    until(30, "the merge queued was not stopped at the take", || {
        node.merges().stopped.let_go == 1
    })
    .await;
    assert!(!sweeping.is_finished(), "the let-go's flush was not held");
    let builds = node.merge_builds().clone();
    for _ in 0..MERGE_BUILDS {
        builds.let_one_go();
    }
    // A build that took a turn now is held at its start: none is.
    until(30, "the turns were never all free", || {
        builds.held() == 0 && builds.turns_free() == MERGE_BUILDS
    })
    .await;
    assert_eq!(builds.asking(), 0, "the merge stopped asks for a turn");
    assert!(
        !builds.under_way_for(&b_key),
        "the merge stopped took a turn"
    );
    builds.hold(None);
    assert_eq!(builds.draining(), 0);
    b_put.notify_one();
    within(30, "the sweep never ended", sweeping).await.unwrap();
    assert_eq!(
        node.merges().stopped,
        MergesStopped {
            let_go: 1,
            ..MergesStopped::default()
        },
        "counted once, and as nothing else"
    );
}

/// M7-R8: a tenant's let-go flush held by a store, its merge having been
/// queued, another tenant's merge takes the turn freed, not the merge of the
/// tenant going.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_tenants_merge_takes_the_turn_a_tenant_going_would_have() {
    let store = HeldPuts::new();
    let node = node_on(store.clone());
    every_turn_taken(&node).await;
    let b_put = queued_for_a_turn(&node, &store).await;
    let b_key = node
        .tenant(&tenant("b"))
        .await
        .unwrap()
        .partition()
        .key()
        .clone();
    four_flushes(&node, "c").await;
    unused_long_enough().await;
    // "c" is used now, and is not taken: only "b" is.
    let c = node.tenant(&tenant("c")).await.unwrap();
    let sweeping = tokio::spawn({
        let node = node.clone();
        async move { node.sweep_now().await }
    });
    until(30, "the merge queued was not stopped at the take", || {
        node.merges().stopped.let_go == 1
    })
    .await;
    let builds = node.merge_builds().clone();
    for _ in 0..MERGE_BUILDS {
        builds.let_one_go();
    }
    until(30, "the second tenant's merge never took the turn", || {
        builds.under_way_for(c.partition().key())
    })
    .await;
    assert!(!sweeping.is_finished(), "the let-go's flush was not held");
    assert_eq!(builds.asking(), 0, "the merge of the tenant going asks");
    assert!(
        !builds.under_way_for(&b_key),
        "the merge of the tenant going took a turn"
    );
    builds.hold(None);
    b_put.notify_one();
    within(30, "the sweep never ended", sweeping).await.unwrap();
}

/// M7-R-C: a tenant whose merge has planned is kept, and its merge is not
/// stopped, however long it is unused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_whose_merge_has_planned_is_kept_and_its_merge_goes_on() {
    let node = node_on(HeldPuts::new());
    every_turn_taken(&node).await;
    unused_long_enough().await;
    node.sweep_now().await;
    node.sweep_now().await;
    assert_eq!(node.let_go().idle, 0, "a tenant with a merge planned went");
    assert_eq!(node.merges().stopped, MergesStopped::default());
    assert_eq!(node.merge_builds().draining(), 0);
    assert_eq!(
        node.kept_by_sweeps(),
        KeptBySweeps {
            held: 2 * MERGE_BUILDS as u64,
            building: 0,
        },
        "each tenant kept by each sweep, as held"
    );
    node.merge_builds().hold(None);
    until(30, "the merges never ended", || {
        node.merge_builds().turns_free() == MERGE_BUILDS
    })
    .await;
    assert_eq!(node.merges().stopped, MergesStopped::default());
}

/// M7-R-A, the order at the take, as item 13 leaves it: a merge that holds
/// its turn and plans with no lock, its plan not yet marked, leaves the lock
/// free, so a sweep stops it there, as it does one queued for a turn, and
/// lets its tenant go. The merge, let on, is dropped and reckons nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_at_its_plan_not_yet_marked_is_stopped_at_the_take_and_its_tenant_goes() {
    let node = node_on(HeldPuts::new());
    node.create_tenant(&tenant("p")).await.unwrap();
    let held = node.tenant(&tenant("p")).await.unwrap();
    let gate = held.hold_merges_at_plan();
    flushed_four_times(&held).await;
    within(30, "the merge never planned", gate.reached.notified()).await;
    drop(held);
    unused_long_enough().await;
    node.sweep_now().await;
    assert_eq!(node.let_go().idle, 1, "a merge at its plan kept its tenant");
    assert_eq!(
        node.merges().stopped,
        MergesStopped {
            let_go: 1,
            ..MergesStopped::default()
        },
        "counted once, and as nothing else"
    );
    gate.release.notify_one();
    until(30, "the merge never ended", || {
        node.merge_builds().turns_free() == MERGE_BUILDS
    })
    .await;
    assert_eq!(node.merge_builds().largest_reckoned(), 0);
}

/// M2, in the node: the size ratio counts a segment under the node's own
/// `flush_rows` as that many, so that a flush far larger than the three after
/// it is not merged with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_nodes_merges_count_a_small_segment_as_its_own_flush() {
    let node = node_on(HeldPuts::new());
    node.create_tenant(&tenant("t")).await.unwrap();
    let held = node.tenant(&tenant("t")).await.unwrap();
    let flushed = || held.read(State::unflushed) == 0;
    held.write(vec![notes()]).await.unwrap();
    let mut from = 0;
    for rows in [10 * NOTES, NOTES, NOTES, NOTES] {
        let batch: Vec<Mutation> = (from..from + rows).map(note).collect();
        from += rows;
        held.write(batch).await.unwrap();
        until(30, "the node never flushed the tenant", flushed).await;
    }
    held.compact(Duration::from_secs(60 * 60)).await.unwrap();
    assert_eq!(held.read(|state| state.segments().count()), 4);
    // Three flushes of a row count as whole ones beside a whole one.
    node.create_tenant(&tenant("u")).await.unwrap();
    let held = node.tenant(&tenant("u")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    held.write((0..NOTES).map(note).collect::<Vec<_>>())
        .await
        .unwrap();
    until(30, "the node never flushed the tenant", || {
        held.read(State::unflushed) == 0
    })
    .await;
    for row in NOTES..NOTES + 3 {
        held.write(vec![note(row)]).await.unwrap();
        held.flush().await.unwrap();
    }
    held.compact(Duration::from_secs(60 * 60)).await.unwrap();
    assert_eq!(held.read(|state| state.segments().count()), 1);
}
