//! The queue for the node's one index repair moves on where a tenant in it
//! makes no round that would (VEL-84).
//!
//! The queue is the process's, and the end of any round moves it on. These
//! tests tell which call moved it, so they live in a file of their own,
//! where no round runs but theirs, and run one at a time in it. The first
//! two hold the repair themselves, so that no tenant's repair ending wakes
//! another.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::memory::InMemory;
use vellev_core::{
    Bm25, Collection, CollectionName, Distance, Embedding, EmbeddingProvider, NodeId, ObjectId,
    TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Node, Settings, Tenant};
use vellev_storage::blobs::{Blobs, ObjectBlobs};
use vellev_storage::coordinator::MemoryCoordinator;
use vellev_storage::Mutation;

/// Held by each test: one at a time, so that none's round moves another's
/// queue.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Cluster {
    coordinator: Arc<MemoryCoordinator>,
    store: Arc<dyn Blobs>,
}

impl Cluster {
    /// A node of this cluster that flushes every `flush_rows` rows. Its
    /// timed rounds are an hour apart, and a hold that has lapsed is renewed,
    /// and looked at again, only after minutes: within a test a tenant runs
    /// the rounds its flushes ask for and no other.
    fn node(&self, flush_rows: usize) -> Node {
        Node::new(
            self.coordinator.clone(),
            self.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                flush_rows,
                clustered_above: 4_000,
                lease: Duration::from_secs(10 * 60),
                warm: None,
                ..Settings::new(NodeId::generate("node"))
            },
        )
    }
}

fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

fn notes() -> CollectionName {
    CollectionName::new("notes").unwrap()
}

fn create() -> Mutation {
    Mutation::CreateCollection(Box::new(Collection {
        name: notes(),
        properties: vec![],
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

async fn written(held: &Tenant, rows: std::ops::Range<u64>) {
    let rows: Vec<u64> = rows.collect();
    for batch in rows.chunks(500) {
        let row = |&n: &u64| Mutation::Upsert {
            collection: notes(),
            id: ObjectId(uuid::Uuid::from_u128(u128::from(n))),
            properties: Default::default(),
            vector: Some(vec![(n as f32).cos(), (n as f32).sin()]),
            only_if_version: None,
        };
        held.write(batch.iter().map(row).collect::<Vec<_>>())
            .await
            .unwrap();
    }
}

/// A cluster with the tenants `lacking`, each with a segment whose index
/// file is damaged, and the tenants `empty`.
async fn damaged(lacking: &[&str], empty: &[&str]) -> Cluster {
    let cluster = Cluster {
        coordinator: Arc::new(MemoryCoordinator::default()),
        store: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
    };
    let node = cluster.node(50_000);
    for id in lacking.iter().chain(empty) {
        node.create_tenant(&tenant(id)).await.unwrap();
        let held = node.tenant(&tenant(id)).await.unwrap();
        held.write(vec![create()]).await.unwrap();
    }
    for id in lacking {
        let held = node.tenant(&tenant(id)).await.unwrap();
        written(&held, 1..4_101).await;
        held.flush().await.unwrap();
    }
    node.shutdown().await;
    let files = cluster.store.list("").await.unwrap();
    let mut indexes = 0;
    for index in files.iter().filter(|file| file.key.ends_with(".index")) {
        let mut bytes = cluster.store.get(&index.key).await.unwrap().to_vec();
        *bytes.last_mut().unwrap() ^= 0xff;
        cluster
            .store
            .put(&index.key, Bytes::from(bytes))
            .await
            .unwrap();
        indexes += 1;
    }
    assert_eq!(indexes, lacking.len(), "an index for each");
    cluster
}

async fn until(what: &str, holds: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(45), async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} never came"));
}

/// Flush `held`, for a round that finds the repair taken, and wait for it to
/// be the `nth` waiting and for that round to have ended.
async fn queued(held: &Tenant, nth: usize) {
    let ended = held.rounds_ended();
    written(held, 5_000..5_100).await;
    until("a tenant in the queue", || {
        vellev_node::tenants_waiting_for_index_repair() == nth && held.rounds_ended() > ended
    })
    .await;
}

fn lacking(held: &Tenant) -> usize {
    held.writer().partition().figures().index_missing
}

/// A round skipped, its tenant's hold having run out, moves the queue on.
#[tokio::test]
async fn a_round_skipped_for_a_lapsed_hold_passes_the_turn_on() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let cluster = damaged(&["gamma"], &["beta"]).await;
    let node = cluster.node(100);
    let turn = vellev_node::hold_index_repair_turn().await;
    let gamma = node.tenant(&tenant("gamma")).await.unwrap();
    let beta = node.tenant(&tenant("beta")).await.unwrap();
    queued(&gamma, 1).await;
    // Let go with no repair made, which wakes nobody.
    drop(turn);
    assert_eq!((lacking(&gamma), gamma.rounds_ended()), (1, 1));
    beta.lapse_hold();
    until("a wake for the tenant waiting", || lacking(&gamma) == 0).await;
    assert_eq!(beta.rounds_ended(), 0, "a round's end may have woken it");
}

/// A maintenance task that ends takes its tenant off the queue and moves it
/// on.
#[tokio::test]
async fn a_maintenance_task_that_ends_passes_the_turn_on() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let cluster = damaged(&["beta", "gamma"], &[]).await;
    let node = cluster.node(100);
    let turn = vellev_node::hold_index_repair_turn().await;
    let beta = node.tenant(&tenant("beta")).await.unwrap();
    let gamma = node.tenant(&tenant("gamma")).await.unwrap();
    queued(&beta, 1).await;
    queued(&gamma, 2).await;
    // Let go with no repair made, which wakes nobody.
    drop(turn);
    assert_eq!((lacking(&beta), lacking(&gamma)), (1, 1));
    assert_eq!((beta.rounds_ended(), gamma.rounds_ended()), (1, 1));
    beta.lose_hold();
    until("a wake for the tenant behind", || lacking(&gamma) == 0).await;
    assert_eq!((lacking(&beta), beta.rounds_ended()), (1, 1));
}

/// A repair that ends wakes one tenant: the one behind it waits for that
/// one's, and runs no round meanwhile.
#[tokio::test]
async fn a_repair_that_ends_wakes_one_tenant_only() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let cluster = damaged(&["alpha", "beta", "gamma"], &[]).await;
    let node = cluster.node(100);
    let alpha = node.tenant(&tenant("alpha")).await.unwrap();
    let gate = alpha.writer().hold_index_repairs();
    written(&alpha, 5_000..5_100).await;
    tokio::time::timeout(Duration::from_secs(30), gate.reached.notified())
        .await
        .expect("no repair was begun");
    let beta = node.tenant(&tenant("beta")).await.unwrap();
    queued(&beta, 1).await;
    let gamma = node.tenant(&tenant("gamma")).await.unwrap();
    queued(&gamma, 2).await;
    // The third's own repair is held, so that its round cannot end first.
    let held = gamma.writer().hold_index_repairs();
    gate.release.notify_one();
    until("the second's repair", || lacking(&beta) == 0).await;
    assert_eq!(gamma.rounds_ended(), 1, "woken beside the one ahead");
    held.release.notify_one();
    until("the third's repair", || {
        lacking(&gamma) == 0 && gamma.rounds_ended() > 1
    })
    .await;
    assert_eq!((beta.rounds_ended(), gamma.rounds_ended()), (2, 2));
}
