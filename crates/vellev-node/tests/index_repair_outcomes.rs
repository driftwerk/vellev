//! What becomes of a repair of a lost index file (VEL-84) where the node
//! stops it, where its tenant goes from under it, and where a read copy
//! takes what it makes (VEL-327).
//!
//! The tests say what comes of the repair, not in what order its steps go:
//! it is stopped and made again later, or it is never committed, or the copy
//! has the file. The node makes one repair at a time in the process, so the
//! tests here run one at a time, in a file of their own.

mod line_support;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use line_support::{node_on, until, HeldPuts, Measure, OVER};
use object_store::memory::InMemory;
use vellev_core::{
    Bm25, Collection, CollectionName, Distance, Embedding, EmbeddingProvider, NodeId, ObjectId,
    Partition, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, NodeError, Settings, Tenant};
use vellev_storage::blobs::{Blobs, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator, PartitionKey};
use vellev_storage::{Holding, Mutation};

/// Held by each test: one repair at a time in the process.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Vectors more than this get a clustered index.
const ABOVE: usize = 4_000;
/// Rows in the segment that lacks its index file.
const ROWS: u64 = 4_100;

fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

fn key(id: &str) -> PartitionKey {
    PartitionKey {
        tenant: tenant(id),
        partition: Partition::DEFAULT,
    }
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

/// Rows `rows` of notes with vectors, written to `held`.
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

/// The store and the coordinator of a cluster.
struct Cluster {
    coordinator: Arc<MemoryCoordinator>,
    store: Arc<HeldPuts>,
}

impl Cluster {
    fn new() -> Self {
        Self {
            coordinator: Arc::new(MemoryCoordinator::default()),
            store: HeldPuts::new(),
        }
    }

    /// A node with no line, that flushes every `flush_rows` rows. Its timed
    /// rounds are an hour apart, so within a test a tenant runs the rounds
    /// its flushes ask for and no other.
    fn plain(&self, flush_rows: usize) -> Node {
        Node::new(
            self.coordinator.clone(),
            self.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                flush_rows,
                clustered_above: ABOVE,
                lease: Duration::from_secs(10 * 60),
                warm: None,
                ..Settings::new(NodeId::generate("node"))
            },
        )
    }

    /// A node with a line at [`line_support::AT`] on `measure`, that flushes
    /// every `flush_rows` rows.
    fn lined(&self, measure: &Arc<Measure>, flush_rows: usize) -> Node {
        node_on(
            self.coordinator.clone(),
            self.store.clone(),
            measure,
            Duration::from_secs(60),
            |settings| {
                settings.flush_rows = flush_rows;
                settings.clustered_above = ABOVE;
                settings.lease = Duration::from_secs(10 * 60);
            },
        )
    }

    /// Each of `lacking` has a segment whose index file is damaged.
    async fn damaged(&self, lacking: &[&str]) {
        let node = self.plain(50_000);
        for id in lacking {
            node.create_tenant(&tenant(id)).await.unwrap();
            let held = node.tenant(&tenant(id)).await.unwrap();
            held.write(vec![create()]).await.unwrap();
            written(&held, 1..ROWS + 1).await;
            held.flush().await.unwrap();
        }
        node.shutdown().await;
        let files = self.store.list("").await.unwrap();
        let mut indexes = 0;
        for index in files.iter().filter(|file| file.key.ends_with(".index")) {
            let mut bytes = self.store.get(&index.key).await.unwrap().to_vec();
            *bytes.last_mut().unwrap() ^= 0xff;
            self.store
                .put(&index.key, Bytes::from(bytes))
                .await
                .unwrap();
            indexes += 1;
        }
        assert_eq!(indexes, lacking.len(), "an index for each");
    }

    /// The files the tenant `id` has in the store, but for index files: one
    /// a repair uploads before it commits is named by nothing, and a clean
    /// takes it.
    async fn files(&self, id: &str) -> Vec<String> {
        let listed = self.store.list(&format!("{id}/")).await.unwrap();
        let mut keys: Vec<String> = listed
            .into_iter()
            .map(|file| file.key)
            .filter(|key| !key.ends_with(".index"))
            .collect();
        keys.sort();
        keys
    }
}

/// How many segments of `held` lack the index file they are due.
fn lacking(held: &Tenant) -> usize {
    held.read(|state| state.index_missing(ABOVE))
}

fn rows(held: &Tenant) -> usize {
    held.read(|state| state.count(&notes()))
}

/// Wait for a repair to hold its build at its start, as a line stops it
/// there.
async fn building(node: &Node) {
    until(30, "a repair never came to build", || {
        node.merge_builds().held() == 1
    })
    .await;
}

/// `until`, for what waits on an index build, which takes a debug build
/// longer than that gives.
async fn repaired(what: &str, holds: impl Fn() -> bool) {
    line_support::within(60, what, async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// The line stops a repair under way, its tenant kept: the segment is left as
/// it was, with every row, and is given its file once it is tried again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repair_stopped_at_the_line_is_made_later_and_its_tenant_keeps_every_row() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let cluster = Cluster::new();
    cluster.damaged(&["acme"]).await;
    let measure = Arc::new(Measure::default());
    let node = cluster.lined(&measure, 100);
    let held = node.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(lacking(&held), 1);

    node.merge_builds().hold(Some(Holding::UntilLetGo));
    written(&held, 5_000..5_100).await;
    building(&node).await;
    measure.says(OVER);
    assert!(node.check_hard_line(), "the repair was not stopped");
    assert_eq!(node.merges().hard_line_stops, 1);
    // Held, the tenant is kept.
    assert_eq!(node.let_go().for_hard_line, 0);

    measure.says(0);
    node.merge_builds().hold(None);
    repaired("the stopped repair to end", || {
        held.writer().index_repairs_given_up() >= 1 && node.merge_builds().under_way() == 0
    })
    .await;
    assert_eq!(lacking(&held), 1, "a repair stopped made its file");
    assert_eq!(rows(&held), ROWS as usize + 100);

    // Tried again, it gives the segment its file, and no row is lost.
    held.writer().retry_index_repairs();
    written(&held, 5_100..5_200).await;
    repaired("the repair made again", || lacking(&held) == 0).await;
    assert_eq!(rows(&held), ROWS as usize + 200);
}

/// The line stops a repair under way, its tenant let go: the tenant comes
/// back with every row and the segment still lacking its file, and is given
/// it by its next round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repair_stopped_at_the_line_lets_go_a_tenant_that_is_given_its_file_when_it_is_opened_again(
) {
    let _alone = ONE_AT_A_TIME.lock().await;
    let cluster = Cluster::new();
    cluster.damaged(&["acme"]).await;
    let measure = Arc::new(Measure::default());
    let node = cluster.lined(&measure, 100);
    let held = node.tenant(&tenant("acme")).await.unwrap();
    node.merge_builds().hold(Some(Holding::UntilLetGo));
    written(&held, 5_000..5_100).await;
    building(&node).await;
    drop(held);
    measure.says(OVER);
    assert!(node.check_hard_line(), "the repair was not stopped");
    assert_eq!(node.let_go().for_hard_line, 1, "its tenant was kept");
    assert!(
        node.tenant_figures()
            .iter()
            .all(|(id, _)| *id != tenant("acme")),
        "its tenant is still open"
    );

    measure.says(0);
    node.merge_builds().hold(None);
    // Its lease is given back on a task of its own: opened again once it is.
    let again = line_support::within(30, "the tenant to open again", async {
        loop {
            match node.tenant(&tenant("acme")).await {
                Ok(again) => break again,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    })
    .await;
    assert_eq!(rows(&again), ROWS as usize + 100, "a row was lost");
    assert_eq!(lacking(&again), 1, "a repair stopped made its file");
    written(&again, 5_100..5_200).await;
    repaired("the repair of the tenant opened again", || {
        lacking(&again) == 0
    })
    .await;
    assert_eq!(rows(&again), ROWS as usize + 200);
}

/// A tenant dropped while its repair builds: the repair ends with nothing
/// committed, its turn is given back, and another tenant's repair goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_dropped_while_its_repair_builds_commits_nothing_and_gives_the_turn_back() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let cluster = Cluster::new();
    cluster.damaged(&["acme", "beta"]).await;
    let node = cluster.plain(100);
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    let beta = node.tenant(&tenant("beta")).await.unwrap();
    node.merge_builds().hold(Some(Holding::UntilLetGo));
    written(&acme, 5_000..5_100).await;
    building(&node).await;
    let before = cluster.files("acme").await;

    assert!(node.drop_tenant(&tenant("acme")).await.unwrap());
    node.merge_builds().hold(None);
    repaired("the dropped tenant's repair to end", || {
        node.merge_builds().under_way() == 0
    })
    .await;
    assert_eq!(
        cluster.files("acme").await,
        before,
        "a commit was made: a file was put"
    );
    let committed = cluster.coordinator.committed(&key("acme")).await.unwrap();
    assert_eq!(committed, None, "a commit was made for a dropped tenant");
    let refused = node.tenant(&tenant("acme")).await;
    assert!(
        matches!(refused, Err(NodeError::UnknownTenant(_))),
        "the tenant was opened: {:?}",
        refused.err()
    );

    // The turn it held is given back: another tenant's repair is made.
    written(&beta, 5_000..5_100).await;
    repaired("the other tenant's repair", || lacking(&beta) == 0).await;
}

/// A tenant dropped while its repair waits for a merge turn: the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_dropped_while_its_repair_waits_for_a_merge_turn_commits_nothing_and_gives_the_turn_back(
) {
    let _alone = ONE_AT_A_TIME.lock().await;
    let cluster = Cluster::new();
    cluster.damaged(&["acme", "beta"]).await;
    let node = cluster.plain(10);
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    let beta = node.tenant(&tenant("beta")).await.unwrap();
    // Two merges hold the node's builds, and the repair queues behind them.
    line_support::two_planned(&node, Holding::UntilLetGo).await;
    written(&acme, 5_000..5_010).await;
    until(30, "the repair never queued for a turn", || {
        node.merge_builds().asking() == 1
    })
    .await;
    let before = cluster.files("acme").await;

    assert!(node.drop_tenant(&tenant("acme")).await.unwrap());
    node.merge_builds().hold(None);
    repaired("the queue to clear", || {
        node.merge_builds().asking() == 0 && node.merge_builds().under_way() == 0
    })
    .await;
    assert_eq!(
        cluster.files("acme").await,
        before,
        "a commit was made: a file was put"
    );
    let committed = cluster.coordinator.committed(&key("acme")).await.unwrap();
    assert_eq!(committed, None, "a commit was made for a dropped tenant");

    written(&beta, 5_000..5_010).await;
    repaired("the other tenant's repair", || lacking(&beta) == 0).await;
}

/// A copy the node keeps for reads, held behind the index file its tenant's
/// writer lacked, takes up the file the writer's repair makes, and is not
/// opened again for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_copy_takes_up_the_index_file_a_repair_makes_and_is_not_reopened() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let cluster = Cluster::new();
    cluster.damaged(&["acme"]).await;
    let writer = cluster.plain(100);
    let reader = cluster.plain(100);
    let held = writer.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(lacking(&held), 1);

    let copy = reader
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .expect("a strong read is answered");
    assert_eq!(copy.read(|state| state.index_missing(ABOVE)), 1);
    assert_eq!(copy.read(|state| state.count(&notes())), ROWS as usize);

    written(&held, 5_000..5_100).await;
    repaired("the writer's repair", || lacking(&held) == 0).await;

    let read = reader
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .expect("a strong read is answered");
    assert!(copy.same_copy(&read), "the copy was opened again");
    assert_eq!(reader.copies_reopened(), 0);
    assert_eq!(
        read.read(|state| state.index_missing(ABOVE)),
        0,
        "the copy did not take up the file"
    );
    assert_eq!(
        read.read(|state| state.count(&notes())),
        ROWS as usize + 100
    );
}
