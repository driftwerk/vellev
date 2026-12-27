//! A read waits for a writer's opening under way on its node rather than
//! open a copy beside it (node memory note, M6a).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    Partition, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, NodeError, OpeningHeld, Settings};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator, PartitionKey};
use vellev_storage::Mutation;

/// A store whose reads of one tenant's files, while held, wait.
#[derive(Debug)]
struct Store {
    inner: Arc<dyn Blobs>,
    held: tokio::sync::watch::Sender<Option<&'static str>>,
    waiting: AtomicUsize,
    /// While set, every read fails.
    failing: AtomicBool,
}

#[async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        let mut held = self.held.subscribe();
        if held.borrow().is_some_and(|tenant| key.contains(tenant)) {
            self.waiting.fetch_add(1, Ordering::SeqCst);
            held.wait_for(Option::is_none).await.unwrap();
        }
        if self.failing.load(Ordering::SeqCst) {
            let failed = "made to fail".to_string();
            return Err(vellev_storage::StorageError::Background(failed));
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

struct Shared {
    coordinator: Arc<dyn Coordinator>,
    store: Arc<Store>,
}

impl Shared {
    fn new() -> Self {
        let inner = Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        Self {
            coordinator: Arc::new(MemoryCoordinator::default()),
            store: Arc::new(Store {
                inner,
                held: tokio::sync::watch::Sender::default(),
                waiting: AtomicUsize::new(0),
                failing: AtomicBool::new(false),
            }),
        }
    }

    fn node(&self) -> Node {
        self.answering_within(Duration::from_secs(25))
    }

    /// A node whose callers wait `within` for an opening.
    fn answering_within(&self, within: Duration) -> Node {
        let settings = Settings {
            open_answer_within: within,
            warm: None,
            purge_after: Duration::ZERO,
            ..Settings::new(NodeId::generate("node"))
        };
        Node::new(
            self.coordinator.clone(),
            self.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    }

    /// Tenants `names`, written and given up, so that opening one reads
    /// its files.
    async fn written(&self, names: &[&str]) {
        let node = self.node();
        for name in names {
            node.create_tenant(&tenant(name)).await.unwrap();
            let held = node.tenant(&tenant(name)).await.unwrap();
            held.write(vec![notes()]).await.unwrap();
        }
        node.shutdown().await;
    }
}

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

async fn within<T>(what: &str, work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), work)
        .await
        .unwrap_or_else(|_| panic!("{what} within 30 s"))
}

fn opening(node: &Node, name: &'static str) -> tokio::task::JoinHandle<bool> {
    let node = node.clone();
    tokio::spawn(async move { node.tenant(&tenant(name)).await.is_ok() })
}

/// A read of `name`, on a task: whether it was answered from a copy.
fn reading(node: &Node, name: &'static str) -> tokio::task::JoinHandle<bool> {
    let node = node.clone();
    tokio::spawn(async move {
        let reader = node.reader(&tenant(name), Freshness::Eventual).await;
        reader.unwrap().follows()
    })
}

/// Long enough for a read that does not wait to have been answered, or to
/// have begun its copy.
async fn a_while() {
    tokio::time::sleep(Duration::from_millis(200)).await;
}

/// M6-R3. With a writer's open held by a store whose gets wait, a read of
/// that tenant opens no copy, and is answered from the writer once the
/// open ends.
#[tokio::test]
async fn a_read_of_a_tenant_whose_writer_is_opening_waits_for_it() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    shared.store.held.send_replace(Some("acme"));
    let writer = opening(&node, "acme");
    within("the open never read", async {
        while shared.store.waiting.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let read = reading(&node, "acme");
    a_while().await;
    assert!(!read.is_finished());
    assert_eq!(
        shared.store.waiting.load(Ordering::SeqCst),
        1,
        "a copy began"
    );
    shared.store.held.send_replace(None);
    assert!(within("the open", writer).await.unwrap());
    assert!(!within("the read", read).await.unwrap(), "read from a copy");
    assert_eq!(node.opens().copies, 0, "a copy was opened");
    assert_eq!(node.reads_waited_for_writer(), (1, 0));
}

/// M6-R3b. A read asking once the writer's entry is made, and before its
/// open begins, waits for it too.
#[tokio::test]
async fn a_read_asking_before_the_writer_s_open_begins_waits_for_it() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    node.hold_openings(OpeningHeld::Waiting);
    let writer = opening(&node, "acme");
    a_while().await;
    let read = reading(&node, "acme");
    a_while().await;
    assert!(!read.is_finished(), "the read did not wait");
    node.hold_openings(OpeningHeld::Not);
    assert!(within("the open", writer).await.unwrap());
    assert!(!within("the read", read).await.unwrap(), "read from a copy");
    assert_eq!(node.opens().copies, 0, "a copy was opened");
}

/// M6-R3c. While a read waits for one tenant's writer, another tenant's
/// open, read and sweep go on.
#[tokio::test]
async fn a_read_waiting_for_a_writer_holds_up_no_other_tenant() {
    let shared = Shared::new();
    shared.written(&["acme", "other"]).await;
    let node = shared.node();
    shared.store.held.send_replace(Some("acme"));
    let writer = opening(&node, "acme");
    a_while().await;
    let read = reading(&node, "acme");
    a_while().await;
    assert!(within("another open", opening(&node, "other"))
        .await
        .unwrap());
    assert!(!within("another read", reading(&node, "other"))
        .await
        .unwrap());
    within("a sweep", node.sweep_now()).await;
    assert!(!read.is_finished());
    shared.store.held.send_replace(None);
    assert!(within("the open", writer).await.unwrap());
    within("the read", read).await.unwrap();
}

/// M6-R4. The writer's open fails as another node holds the tenant: the
/// read that waited for it opens a copy and is answered.
#[tokio::test]
async fn a_read_whose_writer_s_open_fails_is_answered_from_a_copy() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let holder = shared.node();
    holder.tenant(&tenant("acme")).await.unwrap();
    let node = shared.node();
    node.hold_openings(OpeningHeld::Waiting);
    let writer = opening(&node, "acme");
    a_while().await;
    let read = reading(&node, "acme");
    a_while().await;
    assert!(!read.is_finished(), "the read did not wait");
    node.hold_openings(OpeningHeld::Not);
    assert!(!within("the open", writer).await.unwrap());
    assert!(within("the read", read).await.unwrap(), "no copy");
    assert!(!node.writes_for(&tenant("acme")));
    assert_eq!(node.reads_waited_for_writer(), (0, 1));
}

/// M6-R4. So too where the opener's task ends with nothing said.
#[tokio::test]
async fn a_read_whose_opener_ended_is_answered() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    node.hold_openings(OpeningHeld::Waiting);
    let writer = opening(&node, "acme");
    a_while().await;
    let read = reading(&node, "acme");
    a_while().await;
    assert!(!read.is_finished(), "the read did not wait");
    node.hold_openings(OpeningHeld::Dies);
    assert!(within("the open", writer).await.unwrap_err().is_panic());
    assert!(within("the read", read).await.unwrap(), "no copy");
}

/// M6-R3. The open after one whose opener ended is waited for, not the one
/// that ended.
#[tokio::test]
async fn the_open_after_one_whose_opener_ended_is_waited_for() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    node.hold_openings(OpeningHeld::Dies);
    let writer = opening(&node, "acme");
    assert!(within("the open", writer).await.unwrap_err().is_panic());

    node.hold_openings(OpeningHeld::Waiting);
    let writer = opening(&node, "acme");
    a_while().await;
    let read = reading(&node, "acme");
    a_while().await;
    assert!(
        !read.is_finished(),
        "the read did not wait for the next open"
    );
    node.hold_openings(OpeningHeld::Not);
    assert!(within("the next open", writer).await.unwrap());
    assert!(!within("the next read", read).await.unwrap());
    assert_eq!(node.opens().copies, 0);
}

/// M6-R3. A copy already open opens nothing to read from: a read is
/// answered from it at once, as the writer opens.
#[tokio::test]
async fn a_read_with_a_copy_already_open_does_not_wait() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    assert!(within("the copy", reading(&node, "acme")).await.unwrap());
    node.hold_openings(OpeningHeld::Waiting);
    let writer = opening(&node, "acme");
    a_while().await;
    assert!(within("the read", reading(&node, "acme")).await.unwrap());
    node.hold_openings(OpeningHeld::Not);
    assert!(within("the open", writer).await.unwrap());
    assert_eq!(node.opens().copies, 1);
}

/// What a call for `name` on `node` fails with, on a task.
fn failing(node: &Node, name: &'static str) -> tokio::task::JoinHandle<NodeError> {
    let node = node.clone();
    tokio::spawn(async move { node.tenant(&tenant(name)).await.expect_err("it opened") })
}

/// Callers that stopped waiting for an opening start none of their own when
/// it fails: one attempt is made. A caller arriving later opens the tenant.
#[tokio::test]
async fn an_opening_that_fails_is_tried_once_for_all_who_asked() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.answering_within(Duration::from_millis(100));
    shared.store.held.send_replace(Some("acme"));
    let callers: Vec<_> = (0..4).map(|_| failing(&node, "acme")).collect();
    for caller in callers {
        let told = within("a caller", caller).await.unwrap();
        assert!(matches!(told, NodeError::Opening { .. }), "{told:?}");
    }
    shared.store.failing.store(true, Ordering::SeqCst);
    shared.store.held.send_replace(None);
    a_while().await;
    a_while().await;
    assert_eq!(node.leases().acquired, 1, "a caller that left opened again");

    shared.store.failing.store(false, Ordering::SeqCst);
    assert!(within("the later open", opening(&node, "acme"))
        .await
        .unwrap());
    assert_eq!(node.leases().acquired, 2);
}

/// DW-1058. An opening that failed for all who shared it was tried once,
/// and the writer the next to ask opens is one the node lists.
#[tokio::test]
async fn the_writer_opened_after_a_shared_failure_is_listed() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    shared.store.held.send_replace(Some("acme"));
    let callers: Vec<_> = (0..4).map(|_| failing(&node, "acme")).collect();
    a_while().await;
    shared.store.failing.store(true, Ordering::SeqCst);
    shared.store.held.send_replace(None);
    for caller in callers {
        within("a caller", caller).await.unwrap();
    }
    assert_eq!(node.leases().acquired, 1, "a second try was made");

    shared.store.failing.store(false, Ordering::SeqCst);
    let writer = node.tenant(&tenant("acme")).await.unwrap();
    assert!(node.writes_for(&tenant("acme")), "the writer is not listed");
    let again = node.tenant(&tenant("acme")).await.unwrap();
    assert!(Arc::ptr_eq(&writer, &again), "a second writer was opened");
    assert_eq!(node.leases().acquired, 2);
}

/// Drop `acme` on `node`, have it purged, and make it again.
async fn made_again(shared: &Shared, node: &Node) {
    let acme = tenant("acme");
    assert!(node.drop_tenant(&acme).await.unwrap());
    let kept = Duration::from_secs(60);
    let purge = shared.coordinator.claim_purge(&acme, Duration::ZERO, kept);
    let purge = purge.await.unwrap().expect("the tenant is to be purged");
    let purged = shared.coordinator.purged(&acme, purge.id, kept);
    purged.await.unwrap();
    node.create_tenant(&acme).await.unwrap();
}

/// Two callers of one opening of `acme` on `node`, its lease taken and its
/// load held at a read of the store.
async fn two_at_a_held_load(
    shared: &Shared,
    node: &Node,
) -> [tokio::task::JoinHandle<NodeError>; 2] {
    shared.store.held.send_replace(Some("acme"));
    let callers = [failing(node, "acme"), failing(node, "acme")];
    within("the load", async {
        while shared.store.waiting.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    a_while().await;
    callers
}

async fn told_to_ask_again(callers: [tokio::task::JoinHandle<NodeError>; 2]) {
    for caller in callers {
        let told = within("a caller", caller).await.unwrap();
        assert!(matches!(told, NodeError::Lost(_)), "{told:?}");
    }
}

/// `acme`, made again, has no holder, and the next to ask opens a writer the
/// node lists.
async fn opens_listed(shared: &Shared, node: &Node) {
    let acme = tenant("acme");
    let key = PartitionKey {
        tenant: acme.clone(),
        partition: Partition::DEFAULT,
    };
    assert_eq!(shared.coordinator.holder(&key).await.unwrap(), None);
    node.tenant(&acme).await.unwrap();
    assert!(node.writes_for(&acme), "the writer is not listed");
}

/// DW-1058. A tenant dropped and made again before its opening begins takes
/// no lease for the entry dropped, and all who asked are told to ask again.
#[tokio::test]
async fn an_open_not_begun_as_its_tenant_is_dropped_and_made_again_takes_no_lease() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    node.hold_openings(OpeningHeld::Waiting);
    let callers = [failing(&node, "acme"), failing(&node, "acme")];
    a_while().await;
    made_again(&shared, &node).await;
    node.hold_openings(OpeningHeld::Not);

    told_to_ask_again(callers).await;
    assert!(!node.writes_for(&tenant("acme")), "listed");
    assert_eq!(node.leases().acquired, 0);
    opens_listed(&shared, &node).await;
}

/// DW-1058. A tenant dropped while it loads: the writer opened is one the
/// node would not list, so it is given up, its lease released, and all who
/// asked are told to ask again, which finds no such tenant.
#[tokio::test]
async fn an_open_whose_tenant_is_dropped_as_it_loads_gives_its_writer_up() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    let callers = two_at_a_held_load(&shared, &node).await;
    assert!(node.drop_tenant(&tenant("acme")).await.unwrap());
    shared.store.held.send_replace(None);

    told_to_ask_again(callers).await;
    assert!(!node.writes_for(&tenant("acme")), "listed");
    let leases = node.leases();
    assert_eq!((leases.acquired, leases.released, leases.lost), (1, 1, 0));
    let next = node.tenant(&tenant("acme")).await;
    let next = next.expect_err("a dropped tenant opened");
    assert!(matches!(next, NodeError::UnknownTenant(_)), "{next:?}");
}

/// DW-1058. The same, the tenant made again while the dropped one loads.
#[tokio::test]
async fn an_open_whose_tenant_is_made_again_as_it_loads_gives_its_writer_up() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    let callers = two_at_a_held_load(&shared, &node).await;
    made_again(&shared, &node).await;
    shared.store.held.send_replace(None);

    told_to_ask_again(callers).await;
    assert!(!node.writes_for(&tenant("acme")), "listed");
    let leases = node.leases();
    assert_eq!((leases.acquired, leases.released, leases.lost), (1, 1, 0));
    opens_listed(&shared, &node).await;
}

/// Callers still waiting are told how the one attempt failed.
#[tokio::test]
async fn callers_waiting_for_an_opening_are_told_how_it_failed() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    shared.store.held.send_replace(Some("acme"));
    let callers: Vec<_> = (0..4).map(|_| failing(&node, "acme")).collect();
    a_while().await;
    shared.store.failing.store(true, Ordering::SeqCst);
    shared.store.held.send_replace(None);
    for caller in callers {
        let told = within("a caller", caller).await.unwrap();
        assert!(told.to_string().contains("made to fail"), "{told:?}");
    }
    assert_eq!(node.leases().acquired, 1);
}

/// A caller waiting for an opening whose opener ended is told to ask again.
#[tokio::test]
async fn a_caller_waiting_for_an_opener_that_ended_is_told_to_ask_again() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    node.hold_openings(OpeningHeld::Waiting);
    let opener = opening(&node, "acme");
    a_while().await;
    let waiter = failing(&node, "acme");
    a_while().await;
    node.hold_openings(OpeningHeld::Dies);
    assert!(within("the opener", opener).await.unwrap_err().is_panic());
    let told = within("the waiter", waiter).await.unwrap();
    assert!(matches!(told, NodeError::Lost(_)), "{told:?}");
}

/// A caller waiting for an opening as its node shuts down is told so.
#[tokio::test]
async fn a_caller_waiting_for_an_opening_as_its_node_stops_is_told_so() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    node.hold_openings(OpeningHeld::Waiting);
    let callers = [failing(&node, "acme"), failing(&node, "acme")];
    a_while().await;
    within("the shutdown", node.shutdown()).await;
    node.hold_openings(OpeningHeld::Not);
    for caller in callers {
        let told = within("a caller", caller).await.unwrap();
        assert!(matches!(told, NodeError::Stopped), "{told:?}");
    }
}
