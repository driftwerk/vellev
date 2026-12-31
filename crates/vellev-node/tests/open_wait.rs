//! A read waits for a writer's opening under way on its node rather than
//! open a copy beside it (node memory note, M6a).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Partition, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, NodeError, OpeningHeld, Settings};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Acquired, Coordinator, MemoryCoordinator, PartitionKey};
use vellev_storage::{Batch, Mutation, StorageError, Writer};

/// A store whose reads of one tenant's files, while held, wait.
#[derive(Debug)]
struct Store {
    inner: Arc<dyn Blobs>,
    held: tokio::sync::watch::Sender<Option<&'static str>>,
    waiting: AtomicUsize,
    /// Fail the next get let through, and hold the gets after it again if
    /// this says which.
    fails: std::sync::Mutex<Option<Option<&'static str>>>,
    /// Where set, only a get asked while it says so waits.
    only: std::sync::Mutex<Option<Only>>,
    /// While set, every read fails.
    failing: AtomicBool,
}

struct Only(Box<dyn Fn() -> bool + Send + Sync>);

impl std::fmt::Debug for Only {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Only")
    }
}

impl Store {
    /// From now on let through what `node` reads before a writer of it has
    /// marked its tenant to be replayed, the sizing of the backlog among it
    /// (DW-1052), and hold as before what is read after.
    fn only_once_marked(&self, node: &Node) {
        let node = node.clone();
        let marked = Only(Box::new(move || node.replay_marks() > 0));
        *self.only.lock().unwrap() = Some(marked);
    }
}

#[async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        let mut held = self.held.subscribe();
        let holds = match &*self.only.lock().unwrap() {
            Some(only) => (only.0)(),
            None => true,
        };
        if holds && held.borrow().is_some_and(|tenant| key.contains(tenant)) {
            self.waiting.fetch_add(1, Ordering::SeqCst);
            held.wait_for(Option::is_none).await.unwrap();
            if let Some(again) = self.fails.lock().unwrap().take() {
                self.held.send_replace(again);
                return Err(vellev_storage::StorageError::Blob {
                    key: key.into(),
                    source: "connection reset".into(),
                });
            }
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
                fails: Default::default(),
                only: Default::default(),
                failing: AtomicBool::new(false),
            }),
        }
    }

    fn node(&self) -> Node {
        self.node_with(|_| {})
    }

    /// A node whose callers wait `within` for an opening.
    fn answering_within(&self, within: Duration) -> Node {
        self.node_with(|told| told.open_answer_within = within)
    }

    fn node_with(&self, told: impl FnOnce(&mut Settings)) -> Node {
        let mut settings = Settings {
            warm: None,
            purge_after: Duration::ZERO,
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

fn a_note() -> Mutation {
    Mutation::Upsert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(1)),
        properties: serde_json::json!({ "title": "a note" })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0, 0.0]),
        only_if_version: None,
    }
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
/// open begins, waits for it too. Only the announced open holds it off here:
/// nothing is marked or held back yet, so this is the test of that hold
/// alone (DW-1214).
#[tokio::test]
async fn a_read_asking_before_the_writer_s_open_begins_waits_for_it() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    node.hold_openings(OpeningHeld::Waiting);
    let writer = opening(&node, "acme");
    a_while().await;
    assert_eq!((node.replay_marks(), node.copies_held_back()), (0, 0));
    let read = reading(&node, "acme");
    a_while().await;
    assert!(!read.is_finished(), "the read did not wait");
    node.hold_openings(OpeningHeld::Not);
    assert!(within("the open", writer).await.unwrap());
    assert!(!within("the read", read).await.unwrap(), "read from a copy");
    assert_eq!(node.opens().copies, 0, "a copy was opened");
}

/// DW-1214. A copy an earlier read opened is let go before the writer's open
/// reads what it replays: held beside it, the backlog is in memory twice.
#[tokio::test]
async fn no_copy_is_held_while_a_writer_replays() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    let copy = {
        let reader = node.reader(&tenant("acme"), Freshness::Eventual).await;
        let reader = reader.unwrap();
        assert!(reader.follows(), "not read from a copy");
        reader.read_sighted(|_, sighting| sighting.observer())
    };
    assert!(copy.observe(|_, _| ()).is_some(), "no copy to let go");
    shared.store.only_once_marked(&node);
    shared.store.held.send_replace(Some("acme"));
    let writer = opening(&node, "acme");
    within("the replay never read", async {
        while shared.store.waiting.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(node.copies(), 0, "the node still keeps the copy");
    within("the copy was not freed", async {
        while copy.observe(|_, _| ()).is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    shared.store.held.send_replace(None);
    assert!(within("the open", writer).await.unwrap());
}

/// DW-1214. Reads waiting together on a copy's load that fails all get its
/// error after that one load, rather than each load in turn; one asking
/// afterwards loads again.
#[tokio::test]
async fn reads_waiting_on_a_copy_load_that_fails_all_get_its_error() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    shared.store.held.send_replace(Some("acme"));
    let asked = || {
        let node = node.clone();
        tokio::spawn(async move {
            let read = node.reader(&tenant("acme"), Freshness::Eventual).await;
            read.map(|_| ()).map_err(|error| error.to_string())
        })
    };
    let reads = [asked(), asked(), asked()];
    held_at(&shared, 1).await;
    a_while().await;
    // Fail that get, and hold what a second load would read.
    *shared.store.fails.lock().unwrap() = Some(Some("acme"));
    shared.store.held.send_replace(None);
    for read in reads {
        let error = within("a waiting read", read).await.unwrap().unwrap_err();
        assert!(error.contains("connection reset"), "{error}");
    }
    assert_eq!(
        shared.store.waiting.load(Ordering::SeqCst),
        1,
        "loaded again"
    );
    shared.store.held.send_replace(None);
    within("a later read", asked()).await.unwrap().unwrap();
}

/// Until the store has `gets` of them waiting.
async fn held_at(shared: &Shared, gets: usize) {
    within("the store was never read", async {
        while shared.store.waiting.load(Ordering::SeqCst) < gets {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// DW-1214. A writer whose node's copy a read still holds after its bound
/// replays nothing and leaves the copy; let go, the next open goes through.
#[tokio::test]
async fn a_writer_that_cannot_have_the_copy_go_gives_up_and_the_next_opens() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let held = held.unwrap();
    let refused = within("the open", node.tenant(&tenant("acme"))).await.err();
    assert!(
        matches!(refused, Some(NodeError::CopyHeld { .. })),
        "{refused:?}"
    );
    assert_eq!(node.opens_given_up_for_a_copy(), 1);
    assert_eq!(node.opens().writers, 0, "a writer was opened");
    assert_eq!(node.copies(), 1, "the copy was not put back");
    drop(held);
    assert!(within("the next open", opening(&node, "acme"))
        .await
        .unwrap());
    assert_eq!(node.copies(), 0);
}

/// DW-1214. A copy still being opened as the writer comes to replay is
/// waited for, and let go once open.
#[tokio::test]
async fn a_copy_still_opening_is_waited_for_before_the_replay() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    shared.store.held.send_replace(Some("acme"));
    let read = reading(&node, "acme");
    held_at(&shared, 1).await;
    a_while().await;
    let gets = shared.store.waiting.load(Ordering::SeqCst);
    // The copy's get stays held; the writer sizes its backlog past it.
    shared.store.only_once_marked(&node);
    let writer = opening(&node, "acme");
    a_while().await;
    assert!(!writer.is_finished());
    assert_eq!(node.replay_marks(), 1, "the writer is not at the copy");
    assert_eq!(
        shared.store.waiting.load(Ordering::SeqCst),
        gets,
        "the writer read beside the copy"
    );
    shared.store.held.send_replace(None);
    assert!(within("the read", read).await.unwrap(), "no copy");
    assert!(within("the open", writer).await.unwrap());
    assert_eq!(node.copies(), 0);
}

/// DW-1214. A tenant another node holds is not opened here, and keeps its
/// copy.
#[tokio::test]
async fn a_copy_stays_when_another_node_holds_the_tenant() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let holder = shared.node();
    holder.tenant(&tenant("acme")).await.unwrap();
    let node = shared.node();
    assert!(within("the copy", reading(&node, "acme")).await.unwrap());
    assert!(!within("the open", opening(&node, "acme")).await.unwrap());
    assert_eq!(node.copies(), 1);
}

/// DW-1214. A read waiting while a writer replays is answered from a copy
/// opened afresh when the replay fails.
#[tokio::test]
async fn a_read_waiting_for_a_replay_that_fails_is_answered_from_a_new_copy() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    assert!(within("the copy", reading(&node, "acme")).await.unwrap());
    shared.store.only_once_marked(&node);
    shared.store.held.send_replace(Some("acme"));
    let writer = opening(&node, "acme");
    held_at(&shared, 1).await;
    let read = reading(&node, "acme");
    a_while().await;
    assert!(!read.is_finished(), "the read did not wait");
    assert_eq!(node.copies(), 0);
    *shared.store.fails.lock().unwrap() = Some(None);
    shared.store.held.send_replace(None);
    assert!(!within("the open", writer).await.unwrap(), "it opened");
    assert!(within("the read", read).await.unwrap(), "no new copy");
    assert_eq!(node.opens().copies, 2);
}

/// DW-1214. A caller asking after an open failed starts another: a read
/// asking while that one replays waits for it.
#[tokio::test]
async fn a_read_waits_for_a_second_caller_s_replay_and_opens_no_copy() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node();
    shared.store.held.send_replace(Some("acme"));
    let first = opening(&node, "acme");
    held_at(&shared, 1).await;
    *shared.store.fails.lock().unwrap() = Some(None);
    shared.store.held.send_replace(None);
    assert!(!within("the first open", first).await.unwrap(), "it opened");
    shared.store.only_once_marked(&node);
    shared.store.held.send_replace(Some("acme"));
    let gets = shared.store.waiting.load(Ordering::SeqCst);
    let second = opening(&node, "acme");
    held_at(&shared, gets + 1).await;
    assert_eq!(node.replay_marks(), 1, "held before its replay");
    let read = reading(&node, "acme");
    a_while().await;
    assert!(!read.is_finished(), "the read did not wait");
    assert_eq!(node.copies(), 0, "a copy beside the replay");
    shared.store.held.send_replace(None);
    assert!(within("the second open", second).await.unwrap());
    assert!(!within("the read", read).await.unwrap(), "read from a copy");
    assert_eq!(node.opens().copies, 0);
}

/// DW-1214. So long and no longer also for a second caller's open, begun
/// after the first failed, that is still sizing the backlog.
#[tokio::test]
async fn a_read_held_off_a_second_caller_s_sizing_is_told_to_ask_again() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| told.open_answer_within = Duration::from_millis(500));
    shared.store.held.send_replace(Some("acme"));
    let first = opening(&node, "acme");
    held_at(&shared, 1).await;
    *shared.store.fails.lock().unwrap() = Some(None);
    shared.store.held.send_replace(None);
    assert!(!within("the first open", first).await.unwrap(), "it opened");
    shared.store.held.send_replace(Some("acme"));
    let gets = shared.store.waiting.load(Ordering::SeqCst);
    let _second = opening(&node, "acme");
    held_at(&shared, gets + 1).await;
    assert_eq!(node.copies_held_back(), 1, "held past its sizing");
    let acme = tenant("acme");
    let read = node.reader(&acme, Freshness::Eventual);
    let refused = within("the read", read).await.err();
    assert!(
        matches!(refused, Some(NodeError::Opening { .. })),
        "{refused:?}"
    );
    assert_eq!(node.copies(), 0);
    shared.store.held.send_replace(None);
}

/// DW-1214. A read waits for a writer's opening so long and no longer, and
/// opens no copy as it gives up.
#[tokio::test]
async fn a_read_waiting_past_its_bound_is_told_to_ask_again() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| told.open_answer_within = Duration::from_millis(300));
    shared.store.held.send_replace(Some("acme"));
    let writer = opening(&node, "acme");
    held_at(&shared, 1).await;
    let acme = tenant("acme");
    let read = node.reader(&acme, Freshness::Eventual);
    let refused = within("the read", read).await.err();
    assert!(
        matches!(refused, Some(NodeError::Opening { .. })),
        "{refused:?}"
    );
    assert_eq!(node.copies(), 0);
    shared.store.held.send_replace(None);
    // Whoever asked for the writer is bound as the read is (DW-1052), and the
    // open goes on.
    assert!(!within("the open", writer).await.unwrap());
    within("the open did not go on", async {
        while node.opens().writers == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// DW-1214. The replay waits until the copy's state is freed, so also for
/// what holds it that is no request, as a recall sample does.
#[tokio::test]
async fn a_replay_waits_for_whatever_still_holds_the_copy_s_state() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| told.copy_waited_for_from = Some(0));
    let observer = {
        let reader = node.reader(&tenant("acme"), Freshness::Eventual).await;
        reader
            .unwrap()
            .read_sighted(|_, sighting| sighting.observer())
    };
    let (looking, looked) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let look = std::thread::spawn(move || {
        observer.observe(|_, _| {
            looking.send(()).unwrap();
            released.recv().unwrap();
        });
    });
    looked.recv().unwrap();
    shared.store.only_once_marked(&node);
    shared.store.held.send_replace(Some("acme"));
    let writer = opening(&node, "acme");
    a_while().await;
    assert_eq!(
        shared.store.waiting.load(Ordering::SeqCst),
        0,
        "the writer replayed beside the copy"
    );
    release.send(()).unwrap();
    look.join().unwrap();
    held_at(&shared, 1).await;
    shared.store.held.send_replace(None);
    assert!(within("the open", writer).await.unwrap());
}

/// DW-1214. A writer does not wait for a small copy that has all that is
/// committed, so that a long read of it fails no write.
#[tokio::test]
async fn a_small_copy_is_not_waited_for() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.unflushed_bytes = Some(1 << 30);
        told.copy_let_go_within = Duration::from_millis(300);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let _held = held.unwrap();
    assert!(within("the open", opening(&node, "acme")).await.unwrap());
    assert_eq!(node.opens_given_up_for_a_copy(), 0);
    assert_eq!(node.copies(), 0);
}

/// DW-1214. So too on a node with no bound on unflushed rows.
#[tokio::test]
async fn a_small_copy_is_not_waited_for_on_a_node_with_no_bound() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.unflushed_bytes = None;
        told.copy_let_go_within = Duration::from_millis(300);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let _held = held.unwrap();
    assert!(within("the open", opening(&node, "acme")).await.unwrap());
    assert_eq!(node.opens_given_up_for_a_copy(), 0);
    assert_eq!(node.copies(), 0);
}

/// DW-1214. A copy behind what is committed says nothing of the writer's
/// size, so it is waited for, however small.
#[tokio::test]
async fn a_small_copy_that_is_behind_is_waited_for() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.unflushed_bytes = Some(1 << 30);
        told.copy_let_go_within = Duration::from_millis(300);
        told.follow_every = Duration::from_secs(60 * 60);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let _held = held.unwrap();
    let other = shared.node();
    let writer = other.tenant(&tenant("acme")).await.unwrap();
    writer.write(vec![a_note()]).await.unwrap();
    drop(writer);
    other.shutdown().await;
    let refused = within("the open", node.tenant(&tenant("acme"))).await.err();
    assert!(
        matches!(refused, Some(NodeError::CopyHeld { .. })),
        "{refused:?}"
    );
}

/// DW-1214. Long reads that overlap, one in flight at every retry, do not
/// keep a write out.
#[tokio::test]
async fn long_reads_that_overlap_do_not_keep_a_write_out() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
    });
    // A read holds its reader for as long as it runs.
    let long_read = || {
        let node = node.clone();
        tokio::spawn(async move {
            let reader = node.reader(&tenant("acme"), Freshness::Eventual).await;
            reader.unwrap()
        })
    };
    let mut running = vec![within("the first read", long_read()).await.unwrap()];
    let mut held_off = Vec::new();
    let mut written = false;
    for _ in 0..4 {
        if within("a write", opening(&node, "acme")).await.unwrap() {
            written = true;
            break;
        }
        // The next long read arrives before the one running ends.
        let next = long_read();
        a_while().await;
        running.clear();
        if next.is_finished() {
            running.push(next.await.unwrap());
        } else {
            held_off.push(next);
        }
    }
    assert!(written, "the write never got in");
    for read in held_off {
        within("a read held off", read).await.unwrap();
    }
}

/// DW-1214. Reads held off after a writer gave up are answered again though no
/// writer comes back.
#[tokio::test]
async fn reads_held_off_are_answered_when_no_writer_returns() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
        told.reads_held_off_for = Duration::from_secs(1);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let _held = held.unwrap();
    assert!(!within("the open", opening(&node, "acme")).await.unwrap());
    let read = reading(&node, "acme");
    a_while().await;
    assert!(!read.is_finished(), "the read was not held off");
    let answered = tokio::time::timeout(Duration::from_secs(5), read).await;
    assert!(answered.expect("still held off").unwrap(), "no copy");
}

/// DW-1214. Reads are held off no longer than the most, however long the
/// read in the writer's way runs, and a writer that gives up again just after
/// does not hold them off again.
#[tokio::test]
async fn writers_that_keep_giving_up_hold_reads_off_only_so_long() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
        told.reads_held_off_for = Duration::from_secs(60);
        told.reads_held_off_at_most = Duration::from_secs(2);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let _held = held.unwrap();
    assert!(!within("the open", opening(&node, "acme")).await.unwrap());
    let read = tokio::time::timeout(Duration::from_secs(10), reading(&node, "acme"));
    assert!(read.await.expect("held off past the most").unwrap());
    assert!(!within("the next open", opening(&node, "acme"))
        .await
        .unwrap());
    let read = reading(&node, "acme");
    a_while().await;
    assert!(read.is_finished(), "held off again at once");
}

/// DW-1214. Writers that keep retrying, their openings one after another, do
/// not hold reads off in the rest after the longest they may be.
#[tokio::test]
async fn many_writers_retrying_leave_reads_their_rest() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_secs(1);
        told.reads_held_off_for = Duration::from_secs(1);
        told.reads_held_off_at_most = Duration::from_secs(4);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let _held = held.unwrap();
    let writers: Vec<_> = (0..4)
        .map(|_| {
            let node = node.clone();
            tokio::spawn(async move {
                while node.tenant(&tenant("acme")).await.is_err() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
        })
        .collect();
    // The rest begins at most 5 s in, and lasts 2 s.
    tokio::time::sleep(Duration::from_millis(5200)).await;
    for _ in 0..3 {
        let read = reading(&node, "acme");
        let answered = tokio::time::timeout(Duration::from_millis(500), read).await;
        assert!(answered.expect("held off in the rest").unwrap(), "no copy");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    for writer in writers {
        assert!(!writer.is_finished(), "a writer got in beside the read");
        writer.abort();
    }
}

/// DW-1214. In the rest a writer only looks for the copy to be free, and gets
/// in when nothing holds it.
#[tokio::test]
async fn a_writer_in_the_rest_gets_in_once_the_long_read_ends() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        // Far longer than a look, so that a wait shows.
        told.copy_let_go_within = Duration::from_secs(3);
        told.reads_held_off_for = Duration::from_millis(100);
        told.reads_held_off_at_most = Duration::from_secs(4);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let held = held.unwrap();
    let began = std::time::Instant::now();
    assert!(!within("the open", opening(&node, "acme")).await.unwrap());
    // The rest lasts from 4 s after that open began to 6 s after.
    tokio::time::sleep(Duration::from_millis(4200).saturating_sub(began.elapsed())).await;
    let asked = std::time::Instant::now();
    assert!(!within("an open in the rest", opening(&node, "acme"))
        .await
        .unwrap());
    assert!(asked.elapsed() < Duration::from_secs(1), "it waited");
    assert_eq!(node.copies(), 1, "the copy was not put back");
    drop(held);
    assert!(within("the next open", opening(&node, "acme"))
        .await
        .unwrap());
    assert_eq!(node.copies(), 0);
}

/// DW-1214. So too where the copy's memory is freed a moment after the last
/// read of it ended, as what another thread frees is.
#[tokio::test]
async fn a_writer_in_the_rest_waits_for_memory_being_freed() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
        told.reads_held_off_for = Duration::from_millis(100);
        told.reads_held_off_at_most = Duration::from_secs(4);
    });
    let began = std::time::Instant::now();
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let held = held.unwrap();
    let observer = held.read_sighted(|_, sighting| sighting.observer());
    assert!(!within("the open", opening(&node, "acme")).await.unwrap());
    tokio::time::sleep(Duration::from_millis(4200).saturating_sub(began.elapsed())).await;
    // The read ends, and its state is held a moment longer.
    let (looking, looked) = std::sync::mpsc::channel();
    let look = std::thread::spawn(move || {
        observer.observe(|_, _| {
            looking.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(50));
        });
    });
    looked.recv().unwrap();
    drop(held);
    assert!(
        within("the open in the rest", opening(&node, "acme"))
            .await
            .unwrap(),
        "refused though no read was in the way"
    );
    look.join().unwrap();
}

/// DW-1214. A copy over the number the node keeps is dropped while a read
/// holds it: the writer waits for it all the same, and it is not taken back.
#[tokio::test]
async fn a_writer_waits_for_a_copy_dropped_over_the_number_kept() {
    let shared = Shared::new();
    shared.written(&["acme", "other"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
        told.followers = 1;
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let held = held.unwrap();
    within("the other copy", reading(&node, "other"))
        .await
        .unwrap();
    assert_eq!(node.copies(), 1, "the held copy was not dropped");
    let refused = within("the open", node.tenant(&tenant("acme"))).await.err();
    assert!(
        matches!(refused, Some(NodeError::CopyHeld { .. })),
        "{refused:?}"
    );
    assert_eq!(node.copies(), 1, "the dropped copy was taken back");
    drop(held);
    assert!(within("the next open", opening(&node, "acme"))
        .await
        .unwrap());
}

/// DW-1214. So too one dropped as idle while a read still runs on it, which
/// is how a diverged one is dropped too.
#[tokio::test]
async fn a_writer_waits_for_a_copy_dropped_as_idle() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
        told.follow_every = Duration::from_millis(20);
        told.follow_idle = Duration::from_millis(200);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let held = held.unwrap();
    within("the copy was not dropped", async {
        while node.copies() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let refused = within("the open", node.tenant(&tenant("acme"))).await.err();
    assert!(
        matches!(refused, Some(NodeError::CopyHeld { .. })),
        "{refused:?}"
    );
    assert_eq!(node.copies(), 0, "the dropped copy was taken back");
    drop(held);
    assert!(within("the next open", opening(&node, "acme"))
        .await
        .unwrap());
}

/// DW-1214. However many callers ask for the writer again and again, the
/// looks in the rest come apart, so that reads have the time between them.
/// Those asking while an opening runs share it. A look is what marks the
/// tenant; an opening refused without one holds no read off.
#[tokio::test]
async fn looks_in_the_rest_are_apart_however_many_writers_ask() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
        told.reads_held_off_for = Duration::from_millis(100);
        told.reads_held_off_at_most = Duration::from_secs(8);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let _held = held.unwrap();
    let began = std::time::Instant::now();
    let writers: Vec<_> = (0..16)
        .map(|_| {
            let node = node.clone();
            tokio::spawn(async move {
                while node.tenant(&tenant("acme")).await.is_err() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
        })
        .collect();
    // The rest lasts from 8 s after the first open began to 12 s after.
    tokio::time::sleep(Duration::from_millis(8400).saturating_sub(began.elapsed())).await;
    let (before, from) = (node.replay_marks(), std::time::Instant::now());
    for _ in 0..6 {
        let read = reading(&node, "acme");
        let answered = tokio::time::timeout(Duration::from_millis(500), read).await;
        assert!(answered.expect("held off in the rest").unwrap(), "no copy");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let (looks, over) = (node.replay_marks() - before, from.elapsed());
    assert!(began.elapsed() < Duration::from_secs(12), "past the rest");
    assert!(looks <= 1 + over.as_secs(), "{looks} looks in {over:?}");
    for writer in writers {
        writer.abort();
    }
}

/// DW-1214. However many callers ask for the writer in the rest, each has its
/// answer soon: none waits for an opening of its own, as those asking while
/// one runs are given its refusal.
#[tokio::test]
async fn writers_asking_at_once_in_the_rest_are_all_soon_told_the_copy_is_held() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
        told.reads_held_off_for = Duration::from_millis(100);
        told.reads_held_off_at_most = Duration::from_secs(8);
    });
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let _held = held.unwrap();
    let began = std::time::Instant::now();
    assert!(!within("the open", opening(&node, "acme")).await.unwrap());
    // The rest lasts from 8 s after that open began to 12 s after.
    tokio::time::sleep(Duration::from_millis(8200).saturating_sub(began.elapsed())).await;
    let writers: Vec<_> = (0..40)
        .map(|_| {
            let node = node.clone();
            tokio::spawn(async move { node.tenant(&tenant("acme")).await.err() })
        })
        .collect();
    let answers = async {
        for writer in writers {
            let refused = writer.await.unwrap();
            assert!(
                matches!(refused, Some(NodeError::CopyHeld { .. })),
                "{refused:?}"
            );
        }
    };
    tokio::time::timeout(Duration::from_secs(3), answers)
        .await
        .expect("a writer waited too long");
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

/// Tenants `names`, each with a collection this build cannot run the model
/// of, as a node of another build would have made it.
async fn written_for_another_build(shared: &Shared, names: &[&str]) {
    let other = NodeId::generate("node");
    for name in names {
        shared.node().create_tenant(&tenant(name)).await.unwrap();
        let key = PartitionKey {
            tenant: tenant(name),
            partition: Partition::DEFAULT,
        };
        let lease = Duration::from_secs(30);
        let acquired = shared.coordinator.acquire(&key, &other, lease).await;
        let Acquired::Lease { lease, committed } = acquired.unwrap() else {
            panic!("nobody holds {name}");
        };
        let store: Arc<dyn Blobs> = shared.store.clone();
        let writer = Writer::open(store, shared.coordinator.clone(), lease.clone(), &committed)
            .await
            .unwrap();
        let Mutation::CreateCollection(mut unrunnable) = notes() else {
            unreachable!("a schema makes a collection");
        };
        unrunnable.embedding.provider = EmbeddingProvider::Local;
        unrunnable.embedding.properties = vec!["title".into()];
        writer
            .commit(vec![Mutation::CreateCollection(unrunnable)])
            .await
            .unwrap();
        shared.coordinator.release(&lease).await.unwrap();
    }
}

/// A write that needs the node to make its vector.
fn a_note_to_embed() -> Batch {
    let Mutation::Upsert {
        collection,
        id,
        properties,
        only_if_version,
        ..
    } = a_note()
    else {
        unreachable!("a note is an upsert");
    };
    Batch {
        request: None,
        mutations: vec![Mutation::Upsert {
            collection,
            id,
            properties,
            vector: None,
            only_if_version,
        }],
    }
}

/// Have `node` meet a model it cannot run, in writing to `name`.
async fn met_such_a_model(node: &Node, name: &str) {
    let held = node.tenant(&tenant(name)).await.unwrap();
    assert!(held.write(a_note_to_embed()).await.is_err());
    assert!(node.unusable_models() > 0, "no model was met");
}

/// DW-1214. On a node that has met a model it cannot run, a write that needs
/// a vector and comes while its tenant opens goes on to the open, and is not
/// refused for the copy no one may begin then. The node gives the tenant up
/// once the write finds it cannot embed.
#[tokio::test]
async fn a_second_write_during_an_open_goes_on_to_it_on_a_node_that_cannot_embed() {
    let shared = Shared::new();
    written_for_another_build(&shared, &["other", "acme"]).await;
    let node = shared.node();
    met_such_a_model(&node, "other").await;
    shared.store.held.send_replace(Some("acme"));
    let first = opening(&node, "acme");
    held_at(&shared, 1).await;
    let batch = a_note_to_embed();
    let refused = within(
        "the look",
        node.refuse_unembeddable(&tenant("acme"), &batch),
    )
    .await;
    assert!(refused.is_ok(), "{refused:?}");
    shared.store.held.send_replace(None);
    assert!(within("the open", first).await.unwrap());
    let held = node.tenant(&tenant("acme")).await.unwrap();
    let error = held.write(batch).await.expect_err("it embedded");
    assert!(
        matches!(&error, NodeError::Storage(error)
            if matches!(error.root(), StorageError::Embedding { lasting: Some(_), .. })),
        "{error:?}"
    );
    node.give_up_if_unable(&held, &error).await;
    assert!(!node.writes_for(&tenant("acme")), "the tenant was kept");
}

/// DW-1214. A writer's open keeps its mark while it replays: its hold on new
/// copies gone, the mark alone refuses one.
#[tokio::test]
async fn a_writer_s_open_keeps_its_mark_while_it_replays() {
    let shared = Shared::new();
    written_for_another_build(&shared, &["other", "acme"]).await;
    let node = shared.node();
    met_such_a_model(&node, "other").await;
    // Opening `other` marked it: hold only what is read once acme is.
    let (of, before) = (node.clone(), node.replay_marks());
    let marked = Only(Box::new(move || of.replay_marks() > before));
    *shared.store.only.lock().unwrap() = Some(marked);
    shared.store.held.send_replace(Some("acme"));
    let first = opening(&node, "acme");
    held_at(&shared, 1).await;
    assert_eq!(node.copies_held_back(), 0);
    let batch = a_note_to_embed();
    let looked = within(
        "the look",
        node.refuse_unembeddable(&tenant("acme"), &batch),
    )
    .await;
    assert!(looked.is_ok(), "{looked:?}");
    assert_eq!(node.copies(), 0, "a copy was opened");
    shared.store.held.send_replace(None);
    assert!(within("the open", first).await.unwrap());
}

/// DW-1214. Nor is such a write's retry shut out while reads are held off
/// after a give-up: the hold is there to let it in.
#[tokio::test]
async fn a_retry_in_the_hold_off_is_let_in_on_a_node_that_cannot_embed() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    written_for_another_build(&shared, &["other"]).await;
    let node = shared.node_with(|told| {
        told.copy_waited_for_from = Some(0);
        told.copy_let_go_within = Duration::from_millis(300);
    });
    met_such_a_model(&node, "other").await;
    let held = node.reader(&tenant("acme"), Freshness::Eventual).await;
    let held = held.unwrap();
    let refused = within("the open", node.tenant(&tenant("acme"))).await.err();
    assert!(
        matches!(refused, Some(NodeError::CopyHeld { .. })),
        "{refused:?}"
    );
    drop(held);
    let batch = a_note_to_embed();
    let looked = within(
        "the look",
        node.refuse_unembeddable(&tenant("acme"), &batch),
    )
    .await;
    assert!(looked.is_ok(), "{looked:?}");
    assert!(within("the retry", opening(&node, "acme")).await.unwrap());
}

/// DW-1214. A text search takes a reader, embeds, and takes another: the two
/// waits for a writer's open together are no longer than one read's.
#[tokio::test]
async fn a_read_taking_its_reader_again_waits_no_second_time() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| told.open_answer_within = Duration::from_secs(2));
    let notes = CollectionName::new("notes").unwrap();
    let embedded = {
        let reader = node.reader(&tenant("acme"), Freshness::Eventual).await;
        reader.unwrap().query_embedding(&notes).unwrap()
    };
    // As long as embedding the text could have taken.
    tokio::time::sleep(Duration::from_millis(2100)).await;
    shared.store.only_once_marked(&node);
    shared.store.held.send_replace(Some("acme"));
    let writer = opening(&node, "acme");
    held_at(&shared, 1).await;
    let began = std::time::Instant::now();
    let acme = tenant("acme");
    let again = node.reader_again(&acme, Freshness::Eventual, &embedded);
    let again = within("the second reader", again).await;
    assert!(matches!(again, Err(NodeError::Opening { .. })), "{again:?}");
    assert!(
        began.elapsed() < Duration::from_secs(1),
        "waited again: {:?}",
        began.elapsed()
    );
    shared.store.held.send_replace(None);
    assert!(within("the open", writer).await.unwrap());
}

/// DW-1214. A copy's load that failed before it loaded anything holds nothing,
/// and a writer that comes after it does not wait.
#[tokio::test]
async fn a_writer_does_not_wait_for_a_load_that_failed_before_loading() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    // Short, so that a writer that did wait would give up, and not get in.
    let node = shared.node_with(|told| told.copy_let_go_within = Duration::from_secs(1));
    shared.store.held.send_replace(Some("acme"));
    let read = tokio::spawn({
        let node = node.clone();
        async move {
            node.reader(&tenant("acme"), Freshness::Eventual)
                .await
                .is_ok()
        }
    });
    held_at(&shared, 1).await;
    *shared.store.fails.lock().unwrap() = Some(None);
    shared.store.held.send_replace(None);
    assert!(!within("the read", read).await.unwrap(), "it loaded");
    assert!(within("the open", opening(&node, "acme")).await.unwrap());
    assert_eq!(node.opens_given_up_for_a_copy(), 0);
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

/// Two callers of one opening of `acme` on `node`, its lease taken, its
/// backlog sized and its load held at a read of the store.
async fn two_at_a_held_load(
    shared: &Shared,
    node: &Node,
) -> [tokio::task::JoinHandle<NodeError>; 2] {
    shared.store.only_once_marked(node);
    shared.store.held.send_replace(Some("acme"));
    let callers = [failing(node, "acme"), failing(node, "acme")];
    within("the load", async {
        while shared.store.waiting.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(node.replay_marks(), 1, "held before its replay");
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

/// DW-1058. A tenant dropped while its open waits for the node's copy of it
/// to go: the writer then opened is given up, and no later read is held off.
#[tokio::test]
async fn an_open_whose_tenant_is_dropped_as_it_waits_for_the_copy_gives_its_writer_up() {
    let shared = Shared::new();
    shared.written(&["acme"]).await;
    let node = shared.node_with(|told| told.copy_waited_for_from = Some(0));
    let acme = tenant("acme");
    let held = node.reader(&acme, Freshness::Eventual).await.unwrap();
    let callers = [failing(&node, "acme"), failing(&node, "acme")];
    within("the copy wait", async {
        while node.replay_marks() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(node.replay_marks(), 1);
    a_while().await;
    assert!(node.drop_tenant(&acme).await.unwrap());
    let waiting = callers.iter().all(|caller| !caller.is_finished());
    assert!(waiting, "the open did not wait for the copy");
    drop(held);

    told_to_ask_again(callers).await;
    assert!(!node.writes_for(&acme), "listed");
    let leases = node.leases();
    assert_eq!((leases.acquired, leases.released, leases.lost), (1, 1, 0));
    let read = node.reader(&acme, Freshness::Eventual);
    let refused = within("a later read", read).await.err();
    assert!(
        matches!(refused, Some(NodeError::UnknownTenant(_))),
        "{refused:?}"
    );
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
