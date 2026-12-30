//! The bounds on what a node holds across its tenants (DW-1052): the bytes
//! of unflushed rows, the measured memory past which writes are refused, and
//! the room a merge needs to be begun.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, HttpApi,
    NodeId, ObjectId, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{AnonBytes, Freshness, HardLine, Node, NodeError, Settings, Tenant};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::MemoryCoordinator;
use vellev_storage::{Batch, Mutation, State};

/// What the memory is said to be.
#[derive(Debug, Default)]
struct Measure(AtomicU64);

impl AnonBytes for Measure {
    fn anon(&self) -> Option<u64> {
        Some(self.0.load(Ordering::SeqCst))
    }
}

/// A store whose writes of flushed vectors fail for the tenants named, and
/// wait while held.
#[derive(Debug)]
struct Store {
    inner: ObjectBlobs,
    failing: Mutex<Vec<&'static str>>,
    holding: AtomicBool,
    held: AtomicUsize,
    /// Those whose held writes go on though the others wait.
    released: Mutex<Vec<&'static str>>,
    /// Writes of flushed vectors, begun.
    vectors_put: AtomicUsize,
    /// Writes of the log wait while this is set, and are counted.
    holding_log: AtomicBool,
    held_log: AtomicUsize,
    /// Where its files are, for a store that keeps them on local disk.
    _directory: Option<tempfile::TempDir>,
}

impl Store {
    fn new() -> Arc<Self> {
        let memory = Arc::new(object_store::memory::InMemory::new());
        Self::over(ObjectBlobs::new(memory), None)
    }

    /// One whose flushed vectors are read from local disk, so that a flush
    /// frees them.
    fn on_disk() -> Arc<Self> {
        let directory = tempfile::tempdir().unwrap();
        let local = object_store::local::LocalFileSystem::new_with_prefix(directory.path());
        let inner = ObjectBlobs::on_disk(Arc::new(local.unwrap()), directory.path());
        Self::over(inner, Some(directory))
    }

    fn over(inner: ObjectBlobs, directory: Option<tempfile::TempDir>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            _directory: directory,
            failing: Mutex::default(),
            holding: AtomicBool::new(false),
            held: AtomicUsize::new(0),
            released: Mutex::default(),
            vectors_put: AtomicUsize::new(0),
            holding_log: AtomicBool::new(false),
            held_log: AtomicUsize::new(0),
        })
    }

    fn fail(&self, tenants: &[&'static str]) {
        *self.failing.lock().unwrap() = tenants.to_vec();
    }
}

#[async_trait::async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        if key.ends_with(".vectors") {
            self.vectors_put.fetch_add(1, Ordering::SeqCst);
            let fails = self.failing.lock().unwrap().iter().any(|t| key.contains(t));
            if fails {
                return Err(vellev_storage::StorageError::Blob {
                    key: key.into(),
                    source: "connection reset".into(),
                });
            }
            if self.holding.load(Ordering::SeqCst) {
                self.held.fetch_add(1, Ordering::SeqCst);
                while self.holding.load(Ordering::SeqCst)
                    && !self
                        .released
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|t| key.contains(t))
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
        if key.contains("/log/") && self.holding_log.load(Ordering::SeqCst) {
            self.held_log.fetch_add(1, Ordering::SeqCst);
            while self.holding_log.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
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
    fn keeps_local(&self) -> bool {
        self.inner.keeps_local()
    }
    async fn local(&self, key: &str) -> vellev_storage::Result<Option<vellev_storage::Local>> {
        self.inner.local(key).await
    }
}

fn node_on(store: Arc<Store>, set: impl FnOnce(&mut Settings)) -> Node {
    let mut settings = Settings {
        warm: None,
        ..Settings::new(NodeId::generate("node"))
    };
    set(&mut settings);
    Node::new(
        Arc::new(MemoryCoordinator::default()),
        store,
        Arc::new(Embedders::new(EmbedSettings::default())),
        settings,
    )
}

fn node_with(set: impl FnOnce(&mut Settings)) -> Node {
    node_on(Store::new(), set)
}

/// A line for writes at a million bytes of what `measure` says.
fn line(measure: &Arc<Measure>) -> HardLine {
    HardLine {
        at: 2_000_000,
        writes_at: 1_000_000,
        merges_under: u64::MAX,
        rise: 500,
        every: Duration::from_secs(1),
        settle: Duration::from_secs(1),
        spares_used_within: Duration::ZERO,
        anon: measure.clone(),
    }
}

/// Write `rows`, expecting nothing but a want of memory to refuse them.
async fn offered(tenant: &Tenant, rows: std::ops::Range<u128>) -> bool {
    match tenant.write(rows.map(note).collect::<Vec<_>>()).await {
        Ok(_) => true,
        Err(NodeError::Full { .. }) => false,
        Err(other) => panic!("{other}"),
    }
}

fn notes() -> Mutation {
    Mutation::CreateCollection(Box::new(Collection {
        name: CollectionName::new("notes").unwrap(),
        properties: vec![Property::new("title", DataType::Text).searchable()],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "stand-in".into(),
            dimensions: 256,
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

/// A row of a little over a kibibyte.
fn note(n: u128) -> Mutation {
    Mutation::Upsert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        properties: serde_json::json!({ "title": "a note" })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0; 256]),
        only_if_version: None,
    }
}

async fn tenant(node: &Node, name: &str) -> Arc<Tenant> {
    let id = TenantId::new(name).unwrap();
    node.create_tenant(&id).await.unwrap();
    let tenant = node.tenant(&id).await.unwrap();
    tenant.write(vec![notes()]).await.unwrap();
    tenant
}

async fn written(tenant: &Tenant, rows: std::ops::Range<u128>) {
    tenant
        .write(rows.map(note).collect::<Vec<_>>())
        .await
        .unwrap();
}

async fn until(what: &str, holds: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

/// Past half the bound, the tenant holding the most is flushed though far
/// short of a flush's rows, and the one holding little is left.
#[tokio::test]
async fn past_half_the_bound_the_tenant_holding_the_most_is_flushed_early() {
    let node = node_with(|settings| settings.unflushed_bytes = Some(200 * 1024));
    let (small, large) = (tenant(&node, "small").await, tenant(&node, "large").await);
    written(&small, 0..10).await;
    written(&large, 0..50).await;
    assert_eq!(large.read(State::unflushed), 50, "under half: not flushed");
    written(&large, 50..90).await;
    until("the largest was never flushed", || {
        large.read(State::unflushed) == 0
    })
    .await;
    assert_eq!(
        small.read(State::unflushed),
        10,
        "the small one was flushed"
    );
}

/// At the bound a write is refused, whichever tenant it is for, and taken
/// once a flush has freed room: many tenants, none due a flush of its own,
/// never hold much more than the bound between them.
#[tokio::test]
async fn at_the_bound_writes_are_refused_until_a_flush_frees_room() {
    let bound = 100 * 1024;
    let node = node_with(|settings| settings.unflushed_bytes = Some(bound));
    let mut tenants = Vec::new();
    for name in ["a", "b", "c", "d"] {
        tenants.push(tenant(&node, name).await);
    }
    let mut refused = 0;
    for n in 0..40u128 {
        let written_to = &tenants[n as usize % 4];
        let rows: Vec<Mutation> = (n * 20..(n + 1) * 20).map(note).collect();
        loop {
            match written_to.write(rows.clone()).await {
                Ok(_) => break,
                Err(NodeError::Full { wait, .. }) => {
                    assert!(wait >= Duration::from_secs(1), "{wait:?}");
                    refused += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(other) => panic!("{other}"),
            }
        }
        let held = node.flushing().unflushed_bytes;
        assert!(held < bound + 40 * 1024, "{held} held");
    }
    assert_eq!(node.flushing().full, refused);
}

/// While the measured memory is at the line for writes they are refused,
/// and what is held is flushed; under it they are taken again.
#[tokio::test]
async fn writes_are_refused_while_the_memory_is_at_their_line() {
    let measure: Arc<Measure> = Arc::default();
    let node = node_with(|settings| {
        settings.unflushed_bytes = Some(160 * 1024);
        settings.hard_line = Some(HardLine {
            at: 2_000_000,
            writes_at: 1_000_000,
            merges_under: u64::MAX,
            rise: 500,
            every: Duration::from_secs(1),
            settle: Duration::from_secs(1),
            spares_used_within: Duration::ZERO,
            anon: measure.clone(),
        });
    });
    let acme = tenant(&node, "acme").await;
    written(&acme, 0..10).await;
    measure.0.store(1_000_000, Ordering::SeqCst);
    // A reading is taken as current for a little while.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let refused = acme.write(vec![note(100)]).await;
    assert!(
        matches!(refused, Err(NodeError::Full { .. })),
        "{refused:?}"
    );
    // So is a collection declared again, which adds no rows.
    acme.write(vec![notes()]).await.unwrap();
    // A delete is taken all the same: it is how room is made.
    acme.write(vec![Mutation::Delete {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(0)),
        only_if_version: None,
    }])
    .await
    .unwrap();
    until("what was held was never flushed", || {
        acme.read(State::unflushed) == 0
    })
    .await;
    measure.0.store(999_999, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    written(&acme, 100..101).await;
}

/// A merge whose build does not fit under the line is not begun, and is
/// once there is room.
#[tokio::test]
async fn a_merge_with_no_room_under_the_line_is_not_begun() {
    let measure: Arc<Measure> = Arc::default();
    let node = node_with(|settings| {
        settings.flush_rows = 10;
        settings.hard_line = Some(HardLine {
            at: u64::MAX,
            writes_at: u64::MAX,
            merges_under: 100_000_000,
            rise: 500,
            every: Duration::from_secs(3600),
            settle: Duration::from_secs(1),
            spares_used_within: Duration::ZERO,
            anon: measure.clone(),
        });
    });
    // No room at all: the line is met already.
    measure.0.store(100_000_000, Ordering::SeqCst);
    let acme = tenant(&node, "acme").await;
    let flushed_four_times = |from: u128| {
        let acme = acme.clone();
        async move {
            for flush in 0..4 {
                let start = from + flush * 10;
                written(&acme, start..start + 10).await;
                until("the node never flushed the tenant", || {
                    acme.read(State::unflushed) == 0
                })
                .await;
            }
        }
    };
    flushed_four_times(0).await;
    until("no merge was ever held back", || {
        node.merge_builds().waited_for_room() > 0
    })
    .await;
    assert_eq!(node.merge_builds().turns_taken(), 0, "a merge was begun");
    measure.0.store(0, Ordering::SeqCst);
    flushed_four_times(40).await;
    until("the merge was never begun", || {
        node.merge_builds().turns_taken() > 0
    })
    .await;
}

/// A tenant whose flushes fail is refused once it holds its share of the
/// bound, costing nothing of its rate of writes, and the others go on
/// writing. It is tried again until its rows are flushed.
#[tokio::test]
async fn a_tenant_whose_flushes_fail_does_not_stop_the_others() {
    let store = Store::new();
    let node = node_on(store.clone(), |settings| {
        settings.unflushed_bytes = Some(200 * 1024);
        settings.flush_backoff = Duration::from_millis(50);
        settings.writes_per_second = Some(400.0);
    });
    let (broken, other) = (tenant(&node, "broken").await, tenant(&node, "other").await);
    store.fail(&["broken"]);
    written(&broken, 0..90).await;
    until("no flush ever failed", || node.flushing().failed > 0).await;
    // Far past its rate, if refusals were counted against it.
    for _ in 0..100 {
        assert!(!offered(&broken, 90..100).await);
    }
    for n in 0..5 {
        assert!(offered(&other, n * 10..(n + 1) * 10).await);
    }
    store.fail(&[]);
    until("the failed flush was never tried again", || {
        broken.read(State::unflushed) == 0
    })
    .await;
    assert!(offered(&broken, 90..100).await);
}

/// With storage failing for everyone, everyone is refused at the bound, and
/// taken again once it is back.
#[tokio::test]
async fn with_every_tenant_s_flushes_failing_all_are_refused() {
    let store = Store::new();
    let node = node_on(store.clone(), |settings| {
        settings.unflushed_bytes = Some(200 * 1024);
        settings.flush_backoff = Duration::from_millis(50);
    });
    let mut tenants = Vec::new();
    for name in ["ta", "tb", "tc", "td"] {
        tenants.push(tenant(&node, name).await);
    }
    store.fail(&["ta", "tb", "tc", "td"]);
    let mut rows = 0;
    let mut refused = [false; 4];
    tokio::time::timeout(Duration::from_secs(30), async {
        while refused.contains(&false) {
            for (at, tenant) in tenants.iter().enumerate() {
                refused[at] = !offered(tenant, rows..rows + 10).await;
                rows += 10;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("some tenant was never refused");
    let held = node.flushing().unflushed_bytes;
    assert!(held < 2 * 200 * 1024, "{held} held");
    store.fail(&[]);
    until("what was held was never flushed", || {
        node.flushing().unflushed_bytes < 100 * 1024
    })
    .await;
    assert!(offered(&tenants[0], rows..rows + 10).await);
}

/// With the memory past the line whatever is flushed, a write is still taken
/// with nothing held, and flushed.
#[tokio::test]
async fn a_memory_that_stays_past_the_line_does_not_refuse_for_ever() {
    let measure: Arc<Measure> = Arc::default();
    measure.0.store(1_500_000, Ordering::SeqCst);
    let node = node_with(|settings| {
        settings.unflushed_bytes = Some(160 * 1024);
        settings.hard_line = Some(line(&measure));
    });
    let acme = tenant(&node, "acme").await;
    for n in 0..3 {
        written(&acme, n * 10..(n + 1) * 10).await;
        until("the write taken was never flushed", || {
            acme.read(State::unflushed) == 0
        })
        .await;
    }
}

/// At the memory line no more than two tenants are flushed at once, the next
/// being begun as one ends.
#[tokio::test]
async fn at_the_memory_line_tenants_are_flushed_two_at_a_time() {
    let store = Store::new();
    let measure: Arc<Measure> = Arc::default();
    let node = node_on(store.clone(), |settings| {
        settings.unflushed_bytes = Some(160 * 1024);
        settings.hard_line = Some(line(&measure));
    });
    let mut tenants = Vec::new();
    for name in ["ta", "tb", "tc", "td"] {
        let tenant = tenant(&node, name).await;
        written(&tenant, 0..10).await;
        tenants.push(tenant);
    }
    store.holding.store(true, Ordering::SeqCst);
    measure.0.store(1_000_000, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!offered(&tenants[0], 10..20).await);
    until("two flushes never began", || {
        store.held.load(Ordering::SeqCst) == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        store.held.load(Ordering::SeqCst),
        2,
        "more than two at once"
    );
    store.holding.store(false, Ordering::SeqCst);
    until("the others were never flushed", || {
        node.flushing().unflushed_bytes == 0
    })
    .await;
}

/// A write is reckoned at what it will be held at, not at what it carries: a
/// row changed in part whole, and a row that will have no vector charged for
/// none.
#[tokio::test]
async fn a_write_is_reckoned_at_what_it_will_be_held_at() {
    let node = node_with(|_| {});
    let acme = tenant(&node, "acme").await;
    written(&acme, 0..1).await;
    acme.flush().await.unwrap();
    let collection = CollectionName::new("notes").unwrap();
    let id = ObjectId(uuid::Uuid::from_u128(0));
    let patch = Mutation::Patch {
        collection: collection.clone(),
        id,
        properties: serde_json::json!({ "title": "b" })
            .as_object()
            .unwrap()
            .clone(),
        vector: None,
        only_if: None,
        only_if_version: None,
    };
    let no_vector = Mutation::Upsert {
        collection,
        id: ObjectId(uuid::Uuid::from_u128(1)),
        properties: serde_json::Map::new(),
        vector: None,
        only_if_version: None,
    };
    // The row patched keeps its vector. The new one is in a collection that
    // embeds nothing, and will never have one.
    let held = |mutation: &Mutation| reckoned(&acme, std::slice::from_ref(mutation));
    assert!(held(&patch) > 256 * 4, "{}", held(&patch));
    assert!(held(&no_vector) < 256 * 4, "{}", held(&no_vector));
}

/// A tenant that cannot be flushed, holding all that is held, does not stop
/// the others at the line for writes.
#[tokio::test]
async fn at_the_line_a_failing_tenant_holding_all_that_is_held_stops_only_itself() {
    let store = Store::new();
    let measure: Arc<Measure> = Arc::default();
    let node = node_on(store.clone(), |settings| {
        settings.unflushed_bytes = Some(160 * 1024);
        settings.hard_line = Some(line(&measure));
        settings.flush_backoff = Duration::from_millis(50);
    });
    let (broken, other) = (tenant(&node, "broken").await, tenant(&node, "other").await);
    store.fail(&["broken"]);
    measure.0.store(1_500_000, Ordering::SeqCst);
    // A reading is taken as current for a little while.
    tokio::time::sleep(Duration::from_millis(200)).await;
    written(&broken, 0..10).await;
    until("no flush ever failed", || node.flushing().failed > 0).await;
    assert!(!offered(&broken, 10..20).await);
    assert!(offered(&other, 0..10).await, "refused for another's rows");
}

/// Where tenants that cannot be flushed hold most of the bound, one that can
/// is still flushed, and takes writes.
#[tokio::test]
async fn beside_failing_tenants_near_the_bound_a_healthy_one_is_still_flushed() {
    let store = Store::new();
    let node = node_on(store.clone(), |settings| {
        settings.unflushed_bytes = Some(200 * 1024);
        settings.flush_backoff = Duration::from_millis(50);
    });
    let healthy = tenant(&node, "healthy").await;
    let mut broken = Vec::new();
    for name in ["ta", "tb", "tc"] {
        broken.push(tenant(&node, name).await);
    }
    store.fail(&["ta", "tb", "tc"]);
    written(&healthy, 0..39).await;
    for (at, tenant) in broken.iter().enumerate() {
        let from = 100 * (at as u128 + 1);
        written(tenant, from..from + 45).await;
    }
    until("two flushes never failed", || node.flushing().failed >= 2).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !offered(&healthy, 1000..1010).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the healthy tenant was refused for ever");
}

/// Writes waiting on a slow embedder hold no other tenant back, and are
/// themselves bounded.
#[tokio::test]
async fn writes_waiting_on_a_slow_embedder_do_not_stop_the_others() {
    // An endpoint that takes connections and answers none.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    tokio::spawn(async move {
        let mut kept = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            kept.push(socket);
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });
    let node = node_with(|settings| settings.unflushed_bytes = Some(200 * 1024));
    let id = TenantId::new("slow").unwrap();
    node.create_tenant(&id).await.unwrap();
    let slow = node.tenant(&id).await.unwrap();
    let Mutation::CreateCollection(mut collection) = notes() else {
        unreachable!()
    };
    // What is embedded: with no property named, nothing would be.
    collection.embedding.properties = vec!["title".into()];
    collection.embedding.provider = EmbeddingProvider::Http {
        url,
        api: HttpApi::Tei,
    };
    slow.write(vec![Mutation::CreateCollection(collection)])
        .await
        .unwrap();
    let unembedded = |rows: std::ops::Range<u128>| {
        rows.map(|n| match note(n) {
            Mutation::Upsert {
                collection,
                id,
                properties,
                ..
            } => Mutation::Upsert {
                collection,
                id,
                properties,
                vector: None,
                only_if_version: None,
            },
            _ => unreachable!(),
        })
        .collect::<Vec<_>>()
    };
    let waiting = tokio::spawn({
        let (slow, rows) = (slow.clone(), unembedded(0..140));
        async move { slow.write(rows).await }
    });
    until("the embedder was never asked", || {
        asked.load(Ordering::SeqCst) > 0
    })
    .await;
    let other = tenant(&node, "other").await;
    assert!(offered(&other, 0..10).await, "refused for another's wait");
    let more = tokio::time::timeout(Duration::from_secs(5), slow.write(unembedded(200..210))).await;
    assert!(
        matches!(more, Ok(Err(NodeError::Full { .. }))),
        "waiting writes are not bounded: {more:?}"
    );
    assert_eq!(node.flushing().vectors_full, 1);
    assert_eq!(node.flushing().full, 0);
    waiting.abort();
}

/// Writes one at a time are taken at the line for writes, and none at the
/// hard line, with nothing held or not.
#[tokio::test]
async fn at_the_hard_line_nothing_is_taken() {
    let measure: Arc<Measure> = Arc::default();
    measure.0.store(1_999_999, Ordering::SeqCst);
    let node = node_with(|settings| {
        settings.unflushed_bytes = Some(160 * 1024);
        settings.hard_line = Some(line(&measure));
    });
    let acme = tenant(&node, "acme").await;
    written(&acme, 0..10).await;
    until("the write taken was never flushed", || {
        acme.read(State::unflushed) == 0
    })
    .await;
    measure.0.store(2_000_000, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!offered(&acme, 10..20).await, "taken at the hard line");
}

/// An endpoint that takes connections and answers each with `answer`, or with
/// nothing at all, and how many it has taken.
async fn endpoint(answer: Option<&'static str>) -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    tokio::spawn(async move {
        let mut kept = Vec::new();
        while let Ok((mut socket, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            if let Some(answer) = answer {
                let mut read = [0; 65536];
                let _ = socket.read(&mut read).await;
                let _ = socket.write_all(answer.as_bytes()).await;
                let _ = socket.shutdown().await;
            }
            kept.push(socket);
        }
    });
    (url, asked)
}

/// A tenant whose notes are embedded by the endpoint at `url`.
async fn embedding_tenant(node: &Node, name: &str, url: &str) -> Arc<Tenant> {
    let id = TenantId::new(name).unwrap();
    node.create_tenant(&id).await.unwrap();
    let tenant = node.tenant(&id).await.unwrap();
    let Mutation::CreateCollection(mut collection) = notes() else {
        unreachable!()
    };
    // What is embedded: with no property named, nothing would be.
    collection.embedding.properties = vec!["title".into()];
    collection.embedding.provider = EmbeddingProvider::Http {
        url: url.to_owned(),
        api: HttpApi::Tei,
    };
    tenant
        .write(vec![Mutation::CreateCollection(collection)])
        .await
        .unwrap();
    tenant
}

/// Rows whose vectors are to be made.
fn unembedded(rows: std::ops::Range<u128>) -> Vec<Mutation> {
    rows.map(|n| match note(n) {
        Mutation::Upsert {
            collection,
            id,
            properties,
            ..
        } => Mutation::Upsert {
            collection,
            id,
            properties,
            vector: None,
            only_if_version: None,
        },
        _ => unreachable!(),
    })
    .collect()
}

/// A write to an embedder with nothing else waiting on it is taken, however
/// much waits on others.
#[tokio::test]
async fn a_full_wait_for_one_embedder_does_not_stop_another() {
    let (slow, asked) = endpoint(None).await;
    // Answers, though with no vectors: the write fails for that alone.
    let (answering, _) = endpoint(Some(
        "HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
    ))
    .await;
    let node = node_with(|settings| settings.unflushed_bytes = Some(200 * 1024));
    let mut waiting = Vec::new();
    for name in ["sa", "sb"] {
        let tenant = embedding_tenant(&node, name, &slow).await;
        waiting.push(tokio::spawn(async move {
            tenant.write(unembedded(0..80)).await
        }));
    }
    until("the slow embedder was never asked", || {
        asked.load(Ordering::SeqCst) > 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let healthy = embedding_tenant(&node, "healthy", &answering).await;
    let taken = healthy.write(unembedded(0..10)).await;
    assert!(
        !matches!(taken, Err(NodeError::Full { .. })),
        "refused for another's wait: {taken:?}"
    );
    for write in waiting {
        write.abort();
    }
}

/// What waits is given up with a write that fails to be embedded.
#[tokio::test]
async fn a_write_that_fails_to_be_embedded_waits_no_more() {
    let (failing, _) = endpoint(Some(
        "HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
    ))
    .await;
    let node = node_with(|settings| settings.unflushed_bytes = Some(200 * 1024));
    let acme = embedding_tenant(&node, "acme", &failing).await;
    // Past the whole of what may wait: kept, it would refuse the next.
    for from in [0, 1000] {
        let failed = acme.write(unembedded(from..from + 140)).await;
        assert!(
            failed.is_err() && !matches!(failed, Err(NodeError::Full { .. })),
            "{failed:?}"
        );
    }
}

/// What waits is given up with a caller that stops waiting.
#[tokio::test]
async fn a_write_whose_caller_has_gone_waits_no_more() {
    let (slow, asked) = endpoint(None).await;
    let node = node_with(|settings| settings.unflushed_bytes = Some(200 * 1024));
    let acme = embedding_tenant(&node, "acme", &slow).await;
    let gone = tokio::spawn({
        let acme = acme.clone();
        async move { acme.write(unembedded(0..140)).await }
    });
    until("the embedder was never asked", || {
        asked.load(Ordering::SeqCst) > 0
    })
    .await;
    gone.abort();
    let _ = gone.await;
    // Waits in its turn, and is not refused.
    let next =
        tokio::time::timeout(Duration::from_secs(1), acme.write(unembedded(1000..1140))).await;
    assert!(next.is_err(), "{next:?}");
}

/// At the line for writes, rows too few to be worth a flush are not flushed
/// on their own, and writes are taken until they are.
#[tokio::test]
async fn at_the_line_little_is_not_flushed_by_itself() {
    let measure: Arc<Measure> = Arc::default();
    measure.0.store(1_500_000, Ordering::SeqCst);
    // A flush at the line is worth a sixteenth of the bound: 100 KiB.
    let node = node_with(|settings| {
        settings.unflushed_bytes = Some(1600 * 1024);
        settings.hard_line = Some(line(&measure));
    });
    let acme = tenant(&node, "acme").await;
    written(&acme, 0..10).await;
    written(&acme, 10..20).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(acme.read(State::unflushed), 20, "flushed for a little");
}

/// Many tenants, each holding too little to be worth a flush and more than
/// that between them at the line, are flushed, and every write gets in.
#[tokio::test]
async fn at_the_line_many_small_tenants_are_flushed_and_all_get_in() {
    let measure: Arc<Measure> = Arc::default();
    let node = node_with(|settings| {
        settings.unflushed_bytes = Some(1600 * 1024);
        settings.hard_line = Some(line(&measure));
    });
    let mut tenants = Vec::new();
    for n in 0..12 {
        let tenant = tenant(&node, &format!("t{n}")).await;
        written(&tenant, 0..10).await;
        tenants.push(tenant);
    }
    measure.0.store(1_500_000, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        for tenant in &tenants {
            while !offered(tenant, 10..20).await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .expect("a write never got in");
}

/// What `batch` is reckoned to be held at.
fn reckoned(tenant: &Tenant, batch: &[Mutation]) -> usize {
    tenant.read(|state| state.bytes_to_be_held(batch))
}

/// A write of exactly the bound is taken by a node holding nothing, and one
/// of a byte more is refused, saying both figures.
#[tokio::test]
async fn one_write_is_taken_up_to_the_bound_and_no_further() {
    let batch: Vec<_> = (0..100).map(note).collect();
    let measured = node_with(|_| {});
    let acme = tenant(&measured, "acme").await;
    let bytes = reckoned(&acme, &batch);
    for (bound, taken) in [(bytes, true), (bytes - 1, false)] {
        let node = node_with(|settings| settings.unflushed_bytes = Some(bound));
        let acme = tenant(&node, "acme").await;
        match acme.write(batch.clone()).await {
            Ok(_) => assert!(taken, "taken over a bound of {bound}"),
            Err(NodeError::TooLarge {
                reckoned, limit, ..
            }) => {
                assert!(!taken, "refused at a bound of {bound}");
                assert_eq!((reckoned, limit), (bytes, bound));
            }
            Err(other) => panic!("{other}"),
        }
        assert_eq!(acme.read(State::unflushed), if taken { 100 } else { 0 });
    }
}

/// A write over the bound whose vectors are to be made is refused before the
/// embedder is asked for any, though nothing else waits.
#[tokio::test]
async fn a_write_over_the_bound_is_refused_before_its_vectors_are_made() {
    let (slow, asked) = endpoint(None).await;
    let node = node_with(|settings| settings.unflushed_bytes = Some(200 * 1024));
    let acme = embedding_tenant(&node, "acme", &slow).await;
    let write = acme.write(unembedded(0..160));
    let refused = tokio::time::timeout(Duration::from_secs(5), write).await;
    assert!(
        matches!(refused, Ok(Err(NodeError::TooLarge { .. }))),
        "{refused:?}"
    );
    assert_eq!(asked.load(Ordering::SeqCst), 0);
    assert_eq!(acme.read(State::unflushed), 0);
}

/// A node with less memory than the one that took a write loads it all the
/// same, and answers a retry of it as it was first answered.
#[tokio::test]
async fn a_write_already_taken_is_loaded_and_answered_under_a_smaller_bound() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let store = Store::new();
    let on = |bound| {
        let settings = Settings {
            warm: None,
            unflushed_bytes: Some(bound),
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Node::new(coordinator.clone(), store.clone(), embedders, settings)
    };
    let batch = Batch {
        request: Some(RequestId::generate()),
        mutations: (0..100).map(note).collect(),
    };
    let first = on(64 << 20);
    let taken = tenant(&first, "acme")
        .await
        .write(batch.clone())
        .await
        .unwrap();
    first.shutdown().await;

    // The 100 rows are far past half of the second node's bound, so a flush
    // is asked for as the tenant opens: held off while the rows are looked at
    // in memory.
    store.holding.store(true, Ordering::SeqCst);
    let second = on(1024);
    let id = TenantId::new("acme").unwrap();
    let acme = second.tenant(&id).await.unwrap();
    let again = acme.write(batch.clone()).await.unwrap();
    assert_eq!(again.outcomes, taken.outcomes);
    assert_eq!(acme.read(State::unflushed), 100);
    let notes = CollectionName::new("notes").unwrap();
    let live = || acme.read(|state| state.scan(&notes).count());
    assert_eq!(live(), 100);
    // Other rows: the same ones written again change nothing and hold nothing.
    let afresh = Batch {
        request: Some(RequestId::generate()),
        mutations: (100..200).map(note).collect(),
    };
    let refused = acme.write(afresh).await;
    assert!(
        matches!(refused, Err(NodeError::TooLarge { .. })),
        "{refused:?}"
    );
    // And there once the flush has taken them out of memory.
    store.holding.store(false, Ordering::SeqCst);
    until("the rows were never flushed", || {
        acme.read(State::unflushed) == 0
    })
    .await;
    assert_eq!(live(), 100);
}

/// A row changed many times in one write is held once a change, at what it
/// then is: not at all its sizes before added up.
#[tokio::test]
async fn many_changes_of_one_row_in_a_write_are_each_reckoned_once() {
    let node = node_with(|_| {});
    let acme = tenant(&node, "acme").await;
    written(&acme, 0..1).await;
    let patch = |n: usize| Mutation::Patch {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(0)),
        properties: serde_json::json!({ "title": format!("{n:0>1000}") })
            .as_object()
            .unwrap()
            .clone(),
        vector: None,
        only_if: None,
        only_if_version: None,
    };
    let once = reckoned(&acme, &[patch(1)]);
    let often: Vec<_> = (1..=100).map(patch).collect();
    assert_eq!(reckoned(&acme, &often), 100 * once);
}

/// Rows written again as they are add nothing, and are not reckoned.
#[tokio::test]
async fn rows_written_again_as_they_are_are_reckoned_at_nothing() {
    let node = node_with(|_| {});
    let acme = tenant(&node, "acme").await;
    written(&acme, 0..10).await;
    let again: Vec<_> = (0..10).map(note).collect();
    assert_eq!(reckoned(&acme, &again), 0);
}

/// Rows written to a collection the same write then drops are held until the
/// next flush all the same, and are reckoned.
#[tokio::test]
async fn rows_of_a_collection_dropped_in_the_same_write_are_reckoned() {
    let node = node_with(|_| {});
    let acme = tenant(&node, "acme").await;
    let mut batch: Vec<_> = (0..10).map(note).collect();
    let rows = reckoned(&acme, &batch);
    batch.push(Mutation::DropCollection(
        CollectionName::new("notes").unwrap(),
    ));
    assert_eq!(reckoned(&acme, &batch), rows);
}

/// A node where one tenant may take `capacity` bytes.
fn node_of_capacity(capacity: usize) -> Node {
    node_with(|settings| settings.tenant_capacity = Some(capacity))
}

/// Write rows ten at a time until refused for the tenant's capacity, giving
/// back how many were taken.
async fn filled(tenant: &Tenant) -> u128 {
    for n in 0..1000u128 {
        let batch: Vec<Mutation> = (n * 10..n * 10 + 10).map(note).collect();
        let mut tries = 0;
        loop {
            match tenant.write(batch.clone()).await {
                Ok(_) => break,
                Err(NodeError::OwnWrites { .. }) => {
                    tries += 1;
                    assert!(tries < 2000, "told to try again for ever");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(NodeError::OverCapacity { capacity, held, .. }) => {
                    assert!(held <= capacity, "{held} of {capacity}");
                    return n * 10;
                }
                Err(other) => panic!("{other}"),
            }
        }
    }
    panic!("never refused");
}

/// A tenant that alone would not fit is refused for good; another is not.
#[tokio::test]
async fn a_tenant_past_its_capacity_is_refused_and_another_is_not() {
    let node = node_of_capacity(200 * 1024);
    let (full, other) = (tenant(&node, "full").await, tenant(&node, "other").await);
    let rows = filled(&full).await;
    assert!(rows > 0);
    assert_eq!(
        full.read(State::rows) as u128,
        rows,
        "nothing of it was stored"
    );
    written(&other, 0..10).await;
}

/// On a full tenant deletes go through and make room, and rows there may be
/// replaced by ones no larger, but not by larger ones.
#[tokio::test]
async fn a_full_tenant_may_delete_and_correct_its_rows() {
    let node = node_of_capacity(200 * 1024);
    let full = tenant(&node, "full").await;
    let rows = filled(&full).await;
    // To the brim, so that no row fits beside those there.
    let rows = brimmed(&full, rows, note).await;

    // Another title of the same size: more than nothing is written.
    for n in 0..5 {
        let mut corrected = note(n);
        if let Mutation::Upsert { properties, .. } = &mut corrected {
            properties.insert("title".into(), "b note".into());
        }
        assert!(reckoned(&full, std::slice::from_ref(&corrected)) > 0);
        assert!(in_the_end(&full, vec![corrected]).await, "row {n}");
    }
    let mut larger = note(0);
    if let Mutation::Upsert { properties, .. } = &mut larger {
        properties.insert("title".into(), "x".repeat(64 * 1024).into());
    }
    let refused = full.write(vec![larger]).await;
    assert!(
        matches!(refused, Err(NodeError::OverCapacity { .. })),
        "{refused:?}"
    );
    assert!(node.flushing().over_capacity >= 2, "not counted");

    let deletes: Vec<Mutation> = (0..rows / 2)
        .map(|n| Mutation::Delete {
            collection: CollectionName::new("notes").unwrap(),
            id: ObjectId(uuid::Uuid::from_u128(n)),
            only_if_version: None,
        })
        .collect();
    full.write(deletes).await.unwrap();
    written(&full, rows..rows + 10).await;
}

/// What rows there are may be corrected a twelfth past the capacity, and no
/// further, though no row of the correction is larger than it was.
#[tokio::test]
async fn a_correction_past_the_extra_twelfth_is_refused() {
    let node = node_of_capacity(200 * 1024);
    let full = tenant(&node, "full").await;
    let rows = filled(&full).await;
    let rows = brimmed(&full, rows, note).await;
    full.flush().await.unwrap();
    let corrected = |n: u128| {
        let mut row = note(n);
        if let Mutation::Upsert { properties, .. } = &mut row {
            properties.insert("title".into(), "b note".into());
        }
        row
    };

    // A quarter of them at once, three times the twelfth.
    let refused = full
        .write((0..rows / 4).map(corrected).collect::<Vec<_>>())
        .await;

    assert!(
        matches!(refused, Err(NodeError::OverCapacity { .. })),
        "{refused:?}"
    );
    assert!(in_the_end(&full, vec![corrected(0)]).await);
}

/// A row sent again as it is is not written, and makes no room: a page of
/// them with one much larger row beside them is no correction.
#[tokio::test]
async fn rows_sent_again_unchanged_make_no_room_for_a_larger_one() {
    let node = node_of_capacity(200 * 1024);
    let full = tenant(&node, "full").await;
    let rows = filled(&full).await;
    brimmed(&full, rows, note).await;
    let mut page: Vec<Mutation> = (1..30).map(note).collect();
    let mut larger = note(0);
    if let Mutation::Upsert { properties, .. } = &mut larger {
        properties.insert("title".into(), "x".repeat(4 * 1024).into());
    }
    page.push(larger);

    let refused = full.write(page).await;

    assert!(
        matches!(refused, Err(NodeError::OverCapacity { .. })),
        "{refused:?}"
    );
}

/// A tenant asked for, whose flush failed and which was then flushed from
/// elsewhere, so that no failed flush is left to be tried again.
async fn failed_then_flushed_elsewhere(store: &Store, node: &Node) -> Arc<Tenant> {
    let acme = tenant(node, "acme").await;
    store.fail(&["acme"]);
    until_refused(&acme).await;
    until("no flush was tried", || node.flushing().failed >= 1).await;
    store.fail(&[]);
    acme.flush().await.unwrap();
    acme
}

/// The wake-up for a flush asked for is used up as the flush fails. A flush
/// from elsewhere then goes through, and rows are there again before the
/// tenant's flush task looks: a write refused now still has its flush.
#[tokio::test]
async fn a_write_refused_after_a_flush_made_elsewhere_still_gets_its_flush() {
    let store = Store::on_disk();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
        settings.flush_backoff = Duration::from_secs(60);
    });
    let acme = failed_then_flushed_elsewhere(&store, &node).await;

    let mut from = 5000;
    loop {
        let batch: Vec<Mutation> = (from..from + 10).map(note).collect();
        match acme.write(batch).await {
            Ok(_) => from += 10,
            Err(NodeError::OwnWrites { .. }) => break,
            Err(other) => panic!("{other}"),
        }
    }

    until("the refused write had no flush", || {
        acme.partition().figures().unflushed == 0
    })
    .await;
}

/// As above with no write refused, as where the client has stopped trying:
/// the tenant is still flushed, and so gives up its place.
#[tokio::test]
async fn a_tenant_still_asked_for_is_flushed_with_no_write_refused_again() {
    let store = Store::on_disk();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
        settings.flush_backoff = Duration::from_secs(10);
    });
    let acme = failed_then_flushed_elsewhere(&store, &node).await;

    written(&acme, 5000..5010).await;

    until("the tenant was never flushed", || {
        acme.partition().figures().unflushed == 0
    })
    .await;
}

/// The flushes asked for writes refused until they have had one are no more
/// at once than those asked for to make room, however many tenants wait.
#[tokio::test]
async fn flushes_asked_for_refused_writes_are_no_more_than_two_at_once() {
    let store = Store::on_disk();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
    });
    store.holding.store(true, Ordering::SeqCst);
    let mut refused = Vec::new();
    for name in ["first", "second", "third"] {
        let tenant = tenant(&node, name).await;
        let (batch, _) = until_refused(&tenant).await;
        refused.push((tenant, batch));
    }
    until("two flushes never began", || {
        store.held.load(Ordering::SeqCst) >= 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(store.held.load(Ordering::SeqCst), 2);

    store.holding.store(false, Ordering::SeqCst);
    // The third is remembered, and asked for as one of the two ends.
    until("the third was never flushed", || {
        refused[2].0.read(State::unflushed) == 0
    })
    .await;
    for (tenant, batch) in refused {
        assert!(in_the_end(&tenant, batch).await, "not taken once flushed");
    }
}

/// A tenant with nothing to flush, refused for its dead rows while both
/// places are taken, does not stand in the way of one behind it.
#[tokio::test]
async fn a_tenant_with_nothing_to_flush_does_not_hold_up_one_waiting_behind_it() {
    let store = Store::on_disk();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
    });
    let empty = tenant(&node, "empty").await;
    // Rows of long titles and no vector, which a flush leaves in memory.
    let long = |n: u128| {
        let mut row = note(n);
        if let Mutation::Upsert {
            properties, vector, ..
        } = &mut row
        {
            properties.insert("title".into(), "x".repeat(2000).into());
            *vector = None;
        }
        row
    };
    let rows = brimmed(&empty, 0, long).await;
    empty.flush().await.unwrap();
    // The round that follows, before the rows die.
    until("never settled", || node.unsettled() == 0).await;
    let gone = (0..rows / 2).map(|n| Mutation::Delete {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        only_if_version: None,
    });
    empty.write(gone.collect::<Vec<_>>()).await.unwrap();
    assert_eq!(empty.partition().figures().unflushed, 0);
    store.holding.store(true, Ordering::SeqCst);
    let mut refused = Vec::new();
    for name in ["first", "second"] {
        let tenant = tenant(&node, name).await;
        until_refused(&tenant).await;
        refused.push(tenant);
    }
    until("two flushes never began", || {
        store.held.load(Ordering::SeqCst) >= 2
    })
    .await;
    let dead = empty
        .write((9000..9015).map(long).collect::<Vec<_>>())
        .await;
    assert!(matches!(dead, Err(NodeError::Full { .. })), "{dead:?}");
    let third = tenant(&node, "third").await;
    until_refused(&third).await;

    // The third's flush may go through once it is asked for, and only the
    // first's with it: the second goes on holding its place.
    store.released.lock().unwrap().extend(["first", "third"]);

    until("the third was never flushed", || {
        third.read(State::unflushed) == 0
    })
    .await;
    store.holding.store(false, Ordering::SeqCst);
}

/// However far past its share a tenant is, a write that adds nothing is
/// taken. One that makes a row smaller adds that row, and is not.
#[tokio::test]
async fn a_tenant_far_past_its_share_is_taken_only_a_write_that_adds_nothing() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let store = Store::new();
    let node = |capacity| {
        let settings = Settings {
            warm: None,
            tenant_capacity: capacity,
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Node::new(coordinator.clone(), store.clone(), embedders, settings)
    };
    let first = node(None);
    let acme = tenant(&first, "acme").await;
    written(&acme, 0..200).await;
    first.shutdown().await;
    // As on an upgrade: the same rows, on a node that lets a tenant less.
    let second = node(Some(100 * 1024));
    let id = TenantId::new("acme").unwrap();
    let acme = second.tenant(&id).await.unwrap();

    written(&acme, 0..5).await;

    let mut smaller = note(0);
    if let Mutation::Upsert { properties, .. } = &mut smaller {
        properties.insert("title".into(), "".into());
    }
    let refused = acme.write(vec![smaller]).await;
    assert!(
        matches!(refused, Err(NodeError::OverCapacity { .. })),
        "{refused:?}"
    );
}

/// A write that only deletes, by id or by filter, is never refused for the
/// share, however far past it its tenant is: room can always be made.
#[tokio::test]
async fn deletes_alone_are_taken_however_far_past_the_share() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let store = Store::new();
    let node = |capacity| {
        let settings = Settings {
            warm: None,
            tenant_capacity: capacity,
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Node::new(coordinator.clone(), store.clone(), embedders, settings)
    };
    let first = node(None);
    let acme = tenant(&first, "acme").await;
    written(&acme, 0..200).await;
    first.shutdown().await;
    let second = node(Some(100 * 1024));
    let id = TenantId::new("acme").unwrap();
    let acme = second.tenant(&id).await.unwrap();
    let refused = acme.write(vec![note(200)]).await;
    assert!(
        matches!(refused, Err(NodeError::OverCapacity { .. })),
        "{refused:?}"
    );

    acme.write((0..10).map(gone).collect::<Vec<_>>())
        .await
        .unwrap();
    let by_filter = Mutation::DeleteWhere {
        collection: CollectionName::new("notes").unwrap(),
        filter: serde_json::from_value(
            serde_json::json!({ "eq": { "property": "title", "value": "a note" } }),
        )
        .unwrap(),
        limit: None,
    };
    acme.write(vec![by_filter]).await.unwrap();

    let notes = CollectionName::new("notes").unwrap();
    assert_eq!(acme.read(|state| state.scan(&notes).count()), 0);
}

/// A row named twice in one write counts once towards what is corrected, by
/// its last change: its two changes are not the correction of two rows.
#[tokio::test]
async fn a_row_changed_twice_in_one_write_counts_once_as_corrected() {
    let node = node_of_capacity(200 * 1024);
    let full = tenant(&node, "full").await;
    let rows = filled(&full).await;
    brimmed(&full, rows, note).await;
    let titled = |title: &str| {
        let mut row = note(0);
        if let Mutation::Upsert { properties, .. } = &mut row {
            properties.insert("title".into(), title.into());
        }
        row
    };

    let refused = full.write(vec![titled("b note"), titled("c note")]).await;

    assert!(
        matches!(refused, Err(NodeError::OverCapacity { .. })),
        "{refused:?}"
    );
}

/// A write told to try again while flushes fail is told what is left of the
/// wait before the next one, which grows as they go on failing.
#[tokio::test]
async fn a_write_waiting_on_a_failing_flush_is_told_what_is_left_of_the_backoff() {
    let store = Store::on_disk();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
        settings.flush_backoff = Duration::from_secs(1);
    });
    let acme = tenant(&node, "acme").await;
    store.fail(&["acme"]);
    let (batch, _) = until_refused(&acme).await;
    until("no second flush was tried", || node.flushing().failed >= 2).await;

    match acme.write(batch).await {
        Err(NodeError::OwnWrites { wait, .. }) => {
            assert!(wait > Duration::from_secs(1), "{wait:?}")
        }
        other => panic!("{other:?}"),
    }
}

/// Writes refused for dead rows wake the round that merges them away once,
/// and then only so often, also where reclaiming has stopped and begun again
/// in between. One that wakes none is told how long until one may be.
#[tokio::test]
async fn refusals_for_dead_rows_wake_the_merging_round_only_so_often() {
    let node = node_of_capacity(200 * 1024);
    let acme = tenant(&node, "acme").await;
    let hour = Duration::from_secs(60 * 60);
    acme.wake_for_dead_every(hour);
    let rows = filled(&acme).await;
    let gone = |rows: std::ops::Range<u128>| {
        rows.map(|n| Mutation::Delete {
            collection: CollectionName::new("notes").unwrap(),
            id: ObjectId(uuid::Uuid::from_u128(n)),
            only_if_version: None,
        })
        .collect::<Vec<_>>()
    };
    let notes = |from: u128, many: u128| (from..from + many).map(note).collect::<Vec<_>>();

    acme.flush().await.unwrap();
    until("never settled", || node.unsettled() == 0).await;
    acme.write(gone(0..rows / 2)).await.unwrap();
    let refused = acme.write(notes(10_000, 40)).await;
    assert!(
        matches!(refused, Err(NodeError::Full { .. })),
        "{refused:?}"
    );
    assert_eq!(acme.rounds_woken_for_dead(), 1);
    assert!(in_the_end(&acme, notes(10_000, 40)).await);
    until("never settled", || node.unsettled() == 0).await;

    acme.flush().await.unwrap();
    until("never settled", || node.unsettled() == 0).await;
    acme.write(gone(rows / 2..rows)).await.unwrap();
    match acme.write(notes(20_000, 80)).await {
        Err(NodeError::Full { wait, .. }) => assert!(wait > hour / 2, "{wait:?}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(acme.rounds_woken_for_dead(), 1);
}

/// Writing and deleting over and over leaves the live rows few and the dead
/// many: writes are then refused for now, never for good, the dead are
/// merged away and writing goes on, and the memory stays by its capacity.
#[tokio::test]
async fn a_tenant_that_writes_and_deletes_is_held_to_its_memory_and_goes_on() {
    let capacity = 200 * 1024;
    let node = node_of_capacity(capacity);
    let churned = tenant(&node, "churned").await;
    let mut waited = 0;
    for n in 0..200u128 {
        let rows = n * 10..n * 10 + 10;
        let written: Vec<Mutation> = rows.clone().map(note).collect();
        let mut tries = 0;
        loop {
            match churned.write(written.clone()).await {
                Ok(_) => break,
                Err(NodeError::Full { .. }) => {
                    waited += 1;
                    tries += 1;
                    assert!(tries < 2000, "never made room at {n}");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(other) => panic!("{other}"),
            }
        }
        // Deletes always pass.
        let deletes: Vec<Mutation> = rows
            .map(|row| Mutation::Delete {
                collection: CollectionName::new("notes").unwrap(),
                id: ObjectId(uuid::Uuid::from_u128(row)),
                only_if_version: None,
            })
            .collect();
        churned.write(deletes).await.unwrap();
        // A sixth past its capacity, as far as dead rows are let take it.
        let resident = churned.read(State::resident);
        assert!(resident <= capacity + capacity / 6, "{resident} at {n}");
    }
    assert!(waited > 0, "the dead were never waited for");
    assert_eq!(node.flushing().full_of_dead, waited);
}

/// One write past what a node takes in one is refused for good, though the
/// bound on unflushed rows has room for it: a restart would have to hold it
/// whole. Nothing of it is stored, and a smaller one is taken.
#[tokio::test]
async fn one_write_too_large_to_replay_is_refused() {
    let most = 50 * 1024;
    let node = node_with(|settings| {
        settings.unflushed_bytes = Some(10 << 20);
        settings.write_bytes = Some(most);
    });
    let tenant = tenant(&node, "a").await;

    let refused = tenant.write((0..100).map(note).collect::<Vec<_>>()).await;

    match refused {
        Err(NodeError::TooLarge { limit, .. }) => assert_eq!(limit, most),
        other => panic!("not refused as too large: {other:?}"),
    }
    assert_eq!(tenant.read(State::unflushed), 0);
    written(&tenant, 0..10).await;
}

/// Dead rows no merge can ever give back, as a rewrite of their segment is
/// past what this node may build: the write they keep out is refused for
/// good, not for a while that never ends.
#[tokio::test]
async fn dead_rows_that_can_never_be_merged_away_refuse_for_good() {
    let capacity = 200 * 1024;
    let node = node_with(|settings| {
        settings.tenant_capacity = Some(capacity);
        settings.merge_build_bytes = Some(1);
    });
    let tenant = tenant(&node, "stuck").await;
    // Ten at a time: all of them in one write are over the capacity.
    for from in (0..120).step_by(10) {
        written(&tenant, from..from + 10).await;
    }
    tenant.flush().await.unwrap();
    let deletes: Vec<Mutation> = (0..110)
        .map(|row| Mutation::Delete {
            collection: CollectionName::new("notes").unwrap(),
            id: ObjectId(uuid::Uuid::from_u128(row)),
            only_if_version: None,
        })
        .collect();
    tenant.write(deletes).await.unwrap();
    tenant.flush().await.unwrap();

    let mut tries = 0;
    let mut next = 1000;
    let held = loop {
        let batch: Vec<Mutation> = (next..next + 10).map(note).collect();
        match tenant.write(batch).await {
            Ok(_) => next += 10,
            Err(NodeError::Full { .. }) => {
                tries += 1;
                assert!(tries < 300, "told to try again for ever");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(NodeError::OverCapacity { held, .. }) => break held,
            Err(other) => panic!("{other}"),
        }
    };

    assert!(held > capacity, "refused for the live rows alone: {held}");
    let resident = tenant.partition().figures().resident;
    assert_eq!(held, resident, "the write refused is counted in it");
    assert_eq!(node.flushing().never_fit, 1);
}

/// An insert of a row there is, too large for the room there is, is told that
/// the row is there, and counted as no refusal for want of capacity.
#[tokio::test]
async fn a_write_that_cannot_be_made_is_not_counted_as_over_capacity() {
    let node = node_of_capacity(200 * 1024);
    let full = tenant(&node, "full").await;
    brimmed(&full, 0, note).await;
    let before = node.flushing().over_capacity;
    let long = serde_json::json!({ "title": "x".repeat(64 * 1024) });
    let inserted = Mutation::Insert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(0)),
        properties: long.as_object().unwrap().clone(),
        vector: Some(vec![1.0; 256]),
    };

    let refused = full.write(vec![inserted]).await;

    assert!(matches!(refused, Err(NodeError::Storage(_))), "{refused:?}");
    assert_eq!(node.flushing().over_capacity, before);
}

/// As above where dead rows that will never be merged away keep the write
/// out: it is not counted among those refused for good.
#[tokio::test]
async fn a_write_that_cannot_be_made_is_not_counted_as_never_fitting() {
    let node = node_with(|settings| {
        settings.tenant_capacity = Some(200 * 1024);
        settings.merge_build_bytes = Some(1);
    });
    let tenant = tenant(&node, "stuck").await;
    for from in (0..120).step_by(10) {
        written(&tenant, from..from + 10).await;
    }
    tenant.flush().await.unwrap();
    let deletes = (0..110).map(gone).collect::<Vec<_>>();
    tenant.write(deletes).await.unwrap();
    tenant.flush().await.unwrap();
    let long = serde_json::json!({ "title": "x".repeat(64 * 1024) });
    // A row that is still there.
    let inserted = Mutation::Insert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(115)),
        properties: long.as_object().unwrap().clone(),
        vector: Some(vec![1.0; 256]),
    };

    let refused = tenant.write(vec![inserted]).await;

    assert!(matches!(refused, Err(NodeError::Storage(_))), "{refused:?}");
    assert_eq!(node.flushing().never_fit, 0);
}

/// A node opening a tenant with more unflushed than it may hold builds
/// segments as it replays, and ends with little of it unflushed.
#[tokio::test]
async fn a_node_opens_a_long_replay_in_lots() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let store = Store::new();
    let node = |bound: Option<usize>| {
        let mut settings = Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        };
        settings.unflushed_bytes = bound;
        Node::new(
            coordinator.clone(),
            store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    };
    let first = node(None);
    let acme = tenant(&first, "acme").await;
    for from in (0..200).step_by(10) {
        written(&acme, from..from + 10).await;
    }
    let held = acme.partition().read(|state| state.unflushed_bytes());
    let id = acme.id().clone();
    drop(acme);
    first.shutdown().await;

    let second = node(Some(held / 2));
    let opened = second.tenant(&id).await.unwrap();

    let left = opened.partition().read(|state| state.unflushed_bytes());
    assert!(left < held / 2, "{left} of {held} bytes left unflushed");
}

/// The segments an open in lots commits may leave a merge due: a round
/// follows the open, with no write to ask for one.
#[tokio::test]
async fn a_merge_due_after_an_open_in_lots_is_made_without_a_write() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let store = Store::new();
    let node = |bound: Option<usize>| {
        let mut settings = Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        };
        settings.unflushed_bytes = bound;
        Node::new(
            coordinator.clone(),
            store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    };
    let first = node(None);
    let acme = tenant(&first, "acme").await;
    for from in (0..200).step_by(10) {
        written(&acme, from..from + 10).await;
    }
    let held = acme.partition().read(|state| state.unflushed_bytes());
    let id = acme.id().clone();
    drop(acme);
    first.shutdown().await;

    let second = node(Some(held / 2));
    let opened = second.tenant(&id).await.unwrap();
    assert!(opened.writer().committed_lots(), "nothing was built");

    tokio::time::timeout(Duration::from_secs(30), async {
        while second.unsettled() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the merge the open left due was never made");
}

/// While uploads fail, a tenant with less than a lot to replay, a quarter of
/// the node's bound, still opens: it uploads nothing as it does. One with
/// more does not.
#[tokio::test]
async fn a_backlog_under_one_lot_opens_while_uploads_fail() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let store = Store::new();
    let node = |bound: Option<usize>| {
        let mut settings = Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        };
        settings.unflushed_bytes = bound;
        Node::new(
            coordinator.clone(),
            store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    };
    let first = node(None);
    let acme = tenant(&first, "acme").await;
    for from in (0..200).step_by(10) {
        written(&acme, from..from + 10).await;
    }
    let held = acme.partition().read(|state| state.unflushed_bytes());
    let id = acme.id().clone();
    drop(acme);
    first.shutdown().await;
    store.fail(&["acme"]);

    // A lot of twice what is held.
    let second = node(Some(held * 8));
    let opened = second.tenant(&id).await.unwrap();
    assert_eq!(opened.partition().read(State::rows), 200);
    drop(opened);
    second.shutdown().await;

    // A lot of an eighth of it.
    let third = node(Some(held / 2));
    // For the upload, not for a lease another node still holds.
    let refused = format!("{:?}", third.tenant(&id).await.err());
    assert!(refused.contains("connection reset"), "{refused}");

    // Reads are answered all the same, from a copy that holds what is logged.
    let reader = third.reader(&id, Freshness::Eventual).await.unwrap();
    assert_eq!(reader.read(State::rows), 200);
}

/// DW-1214. While uploads fail, each try to open for writing lets the read
/// copy go. With writes tried one after another, reads are answered all the
/// same. The counts and times are printed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_are_answered_while_writes_keep_trying_and_uploads_fail() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let store = Store::new();
    let node = |bound: Option<usize>| {
        let mut settings = Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        };
        settings.unflushed_bytes = bound;
        Node::new(
            coordinator.clone(),
            store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    };
    let first = node(None);
    let acme = tenant(&first, "acme").await;
    for from in (0..200).step_by(10) {
        written(&acme, from..from + 10).await;
    }
    let held = acme.partition().read(|state| state.unflushed_bytes());
    let id = acme.id().clone();
    drop(acme);
    first.shutdown().await;
    store.fail(&["acme"]);

    let third = node(Some(held / 2));
    let done = Arc::new(AtomicBool::new(false));
    let writes = tokio::spawn({
        let (third, id, done) = (third.clone(), id.clone(), done.clone());
        async move {
            let mut tried = 0;
            while !done.load(Ordering::SeqCst) {
                assert!(third.tenant(&id).await.is_err(), "it opened");
                tried += 1;
            }
            tried
        }
    });
    let (mut answered, mut refused) = (0, 0);
    let mut longest = Duration::ZERO;
    for _ in 0..200 {
        let began = std::time::Instant::now();
        match third.reader(&id, Freshness::Eventual).await {
            Ok(reader) => {
                assert_eq!(reader.read(State::rows), 200);
                answered += 1;
            }
            Err(_) => refused += 1,
        }
        longest = longest.max(began.elapsed());
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    done.store(true, Ordering::SeqCst);
    let tried = writes.await.unwrap();
    println!(
        "opens tried {tried}, copies opened {}, opens given up {}: reads answered {answered}, \
         refused {refused}, longest {longest:?}",
        third.opens().copies,
        third.opens_given_up_for_a_copy(),
    );
    assert_eq!(refused, 0);
}

/// A tenant opened again has forgotten that its flushes were failing, and
/// is let write again. It is then stopped by one of two rules, the node's
/// bound or a failing tenant's quarter share, before it holds more than the
/// bound and one write: this does not test the bound alone.
///
/// One reopen is covered, not repeated ones. Once refused, the tenant holds
/// more than a lot, in logs enough for a later open to build one, which
/// needs uploads: the later tries to open it fail.
#[tokio::test]
async fn one_tenant_with_failing_uploads_reopened_never_passes_the_bound_by_more_than_one_write() {
    const BOUND: usize = 200 * 1024;
    let coordinator = Arc::new(MemoryCoordinator::default());
    let store = Store::new();
    let on = || {
        let settings = Settings {
            warm: None,
            unflushed_bytes: Some(BOUND),
            // Both new limits too, wide enough to leave the bound to act.
            write_bytes: Some(BOUND),
            tenant_capacity: Some(10 << 20),
            flush_backoff: Duration::from_millis(50),
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Node::new(coordinator.clone(), store.clone(), embedders, settings)
    };
    let id = TenantId::new("acme").unwrap();
    let notes = CollectionName::new("notes").unwrap();
    store.fail(&["acme"]);

    // The first writes little: under a lot, so that the next opens it.
    let node = on();
    let acme = tenant(&node, "acme").await;
    written(&acme, 0..10).await;
    let one = node.flushing().unflushed_bytes;
    written(&acme, 10..20).await;
    assert!(node.flushing().unflushed_bytes < BOUND / 4);
    let mut rows = 20;
    node.shutdown().await;

    let mut opened = 0;
    for _ in 0..4 {
        let node = on();
        // An open that needs uploads fails, and so nothing more is taken.
        if let Ok(acme) = node.tenant(&id).await {
            opened += 1;
            let mut refused = false;
            while !refused {
                let held = acme.read(State::unflushed_bytes);
                assert!(held <= BOUND + one, "{held} held, a write is {one}");
                assert!(rows < 2_000, "never refused");
                refused = !offered(&acme, rows..rows + 10).await;
                if !refused {
                    rows += 10;
                }
            }
        }
        node.shutdown().await;
    }
    assert_eq!(opened, 1, "how many of the four tries opened it");

    // With uploads working, every row taken is there.
    store.fail(&[]);
    let node = on();
    let acme = node.tenant(&id).await.unwrap();
    let live = acme.read(|state| state.scan(&notes).count());
    assert_eq!(live as u128, rows);
}

fn gone(n: u128) -> Mutation {
    Mutation::Delete {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        only_if_version: None,
    }
}

/// [`note`] with a title of `length` bytes.
fn titled(n: u128, length: usize) -> Mutation {
    let mut note = note(n);
    if let Mutation::Upsert { properties, .. } = &mut note {
        properties.insert("title".into(), "x".repeat(length).into());
    }
    note
}

/// Write `batch`, again for as long as it is refused for now: false once it is
/// refused for the tenant's capacity.
async fn in_the_end(tenant: &Tenant, batch: Vec<Mutation>) -> bool {
    for _ in 0..2000 {
        match tenant.write(batch.clone()).await {
            Ok(_) => return true,
            Err(NodeError::Full { .. } | NodeError::OwnWrites { .. }) => {
                tokio::time::sleep(Duration::from_millis(10)).await
            }
            Err(NodeError::OverCapacity { .. }) => return false,
            Err(other) => panic!("{other}"),
        }
    }
    panic!("told to try again for ever");
}

/// Write the rows `row` makes one at a time from `from` until the tenant has
/// room for no other, giving back the first not taken.
async fn brimmed(tenant: &Tenant, from: u128, row: impl Fn(u128) -> Mutation) -> u128 {
    for n in from..from + 2000 {
        if !in_the_end(tenant, vec![row(n)]).await {
            return n;
        }
    }
    panic!("never full");
}

/// What is deleted comes off a tenant's charge by the bytes it took, not by the
/// count of its rows: a few large rows among many small ones make room.
#[tokio::test]
async fn large_rows_deleted_among_small_ones_make_room_by_their_bytes() {
    let node = node_of_capacity(600 * 1024);
    let full = tenant(&node, "full").await;
    for n in 0..8 {
        assert!(in_the_end(&full, vec![titled(n, 16 * 1024)]).await);
    }
    let rows = brimmed(&full, 100, note).await;
    full.flush().await.unwrap();
    full.write((0..8).map(gone).collect::<Vec<_>>())
        .await
        .unwrap();
    full.flush().await.unwrap();

    for n in 0..8u128 {
        let ten = (rows + n * 10..rows + n * 10 + 10).map(note).collect();
        assert!(in_the_end(&full, ten).await, "no room after {n} tens");
    }
}

/// A write sent again while its first try is still committing is told to try
/// again, not that nothing of it can ever be stored.
#[tokio::test]
async fn a_write_sent_again_while_it_commits_is_not_refused_for_good() {
    let store = Store::new();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
        settings.unflushed_bytes = Some(64 << 20);
    });
    let acme = tenant(&node, "acme").await;
    let batch = Batch {
        request: Some(RequestId::generate()),
        mutations: (0..100).map(note).collect(),
    };
    store.holding_log.store(true, Ordering::SeqCst);
    let first = tokio::spawn({
        let (acme, batch) = (acme.clone(), batch.clone());
        async move { acme.write(batch).await }
    });
    until("the first never reached the log", || {
        store.held_log.load(Ordering::SeqCst) > 0
    })
    .await;

    let again = tokio::time::timeout(Duration::from_secs(5), acme.write(batch.clone())).await;

    assert!(
        matches!(again, Ok(Err(NodeError::OwnWrites { .. }))),
        "{again:?}"
    );
    store.holding_log.store(false, Ordering::SeqCst);
    first.await.unwrap().unwrap();
    acme.write(batch).await.unwrap();
    assert_eq!(acme.read(State::rows), 100);
}

/// A write still committing counts against its tenant's capacity on a node with
/// no other bound.
#[tokio::test]
async fn a_write_still_committing_counts_against_the_capacity() {
    let store = Store::new();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
    });
    let acme = tenant(&node, "acme").await;
    store.holding_log.store(true, Ordering::SeqCst);
    let first = tokio::spawn({
        let acme = acme.clone();
        async move { written(&acme, 0..100).await }
    });
    until("the first never reached the log", || {
        store.held_log.load(Ordering::SeqCst) > 0
    })
    .await;

    let second: Vec<Mutation> = (100..200).map(note).collect();
    let second = tokio::time::timeout(Duration::from_secs(5), acme.write(second)).await;

    // Refused for now, and not said or counted as the node out of memory.
    let Ok(Err(refused)) = second else {
        panic!("taken while the first committed: {second:?}");
    };
    assert!(!refused.to_string().contains("no memory"), "{refused}");
    assert_eq!(node.flushing().full, 0);
    assert!(
        matches!(refused, NodeError::OwnWrites { .. }),
        "{refused:?}"
    );
    assert_eq!(node.flushing().own_writes, 1);
    store.holding_log.store(false, Ordering::SeqCst);
    first.await.unwrap();
}

/// Writes made at once, each of which fits alone and no two together, do not
/// all pass the check of the tenant's capacity.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn writes_at_once_do_not_pass_a_tenants_capacity() {
    let capacity = 200 * 1024;
    let node = node_with(|settings| {
        settings.tenant_capacity = Some(capacity);
        settings.unflushed_bytes = Some(1 << 30);
    });
    for round in 0..100u32 {
        let acme = tenant(&node, &format!("t{round}")).await;
        let start = Arc::new(tokio::sync::Barrier::new(8));
        let writes: Vec<_> = (0..8u128)
            .map(|n| {
                let (acme, start) = (acme.clone(), start.clone());
                tokio::spawn(async move {
                    let rows: Vec<Mutation> = (n * 100..n * 100 + 100).map(note).collect();
                    start.wait().await;
                    acme.write(rows).await.is_ok()
                })
            })
            .collect();
        let mut taken = 0;
        for write in writes {
            taken += usize::from(write.await.unwrap());
        }
        assert_eq!(taken, 1, "round {round}");
    }
}

/// The most one write may hold is held to on a node with no other bound.
#[tokio::test]
async fn one_write_too_large_is_refused_with_no_other_bound() {
    let most = 50 * 1024;
    let node = node_with(|settings| settings.write_bytes = Some(most));
    let acme = tenant(&node, "a").await;

    let refused = acme.write((0..100).map(note).collect::<Vec<_>>()).await;

    match refused {
        Err(NodeError::TooLarge { limit, .. }) => assert_eq!(limit, most),
        other => panic!("not refused as too large: {other:?}"),
    }
    written(&acme, 0..10).await;
}

/// [`note`] with a counter and tags, and a title of 200 bytes.
fn counted(n: u128) -> Mutation {
    let mut note = titled(n, 200);
    if let Mutation::Upsert { properties, .. } = &mut note {
        properties.insert("views".into(), 0.into());
        properties.insert("tags".into(), vec!["a"].into());
    }
    note
}

async fn full_of_counted(node: &Node) -> Arc<Tenant> {
    let full = tenant(node, "full").await;
    let property = |name: &str, data_type| Mutation::AddProperty {
        collection: CollectionName::new("notes").unwrap(),
        property: Property::new(name, data_type),
    };
    full.write(vec![
        property("views", DataType::Int),
        property("tags", DataType::TextArray),
    ])
    .await
    .unwrap();
    assert!(brimmed(&full, 0, counted).await > 10);
    full
}

/// Adding to a counter grows nothing: a full tenant may.
#[tokio::test]
async fn a_full_tenant_may_add_to_a_counter() {
    let node = node_of_capacity(200 * 1024);
    let full = full_of_counted(&node).await;

    let added = Mutation::Increment {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(0)),
        property: "views".into(),
        by: 1.0,
    };

    full.write(vec![added]).await.unwrap();
}

/// What is appended to one row is weighed against what that row held, so that
/// a batch that takes more out of another may.
#[tokio::test]
async fn a_full_tenant_may_append_where_it_takes_as_much_out() {
    let node = node_of_capacity(200 * 1024);
    let full = full_of_counted(&node).await;
    let appended = Mutation::Append {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(0)),
        property: "tags".into(),
        values: vec!["b".into()],
        unique: false,
    };
    let mut shorter = counted(1);
    if let Mutation::Upsert { properties, .. } = &mut shorter {
        properties.insert("title".into(), "x".into());
    }

    full.write(vec![appended, shorter]).await.unwrap();
}

/// A full tenant goes on correcting its rows: the dead it leaves are merged
/// away before they keep it out for good.
#[tokio::test]
async fn a_full_tenant_may_go_on_correcting_its_rows() {
    let node = node_of_capacity(200 * 1024);
    let full = tenant(&node, "full").await;
    let rows = brimmed(&full, 0, note).await;

    for title in ["b note", "c note", "d note"] {
        for n in 0..rows {
            let mut corrected = note(n);
            if let Mutation::Upsert { properties, .. } = &mut corrected {
                properties.insert("title".into(), title.into());
            }
            assert!(in_the_end(&full, vec![corrected]).await, "{title} {n}");
        }
    }
}

/// Dead rows no merge can give back keep a write out for good only where it is
/// too much with nothing else under way: over only beside another that is still
/// committing, it is told to try again.
#[tokio::test]
async fn dead_rows_refuse_for_good_only_a_write_too_much_by_itself() {
    let capacity = 200 * 1024;
    let store = Store::new();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(capacity);
        settings.unflushed_bytes = Some(64 << 20);
        settings.merge_build_bytes = Some(1);
    });
    let acme = tenant(&node, "acme").await;
    // Fill to three quarters of the share and delete all but ten of those rows,
    // so that the dead take most of what the tenant holds.
    let mut rows = 0;
    while acme.read(State::resident) < capacity * 3 / 4 {
        written(&acme, rows..rows + 10).await;
        rows += 10;
    }
    acme.flush().await.unwrap();
    acme.write((0..rows - 10).map(gone).collect::<Vec<_>>())
        .await
        .unwrap();
    acme.flush().await.unwrap();

    // Two writes of three quarters of what is left of the sixth over: each
    // fits it by itself, the two together do not, and their live rows fit the
    // share, which is judged first.
    let held = acme.read(State::resident);
    let room = capacity + capacity / 6 - held;
    let one = reckoned(&acme, &[note(10_000)]);
    let rows = (room * 3 / 4 / one) as u128;
    assert!(rows >= 10, "{room} bytes of room, {one} a row");
    let both = 2 * rows as usize * one;
    assert!(
        held + both > capacity + capacity / 6,
        "{held} held, {both} more"
    );
    assert!(both < capacity * 3 / 4, "{both} bytes of live rows");
    let first: Vec<Mutation> = (10_000..10_000 + rows).map(note).collect();
    let second: Vec<Mutation> = (20_000..20_000 + rows).map(note).collect();

    store.holding_log.store(true, Ordering::SeqCst);
    let held = tokio::spawn({
        let acme = acme.clone();
        async move { acme.write(first).await }
    });
    until("the first never reached the log", || {
        store.held_log.load(Ordering::SeqCst) > 0
    })
    .await;
    let beside = tokio::time::timeout(Duration::from_secs(5), acme.write(second.clone())).await;
    assert!(
        matches!(beside, Ok(Err(NodeError::Full { .. }))),
        "{beside:?}"
    );
    store.holding_log.store(false, Ordering::SeqCst);
    held.await.unwrap().unwrap();
    acme.flush().await.unwrap();

    // Those rows are stored now: the second is too much by itself.
    let alone = acme.write(second).await;
    assert!(
        matches!(alone, Err(NodeError::OverCapacity { .. })),
        "{alone:?}"
    );
    assert_eq!(node.flushing().never_fit, 1);
}

/// An endpoint that makes a vector for each text asked of it, once `held` is
/// let go, and how many requests it has had.
async fn making_vectors(held: Arc<AtomicBool>) -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let (held, counted) = (held.clone(), counted.clone());
            tokio::spawn(async move {
                let mut read = Vec::new();
                let texts = loop {
                    let mut part = [0; 65536];
                    let n = socket.read(&mut part).await.unwrap();
                    assert!(n > 0, "the request ended early");
                    read.extend_from_slice(&part[..n]);
                    let Some(at) = read.windows(4).position(|four| four == b"\r\n\r\n") else {
                        continue;
                    };
                    let body = &read[at + 4..];
                    if let Ok(body) = serde_json::from_slice::<serde_json::Value>(body) {
                        break body["inputs"].as_array().unwrap().len();
                    }
                };
                counted.fetch_add(1, Ordering::SeqCst);
                while held.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let made = serde_json::to_string(&vec![vec![1.0; 256]; texts]).unwrap();
                let answer = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
                     connection: close\r\n\r\n{made}",
                    made.len()
                );
                let _ = socket.write_all(answer.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (url, asked)
}

/// A write waiting for its vectors is counted once when it comes to be
/// committed, not as waiting and again as coming.
#[tokio::test]
async fn an_embedded_write_of_more_than_half_the_room_is_taken() {
    let (url, _) = making_vectors(Arc::default()).await;
    let capacity = 200 * 1024;
    let node = node_of_capacity(capacity);
    let acme = embedding_tenant(&node, "acme", &url).await;
    let rows: Vec<Mutation> = unembedded(0..90);
    assert!(reckoned(&acme, &rows) > capacity / 2);
    assert!(reckoned(&acme, &rows) <= capacity);

    acme.write(rows).await.unwrap();
}

/// A tenant of a hundred notes on a node whose share for it they are just past,
/// as after an upgrade, so that it may only correct them.
async fn past_its_share(url: &str) -> (Node, Arc<Tenant>) {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let store = Store::new();
    let on = |capacity| {
        let settings = Settings {
            warm: None,
            tenant_capacity: capacity,
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Node::new(coordinator.clone(), store.clone(), embedders, settings)
    };
    let first = on(None);
    let acme = embedding_tenant(&first, "acme", url).await;
    written(&acme, 0..100).await;
    acme.flush().await.unwrap();
    let held = acme.read(State::resident_live);
    let id = acme.id().clone();
    drop(acme);
    first.shutdown().await;

    let second = on(Some(held * 24 / 25));
    let acme = second.tenant(&id).await.unwrap();
    (second, acme)
}

/// The first note with its title changed for one as long, its vector to be
/// made.
fn corrected() -> Mutation {
    let mut row = unembedded(0..1).remove(0);
    if let Mutation::Upsert { properties, .. } = &mut row {
        properties.insert("title".into(), "b note".into());
    }
    row
}

/// A write that corrected a row when it was asked and adds one by the time it
/// has its vector is judged as adding one.
#[tokio::test]
async fn a_write_whose_row_was_deleted_as_it_was_embedded_is_judged_as_new() {
    let held = Arc::new(AtomicBool::new(true));
    let (url, asked) = making_vectors(held.clone()).await;
    let (_node, acme) = past_its_share(&url).await;
    let write = tokio::spawn({
        let acme = acme.clone();
        async move { acme.write(vec![corrected()]).await }
    });
    until("the embedder was never asked", || {
        asked.load(Ordering::SeqCst) > 0
    })
    .await;
    acme.write(vec![gone(0)]).await.unwrap();
    held.store(false, Ordering::SeqCst);

    let written = write.await.unwrap();

    assert!(
        matches!(written, Err(NodeError::OverCapacity { .. })),
        "{written:?}"
    );
    assert_eq!(acme.read(State::rows), 99);
}

/// A write refused for the capacity that turns out to have been answered is
/// answered, and not counted as refused.
#[tokio::test]
async fn a_write_answered_after_all_is_not_counted_as_refused() {
    let held = Arc::new(AtomicBool::new(true));
    let (url, asked) = making_vectors(held.clone()).await;
    let (node, acme) = past_its_share(&url).await;
    let request = Some(RequestId::generate());
    let write = tokio::spawn({
        let acme = acme.clone();
        let batch = Batch {
            request,
            mutations: vec![corrected()],
        };
        async move { acme.write(batch).await }
    });
    until("the embedder was never asked", || {
        asked.load(Ordering::SeqCst) > 0
    })
    .await;
    // The request is answered meanwhile, and by what takes the row away.
    let answered = Batch {
        request,
        mutations: vec![gone(0)],
    };
    let first = acme.write(answered).await.unwrap();
    held.store(false, Ordering::SeqCst);

    assert_eq!(write.await.unwrap().unwrap(), first);
    assert_eq!(node.flushing().over_capacity, 0);
}

/// An insert of a row there is and a patch of one there is not say so, on a
/// tenant with no room as on any other.
#[tokio::test]
async fn a_write_that_cannot_be_made_says_why_on_a_full_tenant() {
    let node = node_of_capacity(200 * 1024);
    let full = tenant(&node, "full").await;
    brimmed(&full, 0, note).await;
    let long = serde_json::json!({ "title": "x".repeat(16 * 1024) });
    let long = long.as_object().unwrap().clone();
    let notes = || CollectionName::new("notes").unwrap();
    let inserted = Mutation::Insert {
        collection: notes(),
        id: ObjectId(uuid::Uuid::from_u128(0)),
        properties: long.clone(),
        vector: Some(vec![1.0; 256]),
    };
    let patched = Mutation::Patch {
        collection: notes(),
        id: ObjectId(uuid::Uuid::from_u128(1 << 100)),
        properties: long,
        vector: Some(vec![1.0; 256]),
        only_if: None,
        only_if_version: None,
    };

    for wrong in [inserted, patched] {
        let refused = full.write(vec![wrong]).await;
        assert!(matches!(refused, Err(NodeError::Storage(_))), "{refused:?}");
    }
}

/// Write rows ten at a time until a write is not taken, giving back that write
/// and what was said of it.
async fn until_refused(tenant: &Tenant) -> (Vec<Mutation>, NodeError) {
    for n in 0..1000u128 {
        let batch: Vec<Mutation> = (n * 10..n * 10 + 10).map(note).collect();
        if let Err(refused) = tenant.write(batch.clone()).await {
            return (batch, refused);
        }
    }
    panic!("never refused");
}

/// Where flushed vectors are read from local disk, a write that only the
/// unflushed ones keep out is told to try again, and is taken once they are
/// flushed.
#[tokio::test]
async fn a_write_that_fits_once_the_unflushed_are_flushed_is_told_to_try_again() {
    let node = node_on(Store::on_disk(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
    });
    let acme = tenant(&node, "acme").await;

    let (batch, refused) = until_refused(&acme).await;

    assert!(
        matches!(refused, NodeError::OwnWrites { .. }),
        "{refused:?}"
    );
    assert!(in_the_end(&acme, batch).await, "not taken once flushed");
    assert_eq!(node.flushing().over_capacity, 0);
}

/// A flush that fails is not for good: the write waiting on it is told to try
/// again, its retries cause no flush ahead of the backoff, and it is taken
/// once the store is back.
#[tokio::test]
async fn a_write_waiting_on_a_flush_that_fails_is_told_to_try_again_and_taken_later() {
    let store = Store::on_disk();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
        settings.flush_backoff = Duration::from_secs(5);
    });
    let acme = tenant(&node, "acme").await;
    store.fail(&["acme"]);

    let (batch, _) = until_refused(&acme).await;
    until("no flush was tried", || node.flushing().failed > 0).await;

    let tried = store.vectors_put.load(Ordering::SeqCst);
    for _ in 0..50 {
        // Told to wait as long as a failed flush is first put off.
        match acme.write(batch.clone()).await {
            Err(NodeError::OwnWrites { wait, .. }) => assert_eq!(wait, Duration::from_secs(5)),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(node.flushing().over_capacity, 0);
    assert_eq!(
        store.vectors_put.load(Ordering::SeqCst),
        tried,
        "a refused write flushed ahead of the backoff"
    );

    store.fail(&[]);
    assert!(in_the_end(&acme, batch).await, "not taken once flushed");
    assert_eq!(node.flushing().over_capacity, 0);
}

/// Where the store keeps no local copies a flush frees no vectors: the same
/// write is refused for good at once, and none is tried for it.
#[tokio::test]
async fn a_write_is_refused_for_good_at_once_where_no_local_copy_is_kept() {
    let store = Store::new();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
    });
    let acme = tenant(&node, "acme").await;

    let (_, refused) = until_refused(&acme).await;

    assert!(
        matches!(refused, NodeError::OverCapacity { .. }),
        "{refused:?}"
    );
    assert_eq!(store.vectors_put.load(Ordering::SeqCst), 0);
}

/// Retries refused while the flush they wait for is under way join it: they
/// cause no more than one further flush between them.
#[tokio::test]
async fn retries_refused_while_a_flush_is_under_way_cause_at_most_one_more() {
    let store = Store::on_disk();
    let node = node_on(store.clone(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
    });
    let acme = tenant(&node, "acme").await;
    store.holding.store(true, Ordering::SeqCst);
    let (batch, _) = until_refused(&acme).await;
    until("no flush began", || store.held.load(Ordering::SeqCst) > 0).await;
    // A row written beside it, which a further flush would have to take.
    let mut corrected = note(0);
    if let Mutation::Upsert { properties, .. } = &mut corrected {
        properties.insert("title".into(), "b note".into());
    }
    acme.write(vec![corrected]).await.unwrap();

    for _ in 0..50 {
        let again = acme.write(batch.clone()).await;
        assert!(
            matches!(again, Err(NodeError::OwnWrites { .. })),
            "{again:?}"
        );
    }
    store.holding.store(false, Ordering::SeqCst);
    until("the held flush never ended", || {
        acme.read(State::unflushed) <= 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let flushes = store.vectors_put.load(Ordering::SeqCst);
    assert!((1..=2).contains(&flushes), "{flushes} flushes");
}

/// Rows with no vector come to no less once flushed: a write that does not
/// fit beside them is refused for good at once, wherever the store is.
#[tokio::test]
async fn rows_without_vectors_are_refused_for_good_at_once() {
    let node = node_on(Store::on_disk(), |settings| {
        settings.tenant_capacity = Some(200 * 1024);
    });
    let acme = tenant(&node, "acme").await;

    let mut refused = None;
    for n in 0..1000u128 {
        let batch: Vec<Mutation> = (n * 10..n * 10 + 10)
            .map(|n| {
                let mut row = note(n);
                if let Mutation::Upsert { vector, .. } = &mut row {
                    *vector = None;
                }
                row
            })
            .collect();
        if let Err(error) = acme.write(batch).await {
            refused = Some(error);
            break;
        }
    }

    assert!(
        matches!(refused, Some(NodeError::OverCapacity { .. })),
        "{refused:?}"
    );
}

/// A write refused for dead rows starts reclaiming them: the rewrite that
/// makes due, which the ordinary rule does not, reads as unsettled at once,
/// before anything has run for it.
#[tokio::test]
async fn a_rewrite_due_once_a_write_is_refused_for_dead_rows_reads_as_unsettled() {
    let node = node_of_capacity(900 * 1024);
    let acme = tenant(&node, "acme").await;
    let titled = |n: u128, bytes: usize| {
        let mut row = note(n);
        if let Mutation::Upsert { properties, .. } = &mut row {
            properties.insert("title".into(), "x".repeat(bytes).into());
        }
        row
    };
    let mut rows: Vec<Mutation> = (1..21).map(note).collect();
    rows.push(titled(0, 400_000));
    acme.write(rows).await.unwrap();
    acme.flush().await.unwrap();
    acme.write(vec![Mutation::Delete {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(0)),
        only_if_version: None,
    }])
    .await
    .unwrap();
    acme.flush().await.unwrap();
    until("never settled", || node.unsettled() == 0).await;

    let refused = acme.write(vec![titled(30, 150_000)]).await;

    // Nothing is awaited from the refusal to here, and the runtime has one
    // thread: no flush and no merge round has run.
    let unsettled = node.unsettled();
    assert!(
        matches!(refused, Err(NodeError::Full { .. })),
        "{refused:?}"
    );
    assert_eq!(unsettled, 1, "read as settled with its rewrite due");
}

/// A write refused as rows that cannot be flushed hold what they may is told
/// so, and counted apart from the node's own want of memory.
#[tokio::test]
async fn a_write_refused_for_failing_flushes_is_counted_apart() {
    let store = Store::new();
    let node = node_on(store.clone(), |settings| {
        settings.unflushed_bytes = Some(200 * 1024);
        settings.flush_backoff = Duration::from_secs(60);
    });
    let broken = tenant(&node, "broken").await;
    store.fail(&["broken"]);
    written(&broken, 0..90).await;
    until("no flush ever failed", || node.flushing().failed > 0).await;

    let refused = broken.write((90..100).map(note).collect::<Vec<_>>()).await;

    let Err(refused) = refused else {
        panic!("taken: {refused:?}");
    };
    assert!(
        refused.to_string().contains("cannot be flushed"),
        "{refused}"
    );
    assert_eq!(node.flushing().unflushable, 1);
    assert_eq!(node.flushing().full, 0);
}
