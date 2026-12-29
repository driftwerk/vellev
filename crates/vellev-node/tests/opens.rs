//! Which of a node's opens run at once, and what is given up (DW-1052).
//!
//! The node's bound is [`BOUND`], so a lot, and the most a small backlog is,
//! come to a quarter of it. Sizes are in KiB of rows held.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Partition, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, NodeError, Settings, Tenant};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, ManualClock, MemoryCoordinator, PartitionKey};
use vellev_storage::{Mutation, State};

const BOUND: usize = 256 * 1024;

/// What the store does with the requests for tenants' files, each rule naming
/// the tenants it is for.
#[derive(Debug, Default, Clone)]
struct Gate {
    /// Reads wait.
    gets: Vec<&'static str>,
    /// A file's second read and later wait: an open reads a log to size the
    /// backlog and again to replay it.
    reads_again: Vec<&'static str>,
    puts: Vec<&'static str>,
    failing_puts: Vec<&'static str>,
    /// Writes block their thread, so that nothing can stop them.
    stuck_puts: Vec<&'static str>,
}

fn named(tenants: &[&'static str], key: &str) -> bool {
    tenants.iter().any(|tenant| key.contains(tenant))
}

#[derive(Debug)]
struct Store {
    inner: ObjectBlobs,
    gate: watch::Sender<Gate>,
    reads: Mutex<HashMap<String, usize>>,
    /// The keys of the writes asked for, and whether each failed.
    puts: Mutex<Vec<(String, bool)>>,
}

impl Store {
    fn set(&self, set: impl FnOnce(&mut Gate)) {
        self.gate.send_modify(set);
    }

    fn puts_for(&self, tenant: &str) -> usize {
        let puts = self.puts.lock().unwrap();
        puts.iter().filter(|(key, _)| key.contains(tenant)).count()
    }

    fn read_again(&self, tenant: &str) -> bool {
        let reads = self.reads.lock().unwrap();
        reads
            .iter()
            .any(|(key, reads)| key.contains(tenant) && *reads > 1)
    }

    fn failed_for(&self, tenant: &str) -> bool {
        let puts = self.puts.lock().unwrap();
        puts.iter()
            .any(|(key, failed)| *failed && key.contains(tenant))
    }
}

#[async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        // A log is a write's own commit, and a note of an attempt no part of
        // any file: the rules are for what flushes and replays put.
        if key.contains("/log/") || key.contains("/replay/") {
            return self.inner.put(key, bytes).await;
        }
        let fails = named(&self.gate.borrow().failing_puts, key);
        self.puts.lock().unwrap().push((key.into(), fails));
        if fails {
            return Err(vellev_storage::StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        while named(&self.gate.borrow().stuck_puts, key) {
            std::thread::sleep(Duration::from_millis(10));
        }
        let mut gate = self.gate.subscribe();
        gate.wait_for(|gate| !named(&gate.puts, key)).await.unwrap();
        if named(&self.gate.borrow().failing_puts, key) {
            return Err(vellev_storage::StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        let again = {
            let mut reads = self.reads.lock().unwrap();
            let reads = reads.entry(key.into()).or_default();
            *reads += 1;
            *reads > 1
        };
        let mut gate = self.gate.subscribe();
        gate.wait_for(|gate| !named(&gate.gets, key) && !(again && named(&gate.reads_again, key)))
            .await
            .unwrap();
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Lets blocked writes go as the test ends, however it ends: a thread left
/// blocked would keep the runtime from shutting down.
struct Unstick(Arc<Store>);

impl Drop for Unstick {
    fn drop(&mut self) {
        self.0.set(|gate| gate.stuck_puts.clear());
    }
}

struct Shared {
    coordinator: Arc<dyn Coordinator>,
    store: Arc<Store>,
}

impl Shared {
    fn new() -> Self {
        Self {
            coordinator: Arc::new(MemoryCoordinator::default()),
            store: Arc::new(Store {
                inner: ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new())),
                gate: watch::Sender::default(),
                reads: Mutex::default(),
                puts: Mutex::default(),
            }),
        }
    }

    fn node_with(&self, set: impl FnOnce(&mut Settings)) -> Node {
        let mut settings = Settings {
            warm: None,
            purge_after: Duration::ZERO,
            ..Settings::new(NodeId::generate("node"))
        };
        set(&mut settings);
        Node::new(
            self.coordinator.clone(),
            self.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    }

    fn node(&self) -> Node {
        self.node_with(|settings| settings.unflushed_bytes = Some(BOUND))
    }

    /// Tenant `name`, written by a node with no bound as `writes` of so many
    /// KiB each and given up: its next open has them all to replay.
    async fn backlog(&self, name: &str, writes: &[usize]) {
        let node = self.node_with(|_| {});
        let held = create(&node, name).await;
        held.write(vec![notes()]).await.unwrap();
        let mut next = 0;
        for &kib in writes {
            let rows = rows_of(kib).await;
            written(&held, next..next + rows).await;
            next += rows;
        }
        node.shutdown().await;
        // What was read to write it is not a read of the open's.
        self.store.reads.lock().unwrap().clear();
        self.store.puts.lock().unwrap().clear();
    }
}

impl Shared {
    /// Tenant `name`, written, flushed and given up: it has a checkpoint and
    /// nothing to replay.
    async fn checkpointed(&self, name: &str) {
        let node = self.node_with(|settings| settings.flush_rows = 10);
        let held = create(&node, name).await;
        held.write(vec![notes()]).await.unwrap();
        written(&held, 0..20).await;
        until("it was never flushed", || held.read(State::unflushed) == 0).await;
        node.shutdown().await;
        self.store.reads.lock().unwrap().clear();
        self.store.puts.lock().unwrap().clear();
    }
}

fn id(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

async fn create(node: &Node, name: &str) -> Arc<Tenant> {
    node.create_tenant(&id(name)).await.unwrap();
    node.tenant(&id(name)).await.unwrap()
}

/// How many rows come to `kib` KiB held.
async fn rows_of(kib: usize) -> u128 {
    static ROW: tokio::sync::OnceCell<usize> = tokio::sync::OnceCell::const_new();
    let row = ROW
        .get_or_init(|| async {
            let node = Shared::new().node_with(|_| {});
            let held = create(&node, "probe").await;
            held.write(vec![notes()]).await.unwrap();
            written(&held, 0..100).await;
            held.read(State::unflushed_bytes) / 100
        })
        .await;
    (kib * 1024 / row) as u128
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

async fn written(tenant: &Tenant, rows: std::ops::Range<u128>) {
    tenant
        .write(rows.map(note).collect::<Vec<_>>())
        .await
        .unwrap();
}

/// Whether a write of `kib` KiB is taken: refused for want of memory only.
async fn offered(tenant: &Tenant, from: u128, kib: usize) -> bool {
    let rows = rows_of(kib).await;
    let rows = (from..from + rows).map(note).collect::<Vec<_>>();
    match tenant.write(rows).await {
        Ok(_) => true,
        Err(NodeError::Full { .. }) => false,
        Err(other) => panic!("{other}"),
    }
}

fn opening(node: &Node, name: &'static str) -> JoinHandle<Result<Arc<Tenant>, NodeError>> {
    let node = node.clone();
    tokio::spawn(async move { node.tenant(&id(name)).await })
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

/// Long enough for an open nothing holds up to have ended.
async fn a_while() {
    tokio::time::sleep(Duration::from_millis(1_500)).await;
}

async fn opened(open: JoinHandle<Result<Arc<Tenant>, NodeError>>) -> Arc<Tenant> {
    within("the open", open).await.unwrap().unwrap()
}

/// `node`'s open of `name`, begun and held where it first writes a lot.
async fn replaying(
    shared: &Shared,
    node: &Node,
    name: &'static str,
) -> JoinHandle<Result<Arc<Tenant>, NodeError>> {
    shared.store.set(|gate| gate.puts.push(name));
    let open = opening(node, name);
    until("the replay wrote no lot", || {
        shared.store.puts_for(name) > 0
    })
    .await;
    open
}

#[tokio::test]
async fn two_backlog_opens_do_not_replay_at_once() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    shared.backlog("two", &[40; 5]).await;
    let node = shared.node();
    let first = replaying(&shared, &node, "one").await;
    let second = opening(&node, "two");
    a_while().await;
    assert!(!second.is_finished());
    assert_eq!(shared.store.puts_for("two"), 0, "it replayed beside");
    shared.store.set(|gate| gate.puts.clear());
    opened(first).await;
    opened(second).await;
}

#[tokio::test]
async fn tenants_with_little_to_load_pass_the_queue() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    shared.backlog("two", &[40; 5]).await;
    shared.backlog("little", &[10]).await;
    let node = shared.node();
    let first = replaying(&shared, &node, "one").await;
    let second = opening(&node, "two");
    a_while().await;
    within("an open with nothing to load", create(&node, "empty")).await;
    opened(opening(&node, "little")).await;
    assert!(!second.is_finished());
    shared.store.set(|gate| gate.puts.clear());
    opened(first).await;
    opened(second).await;
}

#[tokio::test]
async fn at_most_four_small_opens_run_and_each_is_counted() {
    let shared = Shared::new();
    let names = ["little-1", "little-2", "little-3", "little-4", "little-5"];
    for name in names {
        shared.backlog(name, &[10]).await;
    }
    let node = shared.node();
    let healthy = create(&node, "healthy").await;
    healthy.write(vec![notes()]).await.unwrap();
    // Each log is read once to size the backlog, and again to replay it.
    shared
        .store
        .set(|gate| gate.reads_again.extend(&names[..4]));
    let mut opens: Vec<_> = names[..4].iter().map(|name| opening(&node, name)).collect();
    a_while().await;
    let fifth = opening(&node, names[4]);
    a_while().await;
    assert!(!fifth.is_finished(), "a fifth ran beside four");
    // Four at a quarter of the bound each: nothing more is held freely.
    shared.store.set(|gate| gate.puts.push("healthy"));
    assert!(offered(&healthy, 0, 2).await, "with nothing to free, taken");
    assert!(
        !offered(&healthy, 1_000, 2).await,
        "the opens' room was taken"
    );
    shared.store.set(|gate| {
        gate.reads_again.clear();
        gate.puts.clear();
    });
    opens.push(fifth);
    for open in opens {
        opened(open).await;
    }
}

/// A tenant with nothing to replay waits for no other tenant's open.
#[tokio::test]
async fn a_checkpointed_tenant_passes_four_small_opens() {
    let shared = Shared::new();
    let names = ["little-1", "little-2", "little-3", "little-4"];
    for name in names {
        shared.backlog(name, &[10]).await;
    }
    shared.checkpointed("sealed").await;
    let node = shared.node();
    shared.store.set(|gate| gate.reads_again.extend(names));
    let opens = names.map(|name| opening(&node, name));
    a_while().await;
    let sealed = opening(&node, "sealed");
    tokio::time::timeout(Duration::from_secs(10), sealed)
        .await
        .expect("held up by the small opens")
        .unwrap()
        .unwrap();
    shared.store.set(|gate| gate.reads_again.clear());
    for open in opens {
        opened(open).await;
    }
}

/// What sizing a backlog holds is counted under the bound.
#[tokio::test]
async fn backlogs_being_sized_are_counted_against_the_bound() {
    let shared = Shared::new();
    let names = ["little-1", "little-2", "little-3", "little-4"];
    for name in names {
        shared.backlog(name, &[10]).await;
    }
    let node = shared.node();
    let healthy = create(&node, "healthy").await;
    healthy.write(vec![notes()]).await.unwrap();
    shared.store.set(|gate| gate.gets.extend(names));
    let opens = names.map(|name| opening(&node, name));
    a_while().await;
    shared.store.set(|gate| gate.puts.push("healthy"));
    assert!(offered(&healthy, 0, 2).await);
    assert!(!offered(&healthy, 1_000, 2).await);
    shared.store.set(|gate| {
        gate.gets.clear();
        gate.puts.clear();
    });
    for open in opens {
        opened(open).await;
    }
}

#[tokio::test]
async fn a_sizing_that_gets_no_further_is_given_up() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    let node = shared.node_with(|settings| {
        settings.unflushed_bytes = Some(BOUND);
        settings.open_stall = Some(Duration::from_secs(2));
    });
    shared.store.set(|gate| gate.gets.push("one"));
    let first = within("the hung sizing", opening(&node, "one")).await;
    assert!(matches!(first.unwrap(), Err(NodeError::OpenStalled(_))));
}

/// Room for the open under way is counted at what it holds, when one log
/// makes that more than a lot.
#[tokio::test]
async fn an_open_is_counted_at_what_it_holds_when_over_a_lot() {
    let shared = Shared::new();
    shared.backlog("one", &[200, 2]).await;
    let node = shared.node();
    let healthy = create(&node, "healthy").await;
    healthy.write(vec![notes()]).await.unwrap();
    let first = replaying(&shared, &node, "one").await;
    shared.store.set(|gate| gate.puts.push("healthy"));
    assert!(offered(&healthy, 0, 70).await);
    // 200 held and 70: past the bound, though a lot and 70 are not.
    assert!(!offered(&healthy, 1_000, 2).await);
    shared.store.set(|gate| gate.puts.clear());
    opened(first).await;
}

#[tokio::test]
async fn the_next_open_waits_for_room_and_looks_again_unasked() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    let node = shared.node();
    let healthy = create(&node, "healthy").await;
    healthy.write(vec![notes()]).await.unwrap();
    shared.store.set(|gate| gate.puts.push("healthy"));
    assert!(offered(&healthy, 0, 220).await);
    let first = opening(&node, "one");
    a_while().await;
    assert!(!first.is_finished(), "it did not wait for room");
    assert_eq!(shared.store.puts_for("one"), 0, "it replayed with no room");
    // The flush ending gives no write's room back: the open looks by itself.
    shared.store.set(|gate| gate.puts.clear());
    opened(first).await;
}

/// What cannot be freed leaves no room for the waiting open: it waits, and
/// healthy writes are not refused on its account.
#[tokio::test]
async fn an_open_no_flush_makes_room_for_refuses_no_healthy_write() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    let node = shared.node();
    let healthy = create(&node, "healthy").await;
    healthy.write(vec![notes()]).await.unwrap();
    let failing = create(&node, "failing").await;
    failing.write(vec![notes()]).await.unwrap();
    shared.store.set(|gate| {
        gate.failing_puts.push("failing");
        gate.puts.push("healthy");
    });
    assert!(offered(&failing, 0, 200).await);
    until("no flush failed", || shared.store.failed_for("failing")).await;
    let first = opening(&node, "one");
    a_while().await;
    assert!(!first.is_finished());
    assert!(offered(&healthy, 0, 10).await);
    assert!(offered(&healthy, 1_000, 10).await, "refused for the open");
    shared.store.set(|gate| {
        gate.failing_puts.clear();
        gate.puts.clear();
    });
    opened(first).await;
}

/// Who asks is told to ask again, a read opens no copy, and the open goes on.
#[tokio::test]
async fn callers_are_told_to_ask_again_and_the_open_goes_on() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    let node = shared.node_with(|settings| {
        settings.unflushed_bytes = Some(BOUND);
        settings.open_answer_within = Duration::from_millis(500);
    });
    let first = replaying(&shared, &node, "one").await;
    let told = within("the answer", first).await.unwrap();
    assert!(matches!(told, Err(NodeError::Opening { .. })));
    let tenant = id("one");
    let read = within("the read", node.reader(&tenant, Freshness::Eventual)).await;
    assert!(matches!(read, Err(NodeError::Opening { .. })));
    assert_eq!(node.opens().copies, 0, "a copy was opened");
    shared.store.set(|gate| gate.puts.clear());
    until("the open did not go on", || node.opens().writers == 1).await;
    within("the tenant", node.tenant(&tenant)).await.unwrap();
    assert_eq!(node.opens().writers, 1, "opened again");
}

#[tokio::test]
async fn a_failed_open_frees_the_place() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    shared.backlog("two", &[40; 5]).await;
    let node = shared.node();
    let first = replaying(&shared, &node, "one").await;
    let second = opening(&node, "two");
    a_while().await;
    assert!(!second.is_finished());
    assert_eq!(shared.store.puts_for("two"), 0, "it replayed beside");
    shared.store.set(|gate| {
        gate.failing_puts.push("one");
        gate.puts.clear();
    });
    assert!(within("the first", first).await.unwrap().is_err());
    opened(second).await;
}

/// DW-1214. An open given up for a copy still held by a read frees the place
/// for a large backlog and its lease: the next in line opens, and another
/// node can take the tenant.
#[tokio::test]
async fn an_open_given_up_for_a_held_copy_frees_the_place_and_the_lease() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    shared.backlog("two", &[40; 5]).await;
    let node = shared.node_with(|settings| {
        settings.unflushed_bytes = Some(BOUND);
        settings.copy_let_go_within = Duration::from_secs(4);
    });
    let tenant = id("one");
    let read = node.reader(&tenant, Freshness::Eventual);
    let held = within("the copy", read).await.unwrap();
    let first = opening(&node, "one");
    a_while().await;
    let second = opening(&node, "two");
    a_while().await;
    assert!(!first.is_finished(), "it did not wait for the copy");
    assert!(!second.is_finished(), "it did not wait in line");
    assert_eq!(shared.store.puts_for("two"), 0, "it replayed beside");
    let first = within("the first", first).await.unwrap();
    assert!(matches!(first, Err(NodeError::CopyHeld { .. })));
    opened(second).await;
    assert_eq!(node.copies_held_back(), 0);
    opened(opening(&shared.node(), "one")).await;
    drop(held);
}

/// DW-1214. And the room reserved under the bound for its lot.
#[tokio::test]
async fn an_open_given_up_for_a_held_copy_frees_its_reserved_room() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    let node = shared.node_with(|settings| {
        settings.unflushed_bytes = Some(BOUND);
        settings.copy_let_go_within = Duration::from_millis(500);
    });
    let healthy = create(&node, "healthy").await;
    healthy.write(vec![notes()]).await.unwrap();
    let tenant = id("one");
    let read = node.reader(&tenant, Freshness::Eventual);
    let held = within("the copy", read).await.unwrap();
    let first = within("the open", opening(&node, "one")).await.unwrap();
    assert!(matches!(first, Err(NodeError::CopyHeld { .. })));
    shared.store.set(|gate| gate.puts.push("healthy"));
    assert!(offered(&healthy, 0, 220).await);
    // 222 held is under the bound of 256, and with a lot of 64 still
    // reserved would be past it.
    assert!(offered(&healthy, 1_000, 2).await, "the room is still taken");
    shared.store.set(|gate| gate.puts.clear());
    drop(held);
}

/// DW-1214. A copy already open goes on answering while the writer's open of
/// its tenant waits in line.
#[tokio::test]
async fn a_copy_already_open_answers_while_the_writer_waits_in_line() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    shared.backlog("two", &[40; 5]).await;
    let node = shared.node();
    let tenant = id("two");
    let read = node.reader(&tenant, Freshness::Eventual);
    drop(within("the copy", read).await.unwrap());
    let first = replaying(&shared, &node, "one").await;
    let second = opening(&node, "two");
    a_while().await;
    assert!(!second.is_finished(), "it did not wait in line");
    let read = node.reader(&tenant, Freshness::Eventual);
    let read = within("a read in line", read).await.unwrap();
    assert!(read.follows(), "not read from the copy");
    assert_eq!(node.opens().copies, 1);
    drop(read);
    shared.store.set(|gate| gate.puts.clear());
    opened(first).await;
    opened(second).await;
}

/// DW-1214. No new copy is begun of a tenant whose writer's open waits in
/// line. A caller that stops waiting does not end that open, so the mark
/// stays as long as the open does, and goes with it.
#[tokio::test]
async fn no_new_copy_is_begun_in_line_though_the_caller_is_dropped() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    shared.backlog("two", &[40; 5]).await;
    let node = shared.node();
    let first = replaying(&shared, &node, "one").await;
    let second = opening(&node, "two");
    a_while().await;
    assert_eq!(node.copies_held_back(), 1);
    second.abort();
    assert!(second.await.unwrap_err().is_cancelled());
    let read = tokio::spawn({
        let node = node.clone();
        async move {
            let read = node.reader(&id("two"), Freshness::Eventual).await;
            read.map(|read| read.follows())
        }
    });
    a_while().await;
    assert!(!read.is_finished(), "the read did not wait");
    assert_eq!(node.opens().copies, 0, "a copy was begun");
    assert_eq!(node.copies_held_back(), 1, "the open goes on");
    shared.store.set(|gate| gate.puts.clear());
    opened(first).await;
    until("the open did not go on", || node.opens().writers == 2).await;
    until("the mark was left", || node.copies_held_back() == 0).await;
    let followed = within("the read", read).await.unwrap().unwrap();
    assert!(!followed, "read from a copy");
}

#[tokio::test]
async fn a_queued_open_ends_as_the_node_stops() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    shared.backlog("two", &[40; 5]).await;
    let node = shared.node();
    let first = replaying(&shared, &node, "one").await;
    let second = opening(&node, "two");
    a_while().await;
    let stopping = tokio::spawn({
        let node = node.clone();
        async move { node.shutdown().await }
    });
    let second = within("the queued open", second).await.unwrap();
    assert!(matches!(second, Err(NodeError::Stopped)));
    shared.store.set(|gate| gate.puts.clear());
    assert!(within("the first", first).await.unwrap().is_err());
    within("the shutdown", stopping).await.unwrap();
}

#[tokio::test]
async fn an_open_that_gets_no_further_is_given_up_and_the_place_passes() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    shared.backlog("two", &[40; 5]).await;
    let node = shared.node_with(|settings| {
        settings.unflushed_bytes = Some(BOUND);
        settings.open_stall = Some(Duration::from_secs(2));
        settings.open_passed_after = Duration::from_millis(500);
    });
    let first = replaying(&shared, &node, "one").await;
    let second = opening(&node, "two");
    let first = within("the hung open", first).await.unwrap();
    assert!(matches!(first, Err(NodeError::OpenStalled(_))));
    opened(second).await;
}

/// Work of an open given up that cannot be stopped stays counted, keeps the
/// place for a while, and then no longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_that_runs_on_stays_counted() {
    let shared = Shared::new();
    let node = shared.node_with(|settings| {
        settings.unflushed_bytes = Some(1024 * 1024);
        settings.open_stall = Some(Duration::from_secs(2));
        settings.open_passed_after = Duration::from_secs(4);
    });
    // A lot is a quarter of this bound: more backlog to make one.
    shared.backlog("large", &[150; 4]).await;
    let _unstick = Unstick(shared.store.clone());
    shared.store.set(|gate| gate.stuck_puts.push("large"));
    let first = opening(&node, "large");
    until("the replay wrote no lot", || {
        shared.store.puts_for("large") > 0
    })
    .await;
    let first = within("the hung open", first).await.unwrap();
    assert!(matches!(first, Err(NodeError::OpenStalled(_))));
    assert!(node.opens_abandoned_bytes() > 0);
    shared.backlog_is_kept_waiting(&node).await;
    shared.store.set(|gate| gate.stuck_puts.clear());
    until("the work's bytes were not given back", || {
        node.opens_abandoned_bytes() == 0
    })
    .await;
}

impl Shared {
    /// A tenant with a large backlog for `node`'s bound waits, and is then
    /// opened.
    async fn backlog_is_kept_waiting(&self, node: &Node) {
        self.backlog("next", &[150; 4]).await;
        let next = opening(node, "next");
        a_while().await;
        assert!(!next.is_finished(), "the place was passed on at once");
        opened(next).await;
    }
}

/// Where opens given up leave no room, a queued tenant is refused and the
/// node goes on serving the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_no_room_left_queued_opens_are_refused_and_others_served() {
    let shared = Shared::new();
    shared.backlog("one", &[200, 2]).await;
    shared.backlog("two", &[40; 5]).await;
    let node = shared.node_with(|settings| {
        settings.unflushed_bytes = Some(BOUND);
        settings.open_stall = Some(Duration::from_secs(2));
    });
    let healthy = create(&node, "healthy").await;
    healthy.write(vec![notes()]).await.unwrap();
    let _unstick = Unstick(shared.store.clone());
    shared.store.set(|gate| gate.stuck_puts.push("one"));
    let first = opening(&node, "one");
    let first = within("the hung open", first).await.unwrap();
    assert!(matches!(first, Err(NodeError::OpenStalled(_))));
    let second = within("the next", opening(&node, "two")).await.unwrap();
    assert!(matches!(second, Err(NodeError::OpenRefused(_))));
    assert!(offered(&healthy, 0, 2).await);
    shared.store.set(|gate| gate.stuck_puts.clear());
}

#[tokio::test]
async fn with_no_bound_one_large_open_runs_at_a_time() {
    let shared = Shared::new();
    let large = [1_200; 15];
    shared.backlog("one", &large).await;
    shared.backlog("two", &large).await;
    let node = shared.node_with(|_| {});
    shared.store.set(|gate| gate.reads_again.push("one"));
    let first = opening(&node, "one");
    a_while().await;
    let second = opening(&node, "two");
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!second.is_finished());
    assert!(!shared.store.read_again("two"), "it replayed beside");
    shared.store.set(|gate| gate.reads_again.clear());
    opened(first).await;
    opened(second).await;
}

/// Object storage past [`Store`]'s rules: what another node sees while this
/// one's requests are held.
#[derive(Debug)]
struct Unruled(Arc<Store>);

#[async_trait]
impl Blobs for Unruled {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.0.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.0.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.0.inner.delete(key).await
    }
}

async fn committed(shared: &Shared, name: &str) -> (u64, Option<String>) {
    let key = PartitionKey {
        tenant: id(name),
        partition: Partition::DEFAULT,
    };
    let committed = shared.coordinator.committed(&key).await.unwrap().unwrap();
    let head = committed.manifest.map(|head| head.0);
    (committed.log_position.0, head)
}

fn live(tenant: &Tenant) -> usize {
    let notes = CollectionName::new("notes").unwrap();
    tenant.read(|state| state.scan(&notes).count())
}

/// Its lease still its own, an open in lots that outlives shutdown commits
/// nothing: a node that has shut down writes no checkpoint.
#[tokio::test]
async fn an_open_in_lots_commits_nothing_once_its_node_has_shut_down() {
    let shared = Shared::new();
    shared.backlog("one", &[40; 5]).await;
    let before = committed(&shared, "one").await;
    let node = shared.node();
    let open = replaying(&shared, &node, "one").await;

    within("the shutdown", node.shutdown()).await;
    shared.store.set(|gate| gate.puts.clear());

    let ended = within("the open", open).await.unwrap();
    assert!(matches!(ended, Err(NodeError::Stopped)));
    assert_eq!(committed(&shared, "one").await, before);
}

/// The same where nothing is left to build after the only lot: the commit
/// asks once more, after the last upload, and the files uploaded go.
#[tokio::test]
async fn an_open_in_lots_asks_again_before_it_commits_after_a_shutdown() {
    let shared = Shared::new();
    shared.backlog("one", &[40, 40, 10]).await;
    let before = committed(&shared, "one").await;
    let node = shared.node();
    let open = replaying(&shared, &node, "one").await;

    within("the shutdown", node.shutdown()).await;
    shared.store.set(|gate| gate.puts.clear());

    let ended = within("the open", open).await.unwrap();
    assert!(matches!(ended, Err(NodeError::Stopped)));
    assert_eq!(committed(&shared, "one").await, before);
    assert!(
        shared.store.puts_for("/segment/") > 0,
        "nothing was uploaded"
    );
    within("the uploaded files to go", async {
        loop {
            let files = shared.store.inner.list("").await.unwrap();
            let kinds = ["/segment/", "/index/", "/vectors/"];
            if !files
                .iter()
                .any(|file| kinds.iter().any(|kind| file.key.contains(kind)))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// An open in lots that outlives shutdown, its lease run out and the tenant
/// another node's since, takes nothing from that node: every row written is
/// there once, those written after it took over among them.
#[tokio::test]
async fn an_open_in_lots_passed_by_another_node_loses_and_doubles_no_row() {
    let clock = Arc::new(ManualClock::starting_at(chrono::Utc::now()));
    let shared = Shared {
        coordinator: Arc::new(MemoryCoordinator::new(clock.clone())),
        ..Shared::new()
    };
    shared.backlog("one", &[40; 5]).await;
    let rows = 5 * rows_of(40).await;
    let node = shared.node();
    let open = replaying(&shared, &node, "one").await;
    within("the shutdown", node.shutdown()).await;
    clock.advance(Duration::from_secs(60 * 60));
    let other = |shared: &Shared| {
        Node::new(
            shared.coordinator.clone(),
            Arc::new(Unruled(shared.store.clone())),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                warm: None,
                purge_after: Duration::ZERO,
                unflushed_bytes: Some(BOUND),
                ..Settings::new(NodeId::generate("node"))
            },
        )
    };
    let second = other(&shared);
    let held = within("the other node's open", second.tenant(&id("one")))
        .await
        .unwrap();
    written(&held, rows..rows + 10).await;
    let taken = committed(&shared, "one").await;

    shared.store.set(|gate| gate.puts.clear());

    assert!(within("the open passed over", open).await.unwrap().is_err());
    assert_eq!(committed(&shared, "one").await, taken);
    assert_eq!(live(&held), rows as usize + 10);
    drop(held);
    within("the other's shutdown", second.shutdown()).await;
    let third = other(&shared);
    let held = within("a third's open", third.tenant(&id("one")))
        .await
        .unwrap();
    assert_eq!(live(&held), rows as usize + 10);
}
