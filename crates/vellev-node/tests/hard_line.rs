//! The hard line on measured memory (node memory note, §2.7, decisions of
//! 31 Oct; VEL-10): at it, the merge planned last and not past loading is
//! stopped, and its tenant let go if nothing else holds it.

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
use vellev_node::{AnonBytes, HardLine, MergesStopped, Node, NodeError, Settings, Tenant};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Acquired, Coordinator, MemoryCoordinator};
use vellev_storage::{Holding, MergeBuilds, Mutation, State, MERGE_BUILDS};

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
    /// How many listings have been asked for, as a clean asks.
    listings: AtomicU64,
}

impl HeldPuts {
    fn new() -> Arc<Self> {
        let inner: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        Arc::new(Self {
            inner,
            holds: Mutex::default(),
            listings: AtomicU64::new(0),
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
        self.listings.fetch_add(1, Ordering::SeqCst);
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// The line under which a test keeps the memory it measures, or over it.
const AT: u64 = 10_000;
/// What the memory is past the line with nothing else said.
const OVER: u64 = AT + 1;

/// A measure the test sets: `base`, and `each` for every build under way.
#[derive(Debug, Default)]
struct Measure {
    base: AtomicU64,
    each: AtomicU64,
    builds: OnceLock<Arc<MergeBuilds>>,
}

impl Measure {
    fn says(&self, bytes: u64) {
        self.base.store(bytes, Ordering::SeqCst);
    }

    fn now(&self) -> u64 {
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
fn node_with(
    blobs: Arc<dyn Blobs>,
    measure: &Arc<Measure>,
    settle: Duration,
    set: impl FnOnce(&mut Settings),
) -> Node {
    let coordinator = Arc::new(MemoryCoordinator::default());
    node_on(coordinator, blobs, measure, settle, set)
}

/// As [`node_with`], on `coordinator`.
fn node_on(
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
            spares_used_within: Duration::ZERO,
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

/// Tenants "b" then "a", each merge planned and held, "b"'s first: the one
/// planned last is not the last by name.
async fn two_planned(node: &Node, holding: Holding) {
    node.merge_builds().hold(Some(holding));
    for (held, name) in [(1, "b"), (2, "a")] {
        four_flushes(node, name).await;
        until(30, "the merge never came to build", || {
            node.merge_builds().held() == held
        })
        .await;
    }
}

fn segments(tenant: &Tenant) -> usize {
    tenant.read(|state| state.segments().count())
}

fn open_tenants(node: &Node) -> Vec<String> {
    let figures = node.tenant_figures();
    let mut open: Vec<String> = figures.iter().map(|(id, _)| id.to_string()).collect();
    open.sort();
    open
}

fn line_stops(node: &Node) -> u64 {
    node.merges().hard_line_stops
}

fn counted_as_let_go(stops: u64) -> MergesStopped {
    MergesStopped {
        let_go: stops,
        ..MergesStopped::default()
    }
}

/// H1 and H5: of two merges planned, the one planned last is stopped, counted
/// once, and its tenant let go, though a sweep that chose it too, and kept it
/// for its merge, is held in another's let-go flush; the merge planned first
/// and one queued for a turn go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn at_the_line_the_merge_planned_last_is_stopped_and_its_tenant_let_go() {
    assert_eq!(MERGE_BUILDS, 2, "the rule is written for two");
    let store = HeldPuts::new();
    let measure = Arc::new(Measure::default());
    let node = node_with(
        store.clone(),
        &measure,
        Duration::from_secs(60),
        |settings| {
            settings.tenant_idle = Duration::from_secs(2);
        },
    );
    // Idle by the time of the sweep below, with a row to flush.
    node.create_tenant(&tenant("idle")).await.unwrap();
    let idle = node.tenant(&tenant("idle")).await.unwrap();
    idle.write(vec![notes(), note(1)]).await.unwrap();
    drop(idle);
    two_planned(&node, Holding::UntilLetGo).await;
    four_flushes(&node, "queued").await;
    until(30, "the third merge never queued", || {
        node.merge_builds().asking() == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(2_100)).await;
    node.tenant(&tenant("queued")).await.unwrap();
    let idle_put = store.hold("idle");
    let sweeping = tokio::spawn({
        let node = node.clone();
        async move { node.sweep_now().await }
    });
    until(10, "the sweep never took the idle tenant", || {
        node.let_go().idle == 1
    })
    .await;
    assert_eq!(node.tenants_kept_by_sweeps(), 2, "both planned were kept");
    assert!(!sweeping.is_finished(), "the let-go's flush was not held");

    measure.says(OVER);
    assert!(node.check_hard_line(), "nothing was stopped at the line");
    assert_eq!(node.let_go().for_hard_line, 1, "its tenant was kept");
    assert_eq!(node.merges().stopped, counted_as_let_go(1));
    assert_eq!(line_stops(&node), 1);
    let open = open_tenants(&node);
    assert!(
        !open.contains(&"a".into()),
        "not the later one went: {open:?}"
    );

    measure.says(0);
    node.merge_builds().hold(None);
    for name in ["b", "queued"] {
        let kept = node.tenant(&tenant(name)).await.unwrap();
        until(30, "a merge not stopped never committed", || {
            segments(&kept) == 1
        })
        .await;
    }
    assert_eq!(node.merges().stopped, counted_as_let_go(1), "counted once");
    idle_put.notify_one();
    within(30, "the sweep never ended", sweeping).await.unwrap();
}

/// H3: a stopped build that runs on holds the next stop back, and a climb
/// does not wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_waits_for_a_stopped_build_still_running_unless_memory_climbs() {
    let measure = Arc::new(Measure::default());
    let settle = Duration::from_secs(1);
    let node = node_with(HeldPuts::new(), &measure, settle, |_| {});
    two_planned(&node, Holding::UntilLetGo).await;
    measure.says(OVER);
    assert!(node.check_hard_line());
    tokio::time::sleep(settle + Duration::from_millis(100)).await;
    assert!(
        !node.check_hard_line(),
        "did not wait for the build stopped"
    );
    measure.says(OVER + 500);
    assert!(node.check_hard_line(), "a climb waited");
    assert_eq!(line_stops(&node), 2);
    node.merge_builds().hold(None);
}

/// The line takes a tenant a sweep spared, and counts it as ending its
/// spare.
#[tokio::test]
async fn the_line_ends_a_spare() {
    let measure = Arc::new(Measure::default());
    let node = node_with(HeldPuts::new(), &measure, Duration::ZERO, |settings| {
        settings.memory = Some(1);
    });
    node.merge_builds().hold(Some(Holding::UntilStopped));
    four_flushes(&node, "spared").await;
    until(30, "the merge never came to build", || {
        node.merge_builds().held() == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    node.sweep_now().await;
    assert!(node.tenants_spared_bytes() > 0, "not spared");
    measure.says(OVER);
    assert!(node.check_hard_line());
    assert_eq!(node.let_go_spares().line, 1);
    assert_eq!(node.tenants_spared_bytes(), 0);
}

/// A tenant let go at the line is left for the next caller: its lease given
/// up, before a shutdown that follows returns, and the rows it had not
/// flushed replayed.
#[tokio::test]
async fn a_tenant_let_go_at_the_line_leaves_its_lease_and_its_rows() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let measure = Arc::new(Measure::default());
    let node = node_on(
        coordinator.clone(),
        HeldPuts::new(),
        &measure,
        Duration::ZERO,
        |_| {},
    );
    node.merge_builds().hold(Some(Holding::UntilStopped));
    four_flushes(&node, "gone").await;
    until(30, "the merge never came to build", || {
        node.merge_builds().held() == 1
    })
    .await;
    let held = node.tenant(&tenant("gone")).await.unwrap();
    held.write(vec![note(1_000)]).await.unwrap();
    let key = held.partition().key().clone();
    drop(held);
    measure.says(OVER);
    assert!(node.check_hard_line());
    assert_eq!(node.let_go().for_hard_line, 1);
    assert_eq!(node.let_go().flushes_skipped, 1, "its row was not flushed");
    node.shutdown().await;
    let next = NodeId::generate("next");
    let acquired = coordinator
        .acquire(&key, &next, Duration::from_secs(30))
        .await
        .unwrap();
    let Acquired::Lease { lease, .. } = acquired else {
        panic!("the lease was not given up: {acquired:?}");
    };
    coordinator.release(&lease).await.unwrap();
    let other = node_on(
        coordinator,
        HeldPuts::new(),
        &measure,
        Duration::ZERO,
        |_| {},
    );
    drop(other);
}

/// H2: under the line nothing is stopped, however often it looks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn under_the_line_nothing_is_stopped() {
    let measure = Arc::new(Measure::default());
    let node = node_with(HeldPuts::new(), &measure, Duration::ZERO, |_| {});
    two_planned(&node, Holding::UntilLetGo).await;
    measure.says(AT - 1);
    for _ in 0..5 {
        assert!(!node.check_hard_line());
    }
    assert_eq!(node.merges().stopped, MergesStopped::default());
    node.merge_builds().hold(None);
}

/// H4: a merge a request makes is stopped as any, the tenant it holds kept.
/// The `compact` that asked for it is told so and cleans nothing up, and one
/// queued behind it merges all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_a_request_makes_is_stopped_and_its_tenant_kept() {
    let measure = Arc::new(Measure::default());
    let store = HeldPuts::new();
    let node = node_with(
        store.clone(),
        &measure,
        Duration::from_secs(60),
        |settings| {
            // Flushed only as the request asks.
            settings.flush_rows = 1_000;
        },
    );
    node.merge_builds().hold(Some(Holding::UntilStopped));
    node.create_tenant(&tenant("asked")).await.unwrap();
    let held = node.tenant(&tenant("asked")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        held.flush().await.unwrap();
    }
    let compacting = || {
        let held = held.clone();
        tokio::spawn(async move { held.compact(Duration::from_secs(60 * 60)).await })
    };
    let first = compacting();
    until(30, "the request's merge never came to build", || {
        node.merge_builds().held() == 1
    })
    .await;
    let second = compacting();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let listed = store.listings.load(Ordering::SeqCst);
    measure.says(OVER);
    assert!(
        node.check_hard_line(),
        "a held tenant's merge was passed over"
    );
    measure.says(0);
    assert_eq!(node.let_go().for_hard_line, 0, "a held tenant was let go");
    let answered = within(30, "the first never ended", first).await.unwrap();
    assert!(
        matches!(&answered, Err(NodeError::MergeStopped(of)) if *of == tenant("asked")),
        "a compact whose merge was stopped was answered {answered:?}"
    );
    assert_eq!(
        store.listings.load(Ordering::SeqCst),
        listed,
        "a compact whose merge was stopped went on to clean"
    );
    node.merge_builds().hold(None);
    within(30, "the second never ended", second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(segments(&held), 1, "the request queued behind never merged");
    assert_eq!(node.merges().stopped, counted_as_let_go(1));
}

/// A round whose merge the line stops, its tenant kept, does not count as
/// made: the tenant has a merge due still. Cleaned up lately, it runs no
/// clean or rows pass, as the stop may be for memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_whose_merge_the_line_stops_leaves_its_tenant_unsettled() {
    let (listed, rows_passes) =
        a_round_stopped_at_the_line(Duration::from_secs(60 * 60), false).await;
    assert_eq!((listed, rows_passes), (0, 0), "cleaned up all the same");
}

/// One not cleaned up for [`Settings::clean_at_least_every`] is, though its
/// merge was stopped, or a tenant whose merges are all stopped never would be.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_whose_merge_the_line_stops_cleans_up_if_overdue() {
    let (listed, rows_passes) = a_round_stopped_at_the_line(Duration::ZERO, false).await;
    assert!(listed > 0, "never cleaned up");
    assert!(rows_passes > 0, "no rows pass");
}

/// A spared tenant's round runs no clean or rows pass, overdue or not: they
/// would keep the tenant past its merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spared_tenant_s_round_stopped_at_the_line_does_not_clean_up() {
    let (listed, rows_passes) = a_round_stopped_at_the_line(Duration::ZERO, true).await;
    assert_eq!((listed, rows_passes), (0, 0), "cleaned up all the same");
}

/// The listings and rows passes of a round from the line's stop of its
/// merge on, the tenant held, and spared if `spared`, on a node that cleans
/// at least every `every`.
async fn a_round_stopped_at_the_line(every: Duration, spared: bool) -> (u64, u64) {
    let measure = Arc::new(Measure::default());
    let store = HeldPuts::new();
    let node = node_with(
        store.clone(),
        &measure,
        Duration::from_secs(60),
        |settings| settings.clean_at_least_every = every,
    );
    node.merge_builds().hold(Some(Holding::UntilStopped));
    four_flushes(&node, "busy").await;
    until(30, "the merge never came to build", || {
        node.merge_builds().held() == 1
    })
    .await;
    // Held, so that it is kept.
    let kept = node.tenant(&tenant("busy")).await.unwrap();
    // Cleaning beside the merge is at most once a second: not yet.
    let listed = store.listings.load(Ordering::SeqCst);
    let rows_passes = kept.rows_passes();
    if spared {
        kept.writer().spare_merges();
    }
    measure.says(OVER);
    assert!(node.check_hard_line());
    measure.says(0);
    until(10, "the stopped merge never ended", || {
        node.merge_builds().under_way() == 0
    })
    .await;
    // Long enough for the round to end.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(segments(&kept) > 1, "merged after all");
    assert_eq!(node.unsettled(), 1, "counted as having no merge due");
    (
        store.listings.load(Ordering::SeqCst) - listed,
        kept.rows_passes() - rows_passes,
    )
}

/// H5: a merge past loading is never stopped, nor asked to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_past_loading_is_left_to_commit() {
    let measure = Arc::new(Measure::default());
    let node = node_with(HeldPuts::new(), &measure, Duration::ZERO, |_| {});
    node.create_tenant(&tenant("past")).await.unwrap();
    let held = node.tenant(&tenant("past")).await.unwrap();
    let gate = held.hold_merges_before_commit();
    flushed_four_times(&held).await;
    within(
        30,
        "the merge never came past loading",
        gate.reached.notified(),
    )
    .await;
    measure.says(OVER);
    assert!(!node.check_hard_line());
    assert_eq!(node.merges().stopped, MergesStopped::default());
    gate.release.notify_one();
    until(30, "the merge never committed", || segments(&held) == 1).await;
}

/// H6, the byte bound: the line stops as many merges as bring the measured
/// bytes under it, and no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_line_stops_merges_until_the_measured_bytes_are_under_it() {
    for (base, stops) in [(AT - 1_500, 1), (AT - 500, 2)] {
        let measure = Arc::new(Measure::default());
        let settle = Duration::from_millis(500);
        let node = node_with(HeldPuts::new(), &measure, settle, |_| {});
        two_planned(&node, Holding::UntilStopped).await;
        measure.each.store(1_000, Ordering::SeqCst);
        measure.says(base);
        assert!(measure.now() >= AT);
        until(30, "the measured bytes never came under the line", || {
            node.check_hard_line();
            measure.now() < AT
        })
        .await;
        for _ in 0..5 {
            tokio::time::sleep(settle).await;
            node.check_hard_line();
        }
        assert_eq!(line_stops(&node), stops, "from {base}");
        // Each just used, and let go all the same.
        assert_eq!(node.let_go().for_hard_line, stops, "from {base}");
        node.merge_builds().hold(None);
    }
}

/// H7: a tenant whose building lock is busy has its merge stopped and is
/// kept, as the line waits for no lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_whose_building_lock_is_busy_is_kept_its_merge_stopped() {
    let measure = Arc::new(Measure::default());
    let node = node_with(HeldPuts::new(), &measure, Duration::from_secs(60), |_| {});
    node.merge_builds().hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "busy").await;
    until(30, "the merge never came to build", || {
        node.merge_builds().held() == 1
    })
    .await;
    let writer = node.tenant(&tenant("busy")).await.unwrap().writer().clone();
    let building = writer.building_if_free().expect("the lock is free");
    measure.says(OVER);
    assert!(node.check_hard_line());
    assert_eq!(node.let_go().for_hard_line, 0, "let go with its lock busy");
    assert_eq!(node.merges().stopped, counted_as_let_go(1));
    assert_eq!(open_tenants(&node), ["busy"]);
    drop(building);
    node.merge_builds().hold(None);
    let kept = node.tenant(&tenant("busy")).await.unwrap();
    kept.compact(Duration::from_secs(60 * 60)).await.unwrap();
    assert_eq!(segments(&kept), 1, "the tenant kept never merged");
}

/// A node whose line keeps a tenant used in the last minute, with one such
/// tenant and its merge planned and held, and the memory over the line.
async fn one_busy_tenant_at_the_line() -> (Node, Arc<Tenant>) {
    let measure = Arc::new(Measure::default());
    let node = node_with(
        HeldPuts::new(),
        &measure,
        Duration::from_secs(60),
        |settings| {
            let line = settings.hard_line.as_mut().unwrap();
            line.spares_used_within = Duration::from_secs(60);
            line.writes_at = AT;
        },
    );
    node.merge_builds().hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "busy").await;
    until(30, "the merge never came to build", || {
        node.merge_builds().held() == 1
    })
    .await;
    // Asked for now, and held by nothing once dropped: as between two requests.
    drop(node.tenant(&tenant("busy")).await.unwrap());
    measure.says(OVER);
    assert!(node.check_hard_line(), "nothing was stopped at the line");
    let after = node.tenant(&tenant("busy")).await.unwrap();
    (node, after)
}

/// DW-1052: let go at the line, a tenant in use is loaded straight back, which
/// takes more than letting it go has given back by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_just_used_is_kept_at_the_line_and_not_loaded_again() {
    let (node, _after) = one_busy_tenant_at_the_line().await;
    assert_eq!(node.let_go().for_hard_line, 0, "a tenant in use was let go");
    assert_eq!(open_tenants(&node), ["busy"]);
}

/// What holds such a node at its line with its tenant kept: the merge is
/// stopped all the same, and writes are refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_kept_at_the_line_has_its_merge_stopped_and_its_writes_refused() {
    let (node, kept) = one_busy_tenant_at_the_line().await;
    assert_eq!(line_stops(&node), 1);
    // Past the time a write goes by the memory last read.
    tokio::time::sleep(Duration::from_millis(150)).await;
    // A row not there yet: one already stored adds nothing and is taken.
    let written = kept.write(vec![note(4 * NOTES)]).await;
    assert!(
        matches!(written, Err(NodeError::Full { .. })),
        "a write over the line was answered {written:?}"
    );
}

/// The node looks of its own accord once [`Node::sweeping`] is asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sweeping_node_watches_its_line() {
    let measure = Arc::new(Measure::default());
    let node = node_with(
        HeldPuts::new(),
        &measure,
        Duration::from_secs(60),
        |settings| {
            settings.hard_line.as_mut().unwrap().every = Duration::from_millis(20);
        },
    );
    node.merge_builds().hold(Some(Holding::UntilStopped));
    node.sweeping();
    four_flushes(&node, "watched").await;
    until(30, "the merge never came to build", || {
        node.merge_builds().held() == 1
    })
    .await;
    measure.says(OVER);
    until(10, "the node never looked", || line_stops(&node) == 1).await;
}

/// A line that would be looked at without a pause is refused.
#[test]
fn a_line_looked_at_without_a_pause_is_refused() {
    let measure: Arc<Measure> = Arc::default();
    let mut settings = Settings::new(NodeId::generate("node"));
    settings.hard_line = Some(HardLine {
        writes_at: u64::MAX,
        merges_under: u64::MAX,
        at: AT,
        rise: 1,
        every: Duration::ZERO,
        settle: Duration::ZERO,
        spares_used_within: Duration::ZERO,
        anon: measure,
    });
    assert!(settings.check().is_err());
}
