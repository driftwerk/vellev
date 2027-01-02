//! What an open took is held to the memory budget once it has ended, and while
//! it goes on (node memory note, M6b part 2: M6-R2b and M6-R7).

use std::alloc::{GlobalAlloc, Layout};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use object_store::memory::InMemory;
use serde_json::json;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, Settings, Tenant};
use vellev_storage::account::{note, FLOOR};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::Point;
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator, SystemClock};
use vellev_storage::Mutation;

/// Books to the loads' accounts, as the node's allocator does, and counts what
/// the process holds.
struct Noting;

static HELD: AtomicIsize = AtomicIsize::new(0);

/// What a load is told of each block is its size over this: above 1, a load
/// takes less, as its account has it, than its rows come to.
static DIVIDE: AtomicIsize = AtomicIsize::new(1);

/// Accounts told a sixty-fourth of each block while this lives.
struct Understated;

impl Understated {
    fn now() -> Self {
        DIVIDE.store(64, Ordering::SeqCst);
        Self
    }

    /// Told nothing at all: nothing is charged, and a tenant counts at what
    /// its rows come to.
    fn unsaid() -> Self {
        DIVIDE.store(isize::MAX, Ordering::SeqCst);
        Self
    }
}

impl Drop for Understated {
    fn drop(&mut self) {
        DIVIDE.store(1, Ordering::SeqCst);
    }
}

/// The most the process has held since this was last set.
static PEAK: AtomicIsize = AtomicIsize::new(0);

/// What the global pool's threads were given while a build ran.
static GLOBAL: AtomicIsize = AtomicIsize::new(0);

std::thread_local! {
    static ON_GLOBAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The node's options for jemalloc (`vellev::allocator::OPTIONS`).
#[repr(transparent)]
pub struct Options(*const std::ffi::c_char);

// SAFETY: it points at a static string that nothing writes.
unsafe impl Sync for Options {}

#[unsafe(export_name = "_rjem_malloc_conf")]
pub static OPTIONS: Options = Options(c"background_thread:true".as_ptr());

/// Count the block at `at`, `by` times, at the size jemalloc gave.
unsafe fn count(at: *const u8, by: isize) {
    if at.is_null() {
        return;
    }
    // SAFETY: `at` is jemalloc's, and not yet freed.
    let size = unsafe { tikv_jemallocator::usable_size(at) } as isize;
    note(by * (size / DIVIDE.load(Ordering::Relaxed)));
    let held = HELD.fetch_add(by * size, Ordering::Relaxed) + by * size;
    if by > 0 {
        PEAK.fetch_max(held, Ordering::Relaxed);
        if ON_GLOBAL.get() && vellev_storage::measure::BUILDING.load(Ordering::Relaxed) > 0 {
            GLOBAL.fetch_add(size, Ordering::Relaxed);
        }
    }
}

// SAFETY: every call is jemalloc's, as the node's allocator makes it.
unsafe impl GlobalAlloc for Noting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let at = unsafe { tikv_jemallocator::Jemalloc.alloc(layout) };
        unsafe { count(at, 1) };
        at
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let at = unsafe { tikv_jemallocator::Jemalloc.alloc_zeroed(layout) };
        unsafe { count(at, 1) };
        at
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        unsafe { count(at, -1) };
        unsafe { tikv_jemallocator::Jemalloc.dealloc(at, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        unsafe { count(ptr, -1) };
        let at = unsafe { tikv_jemallocator::Jemalloc.realloc(ptr, layout, new_size) };
        unsafe { count(if at.is_null() { ptr } else { at }, 1) };
        at
    }
}

#[global_allocator]
static NOTING: Noting = Noting;

/// One rule at a time: the count is the whole process's.
static ALONE: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Run `rule` with no other rule running, on a runtime of its own, torn down,
/// along with whatever its tasks still hold, before the next rule begins: freed
/// while the next rule measures, that would come off what it measures.
fn alone(rule: impl std::future::Future<Output = ()>) {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    BEGAN.store(HELD.load(Ordering::Relaxed), Ordering::Relaxed);
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(rule);
}

/// What the process held as the rule under way began.
static BEGAN: AtomicIsize = AtomicIsize::new(0);

/// The most a process holds beyond [`BEGAN`] once the node that wrote a
/// tenant of 20,000 rows, or of 7,000 at the most, is gone: what the store
/// and the coordinator keep of it.
const LEFT_OF_20_000_ROWS: isize = 20_000_000;
const LEFT_OF_7_000_ROWS: isize = 8_000_000;

/// What the process holds once it has settled: moved no further than
/// `STILL` for `QUIET`, and, where `over_at_most` says what is left once a
/// node is gone, back to no more than that beyond [`BEGAN`]. Memory can be
/// freed after a node's `shutdown` and `drop` have returned, and freed while
/// an open is measured it comes off what the open took. Fails after a
/// minute, so that what is never freed is not waited out.
async fn settled(over_at_most: Option<isize>) -> isize {
    settling(over_at_most).await.0
}

/// The most that may go while an open is settled, and the longest that may
/// take.
const FALL_AFTER_AN_OPEN: isize = 100_000;
const SETTLING_AFTER_AN_OPEN: Duration = Duration::from_secs(5);

/// As [`settled`], for the reading once an open has returned. Memory that goes
/// while this waits is not in the reading, so it would not be missed from what
/// the node counts: more than a little going, or a long wait, fails.
async fn settled_after_an_open() -> isize {
    let (held, fell, waited) = settling(None).await;
    assert!(
        fell <= FALL_AFTER_AN_OPEN,
        "{fell} bytes went after the open returned, {held} bytes still held"
    );
    assert!(
        waited <= SETTLING_AFTER_AN_OPEN,
        "settling after the open took {waited:?}: {held} bytes held, {fell} fell"
    );
    held
}

/// [`settled`], with how much fell while it waited, and how long it waited.
async fn settling(over_at_most: Option<isize>) -> (isize, isize, Duration) {
    const STILL: isize = 100_000;
    const QUIET: Duration = Duration::from_secs(2);
    let began = Instant::now();
    let first = HELD.load(Ordering::Relaxed);
    let (mut level, mut since) = (first, began);
    loop {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let held = HELD.load(Ordering::Relaxed);
        if (held - level).abs() > STILL {
            (level, since) = (held, Instant::now());
        }
        let over = held - BEGAN.load(Ordering::Relaxed);
        let fell = first - held;
        if since.elapsed() >= QUIET && over_at_most.is_none_or(|most| over <= most) {
            eprintln!(
                "settled after {:?}: {held} bytes held, {fell} fell while waited for",
                began.elapsed()
            );
            return (held, fell, began.elapsed());
        }
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "not settled after a minute: {held} bytes held, {over} more than as the rule \
             began (at most {over_at_most:?}), {fell} fell while waited for"
        );
    }
}

/// A store that counts each tenant's segments fetched, and can hold one
/// tenant's where it is.
#[derive(Debug)]
struct Watched {
    inner: ObjectBlobs,
    holding: std::sync::Mutex<Option<&'static str>>,
    reached: AtomicBool,
    release: tokio::sync::Notify,
    released: AtomicBool,
    fetched: [AtomicUsize; 3],
}

const TENANTS: [&str; 3] = ["aaaa", "bbbb", "cccc"];

/// Room in a budget above what the tenants in it count: more than one node's
/// count of them differs from another's, and less than the [`FLOOR`] a load
/// under way counts at.
const MARGIN: usize = 16 * 1024;

impl Watched {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: ObjectBlobs::new(Arc::new(InMemory::new())),
            holding: Default::default(),
            reached: AtomicBool::new(false),
            release: tokio::sync::Notify::new(),
            released: AtomicBool::new(false),
            fetched: Default::default(),
        })
    }

    fn fetched(&self, tenant: usize) -> usize {
        self.fetched[tenant].load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Blobs for Watched {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        // A copy of its own, booked to nothing, as a store that writes to
        // disk or over the network keeps none of what it was handed.
        let kept = vellev_storage::account::unbooked(|| Bytes::copy_from_slice(&bytes));
        self.inner.put(key, kept).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.ends_with(".segment") {
            for (tenant, name) in TENANTS.iter().enumerate() {
                if key.contains(name) {
                    self.fetched[tenant].fetch_add(1, Ordering::SeqCst);
                }
            }
            let held = *self.holding.lock().unwrap();
            if held.is_some_and(|name| key.contains(name)) {
                self.reached.store(true, Ordering::SeqCst);
                while !self.released.load(Ordering::SeqCst) {
                    let released = self.release.notified();
                    tokio::select! {
                        () = released => {}
                        () = tokio::time::sleep(Duration::from_millis(10)) => {}
                    }
                }
            }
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

fn node(coordinator: &Arc<dyn Coordinator>, blobs: &Arc<Watched>, memory: Option<usize>) -> Node {
    Node::new(
        coordinator.clone(),
        blobs.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            lease: Duration::from_secs(30),
            memory,
            tenant_idle: Duration::from_secs(3600),
            churn_window: Duration::from_secs(5),
            ..Settings::new(NodeId::generate("node"))
        },
    )
}

/// The writer of `tenant` opened on `node`, what the node counts of it, and
/// what the process came to hold by opening it.
async fn measured_open(
    node: &Node,
    tenant: &TenantId,
    over_at_most: Option<isize>,
) -> (Arc<Tenant>, usize, usize) {
    let before = settled(over_at_most).await;
    let writer = node.tenant(tenant).await.unwrap();
    let took = usize::try_from(settled_after_an_open().await - before).unwrap();
    let counted = node.resident();
    (writer, counted, took)
}

/// A tenant of `rows` rows, each with words no other row has, flushed.
async fn written(node: &Node, tenant: &str, rows: u128) {
    logged(node, tenant, rows).await.flush().await.unwrap();
}

/// As [`written`], the rows left in the logs, and the writer given back.
async fn logged(node: &Node, tenant: &str, rows: u128) -> Arc<Tenant> {
    let tenant = TenantId::new(tenant).unwrap();
    let notes = CollectionName::new("notes").unwrap();
    node.create_tenant(&tenant).await.unwrap();
    let writer = node.tenant(&tenant).await.unwrap();
    let schema = self::schema("notes");
    writer.write(vec![schema]).await.unwrap();
    for from in (0..rows).step_by(500) {
        let batch = (from..(from + 500).min(rows)).map(|n| {
            let words: Vec<String> = (0..30).map(|word| format!("w{}", n * 30 + word)).collect();
            Mutation::Upsert {
                collection: notes.clone(),
                id: ObjectId(uuid::Uuid::from_u128(n + 1)),
                properties: json!({ "title": words.join(" ") })
                    .as_object()
                    .unwrap()
                    .clone(),
                vector: Some(vec![1.0, n as f32]),
                only_if_version: None,
            }
        });
        writer.write(batch.collect::<Vec<_>>()).await.unwrap();
    }
    writer
}

fn schema(name: &str) -> Mutation {
    Mutation::CreateCollection(Box::new(Collection {
        name: CollectionName::new(name).unwrap(),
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

fn one_in(name: &str) -> Mutation {
    let mut row = one();
    if let Mutation::Upsert { collection, .. } = &mut row {
        *collection = CollectionName::new(name).unwrap();
    }
    row
}

/// M6-R2b: the sweep's total does not fall as an open ends. What the node
/// reckons it holds of a tenant it has just opened is what the open took.
#[test]
fn what_an_open_took_is_still_counted_once_it_has_ended() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        written(&first, TENANTS[0], 20_000).await;
        first.shutdown().await;
        drop(first);

        let opening = node(&coordinator, &blobs, None);
        let before = settled(Some(LEFT_OF_20_000_ROWS)).await;
        let tenant = opening
            .tenant(&TenantId::new(TENANTS[0]).unwrap())
            .await
            .unwrap();
        drop(tenant);
        let took = usize::try_from(settled_after_an_open().await - before).unwrap();
        opening.sweep_now().await;
        let counted = opening.census().holding.resident;
        assert!(
            counted.abs_diff(took) < 500_000,
            "the sweep counts {counted} bytes of a tenant whose open took {took}"
        );
    });
}

/// M6-R7: an open under way counts against the budget, and what it pushes over
/// lets go only a tenant unused for the window, never one just used.
#[test]
fn an_open_under_way_lets_an_idle_tenant_go_and_not_one_just_used() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        for (tenant, rows) in TENANTS.into_iter().zip([10, 1, 10]) {
            written(&first, tenant, rows).await;
        }
        first.shutdown().await;
        drop(first);
        let [used, idle, opened] = TENANTS.map(|name| TenantId::new(name).unwrap());

        // What the two hold, to set a budget they are within and a load is not.
        let probe = node(&coordinator, &blobs, None);
        drop(probe.tenant(&idle).await.unwrap());
        let alone = probe.resident();
        drop(probe.tenant(&used).await.unwrap());
        let two = probe.resident();
        // Less than what a load under way counts at the least: with the idle one
        // gone the node is still over, and the sweep comes to the one just used.
        assert!(
            alone + MARGIN < FLOOR as usize,
            "the idle tenant counts {alone}"
        );
        probe.shutdown().await;
        drop(probe);

        let node = node(&coordinator, &blobs, Some(two + MARGIN));
        let began = Instant::now();
        drop(node.tenant(&idle).await.unwrap());
        drop(node.tenant(&used).await.unwrap());
        // Past the idle one's window, the longer of the node's and ten times its
        // open, which took no longer than the two together.
        let window = Duration::from_secs(5).max(began.elapsed() * 10);
        tokio::time::sleep(window + Duration::from_secs(1)).await;
        drop(node.tenant(&used).await.unwrap());
        // Past the second any tenant is kept: kept as used of late, not for that.
        tokio::time::sleep(Duration::from_millis(1_200)).await;

        *blobs.holding.lock().unwrap() = Some(TENANTS[2]);
        let opening = tokio::spawn({
            let (node, opened) = (node.clone(), opened.clone());
            async move { drop(node.tenant(&opened).await.unwrap()) }
        });
        while !blobs.reached.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        node.sweep_now().await;
        assert!(
            node.over_budget() > 0,
            "still over, so the one just used was looked at"
        );

        let before = [blobs.fetched(0), blobs.fetched(1)];
        drop(node.tenant(&used).await.unwrap());
        assert_eq!(
            blobs.fetched(0),
            before[0],
            "the tenant just used was let go"
        );
        drop(node.tenant(&idle).await.unwrap());
        assert!(blobs.fetched(1) > before[1], "the idle tenant was kept");
        blobs.released.store(true, Ordering::SeqCst);
        blobs.release.notify_waiters();
        opening.await.unwrap();
    });
}

/// What replaying logs took is counted too, for a copy as for a writer.
#[test]
fn what_a_replay_took_is_counted() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        let writer = logged(&first, TENANTS[0], 5_000).await;

        let reading = node(&coordinator, &blobs, None);
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let before = settled(None).await;
        drop(reading.reader(&tenant, Freshness::Eventual).await.unwrap());
        let took = usize::try_from(settled_after_an_open().await - before).unwrap();
        let counted = reading.resident();
        assert!(
            counted.abs_diff(took) < 500_000,
            "the node counts {counted} bytes of a copy whose replay took {took}"
        );
        drop(writer);
        first.shutdown().await;
        drop(first);
        reading.shutdown().await;
        drop(reading);

        let writing = node(&coordinator, &blobs, None);
        let (writer, counted, took) =
            measured_open(&writing, &tenant, Some(LEFT_OF_7_000_ROWS)).await;
        assert!(
            counted.abs_diff(took) < 500_000,
            "the node counts {counted} bytes of a writer whose replay took {took}"
        );
        drop(writer);
    });
}

/// With a bound on unflushed rows a writer replays in lots: what its replay
/// took is counted too where the bound is high enough that no lot is built.
#[test]
fn what_a_replay_took_is_counted_where_no_lot_is_built() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        let writer = logged(&first, TENANTS[0], 5_000).await;
        drop(writer);
        first.shutdown().await;
        drop(first);

        let writing = Node::new(
            coordinator.clone(),
            blobs.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                lease: Duration::from_secs(30),
                tenant_idle: Duration::from_secs(3600),
                // A lot is a quarter of this, far above what the rows take.
                unflushed_bytes: Some(1 << 30),
                ..Settings::new(NodeId::generate("node"))
            },
        );
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let (writer, counted, took) =
            measured_open(&writing, &tenant, Some(LEFT_OF_7_000_ROWS)).await;
        assert!(
            counted.abs_diff(took) < 500_000,
            "the node counts {counted} bytes of a writer whose replay took {took}"
        );
        drop(writer);
    });
}

/// With a bound on unflushed rows a copy's first load goes in parts (DW-1214):
/// what its replay took is counted there too.
#[test]
fn what_a_replay_took_is_counted_of_a_copy_loaded_in_parts() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        let writer = logged(&first, TENANTS[0], 5_000).await;
        drop(writer);
        first.shutdown().await;
        drop(first);

        let reading = Node::new(
            coordinator.clone(),
            blobs.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                lease: Duration::from_secs(30),
                tenant_idle: Duration::from_secs(3600),
                // A part is a quarter of this, so the rows take several.
                unflushed_bytes: Some(1 << 20),
                ..Settings::new(NodeId::generate("node"))
            },
        );
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let before = settled(Some(LEFT_OF_7_000_ROWS)).await;
        drop(reading.reader(&tenant, Freshness::Eventual).await.unwrap());
        let took = usize::try_from(settled_after_an_open().await - before).unwrap();
        let counted = reading.resident();
        assert!(
            counted.abs_diff(took) < 500_000,
            "the node counts {counted} bytes of a copy whose load in parts took {took}"
        );
    });
}

/// M6-R7: an open under way lets the tenant used last stay, past the window
/// too, and says how far over the budget that leaves the node.
#[test]
fn an_open_under_way_never_lets_go_the_tenant_used_last() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        for tenant in TENANTS {
            written(&first, tenant, 10).await;
        }
        first.shutdown().await;
        drop(first);
        let [_, last, opened] = TENANTS.map(|name| TenantId::new(name).unwrap());

        // What the one holds, to set a budget it is within and a load is not.
        let probe = node(&coordinator, &blobs, None);
        drop(probe.tenant(&last).await.unwrap());
        let one = probe.resident();
        probe.shutdown().await;
        drop(probe);

        let node = node(&coordinator, &blobs, Some(one + 1024));
        let began = Instant::now();
        drop(node.tenant(&last).await.unwrap());
        // Past its window, the longer of the node's and ten times its open, so
        // that only being the one used last keeps it.
        let window = Duration::from_secs(5).max(began.elapsed() * 10);
        tokio::time::sleep(window + Duration::from_secs(1)).await;

        *blobs.holding.lock().unwrap() = Some(TENANTS[2]);
        let opening = tokio::spawn({
            let (node, opened) = (node.clone(), opened.clone());
            async move { drop(node.tenant(&opened).await.unwrap()) }
        });
        while !blobs.reached.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        node.sweep_now().await;
        assert!(node.over_budget() > 0, "over with nothing more to let go");

        let before = blobs.fetched(1);
        drop(node.tenant(&last).await.unwrap());
        assert_eq!(blobs.fetched(1), before, "the tenant used last was let go");
        blobs.released.store(true, Ordering::SeqCst);
        blobs.release.notify_waiters();
        opening.await.unwrap();
    });
}

/// M6-R7: a tenant used within the window is kept, though another was used
/// since.
#[test]
fn an_open_under_way_keeps_a_tenant_used_within_the_window() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        for tenant in TENANTS {
            written(&first, tenant, 10).await;
        }
        first.shutdown().await;
        drop(first);
        let [older, last, opened] = TENANTS.map(|name| TenantId::new(name).unwrap());

        let probe = node(&coordinator, &blobs, None);
        drop(probe.tenant(&older).await.unwrap());
        drop(probe.tenant(&last).await.unwrap());
        let two = probe.resident();
        probe.shutdown().await;
        drop(probe);

        let node = node(&coordinator, &blobs, Some(two + 1024));
        drop(node.tenant(&older).await.unwrap());
        // Past the second any tenant is kept, within the window of five.
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        drop(node.tenant(&last).await.unwrap());

        *blobs.holding.lock().unwrap() = Some(TENANTS[2]);
        let opening = tokio::spawn({
            let (node, opened) = (node.clone(), opened.clone());
            async move { drop(node.tenant(&opened).await.unwrap()) }
        });
        while !blobs.reached.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        node.sweep_now().await;
        assert!(node.over_budget() > 0, "over, and nothing let go");

        let before = blobs.fetched(0);
        drop(node.tenant(&older).await.unwrap());
        assert_eq!(
            blobs.fetched(0),
            before,
            "a tenant within the window was let go"
        );
        blobs.released.store(true, Ordering::SeqCst);
        blobs.release.notify_waiters();
        opening.await.unwrap();
    });
}

/// M6-R7: a tenant slow to open is kept for ten times as long as that took,
/// past the window.
#[test]
fn a_tenant_slow_to_open_is_kept_past_the_window() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        for tenant in TENANTS {
            written(&first, tenant, 10).await;
        }
        first.shutdown().await;
        drop(first);
        let [slow, last, opened] = TENANTS.map(|name| TenantId::new(name).unwrap());

        let probe = node(&coordinator, &blobs, None);
        drop(probe.tenant(&slow).await.unwrap());
        drop(probe.tenant(&last).await.unwrap());
        let two = probe.resident();
        probe.shutdown().await;
        drop(probe);

        let node = node(&coordinator, &blobs, Some(two + 1024));
        // Held a second and a half in its load: kept fifteen seconds.
        *blobs.holding.lock().unwrap() = Some(TENANTS[0]);
        let slowly = tokio::spawn({
            let (node, slow) = (node.clone(), slow.clone());
            async move { drop(node.tenant(&slow).await.unwrap()) }
        });
        while !blobs.reached.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        blobs.released.store(true, Ordering::SeqCst);
        blobs.release.notify_waiters();
        slowly.await.unwrap();
        // Past the window of five, within the fifteen.
        tokio::time::sleep(Duration::from_secs(6)).await;
        drop(node.tenant(&last).await.unwrap());

        blobs.released.store(false, Ordering::SeqCst);
        blobs.reached.store(false, Ordering::SeqCst);
        *blobs.holding.lock().unwrap() = Some(TENANTS[2]);
        let opening = tokio::spawn({
            let (node, opened) = (node.clone(), opened.clone());
            async move { drop(node.tenant(&opened).await.unwrap()) }
        });
        while !blobs.reached.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        node.sweep_now().await;
        assert!(node.over_budget() > 0, "over, and nothing let go");

        let before = blobs.fetched(0);
        drop(node.tenant(&slow).await.unwrap());
        assert_eq!(
            blobs.fetched(0),
            before,
            "a tenant slow to open was let go at the window"
        );
        blobs.released.store(true, Ordering::SeqCst);
        blobs.release.notify_waiters();
        opening.await.unwrap();
    });
}

/// M6-R7: where opening took less than the rows come to, the rows still say
/// whether the node is over, and by how much.
#[test]
fn the_node_is_over_by_its_rows_where_its_loads_took_less() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        written(&first, TENANTS[0], 5_000).await;
        first.shutdown().await;
        drop(first);
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        // What it comes to by its rows, and what it is counted at.
        let unsaid = Understated::unsaid();
        let probe = node(&coordinator, &blobs, None);
        drop(probe.tenant(&tenant).await.unwrap());
        let rows = probe.resident();
        probe.shutdown().await;
        drop(probe);
        drop(unsaid);
        let _understated = Understated::now();
        let probe = node(&coordinator, &blobs, None);
        drop(probe.tenant(&tenant).await.unwrap());
        let counted = probe.resident();
        probe.shutdown().await;
        drop(probe);

        // More than a load under way counts at the least, so that one that
        // lingered would not put the node over by itself.
        let budget = counted + 512 * 1024;
        let node = node(&coordinator, &blobs, Some(budget));
        drop(node.tenant(&tenant).await.unwrap());
        // Just used, so kept.
        node.sweep_now().await;
        assert!(node.resident() <= budget, "counted within");
        let (over, by_rows) = (node.over_budget(), (rows - budget) as u64);
        assert!(
            over.abs_diff(by_rows) < 100_000,
            "said to be {over} over, {by_rows} by its rows"
        );
    });
}

/// M6-R7: warming stops by the rows too where its loads took less, as a sweep
/// lets go by them: at its share of the budget, and past the whole of it.
#[test]
fn warming_stops_by_the_rows_where_its_loads_took_less() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let dir = tempfile::tempdir().unwrap();
        let list = dir.path().join("warm.json");
        let warming = |memory| {
            Node::new(
                coordinator.clone(),
                blobs.clone(),
                Arc::new(Embedders::new(EmbedSettings::default())),
                Settings {
                    lease: Duration::from_secs(30),
                    memory,
                    tenant_idle: Duration::from_secs(3600),
                    warm: Some(list.clone()),
                    ..Settings::new(NodeId::generate("node"))
                },
            )
        };
        let first = node(&coordinator, &blobs, None);
        for tenant in TENANTS {
            written(&first, tenant, 5_000).await;
        }
        first.shutdown().await;
        drop(first);
        let reading = warming(None);
        for tenant in TENANTS {
            let tenant = TenantId::new(tenant).unwrap();
            drop(reading.reader(&tenant, Freshness::Eventual).await.unwrap());
        }
        reading.shutdown().await;
        drop(reading);
        let listed = std::fs::read(&list).unwrap();

        // What one copy comes to by its rows, and what it is counted at.
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let copy_of_one = || async {
            let probe = node(&coordinator, &blobs, None);
            drop(probe.reader(&tenant, Freshness::Eventual).await.unwrap());
            let held = probe.resident();
            probe.shutdown().await;
            held
        };
        let unsaid = Understated::unsaid();
        let rows = copy_of_one().await;
        drop(unsaid);
        let _understated = Understated::now();
        let counted = copy_of_one().await;
        assert!(
            counted * 3 < rows,
            "counted {counted}, {rows} by its rows: not far enough apart"
        );

        // Room by their rows for one copy within the share and not for two, and
        // then not for one at all. As counted there is room for two in the first
        // and for one in the second, so that neither stops as counted.
        for (memory, kept) in [(rows * 2, 1), (rows / 2, 0)] {
            assert!(counted * if kept == 1 { 2 } else { 1 } <= memory / 4 * 3);
            // The same list each time.
            std::fs::write(&list, &listed).unwrap();
            let again = warming(Some(memory));
            again.warming();
            let ended = async {
                while again.opens().copies == 0 || again.warming_now() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(30), ended)
                .await
                .expect("warming never ended");
            assert_eq!(again.opens().copies, 1, "budget {memory}: went on");
            assert_eq!(again.copies(), kept, "budget {memory}: copies kept");
            again.shutdown().await;
        }
    });
}

/// M6-R7: a copy warming opened that nobody has read was not used: a load under
/// way lets it go within the window, and keeps the tenant that was used. One
/// that has been read is kept, as any tenant used within the window.
#[test]
fn a_warmed_copy_nobody_read_is_not_kept_as_used_of_late() {
    alone(async {
        for read in [false, true] {
            warmed_then(read).await;
        }
    });
}

/// A copy warmed, `read` or not, then another tenant used, then an open.
async fn warmed_then(read: bool) {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
    let blobs = Watched::new();
    let first = node(&coordinator, &blobs, None);
    for tenant in TENANTS {
        written(&first, tenant, 10).await;
    }
    first.shutdown().await;
    drop(first);
    let [warmed, used, opened] = TENANTS.map(|name| TenantId::new(name).unwrap());
    let dir = tempfile::tempdir().unwrap();
    let list = dir.path().join("warm.json");
    let reading = warming_node(&coordinator, &blobs, &list, None);
    drop(reading.reader(&warmed, Freshness::Eventual).await.unwrap());
    reading.shutdown().await;
    drop(reading);

    let probe = node(&coordinator, &blobs, None);
    drop(probe.reader(&warmed, Freshness::Eventual).await.unwrap());
    drop(probe.tenant(&used).await.unwrap());
    let two = probe.resident();
    probe.shutdown().await;
    drop(probe);

    let node = warming_node(&coordinator, &blobs, &list, Some(two + MARGIN));
    node.warming();
    warming_ended(&node).await;
    assert_eq!(node.copies(), 1, "the copy was warmed");
    if read {
        drop(node.reader(&warmed, Freshness::Eventual).await.unwrap());
    }
    // Past the second any tenant is kept, well within the window.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    drop(node.tenant(&used).await.unwrap());

    *blobs.holding.lock().unwrap() = Some(TENANTS[2]);
    let opening = tokio::spawn({
        let (node, opened) = (node.clone(), opened.clone());
        async move { drop(node.tenant(&opened).await.unwrap()) }
    });
    while !blobs.reached.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    node.sweep_now().await;
    assert_eq!(node.copies(), usize::from(read), "read: {read}");
    if read {
        assert!(
            node.over_budget() > 0,
            "over, so the read copy was looked at"
        );
    }
    blobs.released.store(true, Ordering::SeqCst);
    blobs.release.notify_waiters();
    opening.await.unwrap();
}

/// Warming counts the loads under way, as a sweep does.
#[test]
fn warming_counts_the_loads_under_way() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        for tenant in TENANTS {
            written(&first, tenant, 10).await;
        }
        first.shutdown().await;
        drop(first);
        let [warmed, _, opened] = TENANTS.map(|name| TenantId::new(name).unwrap());
        let dir = tempfile::tempdir().unwrap();
        let list = dir.path().join("warm.json");
        let reading = warming_node(&coordinator, &blobs, &list, None);
        drop(reading.reader(&warmed, Freshness::Eventual).await.unwrap());
        reading.shutdown().await;
        drop(reading);

        // Named on it, so that being off it later is warming's doing.
        assert!(std::fs::read_to_string(&list).unwrap().contains(TENANTS[0]));

        // A budget a load under way is past the share of by itself.
        let node = warming_node(&coordinator, &blobs, &list, Some(FLOOR as usize));
        *blobs.holding.lock().unwrap() = Some(TENANTS[2]);
        let opening = tokio::spawn({
            let (node, opened) = (node.clone(), opened.clone());
            async move { drop(node.tenant(&opened).await.unwrap()) }
        });
        while !blobs.reached.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        node.warming();
        // Not until warming has read the list and come to its end is what it
        // named off it: the list is not written over before it is read. Or a
        // copy was opened, which the assertion catches.
        let came_to_it = async {
            while node.opens().copies == 0 {
                node.remember_warm().await;
                if !std::fs::read_to_string(&list).unwrap().contains(TENANTS[0]) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), came_to_it)
            .await
            .expect("warming never came to the list's end");
        assert_eq!(
            node.opens().copies,
            0,
            "warmed beside a load over its share"
        );
        blobs.released.store(true, Ordering::SeqCst);
        blobs.release.notify_waiters();
        opening.await.unwrap();
    });
}

/// A node keeping its warm list at `list`.
fn warming_node(
    coordinator: &Arc<dyn Coordinator>,
    blobs: &Arc<Watched>,
    list: &std::path::Path,
    memory: Option<usize>,
) -> Node {
    Node::new(
        coordinator.clone(),
        blobs.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            lease: Duration::from_secs(30),
            memory,
            tenant_idle: Duration::from_secs(3600),
            warm: Some(list.to_path_buf()),
            ..Settings::new(NodeId::generate("node"))
        },
    )
}

/// Wait until `node`, told to warm, has opened a copy and ended.
async fn warming_ended(node: &Node) {
    let ended = async {
        while node.opens().copies == 0 || node.warming_now() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), ended)
        .await
        .expect("warming never ended");
}

/// What a writer's replay took is counted until the first flush, and no longer.
#[test]
fn what_a_replay_took_goes_at_the_first_flush() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        drop(logged(&first, TENANTS[0], 5_000).await);
        first.shutdown().await;
        drop(first);

        let writing = node(&coordinator, &blobs, None);
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let writer = writing.tenant(&tenant).await.unwrap();
        let replayed = writing.resident();
        writer.flush().await.unwrap();
        let flushed = writing.resident();
        assert!(
            flushed < replayed / 10 * 7,
            "{replayed} bytes counted of the replay, {flushed} once flushed"
        );
    });
}

/// A row no tenant here has yet.
fn one() -> Mutation {
    one_of(0)
}

fn one_of(n: u128) -> Mutation {
    Mutation::Upsert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(u128::MAX - n)),
        properties: json!({ "title": "one more" }).as_object().unwrap().clone(),
        vector: Some(vec![1.0, 2.0]),
        only_if_version: None,
    }
}

/// What the segments' load took is theirs, and stays past a flush.
#[test]
fn what_the_segments_took_stays_past_a_flush() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        written(&first, TENANTS[0], 20_000).await;
        first.shutdown().await;
        drop(first);

        let writing = node(&coordinator, &blobs, None);
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let (writer, counted, took) =
            measured_open(&writing, &tenant, Some(LEFT_OF_20_000_ROWS)).await;
        assert!(
            counted.abs_diff(took) < 500_000,
            "the node counts {counted} bytes of a tenant whose open took {took}"
        );
        let opened = writing.resident();
        writer.write(vec![one()]).await.unwrap();
        writer.flush().await.unwrap();
        let flushed = writing.resident();
        assert!(
            opened.abs_diff(flushed) < 100_000,
            "{opened} bytes counted as opened, {flushed} after a flush of one row"
        );
    });
}

/// What an open took is counted where what it reads is a checkpoint and the
/// rows written past it, which it replays.
#[test]
fn what_an_open_took_past_a_checkpoint_is_counted() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        written(&first, TENANTS[0], 2_000).await;
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let writer = first.tenant(&tenant).await.unwrap();
        for from in (2_000..7_000).step_by(500) {
            writer.write(rows(from, 500)).await.unwrap();
        }
        drop(writer);
        first.shutdown().await;
        drop(first);

        let writing = node(&coordinator, &blobs, None);
        let (writer, counted, took) =
            measured_open(&writing, &tenant, Some(LEFT_OF_7_000_ROWS)).await;
        let unflushed = writer.writer().partition().read(|s| s.unflushed());
        assert_eq!(unflushed, 5_000, "the rows were replayed");
        assert!(
            counted.abs_diff(took) < 500_000,
            "the node counts {counted} bytes of a tenant whose open took {took}"
        );
    });
}

/// M6-R7: a load that has ended, its tenant not yet published, is still
/// counted by a sweep that runs then.
#[test]
fn a_load_not_yet_published_is_still_counted() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        written(&first, TENANTS[0], 5_000).await;
        first.shutdown().await;
        drop(first);
        let tenant = TenantId::new(TENANTS[0]).unwrap();

        let node = node(&coordinator, &blobs, Some(1));
        let hold = node.holding_publishing();
        let before = settled(Some(LEFT_OF_7_000_ROWS)).await;
        let opening = tokio::spawn({
            let node = node.clone();
            async move { drop(node.tenant(&tenant).await.unwrap()) }
        });
        let reached = async {
            while hold.reached() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), reached)
            .await
            .expect("the load never ended");
        let took = u64::try_from(settled_after_an_open().await - before).unwrap();
        node.sweep_now().await;
        assert_eq!(node.resident(), 0, "not yet published");
        let over = node.over_budget();
        assert!(
            over.abs_diff(took) < 500_000,
            "the sweep counts {over} bytes of a load that took {took}"
        );
        hold.release();
        opening.await.unwrap();
    });
}

/// M6-R2b: what is published of a tenant's charge follows its deletes, which
/// change no segment.
#[test]
fn what_is_published_of_a_charge_follows_deletes() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        written(&first, TENANTS[0], 2_000).await;
        first.shutdown().await;
        drop(first);

        let writing = node(&coordinator, &blobs, None);
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let writer = writing.tenant(&tenant).await.unwrap();
        let partition = writer.writer().partition();
        let before = partition.figures().charge;
        let deletes = (0..1_500u128).map(|n| Mutation::Delete {
            collection: CollectionName::new("notes").unwrap(),
            id: ObjectId(uuid::Uuid::from_u128(n + 1)),
            only_if_version: None,
        });
        writer.write(deletes.collect::<Vec<_>>()).await.unwrap();
        let after = partition.figures().charge;
        assert!(
            after < before,
            "{before} bytes published as charged, {after} once deleted from"
        );
        assert_eq!(after, partition.read(|state| state.charge()));
    });
}

/// `count` rows from `from` on, each with words no other has.
fn rows(from: u128, count: u128) -> Vec<Mutation> {
    (from..from + count)
        .map(|n| {
            let words: Vec<String> = (0..30).map(|word| format!("w{}", n * 30 + word)).collect();
            Mutation::Upsert {
                collection: CollectionName::new("notes").unwrap(),
                id: ObjectId(uuid::Uuid::from_u128(n + 1)),
                properties: json!({ "title": words.join(" ") })
                    .as_object()
                    .unwrap()
                    .clone(),
                vector: Some(vec![1.0, n as f32]),
                only_if_version: None,
            }
        })
        .collect()
}

/// The share of segments a merge replaces goes with them.
#[test]
fn a_merge_gives_back_the_share_of_the_segments_it_replaces() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        written(&first, TENANTS[0], 2_000).await;
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let writer = first.tenant(&tenant).await.unwrap();
        for from in [2_000, 4_000] {
            writer.write(rows(from, 2_000)).await.unwrap();
            writer.flush().await.unwrap();
        }
        drop(writer);
        first.shutdown().await;
        drop(first);

        let merging = node(&coordinator, &blobs, None);
        let writer = merging.tenant(&tenant).await.unwrap();
        let opened = merging.resident();
        writer.write(rows(6_000, 2_000)).await.unwrap();
        writer.flush().await.unwrap();
        writer.writer().merge().await.unwrap();
        assert_eq!(
            writer.writer().partition().read(|s| s.segments().count()),
            1
        );
        let merged = merging.resident();
        assert!(
            merged < opened / 2,
            "{opened} bytes counted of the segments opened, {merged} once merged away"
        );
    });
}

/// A copy catching up onto a checkpoint keeps the share of the segments it
/// already holds.
#[test]
fn a_copy_catching_up_keeps_the_share_of_what_it_holds() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        written(&first, TENANTS[0], 20_000).await;
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let writer = first.tenant(&tenant).await.unwrap();

        let reading = node(&coordinator, &blobs, None);
        let before = settled(None).await;
        drop(reading.reader(&tenant, Freshness::Eventual).await.unwrap());
        let took = usize::try_from(settled_after_an_open().await - before).unwrap();
        let opened = reading.resident();
        assert!(
            opened.abs_diff(took) < 500_000,
            "the node counts {opened} bytes of a copy whose open took {took}"
        );
        // Twice: what is charged again with each checkpoint followed shows as
        // growth.
        for round in 0..2 {
            writer.write(vec![one_of(round)]).await.unwrap();
            writer.flush().await.unwrap();
            drop(reading.reader(&tenant, Freshness::Strong).await.unwrap());
            let caught_up = reading.resident();
            assert!(
                caught_up.abs_diff(opened) < 100_000,
                "{opened} bytes counted of the copy, {caught_up} once caught up"
            );
        }
    });
}

/// A restore keeps the share of the segments it takes from what is held.
#[test]
fn a_restore_keeps_the_share_of_what_it_reuses() {
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let blobs = Watched::new();
        let first = node(&coordinator, &blobs, None);
        written(&first, TENANTS[0], 20_000).await;
        first.shutdown().await;
        drop(first);

        let restoring = node(&coordinator, &blobs, None);
        let tenant = TenantId::new(TENANTS[0]).unwrap();
        let (writer, counted, took) =
            measured_open(&restoring, &tenant, Some(LEFT_OF_20_000_ROWS)).await;
        assert!(
            counted.abs_diff(took) < 500_000,
            "the node counts {counted} bytes of a tenant whose open took {took}"
        );
        let at = writer.flush().await.unwrap();
        let opened = restoring.resident();
        writer.write(vec![one()]).await.unwrap();
        drop(writer);
        restoring
            .restore(&tenant, Point::Position(at), RequestId::generate())
            .await
            .unwrap();
        let restored = restoring.resident();
        assert!(
            restored.abs_diff(opened) < 100_000,
            "{opened} bytes counted as opened, {restored} once restored"
        );
    });
}

/// A restore that brings a dropped collection back has the indexes of the
/// segments it reuses built again, and they are counted as they are held, by
/// the writer and by a copy from the first time it catches up: once each,
/// whether or not the segment holds a collection that stayed.
#[test]
fn what_a_restore_indexes_again_is_counted() {
    alone(async {
        // What is dropped, and whether a second collection shares the segment.
        for (dropped, shared) in [("notes", false), ("notes", true), ("other", true)] {
            indexed_again(dropped, shared).await;
        }
    });
}

async fn indexed_again(dropped: &str, shared: bool) {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
    let blobs = Watched::new();
    let first = node(&coordinator, &blobs, None);
    let writer = logged(&first, TENANTS[0], 5_000).await;
    if shared {
        writer
            .write(vec![schema("other"), one_in("other")])
            .await
            .unwrap();
    }
    writer.flush().await.unwrap();
    drop(writer);
    first.shutdown().await;
    drop(first);
    let tenant = TenantId::new(TENANTS[0]).unwrap();
    let first = node(&coordinator, &blobs, None);
    let writer = first.tenant(&tenant).await.unwrap();
    let at = writer.flush().await.unwrap();
    let held = first.resident();
    let name = CollectionName::new(dropped).unwrap();
    writer
        .write(vec![Mutation::DropCollection(name)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    drop(writer);
    first.shutdown().await;
    drop(first);

    let writing = node(&coordinator, &blobs, None);
    drop(writing.tenant(&tenant).await.unwrap());
    let reading = node(&coordinator, &blobs, None);
    drop(reading.reader(&tenant, Freshness::Eventual).await.unwrap());
    writing
        .restore(&tenant, Point::Position(at), RequestId::generate())
        .await
        .unwrap();
    let writer = writing.tenant(&tenant).await.unwrap();
    let restored = writing.resident();
    drop(reading.reader(&tenant, Freshness::Strong).await.unwrap());
    let first_caught_up = reading.resident();
    // And past the next checkpoint, which builds nothing again.
    writer
        .write(vec![schema("third"), one_in("third")])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    drop(reading.reader(&tenant, Freshness::Strong).await.unwrap());
    let caught_up = reading.resident();
    // Where the segment held another collection, what its file takes beyond
    // its reckoning is left out, until it is next loaded.
    let off = if shared { 1_500_000 } else { 50_000 };
    for (who, counted) in [
        ("the writer", restored),
        ("the copy", first_caught_up),
        ("the copy past a checkpoint", caught_up),
    ] {
        assert!(
            counted.abs_diff(held) < off,
            "{dropped} dropped, shared {shared}: {held} bytes counted before, \
             {counted} by {who} after the restore"
        );
    }
}

/// How far a tenant is taken before it is measured.
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
enum Taken {
    /// Opened: three segments, each read from the store.
    Opened,
    /// A fourth flushed and all four merged: one segment, built here.
    Merged,
    /// That one segment, read back by another node.
    MergedReadBack,
    /// Rows written and flushed once more: the merged segment and a small
    /// one, both built here.
    Flushed,
    /// Those two, read back by another node.
    FlushedReadBack,
}

/// Rows of each write below.
const LOT: u128 = 5_000;

/// Straight to stderr, which the test harness does not capture: the figures
/// of a run that passes are the point of it.
fn figure(line: String) {
    use std::io::Write as _;
    writeln!(std::io::stderr(), "CHARGE {line}").unwrap();
}

/// Wait until no merge, flush or freeing is under way, and say what is left.
async fn quiet(node: &Node, at: &str) {
    let began = Instant::now();
    loop {
        let builds = node.merge_builds();
        let waited_on = [
            builds.under_way(),
            builds.draining(),
            builds.abandoned(),
            builds.flush_build_bytes(),
            node.freeing(),
            node.merges().waiting_to_commit,
        ];
        if waited_on == [0; 6] {
            break;
        }
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "{at}: not quiet after a minute: {waited_on:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    figure(format!(
        "{at}: waited {:?} for merge builds, draining, abandoned, flush builds, freeing and \
         commits all at 0; loading {:?}",
        began.elapsed(),
        node.loading()
    ));
}

async fn written_lot(writer: &Tenant, from: u128) {
    for start in (from..from + LOT).step_by(1_000) {
        writer.write(rows(start, 1_000)).await.unwrap();
    }
}

fn segment_rows(writer: &Tenant) -> Vec<u64> {
    writer.read(|state| state.segments().map(|segment| segment.rows).collect())
}

/// What the node counts of one tenant taken to `taken`, beside what the
/// process gives back when the node holding it goes. The store and the
/// coordinator outlive the node, so what they hold is in neither.
async fn measured(taken: Taken) {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
    let blobs = Watched::new();
    let first = node(&coordinator, &blobs, None);
    let tenant = TenantId::new(TENANTS[0]).unwrap();
    let writer = logged(&first, TENANTS[0], LOT).await;
    writer.flush().await.unwrap();
    for from in [LOT, 2 * LOT] {
        written_lot(&writer, from).await;
        writer.flush().await.unwrap();
    }
    drop(writer);
    first.shutdown().await;
    drop(first);

    let mut holding = node(&coordinator, &blobs, None);
    let mut writer = holding.tenant(&tenant).await.unwrap();
    let mut rows_written = 3 * LOT;
    assert_eq!(segment_rows(&writer).len(), 3);

    if taken >= Taken::Merged {
        written_lot(&writer, rows_written).await;
        rows_written += LOT;
        writer.flush().await.unwrap();
        quiet(&holding, "after the fourth flush").await;
        // A merge the node began of itself leaves nothing for this one.
        writer.writer().merge().await.unwrap();
        quiet(&holding, "after the merge").await;
        let out = segment_rows(&writer);
        figure(format!("{taken:?}: merge took 4 segments to {out:?}"));
        assert_eq!(out.len(), 1);
    }
    if taken == Taken::MergedReadBack {
        drop(writer);
        holding.shutdown().await;
        drop(holding);
        holding = node(&coordinator, &blobs, None);
        writer = holding.tenant(&tenant).await.unwrap();
        assert_eq!(segment_rows(&writer).len(), 1);
    }
    if taken >= Taken::Flushed {
        written_lot(&writer, rows_written).await;
        rows_written += LOT;
        let unflushed = writer.writer().partition().read(|state| state.figures());
        figure(format!(
            "{taken:?}, before the last flush: reckoned {} of which memtable {}, charge {}",
            unflushed.resident, unflushed.unflushed_bytes, unflushed.charge
        ));
        writer.flush().await.unwrap();
        quiet(&holding, "after the last flush").await;
        assert_eq!(segment_rows(&writer).len(), 2);
    }
    if taken == Taken::FlushedReadBack {
        drop(writer);
        holding.shutdown().await;
        drop(holding);
        holding = node(&coordinator, &blobs, None);
        writer = holding.tenant(&tenant).await.unwrap();
        assert_eq!(segment_rows(&writer).len(), 2);
    }

    let notes = CollectionName::new("notes").unwrap();
    for n in 0..rows_written {
        let id = ObjectId(uuid::Uuid::from_u128(n + 1));
        assert!(
            writer.read(|state| state.get(&notes, id).is_some()),
            "{taken:?}: row {n} is not there"
        );
    }
    quiet(&holding, "before measuring").await;
    let figures = writer.writer().partition().read(|state| state.figures());
    let segments = segment_rows(&writer);
    holding.sweep_now().await;
    let counted = holding.resident();
    let with = settled(None).await;
    drop(writer);
    holding.shutdown().await;
    drop(holding);
    let held = with - settled(None).await;
    figure(format!(
        "{taken:?}: segments {segments:?}; held {held}; counted {counted}; reckoned {} of which \
         memtable {}; charge {}",
        figures.resident, figures.unflushed_bytes, figures.charge
    ));
}

/// A measurement, not a rule (DW-1250): what the node counts of a tenant
/// once it has flushed and merged, beside what it holds.
#[test]
fn measure_what_a_built_segment_holds_and_is_counted_at() {
    // A node with no tenant, for what a node holds of itself.
    alone(async {
        let coordinator: Arc<dyn Coordinator> =
            Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let empty = node(&coordinator, &Watched::new(), None);
        let with = settled(None).await;
        empty.shutdown().await;
        drop(empty);
        let held = with - settled(None).await;
        figure(format!("a node with no tenant: held {held}"));
    });
    for taken in [
        Taken::Opened,
        Taken::Merged,
        Taken::MergedReadBack,
        Taken::Flushed,
        Taken::FlushedReadBack,
    ] {
        alone(measured(taken));
    }
}

/// A measurement, not a rule: what booking a build costs a merge and a flush,
/// in time and in the most held, and what it counts.
#[test]
fn cost_of_booking_a_build() {
    // One case a process, so that none is given another's heap: `CASE` is
    // "<Flush|Merge|Two> <Notes|Passages> <lot> <Plain|Booked> <run>".
    let case = std::env::var("CASE").expect("CASE");
    let [kind, shape, lot, mode, run] = case.split(' ').collect::<Vec<_>>()[..] else {
        panic!("not a case: {case}");
    };
    let shape = match shape {
        "Notes" => Shape::Notes,
        "Passages" => Shape::Passages,
        _ => panic!("not a shape: {case}"),
    };
    let mode = match mode {
        "Plain" => Mode::Plain,
        "Booked" => Mode::Booked,
        _ => panic!("not a mode: {case}"),
    };
    let (lot, run): (u128, usize) = (lot.parse().unwrap(), run.parse().unwrap());
    allocator_settings();
    alone(async {
        match kind {
            "Two" => two_merges(shape, lot, mode, run).await,
            "Flush" | "Merge" => {
                let built = if kind == "Flush" {
                    Built::ByFlush
                } else {
                    Built::ByMerge
                };
                let global = cost(shape, lot, built, mode, run).await;
                if mode == Mode::Booked {
                    assert!(
                        global < CAUGHT_FROM,
                        "{case}: {global} bytes given to the global pool"
                    );
                }
            }
            _ => panic!("not a kind: {case}"),
        }
    });
}

/// The page faults and the CPU time, in clock ticks, of the process so far.
fn spent() -> (u64, u64) {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // The fields after the command's name, which may hold spaces.
    let after = stat.rsplit(')').next().unwrap_or_default();
    let fields: Vec<u64> = after
        .split_whitespace()
        .map(|field| field.parse().unwrap_or(0))
        .collect();
    let at = |n: usize| fields.get(n).copied().unwrap_or(0);
    (at(7), at(11) + at(12))
}

/// This much given to the global pool's threads by a booked build is a
/// parallel part gone astray.
const CAUGHT_FROM: isize = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mode {
    /// As it is today.
    Plain,
    /// The build's allocations booked.
    Booked,
    /// Booked, with the planted break.
    Broken,
    /// The merge that sets a flush up booked, and the flush not.
    SetupOnly,
    /// The flush booked, and the merge that set it up not.
    FlushOnly,
}

/// The rows measured: those the counts were first taken of, or rows shaped as
/// the step-3 bench's, a passage of a hundred words and a vector of 768.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Shape {
    Notes,
    Passages,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Built {
    /// Four segments of a lot each, merged into one.
    ByMerge,
    /// A lot flushed beside the segment those four were merged into.
    ByFlush,
}

/// A generator of figures that are the same every run (splitmix64).
fn mixed(seed: u64) -> u64 {
    let mut x = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn passages(from: u128, count: u128) -> Vec<Mutation> {
    (from..from + count)
        .map(|n| {
            let seed = n as u64 * 1_000;
            let words: Vec<String> = (0..100)
                .map(|word| format!("w{}", mixed(seed + word) % 30_000))
                .collect();
            let vector = (0..768)
                .map(|at| (mixed(!(n as u64 * 1_000 + at)) % 2_000) as f32 / 1_000.0 - 1.0)
                .collect();
            Mutation::Upsert {
                collection: CollectionName::new("notes").unwrap(),
                id: ObjectId(uuid::Uuid::from_u128(n + 1)),
                properties:
                    json!({ "text": words.join(" "), "n": n as u64, "bucket": n as u64 % 100 })
                        .as_object()
                        .unwrap()
                        .clone(),
                vector: Some(vector),
                only_if_version: None,
            }
        })
        .collect()
}

fn shaped(shape: Shape) -> Mutation {
    if shape == Shape::Notes {
        return schema("notes");
    }
    Mutation::CreateCollection(Box::new(Collection {
        name: CollectionName::new("notes").unwrap(),
        properties: vec![
            Property::new("text", DataType::Text).searchable(),
            Property::new("n", DataType::Int),
            Property::new("bucket", DataType::Int),
        ],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "stand-in".into(),
            dimensions: 768,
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

/// Write the lot numbered `at` and flush it, by the writer itself, so that the
/// node begins nothing of its own.
async fn lot_flushed(writer: &Tenant, shape: Shape, lot: u128, at: u128) {
    written_shaped(writer, shape, lot, at).await;
    writer.writer().flush().await.unwrap();
}

async fn written_shaped(writer: &Tenant, shape: Shape, lot: u128, at: u128) {
    for start in (at * lot..(at + 1) * lot).step_by(1_000) {
        let batch = match shape {
            Shape::Notes => rows(start, 1_000),
            Shape::Passages => passages(start, 1_000),
        };
        writer.write(batch).await.unwrap();
    }
}

/// A node that flushes only when a test asks it to.
fn unflushing(coordinator: &Arc<dyn Coordinator>, blobs: &Arc<Watched>) -> Node {
    Node::new(
        coordinator.clone(),
        blobs.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            lease: Duration::from_secs(30),
            flush_rows: usize::MAX,
            tenant_idle: Duration::from_secs(3600),
            churn_window: Duration::from_secs(5),
            ..Settings::new(NodeId::generate("node"))
        },
    )
}

async fn cost(shape: Shape, lot: u128, built: Built, mode: Mode, run: usize) -> isize {
    use vellev_storage::measure;
    measure::BOOK.store(false, Ordering::SeqCst);
    measure::BREAK.store(false, Ordering::SeqCst);
    measure::on_global_threads(|| ON_GLOBAL.set(true));
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
    let blobs = Watched::new();
    let first = unflushing(&coordinator, &blobs);
    let tenant = TenantId::new(TENANTS[0]).unwrap();
    first.create_tenant(&tenant).await.unwrap();
    let writer = first.tenant(&tenant).await.unwrap();
    writer.write(vec![shaped(shape)]).await.unwrap();
    for at in 0..3 {
        lot_flushed(&writer, shape, lot, at).await;
    }
    drop(writer);
    first.shutdown().await;
    drop(first);

    let holding = unflushing(&coordinator, &blobs);
    let writer = holding.tenant(&tenant).await.unwrap();
    lot_flushed(&writer, shape, lot, 3).await;
    quiet(&holding, "after the fourth flush").await;
    assert_eq!(segment_rows(&writer).len(), 4);
    if built == Built::ByFlush {
        // Booked as the flush measured is, so that what is counted of the
        // tenant afterwards has the merged segment's charge too.
        if matches!(mode, Mode::Booked | Mode::SetupOnly) {
            measure::BOOK.store(true, Ordering::SeqCst);
            let account = vellev_storage::account::Account::new();
            account.of(writer.writer().merge()).await.unwrap();
            measure::BOOK.store(false, Ordering::SeqCst);
        } else {
            writer.writer().merge().await.unwrap();
        }
        quiet(&holding, "after the merge not measured").await;
        written_shaped(&writer, shape, lot, 4).await;
    }

    measure::taken();
    let before = settled(None).await;
    PEAK.store(HELD.load(Ordering::SeqCst), Ordering::SeqCst);
    let booked = !matches!(mode, Mode::Plain | Mode::SetupOnly);
    measure::BOOK.store(booked, Ordering::SeqCst);
    measure::BREAK.store(mode == Mode::Broken, Ordering::SeqCst);
    GLOBAL.store(0, Ordering::SeqCst);
    let account = vellev_storage::account::Account::new();
    let rss_before = rss_from_here();
    let (faults, ticks) = spent();
    let began = Instant::now();
    let measured = async {
        match built {
            Built::ByMerge => assert!(writer.writer().merge().await.unwrap().is_some()),
            Built::ByFlush => {
                writer.writer().flush().await.unwrap();
            }
        }
    };
    match mode {
        Mode::Plain | Mode::SetupOnly => measured.await,
        // Everything the merge or flush does is booked, up to its charge.
        Mode::Booked | Mode::Broken | Mode::FlushOnly => account.of(measured).await,
    }
    let wall = began.elapsed();
    let (faults, ticks) = (spent().0 - faults, spent().1 - ticks);
    quiet(&holding, "after what is measured").await;
    let (rss_peak, rss_after) = (status_kb("VmHWM:"), status_kb("VmRSS:"));
    let peak = PEAK.load(Ordering::SeqCst);
    let costs = measure::taken();
    let global = GLOBAL.load(Ordering::SeqCst);
    measure::BOOK.store(false, Ordering::SeqCst);
    measure::BREAK.store(false, Ordering::SeqCst);
    let uncharged = writer.read(|state| state.uncharged_share());
    let segments = segment_rows(&writer);

    holding.sweep_now().await;
    let counted = holding.resident();
    let with = settled(None).await;
    drop(writer);
    holding.shutdown().await;
    drop(holding);
    let held = with - settled(None).await;

    let [cost] = costs[..] else {
        panic!("one segment was to be built, not {costs:?}");
    };
    let rise = peak - before;
    let peak = peak - BEGAN.load(Ordering::Relaxed);
    figure(format!(
        "BOOK {shape:?} lot {lot} {built:?} {mode:?} run {run}: rows {}; build_us {}; wall_ms {}; \
         peak_rise {rise}; peak {peak}; held {held}; counted {counted}; charged {}; \
         uncharged_share {uncharged}; global {global}; segments {segments:?}; faults {faults}; \
         cpu_ticks {ticks}; rss_kb_before {rss_before}; rss_kb_peak {rss_peak}; \
         rss_kb_after {rss_after}",
        cost.rows,
        cost.build.as_micros(),
        wall.as_millis(),
        cost.charged,
    ));
    global
}

/// A field of `/proc/self/status` given in kB.
fn status_kb(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(field))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|kb| kb.parse().ok())
        .unwrap()
}

/// Start the kernel's record of the most resident afresh, and say what is
/// resident now.
fn rss_from_here() -> u64 {
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    status_kb("VmRSS:")
}

/// Two tenants of four segments each on one node, merged at once.
async fn two_merges(shape: Shape, lot: u128, mode: Mode, run: usize) {
    use vellev_storage::measure;
    measure::BOOK.store(false, Ordering::SeqCst);
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
    let blobs = Watched::new();
    let first = unflushing(&coordinator, &blobs);
    let tenants: Vec<TenantId> = TENANTS[..2]
        .iter()
        .map(|name| TenantId::new(*name).unwrap())
        .collect();
    for tenant in &tenants {
        first.create_tenant(tenant).await.unwrap();
        let writer = first.tenant(tenant).await.unwrap();
        writer.write(vec![shaped(shape)]).await.unwrap();
        for at in 0..3 {
            lot_flushed(&writer, shape, lot, at).await;
        }
    }
    first.shutdown().await;
    drop(first);

    let holding = unflushing(&coordinator, &blobs);
    let mut writers = Vec::new();
    for tenant in &tenants {
        let writer = holding.tenant(tenant).await.unwrap();
        lot_flushed(&writer, shape, lot, 3).await;
        writers.push(writer);
    }
    quiet(&holding, "after the fourth flushes").await;

    measure::taken();
    let before = settled(None).await;
    PEAK.store(HELD.load(Ordering::SeqCst), Ordering::SeqCst);
    measure::BOOK.store(mode == Mode::Booked, Ordering::SeqCst);
    let accounts = [
        vellev_storage::account::Account::new(),
        vellev_storage::account::Account::new(),
    ];
    let rss_before = rss_from_here();
    let (faults, ticks) = spent();
    let began = Instant::now();
    let one = async {
        let merge = writers[0].writer().merge();
        let done = match mode {
            Mode::Booked => accounts[0].of(merge).await,
            _ => merge.await,
        };
        assert!(done.unwrap().is_some());
    };
    let other = async {
        let merge = writers[1].writer().merge();
        let done = match mode {
            Mode::Booked => accounts[1].of(merge).await,
            _ => merge.await,
        };
        assert!(done.unwrap().is_some());
    };
    tokio::join!(one, other);
    let wall = began.elapsed();
    let (faults, ticks) = (spent().0 - faults, spent().1 - ticks);
    quiet(&holding, "after the two merges").await;
    let (rss_peak, rss_after) = (status_kb("VmHWM:"), status_kb("VmRSS:"));
    let rise = PEAK.load(Ordering::SeqCst) - before;
    let costs = measure::taken();
    measure::BOOK.store(false, Ordering::SeqCst);
    assert_eq!(costs.len(), 2, "two segments were to be built: {costs:?}");

    holding.sweep_now().await;
    let counted = holding.resident();
    let with = settled(None).await;
    drop(writers);
    holding.shutdown().await;
    drop(holding);
    let held = with - settled(None).await;
    figure(format!(
        "TWO {shape:?} lot {lot} {mode:?} run {run}: build_us {} {}; wall_ms {}; peak_rise {rise}; \
         held {held}; counted {counted}; faults {faults}; cpu_ticks {ticks}; \
         rss_kb_before {rss_before}; rss_kb_peak {rss_peak}; rss_kb_after {rss_after}",
        costs[0].build.as_micros(),
        costs[1].build.as_micros(),
        wall.as_millis(),
    ));
}

/// What jemalloc says it runs with.
fn allocator_settings() {
    fn read<T: Copy + Default>(name: &std::ffi::CStr) -> T {
        let mut value = T::default();
        let mut size = std::mem::size_of::<T>();
        // SAFETY: each name read here is of the type asked for.
        let failed = unsafe {
            tikv_jemalloc_sys::mallctl(
                name.as_ptr(),
                std::ptr::addr_of_mut!(value).cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        };
        assert_eq!(failed, 0, "{name:?}");
        value
    }
    // Linked is not enough: 4 MiB this thread allocates must show in what
    // jemalloc says this thread has ever allocated, as the node's own check.
    const PROBE: u64 = 4 * 1024 * 1024;
    let ever = read::<u64>(c"thread.allocated");
    let probe = std::hint::black_box(vec![1u8; PROBE as usize]);
    let grew = read::<u64>(c"thread.allocated") - ever;
    drop(probe);
    assert!(
        grew >= PROBE,
        "jemalloc is not the process's allocator: {grew}"
    );
    figure(format!(
        "JEMALLOC is the process's allocator: {PROBE} bytes allocated moved thread.allocated by {grew}"
    ));
    let version: usize = read(c"version");
    // SAFETY: `version` is a static C string.
    let version = unsafe { std::ffi::CStr::from_ptr(version as *const std::ffi::c_char) };
    figure(format!(
        "JEMALLOC {version:?}; opt.background_thread {}; background_thread {}; opt.narenas {}; \
         opt.dirty_decay_ms {}; opt.muzzy_decay_ms {}; opt.tcache {}",
        read::<u8>(c"opt.background_thread"),
        read::<u8>(c"background_thread"),
        read::<u32>(c"opt.narenas"),
        read::<isize>(c"opt.dirty_decay_ms"),
        read::<isize>(c"opt.muzzy_decay_ms"),
        read::<u8>(c"opt.tcache"),
    ));
}
