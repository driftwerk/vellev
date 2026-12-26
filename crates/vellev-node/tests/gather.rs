//! M4-G5: a merge's gather holds up nothing else on a node, however few the
//! async threads and whatever waits on the tenant meanwhile: the copy is on
//! the blocking pool, and holds no lock (node memory note, M4). A test
//! binary of its own, its marks being in milliseconds.
//!
//! And DW-1054: nor does a commit that waits for a search to let go of the
//! tenant's state, or a read queued behind that commit.
//!
//! Each rule is a plain test on a runtime of its own, watched from outside
//! it: what the rules guard against is that runtime stalled, when neither
//! its timers nor a timeout in it would ever fire.

use std::io::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, Settings, Tenant};
use vellev_storage::blobs::{Blobs, CachedBlobs, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator};
use vellev_storage::{Holding, Mutation, Query, State};

/// Notes written between flushes: as many as a flush is made at.
const NOTES: u128 = 10;
/// The node's lease, and how often it is renewed: a third of it.
const LEASE: Duration = Duration::from_millis(900);
const RENEWED_EVERY: Duration = Duration::from_millis(300);
/// How long a gather is held, and what goes on is watched for.
const WATCHED: Duration = Duration::from_secs(2);
/// The timer that goes on, and how long it may take to fire at most.
const TIMER: Duration = Duration::from_millis(50);
const FIRES_WITHIN: Duration = Duration::from_millis(250);
/// How many times over, at most, what goes on is watched for while one
/// gather is held: again only after a watch in which the machine itself was
/// late (DW-1002).
const WATCHES: usize = 3;
/// The longest a thread outside the runtime, sleeping as long as the timer
/// does, may go between wakings before the machine is taken to have stalled
/// for long enough to make the timer late.
const MACHINE_STALLED: Duration = FIRES_WITHIN.saturating_sub(TIMER);

/// One rule at a time: each has its marks in milliseconds.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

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

/// Wait until `holds`, at most `limit`.
fn until(limit: Duration, what: &str, holds: impl Fn() -> bool) {
    let by = Instant::now() + limit;
    while !holds() {
        assert!(Instant::now() < by, "{what} within {limit:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The longest gap among `marks` and the ends of the time they were taken
/// over, from `from` to `to`.
fn longest_gap(from: Instant, marks: &[Instant], to: Instant) -> Duration {
    let mut longest = Duration::ZERO;
    let mut last = from;
    for mark in marks.iter().chain([&to]) {
        longest = longest.max(mark.duration_since(last));
        last = *mark;
    }
    longest
}

/// The longest gaps of one watch.
#[derive(Debug)]
struct Watch {
    /// Between firings of the timer on the runtime.
    timer: Duration,
    /// Between renewals of the other tenant's lease.
    renewal: Duration,
    /// Between wakings of a thread outside the runtime that sleeps as long
    /// as the timer does. Long where the machine stalled; short does not
    /// show that it did not.
    outside: Duration,
}

/// Watch for [`WATCHED`] how `other`'s lease is renewed and how the timer
/// that notes its firings in `fired` goes on.
fn watched(other: &Tenant, fired: &Mutex<Vec<Instant>>) -> Watch {
    let from = Instant::now();
    let outside = std::thread::spawn(move || {
        let mut marks = Vec::new();
        while from.elapsed() < WATCHED {
            std::thread::sleep(TIMER);
            marks.push(Instant::now());
        }
        marks
    });
    let mut renewed = Vec::new();
    let mut until_now = other.held_until();
    while from.elapsed() < WATCHED {
        let held_until = other.held_until();
        if held_until != until_now {
            until_now = held_until;
            renewed.push(Instant::now());
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    let to = Instant::now();
    let outside = outside.join().unwrap();
    // The thread outside may have woken once past `to`.
    let outside_to = outside.last().map_or(to, |last| to.max(*last));
    let mut fired = fired.lock().unwrap().clone();
    fired.retain(|mark| (from..=to).contains(mark));
    Watch {
        timer: longest_gap(from, &fired, to),
        renewal: longest_gap(from, &renewed, to),
        outside: longest_gap(from, &outside, outside_to),
    }
}

/// With a tenant's merge held part way through its gather, and a commit and
/// reads of that tenant under way, a timer on another task and another
/// tenant's renewals go on as if nothing else were: on a runtime of
/// `workers` threads, which the copy, were it on one of them, would take
/// one of, and reads on another once the commit waits for the lock.
fn nothing_waits_on_a_gather_on(workers: usize) {
    let _alone = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(|held| held.into_inner());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap();
    let node = runtime.block_on(async {
        let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
        let settings = Settings {
            warm: None,
            flush_rows: NOTES as usize,
            lease: LEASE,
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Arc::new(Node::new(coordinator, blobs, embedders, settings))
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::GatheringUntilLetGo));
    let (merging, other) = runtime.block_on(async {
        node.create_tenant(&tenant("merging")).await.unwrap();
        node.create_tenant(&tenant("other")).await.unwrap();
        let merging = node.tenant(&tenant("merging")).await.unwrap();
        let other = node.tenant(&tenant("other")).await.unwrap();
        merging.write(vec![notes()]).await.unwrap();
        (merging, other)
    });
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        runtime.block_on(merging.write(batch)).unwrap();
        until(
            Duration::from_secs(30),
            "the node flushed the tenant",
            || flush == 3 || merging.read(State::unflushed) == 0,
        );
    }
    until(Duration::from_secs(30), "a gather came to be held", || {
        builds.held() == 1
    });

    let fired = Arc::new(Mutex::new(Vec::new()));
    let firing = runtime.spawn({
        let fired = fired.clone();
        async move {
            loop {
                tokio::time::sleep(TIMER).await;
                fired.lock().unwrap().push(Instant::now());
            }
        }
    });
    let written = Arc::new(AtomicBool::new(false));
    let writing = runtime.spawn({
        let (merging, written) = (merging.clone(), written.clone());
        async move {
            merging.write(vec![note(1_000)]).await.unwrap();
            written.store(true, Ordering::SeqCst);
        }
    });
    // As a read of a tenant's schema does, on an async thread.
    let reading = runtime.spawn({
        let merging = merging.clone();
        async move {
            loop {
                merging.read(State::unflushed);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    });

    let mut late = Vec::new();
    let mut went_on = false;
    for _ in 0..WATCHES {
        let watch = watched(&other, &fired);
        if watch.timer <= FIRES_WITHIN && watch.renewal <= RENEWED_EVERY + FIRES_WITHIN {
            went_on = true;
            break;
        }
        // Past the harness's capture, so that a watch made again is seen in
        // the log of a run that passes.
        let _ = writeln!(std::io::stderr(), "late on {workers} workers: {watch:?}");
        let stalled = watch.outside > MACHINE_STALLED;
        late.push(watch);
        if !stalled {
            break;
        }
    }
    let committed = written.load(Ordering::SeqCst);
    let held = builds.held();
    // Let go before anything is said of it: nothing else ends it, and the
    // runtime is not dropped before it is.
    builds.hold(None);

    firing.abort();
    reading.abort();
    assert_eq!(held, 1, "the gather was held throughout");
    assert!(
        went_on,
        "on {workers} workers, a {TIMER:?} timer or another tenant's lease was late \
         while a gather was held: {late:#?}"
    );
    assert!(committed, "the commit went through, on {workers} workers");
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(30), writing)
            .await
            .unwrap()
            .unwrap();
    });
    drop((merging, other, node));
    runtime.shutdown_timeout(Duration::from_secs(30));
}

/// The rule on `workers`, on a thread of its own, within two minutes: what
/// bounds all it waits for, the runtime's own timers among what it may stop.
fn within_two_minutes_on(workers: usize, held_to: fn(usize)) {
    let (ended, end) = std::sync::mpsc::channel();
    let rule = std::thread::spawn(move || {
        held_to(workers);
        ended.send(()).unwrap();
    });
    if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
        end.recv_timeout(Duration::from_secs(120))
    {
        panic!("the rule ended within two minutes on {workers} workers");
    }
    rule.join().unwrap();
}

/// M4-G5: on two workers, with a commit and reads of the tenant queued.
#[test]
fn a_gather_held_on_two_workers_holds_up_no_timer_and_no_lease() {
    within_two_minutes_on(2, nothing_waits_on_a_gather_on);
}

/// M4-G5: on one worker, which a copy on an async thread would take, with
/// no lock held and nothing else waiting.
#[test]
fn a_gather_held_on_one_worker_holds_up_no_timer_and_no_lease() {
    within_two_minutes_on(1, nothing_waits_on_a_gather_on);
}

/// How long the search of the rules below goes on for: the whole of a watch.
const SEARCHED: Duration = Duration::from_millis(2_500);
/// The reads and writes of the searched tenant that come while the commit
/// waits, and the threads the runtime may have off its own.
const REQUESTS: usize = 40;
const WRITES: u128 = 4;
const BLOCKING: usize = 8;

/// With a search of a tenant under way over vectors in a mapped file, a
/// flush of that tenant come to adopt its checkpoint, and a read of it on an
/// async thread queued behind that, a timer on another task and another
/// tenant's renewals go on: on a runtime of `workers` threads, which the
/// commit and the read, were they to wait where they are, would take.
fn nothing_waits_on_a_search_on(workers: usize) {
    let _alone = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(|held| held.into_inner());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .max_blocking_threads(BLOCKING)
        .enable_all()
        .build()
        .unwrap();
    let cache = tempfile::tempdir().unwrap();
    let node = runtime.block_on(async {
        let store = Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        let blobs: Arc<dyn Blobs> = Arc::new(CachedBlobs::new(store, cache.path()));
        let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
        let settings = Settings {
            warm: None,
            flush_rows: NOTES as usize,
            lease: LEASE,
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Arc::new(Node::new(coordinator, blobs, embedders, settings))
    });
    let builds = node.merge_builds().clone();
    let (searched, other) = runtime.block_on(async {
        node.create_tenant(&tenant("searched")).await.unwrap();
        node.create_tenant(&tenant("other")).await.unwrap();
        let searched = node.tenant(&tenant("searched")).await.unwrap();
        let other = node.tenant(&tenant("other")).await.unwrap();
        searched.write(vec![notes()]).await.unwrap();
        (searched, other)
    });
    // One segment to search, and then a flush held short of its commit.
    let batch = |from: u128| (from..from + NOTES).map(note).collect::<Vec<_>>();
    runtime.block_on(searched.write(batch(0))).unwrap();
    until(
        Duration::from_secs(30),
        "the node flushed the tenant",
        || searched.read(State::unflushed) == 0,
    );
    builds.hold(Some(Holding::FlushUntilStopped));
    runtime.block_on(searched.write(batch(NOTES))).unwrap();
    until(Duration::from_secs(30), "a flush came to be held", || {
        builds.held() == 1
    });

    let fired = Arc::new(Mutex::new(Vec::new()));
    let firing = runtime.spawn({
        let fired = fired.clone();
        async move {
            loop {
                tokio::time::sleep(TIMER).await;
                fired.lock().unwrap().push(Instant::now());
            }
        }
    });
    let (began, begin) = std::sync::mpsc::channel();
    let search = std::thread::spawn({
        let searched = searched.clone();
        move || {
            searched.read(|state| {
                let collection = CollectionName::new("notes").unwrap();
                assert!(
                    state.vector_may_read_disk(&collection, ObjectId(uuid::Uuid::from_u128(0))),
                    "the search is over a mapped file"
                );
                began.send(()).unwrap();
                let from = Instant::now();
                while from.elapsed() < SEARCHED {
                    let query = Query::nearest(&[1.0, 0.0], 5);
                    assert_eq!(state.search(&collection, &query).unwrap().len(), 5);
                }
                state.unflushed()
            })
        }
    });
    begin.recv().unwrap();
    let delay: u64 = std::env::var("VEL87_DELAY_MS").map_or(0, |v| v.parse().unwrap());
    let released = Instant::now();
    let queued = Arc::new(std::sync::OnceLock::<Instant>::new());
    let watching = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let watcher = std::thread::spawn({
        let (searched, queued, watching) = (searched.clone(), queued.clone(), watching.clone());
        let handle = runtime.handle().clone();
        move || {
            use futures::FutureExt as _;
            let _in = handle.enter();
            while watching.load(std::sync::atomic::Ordering::SeqCst) {
                if searched.partition().readable().now_or_never().is_none() {
                    let _ = queued.set(Instant::now());
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    });
    if delay == 0 {
        builds.hold(None);
    } else {
        let builds = builds.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(delay));
            builds.hold(None);
        });
    }
    // Requests of the tenant that come once the commit waits: reads, as a
    // fetch of one object is, and writes. More of them than the runtime has
    // threads to hand its work to, were each to wait on a thread.
    let reading: Vec<_> = (0..REQUESTS)
        .map(|_| {
            let node = node.clone();
            runtime.spawn(async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let searched = tenant("searched");
                let reader = node.reader(&searched, Freshness::Eventual);
                let value = reader.await.unwrap().read(State::unflushed);
                (value, Instant::now())
            })
        })
        .collect();
    let writing: Vec<_> = (0..WRITES)
        .map(|n| {
            let searched = searched.clone();
            runtime.spawn(async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                searched.write(vec![note(1_000 + n)]).await.unwrap();
            })
        })
        .collect();

    let watch = watched(&other, &fired);
    let unflushed_as_searched = search.join().unwrap();
    let search_ended = Instant::now();
    firing.abort();
    assert!(
        watch.timer <= FIRES_WITHIN && watch.renewal <= RENEWED_EVERY + FIRES_WITHIN,
        "on {workers} workers, a {TIMER:?} timer or another tenant's lease was late \
         while a commit waited for a search: {watch:#?}"
    );
    assert_eq!(
        unflushed_as_searched, NOTES as usize,
        "the commit waited for the search"
    );
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut seen = Vec::new();
            for read in reading {
                seen.push(read.await.unwrap());
            }
            watching.store(false, std::sync::atomic::Ordering::SeqCst);
            watcher.join().unwrap();
            let ms = |at: Instant| at.duration_since(released).as_secs_f64() * 1e3;
            let queued = queued.get().copied();
            let over: Vec<_> = seen.iter().filter(|(v, _)| *v > WRITES as usize).collect();
            let after = over
                .iter()
                .filter(|(_, at)| queued.is_some_and(|q| q <= *at))
                .count();
            eprintln!(
                "VEL87 workers={workers} delay={delay} commit_seen_waiting_ms={:?} \
                 search_ended_ms={:.1} reads={} over={} over_after_seen_waiting={after} \
                 over_before_seen_waiting={}",
                queued.map(ms),
                ms(search_ended),
                seen.len(),
                over.len(),
                over.len() - after
            );
            for (value, at) in &over {
                eprintln!(
                    "VEL87   read value={value} at_ms={:.1} commit_seen_waiting_by_then={}",
                    ms(*at),
                    queued.is_some_and(|q| q <= *at)
                );
            }
            for (value, _) in seen {
                // Behind the commit: the rows it took are out of memory,
                // and no more are there than were written since.
                assert!(value <= WRITES as usize);
            }
            for write in writing {
                write.await.unwrap();
            }
        })
        .await
        .unwrap();
    });
    drop((searched, other, node));
    runtime.shutdown_timeout(Duration::from_secs(30));
}

#[test]
fn a_commit_waiting_for_a_search_on_two_workers_holds_up_no_timer_and_no_lease() {
    within_two_minutes_on(2, nothing_waits_on_a_search_on);
}

#[test]
fn a_commit_waiting_for_a_search_on_one_worker_holds_up_no_timer_and_no_lease() {
    within_two_minutes_on(1, nothing_waits_on_a_search_on);
}
