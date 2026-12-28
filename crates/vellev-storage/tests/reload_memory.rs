//! DW-1052 scratch, not for main: what one tenant's reload holds, at its
//! peak above its start and at rest, with 16,384 and 4,096 rows' text
//! tokenized at once. All threads, at the allocator's real sizes.
//! Each reload is opened under an account of its own, as a node opens it.
//! Limits fixed before any run, on medians of six:
//! - if 4,096 saves under 60 MiB of the peak at 5 segments, the choice is
//!   looked at again;
//! - a load at 4,096 may be at most 10% slower than at 16,384.

mod common;

use std::alloc::{GlobalAlloc, Layout};
use std::sync::atomic::AtomicUsize;
use std::time::Instant;

use common::*;
use object_store::local::LocalFileSystem;
use tikv_jemallocator::{Jemalloc, usable_size};
use vellev_storage::account::Account;

struct Counting;
static NOW: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn added(size: usize) {
    let now = NOW.fetch_add(size, Ordering::SeqCst) + size;
    PEAK.fetch_max(now, Ordering::SeqCst);
}

// SAFETY: every call goes to jemalloc as it came.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let at = unsafe { Jemalloc.alloc(layout) };
        if !at.is_null() {
            added(unsafe { usable_size(at) });
        }
        at
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let at = unsafe { Jemalloc.alloc_zeroed(layout) };
        if !at.is_null() {
            added(unsafe { usable_size(at) });
        }
        at
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        NOW.fetch_sub(unsafe { usable_size(at) }, Ordering::SeqCst);
        unsafe { Jemalloc.dealloc(at, layout) }
    }

    unsafe fn realloc(&self, at: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let old = unsafe { usable_size(at) };
        let moved = unsafe { Jemalloc.realloc(at, layout, new_size) };
        if !moved.is_null() {
            added(unsafe { usable_size(moved) });
            NOW.fetch_sub(old, Ordering::SeqCst);
        }
        moved
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

const DIMENSIONS: usize = 768;
const CHUNKS: [usize; 2] = [16_384, 4_096];
const ROUNDS: usize = 6;

fn mib(bytes: usize) -> f64 {
    bytes as f64 / f64::from(1 << 20)
}

fn median(mut of: Vec<f64>) -> f64 {
    of.sort_by(f64::total_cmp);
    (of[(of.len() - 1) / 2] + of[of.len() / 2]) / 2.0
}

fn next(seed: &mut u64) -> u64 {
    *seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    *seed >> 33
}

fn docs() -> Collection {
    Collection {
        name: name("docs"),
        properties: vec![Property::new("body", DataType::Text).searchable()],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "m".into(),
            dimensions: DIMENSIONS as u32,
            query_prefix: None,
            document_prefix: None,
            properties: vec![],
        },
        distance: Distance::Cosine,
        bm25: Bm25::default(),
        access_rule: None,
        backup: true,
    }
}

/// One tenant on local disk with a cache over it, as a node has, flushed
/// into segments of `sizes` rows.
async fn written(sizes: &[usize]) -> (Cluster, tempfile::TempDir, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let local = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let disk = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir.path()));
    let mut cluster = Cluster::new().await;
    cluster.blobs = Arc::new(CachedBlobs::new(disk, cache.path()));
    let writer = cluster.writer().await;
    let create = Mutation::CreateCollection(Box::new(docs()));
    writer.commit(vec![create]).await.unwrap();

    let mut seed = 1u64;
    let texts: Vec<String> = (0..1000)
        .map(|_| {
            (0..110)
                .map(|_| format!("w{}", next(&mut seed) % 20_000))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    let mut row = 0;
    for &size in sizes {
        let mut left = size;
        while left > 0 {
            let batch = left.min(500);
            let commit = (0..batch)
                .map(|_| {
                    let body = &texts[row % texts.len()];
                    row += 1;
                    Mutation::Upsert {
                        collection: name("docs"),
                        id: ObjectId(uuid::Uuid::new_v4()),
                        properties: json!({ "body": body }).as_object().unwrap().clone(),
                        vector: Some(
                            (0..DIMENSIONS)
                                .map(|_| (next(&mut seed) % 1000) as f32 / 1000.0)
                                .collect(),
                        ),
                        only_if_version: None,
                    }
                })
                .collect();
            writer.commit(commit).await.unwrap();
            left -= batch;
        }
        writer.flush().await.unwrap();
    }
    (cluster, dir, cache)
}

struct Reload {
    peak: f64,
    rest: f64,
    seconds: f64,
}

async fn reload(cluster: &Cluster, at_once: usize, held_at_once: usize) -> Reload {
    vellev_storage::tokenize_at_once(at_once);
    let committed = cluster.committed().await;
    // Made before the first reading and dropped after the last, so its own
    // few KiB are in neither figure: it is there to say whose the work is,
    // and is the same whatever the chunk size.
    let account = Account::new();
    let before = NOW.load(Ordering::SeqCst);
    PEAK.store(before, Ordering::SeqCst);
    let started = Instant::now();
    let open = Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
    let follower = account.of(open).await.unwrap();
    let seconds = started.elapsed().as_secs_f64();
    let peak = PEAK.load(Ordering::SeqCst).saturating_sub(before);
    let rest = NOW.load(Ordering::SeqCst).saturating_sub(before);
    let tokens = follower.partition().replayed().tokenized_at_once;
    drop(follower);
    let left = NOW.load(Ordering::SeqCst).saturating_sub(before);
    drop(account);
    vellev_storage::tokenize_at_once(vellev_storage::TOKENIZED_AT_ONCE);
    println!(
        "reload at_once={at_once} peak_mib={:.1} rest_mib={:.1} seconds={seconds:.2} \
         tokens_held={tokens} left_mib={:.1}",
        mib(peak),
        mib(rest),
        mib(left),
    );
    assert_eq!(tokens, held_at_once, "the chunk size did not take");
    assert!(peak > 0 && rest > 0, "nothing was counted: {peak}, {rest}");
    Reload {
        peak: mib(peak),
        rest: mib(rest),
        seconds,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn what_one_tenants_reload_holds() {
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    assert_eq!(cores, 3, "run under taskset -c 0-2");
    // Beside each layout, the rows' tokens one segment must be found to
    // have held at once, for each of CHUNKS.
    let layouts: [(&str, Vec<usize>, [usize; 2]); 3] = [
        ("five", vec![18_700; 5], [16_384, 4_096]),
        ("eleven", vec![8_500; 11], [8_500, 4_096]),
        (
            "uneven",
            vec![34_000, 26_000, 17_000, 9_000, 4_000, 2_000, 1_000, 500],
            [16_384, 4_096],
        ),
    ];
    for (layout, sizes, held) in layouts {
        assert_eq!(sizes.iter().sum::<usize>(), 93_500);
        println!("layout {layout}: {sizes:?}");
        let (cluster, _dir, _cache) = written(&sizes).await;
        // What a first open sets up for the process is not counted.
        reload(&cluster, CHUNKS[0], held[0]).await;
        let mut measured: [Vec<Reload>; 2] = [Vec::new(), Vec::new()];
        for round in 0..ROUNDS {
            // Each chunk size goes first in every other round.
            let order = if round % 2 == 0 { [0, 1] } else { [1, 0] };
            for arm in order {
                measured[arm].push(reload(&cluster, CHUNKS[arm], held[arm]).await);
            }
        }
        let of =
            |arm: usize, what: fn(&Reload) -> f64| median(measured[arm].iter().map(what).collect());
        let saved = of(0, |r| r.peak) - of(1, |r| r.peak);
        let slower = of(1, |r| r.seconds) / of(0, |r| r.seconds) - 1.0;
        println!(
            "median {layout}: peak {:.1} -> {:.1} saved_mib={saved:.1} rest {:.1} -> {:.1} \
             seconds {:.2} -> {:.2} slower={:.1}%",
            of(0, |r| r.peak),
            of(1, |r| r.peak),
            of(0, |r| r.rest),
            of(1, |r| r.rest),
            of(0, |r| r.seconds),
            of(1, |r| r.seconds),
            slower * 100.0,
        );
        if layout == "five" {
            let verdict = if saved >= 60.0 {
                "the choice stands"
            } else {
                "look at the choice again"
            };
            println!("verdict chunk_saving: {verdict}");
        }
        let verdict = if slower <= 0.10 {
            "within 10%"
        } else {
            "over 10%"
        };
        println!("verdict load_time {layout}: {verdict}");
    }
}
