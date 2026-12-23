//! M6-R2 (node memory note, M6b): an open's account says what the open
//! holds, never under it and within 30% over, at every allocation the open
//! makes. What it holds is counted here over the whole process, so that a
//! thread the account misses shows.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering};
use std::sync::Arc;

use common::shapes::*;
use common::*;
use vellev_storage::account::{self, Account};
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::{Follower, Mutation, Writer};

/// What every account starts at, for what is made elsewhere and only freed
/// or kept here.
const FLOOR: isize = 64 * 1024;

/// Counts the process's bytes, and at each allocation and free holds the
/// account under watch to them.
struct Watching;

/// Held across an allocation and its counting, so that no other thread's is
/// seen half told. A spin, as an allocator must not allocate.
static HELD: AtomicBool = AtomicBool::new(false);
static ACTUAL: AtomicIsize = AtomicIsize::new(0);
static WATCHED: std::sync::atomic::AtomicPtr<Account> =
    std::sync::atomic::AtomicPtr::new(std::ptr::null_mut());
/// The process's bytes as the watch began.
static BEFORE: AtomicIsize = AtomicIsize::new(0);
/// The furthest the account has been under, and past 30% over.
static UNDER: AtomicIsize = AtomicIsize::new(0);
static OVER: AtomicIsize = AtomicIsize::new(0);
static MOST: AtomicIsize = AtomicIsize::new(0);

fn counted(by: isize, make: impl FnOnce()) {
    while HELD.swap(true, Ordering::Acquire) {
        std::hint::spin_loop();
    }
    make();
    let actual = ACTUAL.fetch_add(by, Ordering::Relaxed) + by - BEFORE.load(Ordering::Relaxed);
    account::note(by);
    // SAFETY: the watch is taken down before the account it names goes.
    if let Some(account) = unsafe { WATCHED.load(Ordering::Relaxed).as_ref() } {
        let said = account.held() + FLOOR;
        UNDER.fetch_max(actual - said - account.pending(), Ordering::Relaxed);
        OVER.fetch_max(said - actual * 13 / 10 - FLOOR, Ordering::Relaxed);
        MOST.fetch_max(actual, Ordering::Relaxed);
    }
    HELD.store(false, Ordering::Release);
}

// SAFETY: every call goes to the system's allocator as it came.
unsafe impl GlobalAlloc for Watching {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let mut at = std::ptr::null_mut();
        counted(layout.size() as isize, || {
            at = unsafe { System.alloc(layout) }
        });
        at
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        counted(-(layout.size() as isize), || unsafe {
            System.dealloc(at, layout)
        });
    }
}

#[global_allocator]
static WATCHING: Watching = Watching;

#[derive(Debug, Clone, Copy)]
enum Rows {
    Test(Text),
    Like(Like),
}

/// Rows, their dimensions and their shape: VEL-11's, then Driftwerk's.
const SHAPES: &[(usize, usize, Rows)] = &[
    (20_000, 768, Rows::Test(Text::Short)),
    (20_000, 8, Rows::Test(Text::Short)),
    (80_000, 8, Rows::Test(Text::Short)),
    (10_000, 8, Rows::Test(Text::Unique)),
    (20_000, 8, Rows::Test(Text::Wide)),
    (20_000, 768, Rows::Test(Text::Passage)),
    (20_000, 8, Rows::Test(Text::Few)),
    (20_000, 8, Rows::Test(Text::Bodied)),
    (20_000, 8, Rows::Test(Text::Properties(30))),
    (20_000, 8, Rows::Test(Text::Tags(100))),
    (10_000, 8, Rows::Test(Text::LongUnique)),
    (20_000, 768, Rows::Like(Like::Memories)),
    (5_000, 768, Rows::Like(Like::Artifacts)),
    (20_000, 768, Rows::Like(Like::CodeEntities)),
    (20_000, 768, Rows::Like(Like::CodeSummaries)),
];

/// Write `count` rows of the shape, flushed into `segments` segments.
async fn written(writer: &Writer, count: usize, dimensions: usize, shape: Rows, segments: usize) {
    let created = match shape {
        Rows::Test(_) => collection(0, dimensions),
        Rows::Like(like) => like.collection(0, dimensions),
    };
    writer.commit(vec![created]).await.unwrap();
    let mut random = Random(7);
    let each = count / segments;
    for part in 0..segments {
        for batch in (part * each..(part + 1) * each).step_by(500) {
            let commit = (batch..(batch + 500).min((part + 1) * each)).map(|n| Mutation::Upsert {
                collection: docs(0),
                id: ObjectId(uuid::Uuid::from_u128(n as u128)),
                properties: match shape {
                    Rows::Test(text) => text.properties(n, n, &mut random),
                    Rows::Like(like) => like.properties(n, &mut random),
                },
                vector: Some(random.vector(dimensions)),
                only_if_version: None,
            });
            writer.commit(commit.collect()).await.unwrap();
        }
        writer.flush().await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn an_opens_account_says_what_it_holds_at_every_allocation() {
    let only = std::env::var("ONLY").unwrap_or_default();
    let mut failures = Vec::new();
    for &(count, dimensions, shape) in SHAPES {
        // Its vectors mapped from a node's disk, then held on the heap.
        for (segments, mapped) in [(1, true), (4, true), (1, false)] {
            let what =
                format!("{shape:?} {count} x{dimensions}, {segments} segments, mapped {mapped}");
            if !what.contains(&only) {
                continue;
            }
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = Cluster::new().await;
            let local = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
            let local = Arc::new(local);
            cluster.blobs = match mapped {
                true => Arc::new(ObjectBlobs::on_disk(local, dir.path())),
                false => Arc::new(ObjectBlobs::new(local)),
            };
            let writer = cluster.writer().await;
            written(&writer, count, dimensions, shape, segments).await;
            drop(writer);
            let (line, broken) = measured(&cluster, &what).await;
            println!("{line}");
            if broken {
                failures.push(line);
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Open the partition with an account, watched; what was seen, and whether
/// the rule was broken.
async fn measured(cluster: &Cluster, what: &str) -> (String, bool) {
    let committed = cluster.committed().await;
    let open = || Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
    // What the process makes once and keeps, such as the threads an open is
    // lent, made: it is no one open's to hold.
    drop(Account::new().of(open()).await.unwrap());
    // What earlier work sent off to be freed, freed.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let account = Account::new();
    BEFORE.store(ACTUAL.load(Ordering::Relaxed), Ordering::Relaxed);
    let _ = [&UNDER, &OVER, &MOST].map(|worst| worst.store(0, Ordering::Relaxed));
    WATCHED.store(Arc::as_ptr(&account).cast_mut(), Ordering::Relaxed);
    let follower = account.of(open()).await.unwrap();
    WATCHED.store(std::ptr::null_mut(), Ordering::Relaxed);
    let [under, over, most] = [&UNDER, &OVER, &MOST].map(|worst| worst.load(Ordering::Relaxed));
    let kept = ACTUAL.load(Ordering::Relaxed) - BEFORE.load(Ordering::Relaxed);
    let said = account.held();
    drop(follower);
    let line =
        format!("{what}: most {most}, kept {kept}, said {said}, under by {under}, over by {over}");
    (line, under > 0 || over > 0)
}
