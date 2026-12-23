//! M6-R2 (node memory note, M6b): an open's account says what the open
//! holds, never under it and within 30% over, at every allocation the open
//! makes. What it holds is counted here over the whole process, so that a
//! thread the account misses shows.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicPtr, Ordering};
use std::sync::Arc;

use common::shapes::*;
use common::*;
use vellev_storage::account::{self, Account};
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::{Follower, Merging, Mutation, Writer};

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
/// The most opens watched at once.
const AT_ONCE: usize = 4;
static WATCHED: [AtomicPtr<Account>; AT_ONCE] =
    [const { AtomicPtr::new(std::ptr::null_mut()) }; AT_ONCE];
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
    let (mut said, mut pending, mut floors) = (0, 0, 0);
    for account in &WATCHED {
        // SAFETY: the watch is taken down before the account it names goes.
        if let Some(account) = unsafe { account.load(Ordering::Relaxed).as_ref() } {
            floors += FLOOR;
            said += account.held() + FLOOR;
            pending += account.pending();
        }
    }
    if floors > 0 {
        UNDER.fetch_max(actual - said - pending, Ordering::Relaxed);
        // Each account starts at its floor, so each is allowed it.
        OVER.fetch_max(said - actual * 13 / 10 - floors, Ordering::Relaxed);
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

/// One rule at a time: the count is the whole process's.
static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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
    let _alone = ALONE.lock().await;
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
            let (line, broken) = measured(&cluster, &what, 1).await;
            println!("{line}");
            if broken {
                failures.push(line);
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Open the partition `opens` times at once, each with an account, watched;
/// what was seen, and whether the rule was broken.
async fn measured(cluster: &Cluster, what: &str, opens: usize) -> (String, bool) {
    let committed = cluster.committed().await;
    let open = || Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
    // What the process makes once and keeps, such as the threads an open is
    // lent, made: it is no one open's to hold.
    let warm: Vec<_> = (0..opens).map(|_| Account::new()).collect();
    for follower in join_all(warm.iter().map(|account| account.of(open()))).await {
        drop(follower.unwrap());
    }
    // What earlier work sent off to be freed, freed.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let accounts: Vec<_> = (0..opens).map(|_| Account::new()).collect();
    let mut followers = Vec::with_capacity(opens);
    BEFORE.store(ACTUAL.load(Ordering::Relaxed), Ordering::Relaxed);
    let _ = [&UNDER, &OVER, &MOST].map(|worst| worst.store(0, Ordering::Relaxed));
    let loads = join_all(accounts.iter().map(|account| account.of(open())));
    for (watched, account) in WATCHED.iter().zip(&accounts) {
        watched.store(Arc::as_ptr(account).cast_mut(), Ordering::Relaxed);
    }
    // What `join_all` itself holds, made before the watch began, is no
    // open's.
    for follower in loads.await {
        followers.push(follower.unwrap());
    }
    for watched in &WATCHED {
        watched.store(std::ptr::null_mut(), Ordering::Relaxed);
    }
    let [under, over, most] = [&UNDER, &OVER, &MOST].map(|worst| worst.load(Ordering::Relaxed));
    let kept = ACTUAL.load(Ordering::Relaxed) - BEFORE.load(Ordering::Relaxed);
    let said: isize = accounts.iter().map(|account| account.held()).sum();
    drop(followers);
    let line =
        format!("{what}: most {most}, kept {kept}, said {said}, under by {under}, over by {over}");
    (line, under > 0 || over > 0)
}

/// How a partition was left, besides flushed into segments.
#[derive(Debug, Clone, Copy)]
enum Left {
    /// Never flushed: all its rows are in logs.
    InLogs,
    /// Half as many rows again committed since its checkpoint.
    LogsAfter,
    /// Half its rows deleted and a quarter rewritten, then flushed.
    Dead,
    /// Four segments merged into one with a clustered index.
    Clustered,
}

async fn left(writer: &Writer, left: Left, shape: Like) {
    const COUNT: usize = 12_000;
    let mut random = Random(7);
    let upsert = |n: usize, random: &mut Random| Mutation::Upsert {
        collection: docs(0),
        id: ObjectId(uuid::Uuid::from_u128(n as u128)),
        properties: shape.properties(n, random),
        vector: Some(random.vector(768)),
        only_if_version: None,
    };
    writer.commit(vec![shape.collection(0, 768)]).await.unwrap();
    for quarter in 0..4 {
        for batch in (quarter * COUNT / 4..(quarter + 1) * COUNT / 4).step_by(500) {
            let commit = (batch..batch + 500).map(|n| upsert(n, &mut random));
            writer.commit(commit.collect()).await.unwrap();
        }
        if matches!(left, Left::Clustered) {
            writer.flush().await.unwrap();
        }
    }
    match left {
        Left::InLogs => {}
        Left::LogsAfter => {
            writer.flush().await.unwrap();
            for batch in (COUNT..COUNT * 3 / 2).step_by(500) {
                let commit = (batch..batch + 500).map(|n| upsert(n, &mut random));
                writer.commit(commit.collect()).await.unwrap();
            }
        }
        Left::Dead => {
            writer.flush().await.unwrap();
            for batch in (0..COUNT / 2).step_by(500) {
                let commit = (batch..batch + 500).map(|n| Mutation::Delete {
                    collection: docs(0),
                    id: ObjectId(uuid::Uuid::from_u128(n as u128)),
                    only_if_version: None,
                });
                writer.commit(commit.collect()).await.unwrap();
            }
            for batch in (COUNT / 2..COUNT * 3 / 4).step_by(500) {
                let commit = (batch..batch + 500).map(|n| upsert(n, &mut random));
                writer.commit(commit.collect()).await.unwrap();
            }
            writer.flush().await.unwrap();
        }
        Left::Clustered => {
            writer.merge().await.unwrap().expect("four segments merge");
        }
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn an_opens_account_holds_however_the_partition_was_left() {
    let _alone = ALONE.lock().await;
    let only = std::env::var("ONLY").unwrap_or_default();
    let mut failures = Vec::new();
    let cases = [Left::InLogs, Left::LogsAfter, Left::Dead, Left::Clustered];
    for (case, opens) in cases
        .into_iter()
        .map(|case| (case, 1))
        .chain([(Left::LogsAfter, 2), (Left::Dead, AT_ONCE)])
    {
        let what = format!("{case:?}, {opens} at once");
        if !what.contains(&only) {
            continue;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut cluster = Cluster::new().await;
        let local = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
        cluster.blobs = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir.path()));
        let writer = cluster.writer().await.merging_with(Merging {
            clustered_above: 4_000,
            ..Merging::default()
        });
        left(&writer, case, Like::Memories).await;
        drop(writer);
        let (line, broken) = measured(&cluster, &what, opens).await;
        println!("{line}");
        if broken {
            failures.push(line);
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
