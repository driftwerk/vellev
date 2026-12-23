//! M6-R2 (node memory note, M6b): an open's account says what the open
//! holds, never under it and within 30% over, at every allocation the open
//! makes. What it holds is counted here over the whole process, so that a
//! thread the account misses shows.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering};
use std::sync::Arc;

use common::*;
use vellev_storage::account::{self, Account};
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::{Follower, Mutation};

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
enum Text {
    Short,
    Unique,
}

async fn rows(writer: &vellev_storage::Writer, count: u128, text: Text) {
    writer.commit(vec![create("docs")]).await.unwrap();
    for batch in (0..count).step_by(500) {
        let commit: Vec<Mutation> = (batch..(batch + 500).min(count))
            .map(|n| {
                let title = match text {
                    Text::Short => format!("row {n}"),
                    Text::Unique => (0..100)
                        .map(|at| format!("u{n}x{at}"))
                        .collect::<Vec<_>>()
                        .join(" "),
                };
                Mutation::Upsert {
                    collection: name("docs"),
                    id: vellev_core::ObjectId(uuid::Uuid::from_u128(n)),
                    properties: serde_json::Map::from_iter([("title".to_string(), title.into())]),
                    vector: Some(vec![(n % 97) as f32 + 1.0, 1.0]),
                    only_if_version: None,
                }
            })
            .collect();
        writer.commit(commit).await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_opens_account_says_what_it_holds_at_every_allocation() {
    let mut failures = Vec::new();
    for (count, text) in [(5_000, Text::Short), (5_000, Text::Unique)] {
        let dir = tempfile::tempdir().unwrap();
        let mut cluster = Cluster::new().await;
        let local = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
        cluster.blobs = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir.path()));
        let writer = cluster.writer().await;
        rows(&writer, count, text).await;
        writer.flush().await.unwrap();
        drop(writer);
        let committed = cluster.committed().await;
        // What earlier work sent off to be freed, freed.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        // What the process makes once and keeps, such as the threads an open
        // is lent, made: it is no one open's to hold.
        let open = Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
        drop(Account::new().of(open).await.unwrap());
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        let account = Account::new();
        BEFORE.store(ACTUAL.load(Ordering::Relaxed), Ordering::Relaxed);
        let _ = [&UNDER, &OVER, &MOST].map(|worst| worst.store(0, Ordering::Relaxed));
        WATCHED.store(Arc::as_ptr(&account).cast_mut(), Ordering::Relaxed);
        let open = Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
        let follower = account.of(open).await.unwrap();
        WATCHED.store(std::ptr::null_mut(), Ordering::Relaxed);
        let [under, over, most] = [&UNDER, &OVER, &MOST].map(|worst| worst.load(Ordering::Relaxed));
        let kept = ACTUAL.load(Ordering::Relaxed) - BEFORE.load(Ordering::Relaxed);
        let said = account.held();
        let line = format!(
            "{count} {text:?}: most {most}, kept {kept}, said {said}, under by {under}, over by {over}"
        );
        println!("{line}");
        if under > 0 || over > 0 {
            failures.push(line);
        }
        drop(follower);
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
