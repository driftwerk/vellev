//! DW-1264: what a listing of the database's marks on local disk can come
//! to when other nodes write and prune marks while it is stalled.
//!
//! `object_store`'s local listing reads names of the directory, then each
//! file's details, and passes over a file gone in between. These run it with
//! no tokio runtime, where it hands out the same walk an entry at a time, so
//! that it is stalled exactly after its first: with a runtime it walks up to
//! 1,024 entries in one blocking step, and the stall is that thread's.
//!
//! These record a known gap, which is why the runbook ("The store") limits how
//! many nodes share a local directory. If a later `object_store` closes it and
//! they fail, that is good news: revisit that limit then, and do not loosen
//! them to pass. Confirm it first on the path a node takes, with a runtime:
//! these run the other, and call no code of `mark.rs`.
//!
//! They count on the directory order of a filesystem such as ext4, which CI
//! has: a name made after the walk began is not returned, and, for the second,
//! a new name can come first. A failure on another says nothing of the gap.

use std::path::Path as Dir;

use futures::executor::block_on;
use futures::{StreamExt, TryStreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};

const UNDER: &str = "_database-mark/cluster";
/// How many of the greatest marks a round leaves, as `mark.rs` has it.
const KEPT: usize = 8;

fn mark(key: &Path) -> Option<u64> {
    let name = key.filename()?;
    (name.len() == 20).then(|| name.parse().ok()).flatten()
}

fn marks(store: &LocalFileSystem) -> Vec<u64> {
    let under = Path::from(UNDER);
    let listed: Vec<_> = block_on(store.list(Some(&under)).try_collect()).unwrap();
    let mut marks: Vec<u64> = listed.iter().filter_map(|m| mark(&m.location)).collect();
    marks.sort_unstable_by(|a, b| b.cmp(a));
    marks
}

fn key(mark: u64) -> Path {
    Path::from(format!("{UNDER}/{mark:020}"))
}

/// A sound round of a node, as `mark.rs` makes one: list, put the next
/// mark, delete all but the greatest [`KEPT`] of those listed.
fn round(store: &LocalFileSystem) {
    let stored = marks(store);
    let next = stored.first().copied().unwrap_or(0) + 1;
    block_on(store.put(&key(next), PutPayload::new())).unwrap();
    for old in stored.into_iter().skip(KEPT) {
        block_on(store.delete(&key(old))).unwrap();
    }
}

/// The marks a listing comes to that is stalled after its first entry while
/// `rounds` rounds are made, and the marks there before and after.
fn stalled(store: &LocalFileSystem, rounds: usize) -> (Vec<u64>, Vec<u64>, Vec<u64>) {
    let before = marks(store);
    let under = Path::from(UNDER);
    let mut listing = store.list(Some(&under));
    let first = block_on(listing.next()).expect("an entry").unwrap();
    for _ in 0..rounds {
        round(store);
        assert!(marks(store).len() >= KEPT, "never fewer in the store");
    }
    let rest: Vec<_> = block_on(listing.try_collect()).unwrap();
    let listed = std::iter::once(&first).chain(&rest);
    let listed = listed.filter_map(|m| mark(&m.location)).collect();
    (before, listed, marks(store))
}

/// A store in `dir` as rounds with nothing stalled leave it.
fn marked(dir: &Dir) -> LocalFileSystem {
    let store = LocalFileSystem::new_with_prefix(dir).unwrap();
    for _ in 0..20 {
        round(&store);
    }
    assert_eq!(marks(&store).len(), KEPT + 1);
    store
}

#[test]
fn a_stalled_listing_can_come_to_one_old_mark() {
    let dir = tempfile::tempdir().unwrap();
    let store = marked(dir.path());
    let (before, listed, after) = stalled(&store, KEPT + 2);
    println!("before {before:?}\nlisted {listed:?}\nafter {after:?}");
    assert_eq!(listed.len(), 1, "only the entry read before the stall");
    assert!(before.contains(&listed[0]), "{listed:?} of {before:?}");
    assert!(listed[0] < *after.last().unwrap(), "older than every one");
}

/// Empty takes a stall before the first mark's details are read. A file
/// that is no mark, first in the directory, puts the stall there.
#[test]
fn a_stalled_listing_can_come_to_no_mark() {
    let dir = tempfile::tempdir().unwrap();
    let store = marked(dir.path());
    let under = dir.path().join(UNDER);
    let first = || std::fs::read_dir(&under).unwrap().next().unwrap().unwrap();
    let leads = (0..10_000).any(|at| {
        let junk = under.join(format!("junk-{at}"));
        std::fs::write(&junk, b"").unwrap();
        let leads = first().path() == junk;
        if !leads {
            std::fs::remove_file(&junk).unwrap();
        }
        leads
    });
    assert!(leads, "no name came first in the directory");

    let (before, listed, after) = stalled(&store, KEPT + 2);
    println!("before {before:?}\nlisted {listed:?}\nafter {after:?}");
    assert_eq!(listed, Vec::<u64>::new());
    assert!(before.len() > KEPT && after.len() > KEPT);
}
