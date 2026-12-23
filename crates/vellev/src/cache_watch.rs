//! What the cache directory holds, and how much room its disk has left.
//!
//! The cache keeps a copy of every file read or written under its
//! directory, up to its size limit (DW-986, reported beside these by
//! `vellev_cache_budget_bytes` and the eviction counters), so what an
//! operator must watch is the disk it fills, which the limit may leave
//! little of if it is set too high: the bytes and entries it holds, and the
//! free space of the file system under it, which a Prometheus alert fires on.
//!
//! The directory may be shared by several processes, which write and
//! delete in it, so the figures are counted by walking it, not kept as
//! each file is put: on a thread of its own, at once and then every
//! [`EVERY`]. The walk reads each entry's size and nothing else. Until the
//! first walk is done nothing is reported, and a scrape never waits for a
//! walk: it reports the last figures and how old they are.
//!
//! An entry is a finished file of the cache. A file still being written and
//! a spill, which a merge makes in the directory and drops, are not
//! entries (they do use the disk, which the free-room gauge shows). A file
//! with more than one name, as the cache makes to copy an entry, is counted
//! once.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use vellev_storage::blobs::{disk_room, is_cache_entry};

/// How often the directory is walked again.
pub const EVERY: Duration = Duration::from_secs(60);

/// What a walk of the cache found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Held {
    /// Bytes of the entries.
    pub bytes: u64,
    /// How many entries.
    pub entries: u64,
}

/// What the watch last saw, and when.
#[derive(Debug, Clone, Copy)]
pub struct Seen {
    /// What the directory holds; `None` if it could not be read, which is
    /// not the same as holding nothing.
    pub held: Option<Held>,
    /// The room left on the cache's disk for a process with no privilege,
    /// and the disk's size, if the system says.
    pub disk: Option<(u64, u64)>,
    pub at: Instant,
}

#[derive(Debug)]
pub struct CacheWatch {
    dir: PathBuf,
    seen: Mutex<Option<Seen>>,
}

impl CacheWatch {
    /// Watch `dir`, walked at once on a thread of its own and then every
    /// [`EVERY`], until the watch is dropped.
    pub fn new(dir: impl Into<PathBuf>) -> Arc<Self> {
        Self::every(dir, EVERY)
    }

    fn every(dir: impl Into<PathBuf>, every: Duration) -> Arc<Self> {
        let watch = Arc::new(Self {
            dir: dir.into(),
            seen: Mutex::new(None),
        });
        let weak = Arc::downgrade(&watch);
        let spawned = std::thread::Builder::new()
            .name("cache-watch".into())
            .spawn(move || refresh(weak, every));
        if let Err(error) = spawned {
            tracing::warn!(%error, "the cache's size is not read");
        }
        watch
    }

    /// What was seen last, if a walk is done.
    pub fn seen(&self) -> Option<Seen> {
        *self
            .seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn refresh(watch: Weak<CacheWatch>, every: Duration) {
    let mut unreadable = false;
    loop {
        let Some(strong) = watch.upgrade() else {
            return;
        };
        let seen = look(&strong.dir);
        if seen.held.is_none() != unreadable {
            unreadable = seen.held.is_none();
            match unreadable {
                true => {
                    tracing::warn!(dir = %strong.dir.display(), "the cache directory cannot be read: its size is not reported")
                }
                false => {
                    tracing::info!(dir = %strong.dir.display(), "the cache directory is read again")
                }
            }
        }
        *strong
            .seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(seen);
        drop(strong);
        std::thread::sleep(every);
    }
}

fn look(dir: &Path) -> Seen {
    Seen {
        held: walk(dir),
        disk: disk_room(dir),
        at: Instant::now(),
    }
}

/// The entries under `dir`, directories entered; `None` if `dir` itself
/// cannot be read. What below it cannot be read, or goes meanwhile, is
/// passed over.
fn walk(dir: &Path) -> Option<Held> {
    let mut held = Held::default();
    let mut seen_links = HashSet::new();
    let mut pending = vec![dir.to_path_buf()];
    let mut root = true;
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(_) if root => return None,
            Err(_) => continue,
        };
        root = false;
        for entry in entries.flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                pending.push(entry.path());
            } else if kind.is_file() && is_cache_entry(&entry.path()) {
                let Ok(meta) = entry.metadata() else { continue };
                if once(&meta, &mut seen_links) {
                    held.bytes += meta.len();
                    held.entries += 1;
                }
            }
        }
    }
    Some(held)
}

/// Whether this is the first of a file's names met.
#[cfg(unix)]
fn once(meta: &std::fs::Metadata, met: &mut HashSet<(u64, u64)>) -> bool {
    use std::os::unix::fs::MetadataExt;
    meta.nlink() < 2 || met.insert((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn once(_: &std::fs::Metadata, _: &mut HashSet<(u64, u64)>) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, bytes: usize) {
        let path = dir.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, vec![7u8; bytes]).unwrap();
    }

    fn held(bytes: u64, entries: u64) -> Option<Held> {
        Some(Held { bytes, entries })
    }

    /// The first thing seen, waited for.
    fn first(watch: &CacheWatch) -> Seen {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(seen) = watch.seen() {
                return seen;
            }
            assert!(Instant::now() < until, "no walk was done");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn the_walk_counts_every_entry_under_the_directory_and_not_a_file_part_written_or_a_spill() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a", 10);
        write(dir.path(), "deep/er/b", 100);
        write(
            dir.path(),
            "c.partial-0123456789abcdef0123456789abcdef",
            1_000,
        );
        write(dir.path(), "0123456789abcdef.spill", 10_000);
        assert_eq!(walk(dir.path()), held(110, 2));
    }

    #[cfg(unix)]
    #[test]
    fn a_file_with_two_names_is_counted_once() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a", 10);
        std::fs::hard_link(dir.path().join("a"), dir.path().join("b")).unwrap();
        write(dir.path(), "c", 5);
        assert_eq!(walk(dir.path()), held(15, 2));
    }

    #[test]
    fn a_directory_that_is_empty_holds_nothing_and_one_that_is_not_there_is_not_read() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(walk(dir.path()), held(0, 0));
        assert_eq!(walk(&dir.path().join("none")), None);
    }

    #[test]
    fn nothing_is_seen_until_a_walk_is_done_and_then_what_it_found() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a", 3);
        let watch = CacheWatch::new(dir.path());
        assert_eq!(first(&watch).held, held(3, 1));
    }

    #[test]
    fn the_watch_sees_a_file_put_after_it_began_by_a_later_walk() {
        let dir = tempfile::tempdir().unwrap();
        let watch = CacheWatch::every(dir.path(), Duration::from_millis(20));
        assert_eq!(first(&watch).held, held(0, 0));
        // Put in place whole, as the cache does, so no walk sees it empty.
        write(
            dir.path(),
            "late.partial-00000000000000000000000000000000",
            42,
        );
        std::fs::rename(
            dir.path()
                .join("late.partial-00000000000000000000000000000000"),
            dir.path().join("late"),
        )
        .unwrap();
        let until = Instant::now() + Duration::from_secs(20);
        while watch.seen().and_then(|seen| seen.held) != held(42, 1) {
            assert!(Instant::now() < until, "{:?}", watch.seen());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn the_disk_under_the_cache_is_reported_with_its_room() {
        let dir = tempfile::tempdir().unwrap();
        let watch = CacheWatch::new(dir.path());
        let (free, size) = first(&watch).disk.expect("a disk to read");
        assert!(size > 0 && free <= size, "{free} of {size}");
    }
}
