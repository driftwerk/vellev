//! What the cache directory holds, and how much room its disk has left.
//!
//! The cache keeps a copy of every file read or written under its
//! directory and evicts none, so what an operator must watch is the disk
//! it fills, not a hit rate: the bytes and entries it holds, and the free
//! space of the file system under it, which a Prometheus alert fires on.
//!
//! The directory may be shared by several processes, which write and
//! delete in it, so the figures are counted by walking it, not kept as
//! each file is put: once as the watch is made, and again every
//! [`EVERY`] on a thread of its own. The walk reads each entry's size and
//! nothing else, and is off the async threads. A scrape reports the last
//! figures and how old they are, never waits for a walk.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use vellev_storage::blobs::{disk_room, is_part_written};

/// How often the directory is walked again.
pub const EVERY: Duration = Duration::from_secs(60);

/// What a walk of the cache found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Held {
    /// Bytes of the entries written, not counting files part written.
    pub bytes: u64,
    /// How many such entries.
    pub entries: u64,
}

/// What the watch last saw, and when.
#[derive(Debug, Clone, Copy)]
pub struct Seen {
    pub held: Held,
    /// The room left on the cache's disk for a process with no privilege,
    /// and the disk's size, if the system says.
    pub disk: Option<(u64, u64)>,
    pub at: Instant,
}

#[derive(Debug)]
pub struct CacheWatch {
    dir: PathBuf,
    seen: Mutex<Seen>,
}

impl CacheWatch {
    /// Watch `dir`, walked now and then every [`EVERY`] until the watch is
    /// dropped.
    pub fn new(dir: impl Into<PathBuf>) -> Arc<Self> {
        Self::every(dir, EVERY)
    }

    fn every(dir: impl Into<PathBuf>, every: Duration) -> Arc<Self> {
        let dir = dir.into();
        let watch = Arc::new(Self {
            seen: Mutex::new(look(&dir)),
            dir,
        });
        let weak = Arc::downgrade(&watch);
        let spawned = std::thread::Builder::new()
            .name("cache-watch".into())
            .spawn(move || refresh(weak, every));
        if let Err(error) = spawned {
            tracing::warn!(%error, "the cache's size is read once, and not again");
        }
        watch
    }

    /// What was seen last.
    pub fn seen(&self) -> Seen {
        *self
            .seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn refresh(watch: Weak<CacheWatch>, every: Duration) {
    loop {
        std::thread::sleep(every);
        let Some(watch) = watch.upgrade() else { return };
        let seen = look(&watch.dir);
        *watch
            .seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = seen;
    }
}

fn look(dir: &Path) -> Seen {
    Seen {
        held: walk(dir),
        disk: disk_room(dir),
        at: Instant::now(),
    }
}

/// The entries under `dir`, directories entered. What cannot be read, or
/// goes meanwhile, is passed over.
fn walk(dir: &Path) -> Held {
    let mut held = Held::default();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                pending.push(entry.path());
            } else if kind.is_file() && !is_part_written(&entry.path()) {
                if let Ok(meta) = entry.metadata() {
                    held.bytes += meta.len();
                    held.entries += 1;
                }
            }
        }
    }
    held
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, bytes: usize) {
        let path = dir.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, vec![7u8; bytes]).unwrap();
    }

    #[test]
    fn the_walk_counts_every_entry_under_the_directory_and_not_a_file_part_written() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a", 10);
        write(dir.path(), "deep/er/b", 100);
        write(
            dir.path(),
            "c.partial-0123456789abcdef0123456789abcdef",
            1_000,
        );
        assert_eq!(
            walk(dir.path()),
            Held {
                bytes: 110,
                entries: 2
            }
        );
    }

    #[test]
    fn a_directory_that_is_not_there_holds_nothing() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(walk(&dir.path().join("none")), Held::default());
    }

    #[test]
    fn the_watch_sees_a_file_put_after_it_began_by_its_next_walk() {
        let dir = tempfile::tempdir().unwrap();
        let watch = CacheWatch::every(dir.path(), Duration::from_millis(20));
        assert_eq!(watch.seen().held, Held::default());
        write(dir.path(), "late", 42);
        let until = Instant::now() + Duration::from_secs(10);
        while watch.seen().held.entries == 0 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            watch.seen().held,
            Held {
                bytes: 42,
                entries: 1
            }
        );
    }

    #[test]
    fn the_disk_under_the_cache_is_reported_with_its_room() {
        let dir = tempfile::tempdir().unwrap();
        let watch = CacheWatch::new(dir.path());
        let (free, size) = watch.seen().disk.expect("a disk to read");
        assert!(size > 0 && free <= size, "{free} of {size}");
    }
}
