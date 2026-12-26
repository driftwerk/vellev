//! What a process's cache on local disk has had go wrong or kept it
//! waiting (DW-1174): copies of files it failed to make, vectors not read
//! from their copy as it kept vanishing, and the waits for a turn at a large
//! file. A node reads them for its metrics, so that one that is slow or
//! filling up shows why.
//!
//! The counts are the process's, as [`crate::failures::Failures`] are.

use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(test))]
use std::sync::OnceLock;
use std::time::Instant;

use crate::timings::{Histogram, Seconds};

#[derive(Debug, Default)]
pub struct CacheCounts {
    copies_failed: AtomicU64,
    vectors_held: AtomicU64,
    loading_waits: Histogram,
}

impl CacheCounts {
    /// The counts of this process.
    #[cfg(not(test))]
    pub fn process() -> &'static CacheCounts {
        static PROCESS: OnceLock<CacheCounts> = OnceLock::new();
        PROCESS.get_or_init(CacheCounts::default)
    }

    /// The counts of this test's thread: a test counts alone, whatever
    /// else runs in the process.
    #[cfg(test)]
    pub fn process() -> &'static CacheCounts {
        thread_local! {
            static OF_THIS_TEST: &'static CacheCounts = Box::leak(Box::default());
        }
        OF_THIS_TEST.with(|counts| *counts)
    }

    /// Copies of files the cache failed to make on local disk.
    pub fn copies_failed(&self) -> u64 {
        self.copies_failed.load(Ordering::Relaxed)
    }

    /// Times vectors were held otherwise than in their copy on local disk,
    /// which was taken away each time it was fetched: read whole into
    /// memory on a load, or kept as built (a merge's in the mapping of the
    /// file it was gathered in).
    pub fn vectors_held(&self) -> u64 {
        self.vectors_held.load(Ordering::Relaxed)
    }

    /// How long each wait for a turn at a large file took.
    pub fn loading_waits(&self) -> Seconds {
        self.loading_waits.read()
    }

    pub(crate) fn copy_failed(&self) {
        self.copies_failed.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn vector_held(&self) {
        self.vectors_held.fetch_add(1, Ordering::Relaxed);
    }

    /// A wait for a turn that begins now, counted when what is returned
    /// goes: with a turn, without one, or given up by whoever waited.
    pub(crate) fn loading_wait(&'static self) -> LoadingWait {
        LoadingWait {
            counts: self,
            began: Instant::now(),
        }
    }
}

/// See [`CacheCounts::loading_wait`].
pub(crate) struct LoadingWait {
    counts: &'static CacheCounts,
    began: Instant,
}

impl Drop for LoadingWait {
    fn drop(&mut self) {
        self.counts.loading_waits.observe(self.began.elapsed());
    }
}
