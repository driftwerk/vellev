//! What a process's cache on local disk has had go wrong or kept it
//! waiting (DW-1174): copies of files it failed to make, vectors held in
//! memory as their copy kept vanishing, and the waits for a turn at a large
//! file. A node reads them for its metrics, so that one that is slow or
//! filling up shows why.
//!
//! The counts are the process's, as [`crate::failures::Failures`] are.

use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(test))]
use std::sync::OnceLock;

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

    /// Times vectors were held in memory as their copy on local disk was
    /// taken away each time it was fetched.
    pub fn vectors_held(&self) -> u64 {
        self.vectors_held.load(Ordering::Relaxed)
    }

    /// How long each wait for a turn at a large file took.
    pub fn loading_waits(&self) -> Seconds {
        self.loading_waits.read()
    }
}
