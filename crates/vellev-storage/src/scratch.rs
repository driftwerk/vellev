//! Scratch, DO NOT MERGE: what a thread frees, and committers yet to end.
use std::sync::atomic::AtomicUsize;
use std::sync::OnceLock;
use std::time::Instant;

/// What the calling thread has freed, as the test's allocator counts it.
pub static FREED: OnceLock<fn() -> isize> = OnceLock::new();
/// Committers told to stop whose task has not yet let go of its writer.
pub static STOPPING: AtomicUsize = AtomicUsize::new(0);

pub fn freed_here() -> isize {
    FREED.get().map_or(0, |count| count())
}

/// Milliseconds since this was first asked.
pub fn now() -> u128 {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    ORIGIN.get_or_init(Instant::now).elapsed().as_millis()
}
