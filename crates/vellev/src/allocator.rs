//! The node's memory allocator: jemalloc, which gives back what is freed.
//!
//! A flush or a merge copies a run's vectors several times over and frees
//! the copies, leaving a little behind among them. glibc's malloc did not
//! give such memory back: the node held its high-water mark, 4.3 GiB of
//! anonymous memory at rest against 0.9 GiB in use at 300,000 rows, and
//! was killed for memory loading 1M rows of 768 dimensions in 10 GiB.
//! With jemalloc the same load settled at 3.1-3.3 GiB.
//!
//! Freed pages are given back at once, not after jemalloc's default decay of
//! 10 s (DW-1052). A node near its memory limit that lets a tenant go and
//! loads it straight back took new pages for the load while the freed ones
//! were still resident, and was killed for memory. On Linux a background
//! thread runs as well. jemalloc runs the same on macOS, purging as it
//! allocates.

use std::alloc::{GlobalAlloc, Layout};

use vellev_storage::account;

/// The allocator the `vellev` binary runs on, and its tests that hold it to
/// giving memory back.
pub struct Allocator(tikv_jemallocator::Jemalloc);

impl Allocator {
    pub const fn new() -> Self {
        Self(tikv_jemallocator::Jemalloc)
    }
}

/// What jemalloc holds, as its statistics say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Held {
    /// Bytes allocated by the process's Rust code and not yet freed. Only
    /// what goes through this allocator: a library that calls the C
    /// library's `malloc`, as onnxruntime does for the model, is not in
    /// it, since jemalloc's names here are prefixed (`_rjem_`).
    pub allocated: usize,
    /// Bytes in the pages jemalloc holds resident for it: allocated, its
    /// own metadata, and freed pages not yet given back.
    pub resident: usize,
}

impl Allocator {
    /// What jemalloc holds now. Its statistics are a snapshot it refreshes
    /// only when asked, so each read asks first (an `epoch` advance, which
    /// merges each arena's counts: microseconds, for a scrape, never a
    /// path a request takes). None if they cannot be read.
    pub fn held(&self) -> Option<Held> {
        tikv_jemalloc_ctl::epoch::advance().ok()?;
        Some(Held {
            allocated: tikv_jemalloc_ctl::stats::allocated::read().ok()?,
            resident: tikv_jemalloc_ctl::stats::resident::read().ok()?,
        })
    }
}

impl Allocator {
    /// Whether this is the process's global allocator: whether 4 MiB this
    /// thread allocates shows in what jemalloc says this thread has ever
    /// allocated (`thread.allocatedp`), a count of its own that no other
    /// thread's allocating or freeing moves. jemalloc linked but not the
    /// global allocator counts some of its own allocations, so a count of
    /// the process's as a whole does not say. None if its statistics
    /// cannot be read at all.
    pub fn is_global(&self) -> Option<bool> {
        const PROBE: u64 = 4 * 1024 * 1024;
        let ever = tikv_jemalloc_ctl::thread::allocatedp::read().ok()?;
        let before = ever.get();
        let probe = std::hint::black_box(vec![1u8; PROBE as usize]);
        let after = ever.get();
        drop(probe);
        Some(after.saturating_sub(before) >= PROBE)
    }
}

impl std::fmt::Debug for Allocator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Allocator(jemalloc)")
    }
}

impl Default for Allocator {
    fn default() -> Self {
        Self::new()
    }
}

/// Tell the account this thread works for of the `by` allocations at `at`:
/// at the size jemalloc gave, asked only where there is one to tell (node
/// memory note, M6b).
unsafe fn book(at: *const u8, by: isize) {
    if account::booking() && !at.is_null() {
        // SAFETY: `at` is jemalloc's, and not yet freed.
        account::note(by * unsafe { tikv_jemallocator::usable_size(at) } as isize);
    }
}

// SAFETY: every call is jemalloc's, as `tikv_jemallocator::Jemalloc` makes
// it, with the layout it is given; booking it neither allocates nor frees.
unsafe impl GlobalAlloc for Allocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let at = unsafe { self.0.alloc(layout) };
        unsafe { book(at, 1) };
        at
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let at = unsafe { self.0.alloc_zeroed(layout) };
        unsafe { book(at, 1) };
        at
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { book(ptr, -1) };
        unsafe { self.0.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        unsafe { book(ptr, -1) };
        let at = unsafe { self.0.realloc(ptr, layout, new_size) };
        // Where it could not be grown, what was there still is.
        unsafe { book(if at.is_null() { ptr } else { at }, 1) };
        at
    }
}

/// The options the `vellev` binary gives jemalloc, which reads them once
/// as it starts from the symbol `_rjem_malloc_conf` (tikv-jemalloc-sys
/// prefixes jemalloc's names): a background thread on Linux, and no decay
/// time for freed pages, dirty or muzzy, so they are given back at once. Only a
/// binary exports that symbol, so that a crate depending on this library
/// is not given the node's options, nor kept from setting its own.
pub const OPTIONS: &std::ffi::CStr = c"background_thread:true,dirty_decay_ms:0,muzzy_decay_ms:0";

/// What exports [`OPTIONS`] under the name jemalloc reads them from: a
/// pointer to a static C string, which nothing writes.
#[repr(transparent)]
pub struct Options(pub *const std::ffi::c_char);

// SAFETY: it points at a static string that nothing writes.
unsafe impl Sync for Options {}
