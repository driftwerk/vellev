//! PROTOTYPE (DW-1113). Jemalloc, as the node has it, counting the usable
//! bytes live and the most there have been.

use std::alloc::{GlobalAlloc, Layout};
use std::sync::atomic::{AtomicUsize, Ordering};

use tikv_jemallocator::{usable_size, Jemalloc};

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

pub struct Counting;

fn added(bytes: usize) {
    let now = LIVE.fetch_add(bytes, Ordering::SeqCst) + bytes;
    PEAK.fetch_max(now, Ordering::SeqCst);
}

fn freed(bytes: usize) {
    LIVE.fetch_sub(bytes, Ordering::SeqCst);
}

// SAFETY: every call is passed to jemalloc as it came.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let at = Jemalloc.alloc(layout);
        if !at.is_null() {
            added(usable_size(at));
        }
        at
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let at = Jemalloc.alloc_zeroed(layout);
        if !at.is_null() {
            added(usable_size(at));
        }
        at
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        freed(usable_size(at));
        Jemalloc.dealloc(at, layout);
    }

    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let old = usable_size(at);
        let to = Jemalloc.realloc(at, layout, size);
        if !to.is_null() {
            added(usable_size(to));
            freed(old);
        }
        to
    }
}

/// The bytes live now; the peak starts again from them.
pub fn mark() -> usize {
    let now = LIVE.load(Ordering::SeqCst);
    PEAK.store(now, Ordering::SeqCst);
    now
}

pub fn live() -> usize {
    LIVE.load(Ordering::SeqCst)
}

pub fn peak() -> usize {
    PEAK.load(Ordering::SeqCst)
}
