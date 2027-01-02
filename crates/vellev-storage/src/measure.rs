//! A throwaway measurement, not for merge: what booking a build's allocations
//! to an account costs, and what it counts.

use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::Mutex;
use std::time::Duration;

/// Whether a build with an account current runs on the booked pool, and its
/// segment is charged what the account holds.
pub static BOOK: AtomicBool = AtomicBool::new(false);

/// The planted break: the indexes are built off the booked pool, on the
/// global one.
pub static BREAK: AtomicBool = AtomicBool::new(false);

/// How many builds' closures are running now.
pub static BUILDING: AtomicUsize = AtomicUsize::new(0);

/// One segment built: its rows, how long it took to build and, if booked,
/// what it was charged.
#[derive(Debug, Clone, Copy)]
pub struct Cost {
    pub rows: usize,
    pub build: Duration,
    pub charged: isize,
}

static COSTS: Mutex<Vec<Cost>> = Mutex::new(Vec::new());

pub(crate) fn record(cost: Cost) {
    COSTS.lock().expect("costs lock").push(cost);
}

/// Every segment built since this was last asked.
pub fn taken() -> Vec<Cost> {
    std::mem::take(&mut *COSTS.lock().expect("costs lock"))
}

static FREE: Mutex<Vec<rayon::ThreadPool>> = Mutex::new(Vec::new());

/// A pool for one build: one given back before, or a new one, of as many
/// threads as the global pool has.
pub(crate) fn lease() -> rayon::ThreadPool {
    let free = FREE.lock().expect("pools lock").pop();
    free.unwrap_or_else(|| {
        crate::account::unbooked(|| {
            rayon::ThreadPoolBuilder::new()
                .num_threads(rayon::current_num_threads())
                .thread_name(|_| "vellev-book".to_string())
                .build()
                .expect("the booked pool's threads")
        })
    })
}

pub(crate) fn give_back(pool: rayon::ThreadPool) {
    crate::account::unbooked(|| FREE.lock().expect("pools lock").push(pool));
}

/// Run `mark` on each thread of the global pool.
pub fn on_global_threads(mark: fn()) {
    rayon::broadcast(|_| mark());
}
