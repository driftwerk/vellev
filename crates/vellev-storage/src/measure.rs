//! A throwaway measurement, not for merge: what it costs to drop a built
//! segment and load it back as a load would.

use std::sync::atomic::AtomicBool;
use std::sync::Mutex;
use std::time::Duration;

/// Whether each segment built is dropped and loaded back.
pub static LOAD_BACK: AtomicBool = AtomicBool::new(false);

/// One segment built: its rows, how long it took to build and, if it was
/// loaded back, how long that took and what it was charged.
#[derive(Debug, Clone, Copy)]
pub struct Cost {
    pub rows: usize,
    pub build: Duration,
    pub load_back: Option<(Duration, isize)>,
}

static COSTS: Mutex<Vec<Cost>> = Mutex::new(Vec::new());

pub(crate) fn record(cost: Cost) {
    COSTS.lock().expect("costs lock").push(cost);
}

/// Every segment built since this was last asked.
pub fn taken() -> Vec<Cost> {
    std::mem::take(&mut *COSTS.lock().expect("costs lock"))
}
