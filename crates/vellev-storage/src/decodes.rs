//! How many segments a process decodes and indexes at once, shared by every
//! open: writers, copies and restores (node memory note, M6a). Each
//! segment's indexing runs on several threads, so that more decodes than
//! cores only add memory.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use tokio::sync::{oneshot, Semaphore, SemaphorePermit};

/// The longest a decode waits where a test holds it.
const HELD_AT_MOST: Duration = Duration::from_secs(60);

/// The process's decode slots. Public for the rules that hold it to its
/// bound, not for use.
#[doc(hidden)]
#[derive(Debug)]
pub struct Decodes {
    state: Mutex<Slots>,
    let_go: Condvar,
    opens: AtomicU64,
    /// What opens may fetch beyond their own, shared between them: one
    /// segment's files for each slot.
    spare: Semaphore,
    /// Slots let go: what one waiting for a slot watches.
    moved: AtomicU64,
}

#[derive(Debug, Default)]
struct Slots {
    slots: usize,
    /// How many slots each open holds now, and all of them together.
    held: HashMap<u64, usize>,
    running: usize,
    /// The most at once since it was last asked to count afresh.
    peak: usize,
    waiting: VecDeque<(u64, oneshot::Sender<Slot>)>,
    /// Whether decodes wait, as a test asks, and how many have been let go.
    holding: bool,
    released: usize,
}

/// A slot held: let go as it is dropped.
#[derive(Debug)]
pub(crate) struct Slot {
    decodes: Arc<Decodes>,
    open: u64,
}

impl Drop for Slot {
    fn drop(&mut self) {
        crate::account::unbooked(|| {
            let mut state = self.decodes.lock();
            state.put_back(self.open);
            self.decodes.grant(&mut state);
        });
        self.decodes.moved.fetch_add(1, Ordering::Relaxed);
    }
}

impl Slots {
    fn put_back(&mut self, open: u64) {
        self.running -= 1;
        if let Some(held) = self.held.get_mut(&open) {
            *held -= 1;
            if *held == 0 {
                self.held.remove(&open);
            }
        }
    }
}

impl Decodes {
    /// The process's: as many slots as it has cores to run on.
    pub fn shared() -> &'static Arc<Self> {
        static SHARED: OnceLock<Arc<Decodes>> = OnceLock::new();
        SHARED.get_or_init(|| {
            let cores = std::thread::available_parallelism().map_or(1, usize::from);
            Arc::new(Self {
                state: Mutex::new(Slots {
                    slots: cores,
                    ..Slots::default()
                }),
                let_go: Condvar::new(),
                opens: AtomicU64::new(0),
                spare: Semaphore::new(cores),
                moved: AtomicU64::new(0),
            })
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Slots> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Leave to fetch a segment's files, held until the segment is decoded:
    /// one of the open's `own`, or one of those spare. So a lone open
    /// fetches its own beyond one for each slot, and all opens together no
    /// more than their own and one for each slot. An open given up or
    /// failed lets its leaves go at once, while what it is decoding keeps
    /// its files until it ends: at most one segment more for each slot.
    pub(crate) async fn fetching<'a>(&'a self, own: &'a Semaphore) -> Option<SemaphorePermit<'a>> {
        crate::account::while_others_get_on(&self.moved, async {
            tokio::select! {
                biased;
                permit = own.acquire() => permit.ok(),
                permit = self.spare.acquire() => permit.ok(),
            }
        })
        .await
    }

    /// Every spare leave to fetch, held until dropped: an open then has its
    /// own alone. Nothing but a test calls it.
    #[doc(hidden)]
    pub async fn hold_spare_fetches(&self) -> Option<SemaphorePermit<'_>> {
        let all = u32::try_from(self.lock().slots).unwrap_or(u32::MAX);
        self.spare.acquire_many(all).await.ok()
    }

    /// A number for an open, by which its slots are counted.
    pub(crate) fn open(&self) -> u64 {
        self.opens.fetch_add(1, Ordering::Relaxed)
    }

    /// A slot for `open`, waited for in turn. While another open waits, one
    /// open holds all slots but one at the most, so that a large tenant's
    /// open leaves a slot for a small one's.
    pub(crate) async fn slot(self: &Arc<Self>, open: u64) -> Option<Slot> {
        let slot = {
            let (give, slot) = oneshot::channel();
            // The queue is the process's, and whom it wakes may be others.
            crate::account::unbooked(|| {
                let mut state = self.lock();
                state.waiting.push_back((open, give));
                self.grant(&mut state);
            });
            slot
        };
        crate::account::while_others_get_on(&self.moved, slot)
            .await
            .ok()
    }

    /// Give each free slot to the first waiting open that may hold another.
    fn grant(self: &Arc<Self>, state: &mut Slots) {
        state.waiting.retain(|(_, give)| !give.is_closed());
        while state.running < state.slots {
            let next = state.waiting.iter().position(|(open, _)| {
                let others = state.waiting.iter().any(|(other, _)| other != open);
                let most = match others {
                    true => (state.slots - 1).max(1),
                    false => state.slots,
                };
                state.held.get(open).copied().unwrap_or(0) < most
            });
            let Some((open, give)) = next.and_then(|next| state.waiting.remove(next)) else {
                return;
            };
            state.running += 1;
            state.peak = state.peak.max(state.running);
            *state.held.entry(open).or_default() += 1;
            let slot = Slot {
                decodes: self.clone(),
                open,
            };
            // Given up on meanwhile: put back here, not by its drop, which
            // would take the lock held.
            if let Err(unwanted) = give.send(slot) {
                state.put_back(open);
                std::mem::forget(unwanted);
            }
        }
    }

    /// Wait here while a test holds decodes.
    pub(crate) fn held_here(&self) {
        let until = std::time::Instant::now() + HELD_AT_MOST;
        let mut state = self.lock();
        while state.holding && std::time::Instant::now() < until {
            if state.released > 0 {
                state.released -= 1;
                return;
            }
            state = self
                .let_go
                .wait_timeout(state, Duration::from_millis(20))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Have `slots` slots from now on, and count the peak afresh. For tests.
    pub fn set_slots(self: &Arc<Self>, slots: usize) {
        let mut state = self.lock();
        let slots = slots.max(1);
        match slots.checked_sub(state.slots) {
            Some(more) => self.spare.add_permits(more),
            None => {
                self.spare.forget_permits(state.slots - slots);
            }
        }
        state.slots = slots;
        state.peak = state.running;
        self.grant(&mut state);
    }

    /// Have each decode from now on wait, its slot held, or let them all go.
    /// For tests.
    pub fn hold(&self, holding: bool) {
        let mut state = self.lock();
        state.holding = holding;
        state.released = 0;
        self.let_go.notify_all();
    }

    /// Let one held decode go. For tests.
    pub fn let_one_go(&self) {
        self.lock().released += 1;
        self.let_go.notify_all();
    }

    /// The slots held now, open by open from the oldest. For tests.
    pub fn held(&self) -> Vec<usize> {
        let state = self.lock();
        let mut held: Vec<_> = state.held.iter().collect();
        held.sort();
        held.into_iter().map(|(_, held)| *held).collect()
    }

    /// How many slots there are. For tests.
    pub fn slots(&self) -> usize {
        self.lock().slots
    }

    /// The most slots held at once since [`Self::set_slots`]. For tests.
    pub fn peak(&self) -> usize {
        self.lock().peak
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// M6-R1. The process's decodes are bounded by the cores it may run on.
    /// No test in this binary sets the slots.
    #[test]
    fn the_process_has_a_slot_for_each_core() {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        assert_eq!(Decodes::shared().slots(), cores);
    }
}
