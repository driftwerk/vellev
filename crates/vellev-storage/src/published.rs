//! A partition's state, which can only be changed so that what it comes to
//! is published with the change: read without the state's lock, by a node
//! for its metrics and its memory budget, it follows each change before the
//! next is made, though the state's readers may be let in a moment before it
//! is published.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{
    Arc, Condvar, Mutex, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError,
};
use std::time::Duration;

use tokio::runtime::{Handle, RuntimeFlavor};

use crate::freed::{self, Whole};
use crate::state::{Discarded, Figures, Merging, State};

/// The longest a free waits where a test holds it, were the test never to
/// let it go.
const HELD_AT_MOST: Duration = Duration::from_secs(60);

/// Run `f`, which may hold its thread for long (a lock to be waited for, a
/// page of a file to be read in), with the thread's other async work handed
/// to another first, so that no timer or task of the runtime waits on it.
///
/// On a runtime of one thread there is nothing to hand it to, and off any
/// runtime nothing to hand over: `f` is run as it is. What else the calling
/// task polls (a `join!`, a `select!`) does wait.
pub fn off_the_runtime<T>(f: impl FnOnce() -> T) -> T {
    match Handle::try_current().map(|runtime| runtime.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(f),
        _ => f(),
    }
}

/// The longest between two looks of one who waits for the state to be
/// readable.
const LOOKED_EVERY: Duration = Duration::from_millis(10);

/// Where a test holds what a merge's commit took out of a partition, as its
/// free is about to begin. Not for use.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct FreesHeld {
    let_go: Mutex<bool>,
    told: Condvar,
    reached: AtomicUsize,
}

impl FreesHeld {
    /// How many frees have come to where they are held.
    pub fn reached(&self) -> usize {
        self.reached.load(Ordering::SeqCst)
    }

    /// Let every free held go, and those to come pass.
    pub fn let_go(&self) {
        *self.let_go.lock().expect("held lock") = true;
        self.told.notify_all();
    }

    /// Wait here until let go, at most [`HELD_AT_MOST`].
    pub(crate) fn wait(&self) {
        self.reached.fetch_add(1, Ordering::SeqCst);
        let let_go = self.let_go.lock().expect("held lock");
        let held = self
            .told
            .wait_timeout_while(let_go, HELD_AT_MOST, |let_go| !*let_go);
        drop(held.expect("held lock"));
    }
}

/// The state, and what it came to as it was last changed. The fields are
/// private, so that nothing changes the state but [`Self::changing`] and
/// [`Self::applying`], which publish what it comes to under the same lock.
#[derive(Debug, Default)]
pub(crate) struct Published {
    state: RwLock<State>,
    /// Counts every change of the state's layers (a flush, a merge, curves,
    /// a restore, a state loaded in its place). Only [`Self::changing`]
    /// adds to it, with the state's lock held for writing, and it is only
    /// read with the lock held ([`Self::read_layers`]), so that what a
    /// reader sees of it belongs to the state it sees.
    layers: AtomicU64,
    figures: Mutex<Figures>,
    /// How the partition's writer merges, once one has said, with what its
    /// vectors going up hold in memory if its store spills them.
    merging: Mutex<Option<(Merging, Option<usize>)>>,
    /// Whether dead rows are being reclaimed (see
    /// [`crate::Writer::reclaim_dead`]): a merge is then planned, and told
    /// due, by [`State::merge_reclaiming`].
    reclaiming: std::sync::atomic::AtomicBool,
    /// Held while what the state comes to is worked out and stored.
    publishing: Mutex<()>,
    /// What a checkpoint took out of the state still holds, until it is
    /// freed: see [`Self::freeing`].
    freeing: Arc<AtomicUsize>,
    /// Where a test holds frees, if it does: see [`Self::hold_frees`].
    frees_held: Mutex<Option<Arc<FreesHeld>>>,
    /// Where a test holds the free of what each lot of an open discards.
    #[cfg(test)]
    pub(crate) lot_frees_held: Mutex<Option<Arc<FreesHeld>>>,
    /// Told who is to hear that the state is freed, if anyone is: see
    /// [`crate::Partition::closing_once_freed`].
    whole: OnceLock<Whole>,
    /// The last field, so that it is dropped after the state.
    after: Uncarry,
}

/// Puts back what a thread carried before a state was dropped on it.
#[derive(Debug, Default)]
struct Uncarry(Option<Option<Whole>>);

impl Drop for Uncarry {
    fn drop(&mut self) {
        if let Some(before) = self.0.take() {
            freed::carry(before);
        }
    }
}

/// Runs before the fields are dropped, so that the frees the state's going
/// sends off hold what hears of them.
impl Drop for Published {
    fn drop(&mut self) {
        if let Some(whole) = self.whole.get() {
            self.after.0 = Some(freed::carry(Some(whole.clone())));
        }
    }
}

impl Published {
    /// Keep `whole` until the state and all it was made of are freed.
    pub(crate) fn closing_once_freed(&self, whole: Whole) {
        let _ = self.whole.set(whole);
    }

    /// What a free of anything taken out of the state is to hold.
    pub(crate) fn whole(&self) -> Option<Whole> {
        self.whole.get().cloned()
    }

    /// Wait, holding no thread, until the state can be read: not while a
    /// change holds its lock or waits for it. For a caller there may be any
    /// number of, as of requests: each that waits for the lock itself keeps
    /// a thread of the blocking pool ([`off_the_runtime`]), which searches
    /// and commits need, and with none left the runtime's threads wait
    /// after all. A change that comes between this and the read is waited
    /// for by the read.
    pub(crate) async fn readable(&self) {
        let mut wait = Duration::from_micros(100);
        while matches!(self.state.try_read(), Err(TryLockError::WouldBlock)) {
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(LOOKED_EVERY);
        }
    }

    /// The state's lock for reading. One held or waited for by a writer is
    /// waited for [`off_the_runtime`]: a search holds it for as long as it
    /// runs, and a commit waiting for it holds back the readers after it.
    fn locked(&self) -> RwLockReadGuard<'_, State> {
        match self.state.try_read() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => {
                off_the_runtime(|| self.state.read().expect("partition lock"))
            }
            Err(TryLockError::Poisoned(_)) => panic!("partition lock"),
        }
    }

    /// As [`Self::locked`], for writing.
    fn locked_to_change(&self) -> RwLockWriteGuard<'_, State> {
        match self.state.try_write() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => {
                off_the_runtime(|| self.state.write().expect("partition lock"))
            }
            Err(TryLockError::Poisoned(_)) => panic!("partition lock"),
        }
    }

    /// Run `f` against the state as it is. The lock is a blocking one and
    /// is never held across an await.
    pub(crate) fn read<T>(&self, f: impl FnOnce(&State) -> T) -> T {
        f(&self.locked())
    }

    /// As [`Self::read`], also giving the layer generation of the state `f`
    /// sees: it differs between two looks if the layers changed between
    /// them, which the position does not always say (a merge leaves it).
    pub(crate) fn read_layers<T>(&self, f: impl FnOnce(&State, u64) -> T) -> T {
        let state = self.locked();
        // Written only under the write lock, which this read excludes.
        f(&state, self.layers.load(Ordering::Relaxed))
    }

    /// What the state came to as it was last changed, read without its
    /// lock, so never waiting on a change under way.
    pub(crate) fn figures(&self) -> Figures {
        *self.figures.lock().expect("figures lock")
    }

    /// What a checkpoint took out of the state is counted at until it is
    /// freed. It is apart from what the state comes to, and nothing acts on
    /// it: it goes by itself, so a sweep that let tenants go or stopped
    /// merges for it would pay for good for what lasts moments. Read
    /// without the lock.
    pub(crate) fn freeing(&self) -> usize {
        self.freeing.load(Ordering::SeqCst)
    }

    /// Hold each merge's commit's free from now on: see [`FreesHeld`].
    pub(crate) fn hold_frees(&self) -> Arc<FreesHeld> {
        let held = Arc::new(FreesHeld::default());
        *self.frees_held.lock().expect("frees held lock") = Some(held.clone());
        held
    }

    /// Change the state as `f` does, under its lock, and publish all it
    /// then comes to before any other change, so that what is published
    /// follows the changes in their order: for any change of its segments
    /// (a flush, a merge, curves, a restore, a state loaded in its place).
    /// Published with the lock held only for reading, as looking for a merge
    /// due walks the segments: searches under way or arriving go on beside
    /// it, though not once a change waits for the lock.
    pub(crate) fn changing<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        let mut state = self.locked_to_change();
        let changed = f(&mut state);
        self.layers.fetch_add(1, Ordering::Relaxed);
        // No change comes between: the lock is never let go.
        let state = RwLockWriteGuard::downgrade(state);
        self.publish(&state);
        changed
    }

    /// Publish what `state` comes to.
    fn publish(&self, state: &State) {
        // One at a time, from the look at the flag to the store: under the
        // read lock two may publish at once, and the one that looked before
        // the flag changed must not store last.
        let _one = self.publishing.lock().expect("publishing lock");
        let mut figures = state.figures();
        if let Some((merging, spilled)) = &*self.merging.lock().expect("merging lock") {
            figures.full_unclustered = state.full_unclustered(merging);
            figures.index_missing = state.index_missing(merging.clustered_above);
            let due = match self.reclaiming() {
                true => state.merge_reclaiming(&merging.reclaiming(), *spilled),
                false => state.merge_within(merging, *spilled),
            };
            figures.merge_due = due.0.is_some();
        }
        *self.figures.lock().expect("figures lock") = figures;
    }

    /// Whether dead rows are being reclaimed.
    pub(crate) fn reclaiming(&self) -> bool {
        self.reclaiming.load(Ordering::SeqCst)
    }

    /// Reclaim dead rows, and publish afresh where that changes which merges
    /// are due.
    pub(crate) fn start_reclaiming(&self) {
        if !self.reclaiming.swap(true, Ordering::SeqCst) {
            self.republish();
        }
    }

    /// Stop reclaiming, and publish what `state`, whose lock the caller holds,
    /// then comes to.
    pub(crate) fn stop_reclaiming(&self, state: &State) {
        if self.reclaiming.swap(false, Ordering::SeqCst) {
            self.publish(state);
        }
    }

    /// Count full segments, and tell a merge due, as `merging` and `spilled`
    /// have them from now on.
    pub(crate) fn merging_as(&self, merging: Merging, spilled: Option<usize>) {
        let state = self.locked_to_change();
        *self.merging.lock().expect("merging lock") = Some((merging, spilled));
        self.publish(&state);
    }

    /// Publish afresh what the state comes to, as for a merge that rows dead
    /// since the last change of segments may have made due, or no longer.
    /// Under the read lock, which every change excludes.
    pub(crate) fn republish(&self) {
        self.publish(&self.locked());
    }

    /// As [`Self::changing`], for adopting a checkpoint: what `f` takes out
    /// of the state goes on being counted, in [`Self::freeing`], until it is
    /// freed.
    pub(crate) fn adopting(&self, f: impl FnOnce(&mut State) -> Discarded) -> Discarded {
        self.changing(|state| {
            let mut discarded = f(state);
            discarded.count_in(&self.freeing);
            discarded.whole = self.whole();
            if discarded.replaced() {
                discarded.held = self.frees_held.lock().expect("frees held lock").clone();
            }
            discarded
        })
    }

    /// As [`Self::changing`], for applying a commit, which changes the
    /// memtable and which rows are live, never the segments: what it holds,
    /// its charge, which goes with the live rows, and what waits for a flush
    /// are worked out afresh, and the segments' counts and probes kept as
    /// they were. So is the count of full segments, which deaths can lower,
    /// and whether a merge is due, which they can change: both are as of the
    /// last change of segments or [`Self::republish`], as working them out at
    /// every commit would be too dear.
    pub(crate) fn applying<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        let mut state = self.locked_to_change();
        let changed = f(&mut state);
        let mut figures = self.figures.lock().expect("figures lock");
        *figures = Figures {
            position: state.position(),
            resident: state.resident(),
            charge: state.charge(),
            resident_live: state.resident_live(),
            unflushed: state.unflushed(),
            unflushed_bytes: state.unflushed_bytes(),
            unflushed_live: state.unflushed_live(),
            unflushed_vectors: state.unflushed_vectors(),
            ..*figures
        };
        debug_assert_eq!(
            *figures,
            Figures {
                full_unclustered: figures.full_unclustered,
                index_missing: figures.index_missing,
                merge_due: figures.merge_due,
                ..state.figures()
            },
            "applying a commit changed what only a change of segments may"
        );
        changed
    }

    /// Whether a change holds the state's lock now, as a test asks of a
    /// state nothing else is writing to.
    #[cfg(test)]
    pub(crate) fn being_changed(&self) -> bool {
        matches!(self.state.try_read(), Err(TryLockError::WouldBlock))
    }

    /// Change the state without publishing it: only for a test that sets
    /// up what no change makes.
    #[cfg(test)]
    pub(crate) fn unpublished<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        f(&mut self.state.write().expect("partition lock"))
    }
}
