//! The account an open's memory is booked to (node memory note, §2.6,
//! M6b): every allocation and free made while working for the open, as the
//! process's allocator tells [`note`] of it. Nothing is estimated.
//!
//! A thread works for an account while it holds what [`Account::enter`]
//! gives, and a future while it is [`Account::of`]'s. Buffers other threads
//! make, which this one only frees, are dropped [`unbooked`].

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::atomic::{AtomicIsize, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

/// How many counts an account is split among, a thread to one, so that the
/// threads of an open do not contend on a line of cache.
const COUNTS: usize = 64;

#[derive(Debug, Default)]
#[repr(align(128))]
struct Count(AtomicIsize);

/// What an account's net comes to.
#[derive(Debug)]
pub struct Account {
    counts: [Count; COUNTS],
    /// What other threads are making for it, not yet in hand.
    pending: AtomicIsize,
    /// Held while a buffer moves between `pending` and the counts, and while
    /// both are looked at, so that no look sees it in neither: across those
    /// few atomics only, never a read, a wait or an allocation.
    moves: Mutex<()>,
    /// Steps the work booked here has finished.
    steps: AtomicU64,
    /// The bytes of rows it holds applied and not yet in a segment.
    holding: AtomicUsize,
}

thread_local! {
    // Both `const` and with nothing to drop, so that an allocator may ask
    // at any time in a thread's life, and asking allocates nothing.
    static CURRENT: Cell<*const Account> = const { Cell::new(std::ptr::null()) };
    static PLACE: Cell<usize> = const { Cell::new(usize::MAX) };
}

fn place() -> usize {
    static PLACES: AtomicUsize = AtomicUsize::new(0);
    PLACE.with(|place| {
        if place.get() == usize::MAX {
            place.set(PLACES.fetch_add(1, Ordering::Relaxed) % COUNTS);
        }
        place.get()
    })
}

impl Account {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            counts: std::array::from_fn(|_| Count::default()),
            pending: AtomicIsize::new(0),
            moves: Mutex::new(()),
            steps: AtomicU64::new(0),
            holding: AtomicUsize::new(0),
        })
    }

    /// How many steps the work booked here has finished: a request to the
    /// store, a step on local disk, a task of its own. An open that stops
    /// adding to it has got no further (DW-1052).
    pub fn steps(&self) -> u64 {
        self.steps.load(Ordering::Relaxed)
    }

    /// The bytes of rows the open booked here holds applied and not yet in
    /// a segment, as it last said.
    pub fn holds(&self) -> usize {
        self.holding.load(Ordering::Relaxed)
    }

    /// The bytes booked and not yet freed: below zero if more was freed
    /// under it than was allocated.
    pub fn held(&self) -> isize {
        let counts = self.counts.iter();
        counts.map(|count| count.0.load(Ordering::Relaxed)).sum()
    }

    /// The bytes another thread is filling a buffer with for this account,
    /// not yet part of [`Self::held`]. Read beside it, use
    /// [`Self::covered`].
    pub fn pending(&self) -> isize {
        self.pending.load(Ordering::Relaxed)
    }

    /// What is booked and what is pending, as of one moment between the moves
    /// from one to the other: a buffer is in one of them, or for a moment in
    /// both.
    pub fn covered(&self) -> (isize, isize) {
        let _moves = self.moving();
        (self.held(), self.pending())
    }

    fn moving(&self) -> std::sync::MutexGuard<'_, ()> {
        // It guards no data, so a panic under it leaves nothing half made.
        self.moves.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Run `f` with this thread working for the account.
    pub fn during<T>(self: &Arc<Self>, f: impl FnOnce() -> T) -> T {
        let _entered = self.enter();
        f()
    }

    /// Have this thread work for the account until what is given back goes.
    /// Only here: what is given back must go in the reverse order of its
    /// making, as a block's locals do, or the thread is left naming an
    /// account that is gone.
    fn enter(self: &Arc<Self>) -> Entered {
        Entered::of(Some(self.clone()))
    }

    /// Measured, not for merge: run `work` on `pool`, its every thread
    /// working for the account meanwhile. One build at a time.
    pub(crate) fn on_pool<T: Send>(
        self: &Arc<Self>,
        pool: &rayon::ThreadPool,
        work: impl FnOnce() -> T + Send,
    ) -> T {
        pool.broadcast(|_| LENT_TO.set(Some(self.enter())));
        let done = pool.install(work);
        pool.broadcast(|_| LENT_TO.set(None));
        done
    }

    /// `future`, every poll and its drop booked to the account.
    pub fn of<F: Future>(self: &Arc<Self>, future: F) -> Accounted<F> {
        // Its own place on the heap is the account's too: an open's is large.
        let future = {
            let _entered = self.enter();
            Box::pin(future)
        };
        Accounted {
            future: ManuallyDrop::new(future),
            account: Some(self.clone()),
        }
    }
}

/// The account this thread works for, to hand on to another.
pub fn current() -> Option<Arc<Account>> {
    let account = CURRENT.with(Cell::get);
    // SAFETY: a thread's current account is kept alive by the `Entered`
    // that set it, for as long as it is current.
    (!account.is_null()).then(|| unsafe {
        Arc::increment_strong_count(account);
        Arc::from_raw(account)
    })
}

/// The work this thread does for an account, if any, finished a step.
pub(crate) fn stepped() {
    let account = CURRENT.with(Cell::get);
    // SAFETY: as in [`current`].
    if let Some(account) = unsafe { account.as_ref() } {
        account.steps.fetch_add(1, Ordering::Relaxed);
    }
}

/// The open this thread works for holds `bytes` of rows in memory now.
pub(crate) fn holding(bytes: usize) {
    let account = CURRENT.with(Cell::get);
    // SAFETY: as in [`current`].
    if let Some(account) = unsafe { account.as_ref() } {
        account.holding.store(bytes, Ordering::Relaxed);
    }
}

/// Wait for `turn` at something shared, `moved` counting what those who
/// have their turn get done with it: while that goes up, the one waiting
/// counts as getting on too.
pub(crate) async fn while_others_get_on<F: Future>(moved: &AtomicU64, turn: F) -> F::Output {
    let mut turn = std::pin::pin!(turn);
    let mut seen = moved.load(Ordering::Relaxed);
    loop {
        match tokio::time::timeout(LOOKED_AT_EVERY, turn.as_mut()).await {
            Ok(given) => {
                stepped();
                return given;
            }
            Err(_) => {
                let now = moved.load(Ordering::Relaxed);
                if now != seen {
                    seen = now;
                    stepped();
                }
            }
        }
    }
}

/// How often one waiting its turn looks whether others get on.
const LOOKED_AT_EVERY: Duration = Duration::from_millis(100);

/// Tell the account this thread works for, if it works for one, that `by`
/// bytes were allocated, or freed if below zero. For a global allocator: it
/// allocates nothing.
#[inline]
pub fn note(by: isize) {
    let account = CURRENT.with(Cell::get);
    // SAFETY: as in [`current`].
    if let Some(account) = unsafe { account.as_ref() } {
        account.counts[place()].0.fetch_add(by, Ordering::Relaxed);
    }
}

/// Whether this thread works for an account: for an allocator, to ask a
/// size only then.
#[inline]
pub fn booking() -> bool {
    !CURRENT.with(Cell::get).is_null()
}

/// What the node's allocator, jemalloc, gives out for `bytes`: its size
/// classes, 8, then every 16 to 128, then four to each doubling. For a
/// buffer another thread made, which the hook did not see given out.
pub(crate) fn given(bytes: usize) -> usize {
    match bytes {
        0 => 0,
        1..=8 => 8,
        9..=128 => bytes.next_multiple_of(16),
        _ => bytes.next_multiple_of(1 << ((bytes - 1).ilog2() - 2)),
    }
}

/// Bytes pending on the account this thread works for, while this is held.
#[doc(hidden)]
pub struct Pending(Option<Arc<Account>>, isize);

impl Pending {
    /// Of a buffer of `bytes`, at the size it is given out.
    #[must_use]
    pub fn of(bytes: usize) -> Self {
        #[cfg(test)]
        if bytes > 0 {
            MARKED.set(MARKED.get() + 1);
        }
        let pending = Self(current(), given(bytes) as isize);
        if let Some(account) = &pending.0 {
            account.pending.fetch_add(pending.1, Ordering::Relaxed);
        }
        pending
    }

    /// The buffer is here, `bytes` of it: booked, and pending no longer.
    pub(crate) fn arrived(mut self, bytes: usize) {
        // Nothing was pending of a piece whose size no one knew: there is no
        // move to make whole.
        let Some(account) = (self.1 != 0).then(|| self.0.take()).flatten() else {
            note(given(bytes) as isize);
            return;
        };
        let _moves = account.moving();
        note(given(bytes) as isize);
        between_the_two();
        account.pending.fetch_sub(self.1, Ordering::Relaxed);
    }

    /// A buffer of `bytes` is about to be let go: off the books, and pending
    /// until what is given back goes, so as to be neither counted once freed
    /// nor missed while still there.
    #[must_use]
    pub(crate) fn going(bytes: usize) -> Self {
        let going = Self(current(), given(bytes) as isize);
        if let Some(account) = &going.0 {
            let _moves = account.moving();
            account.pending.fetch_add(going.1, Ordering::Relaxed);
            between_the_two();
            note(-going.1);
        }
        going
    }
}

/// For a test to look between the two halves of a buffer's move.
#[cfg(not(test))]
fn between_the_two() {}

#[cfg(test)]
thread_local! {
    static BETWEEN: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    /// The buffers this thread marked pending, and the moves it made.
    pub(crate) static MARKED: Cell<usize> = const { Cell::new(0) };
    pub(crate) static MOVED: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
fn between_the_two() {
    MOVED.set(MOVED.get() + 1);
    if let Some(look) = BETWEEN.take() {
        look();
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        if let Some(account) = &self.0 {
            account.pending.fetch_sub(self.1, Ordering::Relaxed);
        }
    }
}

/// `theirs`, made where nothing was booked, as the current account's own: a
/// copy of it, so that its going takes off no more than was added. As it
/// came where there is no account.
pub(crate) fn taken<T: Clone>(theirs: T) -> T {
    if !booking() {
        return theirs;
    }
    let ours = theirs.clone();
    unbooked(|| drop(theirs));
    ours
}

/// The future `make` makes, made, polled and dropped booking nothing: for
/// a call to the object store or the coordinator, which keeps connections,
/// and what it needs for them, that are no one load's (node memory note,
/// M6b). What it gives back and a load keeps must be copied into the load's
/// own (see [`taken`]), and what it gives back and a load lets go, let go
/// [`unbooked`].
pub(crate) fn unaccounted<F: Future>(make: impl FnOnce() -> F) -> Accounted<F> {
    let future = unbooked(|| Box::pin(make()));
    Accounted {
        future: ManuallyDrop::new(future),
        account: None,
    }
}

/// Something another made where nothing was booked, dropped so too, however
/// it goes: read to its end, failed, or given up.
pub(crate) struct Theirs<T>(ManuallyDrop<T>);

impl<T> Theirs<T> {
    pub(crate) fn new(theirs: T) -> Self {
        Self(ManuallyDrop::new(theirs))
    }
}

impl<T> std::ops::Deref for Theirs<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::DerefMut for Theirs<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T> Drop for Theirs<T> {
    fn drop(&mut self) {
        // SAFETY: dropped once, here, and not used after.
        unbooked(|| unsafe { ManuallyDrop::drop(&mut self.0) });
    }
}

/// Run `f` booking nothing.
pub fn unbooked<T>(f: impl FnOnce() -> T) -> T {
    let _nothing = Entered::of(None);
    f()
}

/// `work`, booked on whichever thread runs it as this one books now: what it
/// captures is let go within that.
pub(crate) fn carried<T>(work: impl FnOnce() -> T + Send + 'static) -> impl FnOnce() -> T + Send {
    let account = current();
    move || match &account {
        Some(account) => account.during(work),
        None => work(),
    }
}

/// How many threads a pool has at the most, so that the threads there can be
/// grow with the decode slots and not with their square: with as many pools
/// as slots and [`REPLAY_POOLS`] more, at most four times that.
const THREADS_A_POOL: usize = 4;

/// How long a pool sits free before its threads' caches are flushed. Not as it
/// is given back: that raised the peak of 8 opens at once at 4 slots (568 MiB
/// against 461, medians of 5 runs), likely by leaving freed pages resident. At
/// 3 and 4 slots, flushing once idle and not flushing at all peak alike,
/// within the noise. Each pool is idle by itself: one can be flushed while
/// loads run on others.
const FLUSHED_AFTER_IDLE: Duration = Duration::from_secs(3);

/// How often the free pools are looked over for one that has sat that long.
const IDLE_LOOKED_FOR_EVERY: Duration = Duration::from_secs(1);

/// How many pools replays share, whatever the decode slots are.
const REPLAY_POOLS: usize = 4;

/// What a run is for, each with pools of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Work {
    /// A segment's decode, under a decode slot: as many pools as there are
    /// slots, so that no decode ever waits here and the slots alone say who
    /// goes next.
    Decode,
    /// A replay of logs, under no slot: [`REPLAY_POOLS`], which no decode
    /// waits behind.
    Replay,
}

/// A pool no run holds.
struct Free {
    pool: rayon::ThreadPool,
    since: Instant,
    /// Whether it has been flushed since it came free.
    flushed: bool,
}

impl Free {
    fn new(pool: rayon::ThreadPool) -> Self {
        Self {
            pool,
            since: Instant::now(),
            flushed: false,
        }
    }
}

/// Flush the pools that have sat free for [`FLUSHED_AFTER_IDLE`], once each.
/// The flush is queued on each thread of a pool while the pools are locked, so
/// it runs before anything a borrower sends it: a run that takes the pool as it
/// is flushed waits for that flush, and no other run waits.
fn flush_the_idle() {
    let mut pools = POOLS.lock().expect("pools lock");
    for of in pools.values_mut() {
        for free in &mut of.free {
            if !free.flushed && free.since.elapsed() >= FLUSHED_AFTER_IDLE {
                free.flushed = true;
                free.pool.spawn_broadcast(|_| flush_this_threads_cache());
            }
        }
    }
}

/// Start the thread that flushes idle pools, unless it has been. It only
/// tidies memory: where it cannot be started, loads go on, and the next one
/// tries again.
fn keep_the_pools() {
    static KEEPER: Mutex<Keeper> = Mutex::new(Keeper::NotStarted);
    start_keeper(&KEEPER, Instant::now(), || {
        std::thread::Builder::new()
            .name("vellev-pools".to_string())
            .spawn(|| loop {
                std::thread::sleep(IDLE_LOOKED_FOR_EVERY);
                flush_the_idle();
            })
            .map(drop)
    });
}

/// Where the keeper is in being started.
enum Keeper {
    NotStarted,
    Starting,
    /// When a start last failed.
    Failed(Instant),
    Started,
}

/// How long after a start that failed the next is tried: a node that cannot
/// start a thread is not asked to at every load, nor made to say so.
const KEEPER_RETRIED_AFTER: Duration = Duration::from_secs(60);

/// Start the keeper, unless it has been, is being, or failed to be a moment
/// ago. Nothing is locked while it starts.
fn start_keeper(keeper: &Mutex<Keeper>, now: Instant, spawn: impl FnOnce() -> std::io::Result<()>) {
    {
        let mut keeper = keeper.lock().expect("keeper lock");
        match *keeper {
            Keeper::Starting | Keeper::Started => return,
            Keeper::Failed(at) if now.duration_since(at) < KEEPER_RETRIED_AFTER => return,
            Keeper::NotStarted | Keeper::Failed(_) => *keeper = Keeper::Starting,
        }
    }
    // A start that panics is one that failed, not one still being made.
    let spawned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(spawn))
        .unwrap_or_else(|_| Err(std::io::Error::other("its start panicked")));
    let became = match spawned {
        Ok(()) => Keeper::Started,
        Err(error) => {
            tracing::warn!(%error, "no thread to flush idle load pools");
            Keeper::Failed(now)
        }
    };
    *keeper.lock().expect("keeper lock") = became;
}

/// The pools of one kind and size: made as they are first needed, and kept
/// for the life of the process. A thread that exits leaves memory behind it
/// (an epoch's garbage, a couple of KiB), which no account can be told of.
#[derive(Default)]
struct Pools {
    free: Vec<Free>,
    made: usize,
}

static POOLS: Mutex<BTreeMap<(Work, usize), Pools>> = Mutex::new(BTreeMap::new());
static GIVEN_BACK: Condvar = Condvar::new();

thread_local! {
    // What a lent pool's thread has entered, for as long as it is lent.
    static LENT_TO: RefCell<Option<Entered>> = const { RefCell::new(None) };
}

/// The threads a load's parallel work runs on. Where it has an account, each
/// run borrows a pool for itself, so that no thread takes up another load's
/// work and books it wrong, and gives it back as the run ends: how many
/// threads there are does not grow with the loads at once. A run may wait for
/// a pool, so it is made off the async threads. Without an account, the
/// caller's own threads.
pub(crate) struct Threads {
    account: Option<Arc<Account>>,
    size: usize,
}

/// Give back to the arenas what this thread keeps cached of what it freed.
///
/// An idle thread's cache is flushed by nothing else: jemalloc trims it as the
/// thread allocates, and its background thread purges only the arenas. With
/// every pool made and idle, the caches kept are outside every account: a probe
/// with pools of its own, of four threads, measured 52 MiB at 3 slots and
/// 196 MiB at 16 (emulated on 4 CPUs).
fn flush_this_threads_cache() {
    // SAFETY: `thread.tcache.flush` neither reads nor writes through any of
    // the pointers, all null.
    let failed = unsafe {
        tikv_jemalloc_sys::mallctl(
            c"thread.tcache.flush".as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            0,
        )
    };
    // Not asserted: this runs as a job no one waits for, where a panic ends
    // the process.
    if failed != 0 {
        tracing::warn!(failed, "a load thread's cache was not flushed");
    }
    #[cfg(test)]
    if failed == 0 {
        FLUSHED
            .lock()
            .expect("flushed lock")
            .push(std::thread::current().id());
    }
}

/// The threads that have flushed their cache.
#[cfg(test)]
static FLUSHED: Mutex<Vec<std::thread::ThreadId>> = Mutex::new(Vec::new());

/// A pool while it is lent: given back as this goes, however the work ends.
struct Lent {
    pool: Option<rayon::ThreadPool>,
    of: (Work, usize),
}

impl Drop for Lent {
    fn drop(&mut self) {
        let Some(pool) = self.pool.take() else {
            return;
        };
        pool.broadcast(|_| {
            LENT_TO.set(None);
        });
        // The pools are the process's: see the module's note.
        unbooked(|| {
            let mut pools = POOLS.lock().expect("pools lock");
            pools.entry(self.of).or_default().free.push(Free::new(pool));
            // Waiters for other pools are woken too, and look again.
            GIVEN_BACK.notify_all();
        });
    }
}

impl Threads {
    /// For `size` decode slots: up to [`THREADS_A_POOL`] threads a run.
    pub(crate) fn of_the_current_account(size: usize) -> Result<Self, String> {
        let threads = Self {
            account: current(),
            size,
        };
        // One of each made now, where a failure to make it can be told: no
        // run then waits for a pool that never comes.
        if threads.account.is_some() {
            unbooked(|| {
                keep_the_pools();
                let mut pools = POOLS.lock().expect("pools lock");
                for work in [Work::Decode, Work::Replay] {
                    let of = pools.entry((work, size)).or_default();
                    if of.made == 0 {
                        of.free.push(Free::new(Self::made(size)?));
                        of.made = 1;
                    }
                }
                Ok::<_, String>(())
            })?;
        }
        Ok(threads)
    }

    fn made(size: usize) -> Result<rayon::ThreadPool, String> {
        rayon::ThreadPoolBuilder::new()
            .num_threads(size.min(THREADS_A_POOL))
            .thread_name(|_| "vellev-open".to_string())
            .build()
            .map_err(|error| error.to_string())
    }

    /// A free pool, or a new one while there may be one more, or else the
    /// next one given back.
    fn borrowed(&self, work: Work) -> Lent {
        let of = (work, self.size);
        let most = match work {
            Work::Decode => self.size,
            Work::Replay => REPLAY_POOLS,
        };
        unbooked(|| {
            let mut pools = POOLS.lock().expect("pools lock");
            loop {
                let kept = pools.entry(of).or_default();
                if let Some(Free { pool, .. }) = kept.free.pop() {
                    return Lent {
                        pool: Some(pool),
                        of,
                    };
                }
                if kept.made < most {
                    // Where no more can be made, those there are do.
                    if let Ok(pool) = Self::made(self.size) {
                        kept.made += 1;
                        return Lent {
                            pool: Some(pool),
                            of,
                        };
                    }
                }
                pools = GIVEN_BACK.wait(pools).expect("pools lock");
            }
        })
    }

    /// A segment's decode, made under a decode slot.
    pub(crate) fn run<T: Send>(&self, work: impl FnOnce() -> T + Send) -> T {
        self.on(Work::Decode, work)
    }

    /// A replay of logs.
    pub(crate) fn replay<T: Send>(&self, work: impl FnOnce() -> T + Send) -> T {
        self.on(Work::Replay, work)
    }

    fn on<T: Send>(&self, kind: Work, work: impl FnOnce() -> T + Send) -> T {
        let Some(account) = &self.account else {
            return work();
        };
        let lent = self.borrowed(kind);
        let pool = lent.pool.as_ref().expect("lent until dropped");
        pool.broadcast(|_| LENT_TO.set(Some(account.enter())));
        pool.install(work)
    }
}

/// While held, its thread works for an account, or for none; and then for
/// whichever it worked for before. Kept to the thread that made it.
#[must_use]
struct Entered {
    _account: Option<Arc<Account>>,
    before: *const Account,
}

impl Entered {
    fn of(account: Option<Arc<Account>>) -> Self {
        let set = account.as_ref().map_or(std::ptr::null(), Arc::as_ptr);
        let before = CURRENT.with(|current| current.replace(set));
        Self {
            _account: account,
            before,
        }
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        // Before the account is let go of, with the fields.
        CURRENT.with(|current| current.set(self.before));
    }
}

/// See [`Account::of`].
pub struct Accounted<F> {
    future: ManuallyDrop<Pin<Box<F>>>,
    /// None for one that books nothing: see [`unaccounted`].
    account: Option<Arc<Account>>,
}

impl<F> Accounted<F> {
    /// The account, for whoever has yet to publish what the load made: the
    /// load is counted for as long as this is held.
    pub fn account(&self) -> Option<Arc<Account>> {
        self.account.clone()
    }
}

impl<F: Future> Future for Accounted<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let _entered = Entered::of(self.account.clone());
        self.future.as_mut().poll(context)
    }
}

impl<F> Drop for Accounted<F> {
    fn drop(&mut self) {
        let _entered = Entered::of(self.account.clone());
        // SAFETY: dropped once, here, and not used after.
        unsafe { ManuallyDrop::drop(&mut self.future) }
    }
}

/// The net of the account this thread works for. None where it works for
/// none, or where the process's allocator books nothing to it.
pub(crate) fn net() -> Option<isize> {
    let held = current()?.held();
    (held > 0).then_some(held)
}

/// What each account starts at, for what is made where it is not booked.
pub const FLOOR: u64 = 64 * 1024;

/// The accounts of the loads under way (node memory note, M6b).
#[derive(Default)]
pub struct Loads {
    /// Told of each account as it is made, for a test to read it once its
    /// load has ended.
    watch: Mutex<Option<Watch>>,
    /// Held weakly: an account lasts as long as its load, and as whatever
    /// work of it goes on after.
    accounts: Mutex<Vec<Weak<Account>>>,
}

type Watch = Box<dyn Fn(Arc<Account>) + Send>;

impl std::fmt::Debug for Loads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Loads").finish_non_exhaustive()
    }
}

impl Loads {
    /// Have `told` handed each account made from now on. For tests.
    #[doc(hidden)]
    pub fn watch(&self, told: impl Fn(Arc<Account>) + Send + 'static) {
        *self.watch.lock().expect("watch lock") = Some(Box::new(told));
    }

    /// The load `make` makes, booked to an account of its own among these.
    /// Made within it, so that what the load itself takes on the heap is its
    /// own as much as its going is.
    pub fn of<F: Future>(&self, make: impl FnOnce() -> F) -> Accounted<F> {
        let account = Account::new();
        unbooked(|| {
            let mut accounts = self.accounts.lock().expect("accounts lock");
            accounts.retain(|account| account.strong_count() > 0);
            accounts.push(Arc::downgrade(&account));
            if let Some(told) = self.watch.lock().expect("watch lock").as_ref() {
                told(account.clone());
            }
        });
        let load = account.during(make);
        account.of(load)
    }

    /// What the loads under way hold, each at [`FLOOR`], what is booked to it
    /// and what other threads are filling buffers with for it from a local
    /// file. Such a buffer counts from when it is asked for, before the other
    /// thread has made it: while a file read whole waits for that thread, it
    /// is reported at up to twice what is held of it. A piece of a stream is
    /// counted only once it is here. None where the process's allocator books
    /// nothing.
    pub fn loading(&self) -> Option<u64> {
        counting().then(|| self.sum())
    }

    fn sum(&self) -> u64 {
        let mut accounts = self.accounts.lock().expect("accounts lock");
        let mut loading = 0;
        accounts.retain(|account| {
            let Some(account) = account.upgrade() else {
                return false;
            };
            let (held, pending) = account.covered();
            loading += FLOOR + u64::try_from(held + pending).unwrap_or(0);
            true
        });
        loading
    }
}

/// Whether the process's allocator books what it gives out: asked by giving
/// it something to book.
fn counting() -> bool {
    let account = Account::new();
    let _entered = account.enter();
    let asked = std::hint::black_box(Box::new([0u8; 64]));
    let counting = account.held() > 0;
    drop(asked);
    counting
}

#[cfg(test)]
mod tests {
    use super::{
        given, start_keeper, Account, Keeper, Loads, Pending, Threads, BETWEEN, FLOOR, FLUSHED,
        KEEPER_RETRIED_AFTER,
    };
    use std::alloc::{GlobalAlloc, Layout};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A look taken while a buffer is on its way, in either direction, by an
    /// account or through what the node reports, waits for the move to end:
    /// it never sees the buffer in neither count.
    #[test]
    fn a_buffer_on_its_way_is_never_seen_in_neither() {
        const BYTES: usize = 1 << 20;
        for (going, reported) in [(false, false), (true, false), (false, true), (true, true)] {
            let loads = std::sync::Arc::new(Loads::default());
            let told = std::sync::Arc::new(std::sync::Mutex::new(None));
            loads.watch({
                let told = told.clone();
                move |account| *told.lock().unwrap() = Some(account)
            });
            let load = loads.of(|| async {});
            let account = told.lock().unwrap().take().unwrap();
            let (saw, seen) = std::sync::mpsc::channel();
            let seen = std::sync::Arc::new(std::sync::Mutex::new(seen));
            let look = {
                let (seen, looked, loads) = (seen.clone(), account.clone(), loads.clone());
                move || {
                    std::thread::spawn(move || {
                        let counted = if reported {
                            (loads.sum() - FLOOR) as isize
                        } else {
                            let (held, pending) = looked.covered();
                            held + pending
                        };
                        saw.send(counted).unwrap();
                    });
                    let wait = std::time::Duration::from_millis(200);
                    let early = seen.lock().unwrap().recv_timeout(wait);
                    assert!(early.is_err(), "looked in the middle of a move: {early:?}");
                }
            };
            // The buffer stays the load's until the look is in.
            let held = account.during(|| {
                let filled = Pending::of(BYTES);
                if going {
                    filled.arrived(BYTES);
                    BETWEEN.set(Some(Box::new(look)));
                    Some(Pending::going(BYTES))
                } else {
                    BETWEEN.set(Some(Box::new(look)));
                    filled.arrived(BYTES);
                    None
                }
            });
            let wait = std::time::Duration::from_secs(10);
            let counted = seen.lock().unwrap().recv_timeout(wait).unwrap();
            assert!(
                counted >= BYTES as isize,
                "{counted} counted, going {going}"
            );
            drop((held, load));
        }
    }

    /// However many loads run parallel work at once, the threads they run on
    /// are those of as many pools as there are slots, and no more.
    #[test]
    fn loads_at_once_run_on_a_bounded_set_of_threads() {
        use rayon::prelude::*;
        const LOADS: usize = 12;
        const SIZE: usize = 3;
        let ran_on = std::sync::Mutex::new(std::collections::HashSet::new());
        // Every load holds its threads before any runs, so that all are held
        // at once.
        let held = std::sync::Barrier::new(LOADS);
        std::thread::scope(|scope| {
            for _ in 0..LOADS {
                scope.spawn(|| {
                    let threads = Account::new().during(|| Threads::of_the_current_account(SIZE));
                    let threads = threads.unwrap();
                    held.wait();
                    threads.run(|| {
                        (0..64).into_par_iter().for_each(|_| {
                            ran_on.lock().unwrap().insert(std::thread::current().id());
                            std::thread::sleep(std::time::Duration::from_millis(1));
                        });
                    });
                });
            }
        });
        let ran_on = ran_on.lock().unwrap().len();
        assert!(ran_on <= SIZE * SIZE, "{ran_on} threads ran");
    }

    /// As many loads decode at once as there are decode slots, which is the
    /// size asked for: none waits on another for its threads.
    #[test]
    fn as_many_loads_decode_at_once_as_there_are_slots() {
        const SLOTS: usize = 8;
        let inside = AtomicUsize::new(0);
        let together = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..SLOTS {
                scope.spawn(|| {
                    let threads = Account::new().during(|| Threads::of_the_current_account(SLOTS));
                    threads.unwrap().run(|| {
                        inside.fetch_add(1, Ordering::SeqCst);
                        for _ in 0..500 {
                            if inside.load(Ordering::SeqCst) == SLOTS {
                                together.fetch_add(1, Ordering::SeqCst);
                                return;
                            }
                            std::thread::sleep(std::time::Duration::from_millis(10));
                        }
                    });
                });
            }
        });
        assert_eq!(together.load(Ordering::SeqCst), SLOTS, "ran at once");
    }

    /// A pool is flushed once it has sat idle, on every thread of it, and not
    /// as it is given back: a flush between one load and the next leaves more
    /// freed pages resident while loads go on, and an idle pool's cache is
    /// flushed by nothing else.
    #[test]
    fn a_pool_is_flushed_once_it_sits_idle_and_not_before() {
        use rayon::prelude::*;
        // A size no other test asks for: these pools are this test's alone.
        let began = std::time::Instant::now();
        let threads = Account::new().during(|| Threads::of_the_current_account(5));
        let on: Vec<std::thread::ThreadId> = threads.unwrap().run(|| {
            (0..rayon::current_num_threads())
                .into_par_iter()
                .map(|_| rayon::broadcast(|_| std::thread::current().id()))
                .flatten_iter()
                .collect()
        });
        let flushed = || {
            let flushed = FLUSHED.lock().unwrap();
            on.iter().filter(|id| flushed.contains(id)).count()
        };
        loop {
            let now = flushed();
            if now > 0 {
                let sat = began.elapsed();
                assert!(
                    sat >= std::time::Duration::from_secs(3),
                    "flushed after {sat:?}"
                );
            }
            if now == on.len() {
                break;
            }
            assert!(began.elapsed().as_secs() < 30, "a thread kept its cache");
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }

    /// A keeper that could not be started is tried again, but not by every
    /// load that follows; and nothing is locked while it is being started, so
    /// no load waits on the start of a thread.
    #[test]
    fn a_keeper_that_could_not_start_is_tried_again_after_a_while() {
        let keeper = std::sync::Mutex::new(Keeper::NotStarted);
        let began = std::time::Instant::now();
        let tries = std::cell::Cell::new(0);
        let start = |at, starts: bool| {
            start_keeper(&keeper, at, || {
                tries.set(tries.get() + 1);
                assert!(keeper.try_lock().is_ok(), "locked across the start");
                // A load that comes meanwhile starts no second one.
                start_keeper(&keeper, at, || panic!("two started at once"));
                match starts {
                    true => Ok(()),
                    false => Err(std::io::Error::other("no thread")),
                }
            });
        };
        start(began, false);
        for _ in 0..100 {
            start(began, true);
        }
        assert_eq!(tries.get(), 1, "tried again at once");
        start(began + KEEPER_RETRIED_AFTER, true);
        start(began + 2 * KEEPER_RETRIED_AFTER, true);
        assert_eq!(tries.get(), 2, "tried until it started, then no more");
    }

    /// A start that panics is a start that failed: tried again, and the load
    /// that made it goes on.
    #[test]
    fn a_keeper_whose_start_panicked_is_tried_again() {
        let keeper = std::sync::Mutex::new(Keeper::NotStarted);
        let began = std::time::Instant::now();
        start_keeper(&keeper, began, || panic!("no thread"));
        let mut tries = 0;
        start_keeper(&keeper, began + KEEPER_RETRIED_AFTER, || {
            tries += 1;
            Ok(())
        });
        assert_eq!(tries, 1);
    }

    /// A pool's threads do not grow with the decode slots past four, so the
    /// threads there can be grow with the slots and not with their square.
    #[test]
    fn a_pool_has_no_more_than_four_threads() {
        for (slots, most) in [(2, 2), (4, 4), (16, 4)] {
            let threads = Account::new().during(|| Threads::of_the_current_account(slots));
            let ran_on = threads.unwrap().run(rayon::current_num_threads);
            assert_eq!(ran_on, most, "of {slots} slots");
        }
    }

    #[test]
    fn what_is_given_is_what_jemalloc_gives() {
        let mut sizes: Vec<usize> = (1..=20_000).collect();
        for power in 14..=25 {
            let at = 1 << power;
            sizes.extend([at - 1, at, at + 1, at + at / 3]);
        }
        for bytes in sizes {
            let layout = Layout::from_size_align(bytes, 1).unwrap();
            // SAFETY: a size above zero, freed as it was asked for.
            let got = unsafe {
                let at = tikv_jemallocator::Jemalloc.alloc(layout);
                assert!(!at.is_null());
                let got = tikv_jemallocator::usable_size(at);
                tikv_jemallocator::Jemalloc.dealloc(at, layout);
                got
            };
            assert_eq!(given(bytes), got, "{bytes}");
        }
    }
}
