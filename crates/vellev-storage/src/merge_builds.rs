//! The merge builds a node runs at once (merge note, step 3, §7 and §7.7).
//!
//! A merge takes a turn among at most [`MERGE_BUILDS`] before it gathers a
//! row, and reckons what its build holds at its peak. Both are held by
//! everything that holds what the merge gathered or built: the merge
//! itself, its build off the async threads, and every copy of the bytes it
//! uploads, wherever it is. They are let go with the last of those, not
//! when the merge is dropped: a stopped build that runs on, or a store's
//! thread still writing what it uploaded, holds its turn, so that no
//! further merge gathers beside it. What a stopped merge is reckoned to
//! hold counts as draining until then.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use vellev_index::pool::Passes;
use vellev_index::stop::Stop;

use crate::coordinator::PartitionKey;
use crate::gate::{Ask, Charge, Gate, Permit};
use crate::stopping::{MergeStage, Stopping};
use crate::Result;

/// How many merges a node builds at once. What a merge gathers, a copy of
/// its run's live rows and their vectors, is the bulk of what it holds, so
/// the node's merges hold at most this many times the largest.
pub const MERGE_BUILDS: usize = 2;

/// Where a build's sections run: on the pool of the slot its merge holds,
/// or, without one, on rayon's global pool. A build's top level, its serial
/// glue, its turn to tune and the waits between its sections, stays on the
/// thread that runs the build, never on the pool.
///
/// A pool serves one build at a time, the merge that holds its slot, so
/// nothing of another build is ever queued there. On a pool shared by two,
/// a thread waiting in one build's section would take the other's on,
/// whatever the size of either, as rayon gives a waiting worker whatever
/// else is queued, and the first could neither end nor heed its stop until
/// the other's had (review of #169).
#[derive(Clone, Copy, Debug)]
pub(crate) struct OnPool<'a> {
    /// The merge's build, if it is one.
    build: Option<&'a MergeBuild>,
}

/// Whether each section's thread is kept, as a test asks: see
/// [`sections_ran_on`].
static RECORDING: AtomicBool = AtomicBool::new(false);
static RAN_ON: Mutex<Vec<SectionRan>> = Mutex::new(Vec::new());

/// Whether a test is told of each stage: see [`tell_stages`].
static TELLING: AtomicBool = AtomicBool::new(false);
static TOLD: OnceLock<Told> = OnceLock::new();

/// What hears of a stage: the merge, if it is a merge's, the stage's name,
/// and whether it ends there. Not for use.
#[doc(hidden)]
pub type Told = fn(Option<u64>, &'static str, bool);

/// Tell `told` where each section of a build starts and ends and where each
/// timed phase of a merge ends, from now on, or with none no more. The first
/// given is the one told for as long as the process lasts. For tests that
/// weigh a merge stage by stage.
#[doc(hidden)]
pub fn tell_stages(told: Option<Told>) {
    TELLING.store(told.is_some(), Ordering::SeqCst);
    if let Some(told) = told {
        TOLD.get_or_init(|| told);
    }
}

/// See [`tell_stages`].
pub(crate) fn tell(merge: Option<u64>, stage: &'static str, ended: bool) {
    if TELLING.load(Ordering::SeqCst) {
        if let Some(told) = TOLD.get() {
            told(merge, stage, ended);
        }
    }
}

/// A section as [`sections_ran_on`] kept it.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SectionRan {
    /// The merge whose build it was, numbered as they took their turns; a
    /// flush's or a load's has none.
    pub merge: Option<u64>,
    pub thread: String,
    pub name: &'static str,
}

/// Keep, from now on, the thread each build's section runs on and the
/// merge whose build it was, or stop keeping them; and give back those
/// kept so far. For tests that show which pool each build's sections run
/// on.
#[doc(hidden)]
pub fn sections_ran_on(keep: bool) -> Vec<SectionRan> {
    RECORDING.store(keep, Ordering::SeqCst);
    std::mem::take(&mut *lock(&RAN_ON))
}

impl<'a> OnPool<'a> {
    /// For a build that is no merge's, a flush's or a load's: its sections
    /// on rayon's global pool.
    pub(crate) fn global() -> Self {
        Self { build: None }
    }

    /// For `build`, a merge's: its sections on its slot's pool if it holds
    /// one.
    pub(crate) fn merge(build: &'a MergeBuild) -> Self {
        Self { build: Some(build) }
    }

    /// Run the section `section`, named `name`, where this says.
    pub(crate) fn section<R: Send>(
        self,
        name: &'static str,
        section: impl FnOnce() -> R + Send,
    ) -> R {
        let merge = self.build.map(MergeBuild::number);
        let noted = move || {
            if RECORDING.load(Ordering::SeqCst) {
                lock(&RAN_ON).push(SectionRan {
                    merge,
                    thread: std::thread::current().name().unwrap_or("").to_string(),
                    name,
                });
            }
            tell(merge, name, false);
            let ran = section();
            tell(merge, name, true);
            ran
        };
        match self.build.and_then(MergeBuild::pool) {
            Some(pool) => {
                debug_assert_eq!(
                    rayon::current_thread_index(),
                    None,
                    "a section asked for from a pool's thread"
                );
                pool.install(noted)
            }
            None => noted(),
        }
    }
}

impl Passes for OnPool<'_> {
    fn pass<R: Send>(self, name: &'static str, pass: impl FnOnce() -> R + Send) -> R {
        self.section(name, pass)
    }
}

/// The longest a build waits where a test holds it, were the test never to
/// let it go.
const HELD_AT_MOST: Duration = Duration::from_secs(60);

/// How long a turn granted to a merge that gave way to a flush is kept for
/// its next attempt, at the most: past a flush, which takes seconds, and
/// far short of a build, which takes minutes. One not taken up by then, as
/// by a writer whose rounds have stopped, is let go.
const PARKED_AT_MOST: Duration = Duration::from_secs(60);

/// How long a merge holding its turn waits for its partition's building
/// lock, at the most, while nothing else may use the turn: about five times
/// a healthy flush's 99th percentile, so that it comes through its own
/// tenant's flush with its turn, and far short of a restore. Past that it
/// gives the turn back. With one turn on a node this idles every merge
/// there: timed as [`crate::timings::MergePhase::TurnIdle`].
pub const TURN_IDLE_AT_MOST: Duration = Duration::from_secs(10);

/// How long what a store keeps of a stopped or failed merge's bytes holds
/// its turn at most: longer than any store's own write of them may take, a
/// cache's local copy of three gigabytes on a disk at 20 MiB a second and
/// its turn for a thread included, so that only a write that will not end
/// is let go of early. Then the turn goes, and what the write holds is no
/// longer counted, said in the log: a writer's merges would otherwise wait
/// behind it for good.
const STORE_HELD_AT_MOST: Duration = Duration::from_secs(10 * 60);

/// How often a build a test holds asks whether to go on, and a merge
/// waiting for its turn whether a flush is due.
pub(crate) const ASKS_EVERY: Duration = Duration::from_millis(20);

/// How far past its planned reckoning a merge's gathered one may come before
/// it is outside what the plan's bound covers: 1.3 of a peak that is at most
/// twice the plan.
const OVER_PLAN: f64 = 2.6;

/// A node's merge builds: their turns, and what each under way is reckoned
/// to hold. Shared by every writer the node opens; a writer on its own has
/// one of its own.
#[derive(Debug)]
pub struct MergeBuilds {
    turns: Gate,
    /// See [`Self::fitting_in`].
    room: OnceLock<Arc<dyn Room>>,
    /// See [`Self::waited_for_room`].
    waited_for_room: AtomicU64,
    /// Each build under way, from its turn to the end of the last work
    /// that holds what it gathered or built.
    under_way: Mutex<Vec<Arc<Reckoned>>>,
    /// Where a test has builds wait, if anywhere: see [`Self::hold`].
    holding: Mutex<Option<Holding>>,
    let_go: Condvar,
    /// How many builds wait where a test holds them now.
    held: AtomicUsize,
    /// See [`Self::held_let_go`].
    held_let_go: AtomicU64,
    /// See [`Self::over_cap`], [`Self::over_plan`] and
    /// [`Self::reckon_gathered_times`], the last above one.
    over_cap: AtomicU64,
    over_plan: AtomicU64,
    gathered_times_above_one: AtomicUsize,
    /// See [`Self::abandoned`].
    abandoned: AtomicUsize,
    /// How many builds a test has let go one at a time, not yet gone on.
    released: AtomicUsize,
    /// How many rows the gather last to come to a chunk had copied by then.
    last_gathered: AtomicUsize,
    /// How long a turn granted to a merge that gave way to a flush is kept
    /// for its next attempt: see [`Self::park_for`].
    parked_at_most: Mutex<Duration>,
    /// How long a merge holding its turn waits for its partition's
    /// building lock, at the most: see [`Self::idle_for`].
    idle_at_most: Mutex<Duration>,
    /// How long what a store keeps of a stopped or failed merge's bytes
    /// holds its turn at most: see [`Self::let_go_held_after`].
    held_at_most: Mutex<Duration>,
    /// What the last build to end was reckoned to hold, as it was planned
    /// and once its rows were gathered.
    last_planned: AtomicUsize,
    last_reckoned: AtomicUsize,
    /// How many places are in the queue for a turn: see [`Self::asking`].
    queued: Arc<AtomicUsize>,
    /// Whether each build's output carries a [`Probe`], as a test asks.
    probing: AtomicBool,
    /// How the builds stood as the last probe was dropped.
    probed: Mutex<Option<Probed>>,
    /// The pools merges build on, one for each turn, if not rayon's global
    /// one: see [`Self::building_on`].
    pools: Vec<Arc<rayon::ThreadPool>>,
    /// Those no merge holds. Every turn finds one: a slot goes back before
    /// the turn that held it is let go.
    slots_free: Mutex<Vec<usize>>,
    /// How many merges have taken a turn: each one's number.
    numbered: AtomicU64,
    /// How many merges have planned: each plan's place among them.
    plans: AtomicU64,
    /// How many turns were free as the last slot went back: none more than
    /// before, as a slot goes back before the turn that held it.
    #[cfg(test)]
    turns_free_at_slot: AtomicUsize,
    /// The most any build was reckoned to hold at its peak, since the node
    /// started.
    largest: AtomicUsize,
    /// The CPU builds spent on their own threads, in microseconds.
    top_level_cpu: AtomicU64,
    /// See [`Self::flush_build_bytes`].
    flushing: AtomicUsize,
    /// See [`Self::last_flush_reckoned`].
    last_flush_reckoned: AtomicUsize,
    /// What the curve passes under way are reckoned to hold: see
    /// [`Self::curving`].
    curving: AtomicUsize,
    /// See [`Self::curves_skipped`].
    curves_skipped: AtomicU64,
}

/// A curve pass's reckoning, held against the node's merge memory until it
/// is dropped, with the work it was reckoned for.
#[derive(Debug)]
pub(crate) struct CurveShare {
    builds: Arc<MergeBuilds>,
    bytes: usize,
    _charge: Charge,
}

impl Drop for CurveShare {
    fn drop(&mut self) {
        self.builds.curving.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// A flush's reckoning, counted in its node's
/// [`MergeBuilds::flush_build_bytes`] for as long as it is kept: by the
/// flush's snapshot until its segment is adopted or it fails, and by its
/// build off the async threads and each of its uploads until that ends,
/// awaited or not.
#[derive(Debug)]
pub(crate) struct FlushShare {
    builds: Arc<MergeBuilds>,
    bytes: usize,
}

impl FlushShare {
    pub(crate) fn new(builds: &Arc<MergeBuilds>, bytes: usize) -> Arc<Self> {
        builds.flushing.fetch_add(bytes, Ordering::SeqCst);
        builds.last_flush_reckoned.store(bytes, Ordering::SeqCst);
        Arc::new(Self {
            builds: builds.clone(),
            bytes,
        })
    }
}

impl Drop for FlushShare {
    fn drop(&mut self) {
        self.builds.flushing.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// How many more bytes the process may take before its memory line, as
/// measured.
pub trait Room: std::fmt::Debug + Send + Sync {
    /// `None` if it cannot be measured, when anything fits.
    fn bytes(&self) -> Option<usize>;
}

/// What one build under way is reckoned to hold, and the stop of its merge.
#[derive(Debug)]
struct Reckoned {
    /// The partition merged.
    key: PartitionKey,
    stop: Stop,
    bytes: AtomicUsize,
    /// What it was reckoned to hold as it was planned.
    planned: AtomicUsize,
    /// Whether its merge is past where a stop ends it: one stopped after
    /// commits what it holds, and drains nothing.
    committing: AtomicBool,
    /// Whether its merge has given its turn back to wait for the building
    /// lock, holding what it built: a running build, with no turn.
    turn_given_back: AtomicBool,
    /// What its merge holds as it does: see [`MergeBuilds::waiting_to_commit`].
    holding: AtomicUsize,
    /// What the segment it builds comes to in memory, reckoned: see
    /// [`MergeBuild::charged_for`].
    made: AtomicUsize,
}

/// How a test holds each merge's build off the async threads, with its
/// turn taken. Not for use.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holding {
    /// At its start, until [`MergeBuilds::hold`] lets it go, stopped or
    /// not: a build slow to come to where it asks its stop.
    UntilLetGo,
    /// At its start, until its merge is stopped: a build that would
    /// otherwise run on.
    UntilStopped,
    /// Once built, past the last place it asks its stop, until let go: a
    /// build that ends with what it built, whether or not it is awaited.
    BuiltUntilLetGo,
    /// Part way through gathering its rows, at each chunk of them it comes
    /// to with some copied, until let go, stopped or not: a long gather.
    GatheringUntilLetGo,
    /// A flush's build, at its start, until its flush is stopped: a build
    /// that would otherwise run on. Only a flush's own, of the rows in
    /// memory: not a merge's, nor the rows a merge's or the curve commit
    /// flushes, nor a restore's.
    FlushUntilStopped,
}

/// Where a merge's build asks whether a test holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HeldAt {
    /// With its rows gathered, before any is indexed.
    Start,
    /// Part way through gathering them.
    Gathering,
    /// Once built.
    Built,
    /// A flush's, with its turn taken, before any row is indexed.
    Flush,
}

/// How the builds stood as a [`Probe`] was dropped. Not for use.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Probed {
    pub under_way: usize,
    pub turns_free: usize,
    pub draining: usize,
}

/// Carried by what a build makes, as a test asks: notes how the builds
/// stood as it is dropped, with the last of what the build made.
#[derive(Debug)]
pub(crate) struct Probe {
    builds: Arc<MergeBuilds>,
}

impl Drop for Probe {
    fn drop(&mut self) {
        let builds = &self.builds;
        let probed = Probed {
            under_way: builds.under_way(),
            turns_free: builds.turns_free(),
            draining: builds.draining(),
        };
        *lock(&builds.probed) = Some(probed);
    }
}

impl MergeBuilds {
    /// Builds of merges `at_once` at a time.
    ///
    /// # Panics
    ///
    /// If `at_once` is 0: no merge would ever be built.
    pub fn new(at_once: usize) -> Arc<Self> {
        Self::made(at_once, Vec::new())
    }

    /// Builds of merges one to each of `pools`, as many at a time, each
    /// merge's build run in sections on the pool of the slot it holds with
    /// its turn: every parallel pass, and the long serial steps, gathering,
    /// finishing the gathered vectors, encoding and working out the parts.
    /// The rest stays on the build's own thread, off the pool and at the
    /// process's priority: the serial glue between sections, a clustered
    /// index's assembly, and its wait for a turn to tune, on the one tuning
    /// thread. Flushes, loads and what a merge does around its build stay
    /// where they are: on rayon's global pool, and on the async runtime's
    /// threads. Pools smaller, or lower in priority, than the global one
    /// leave the rest of the box to reads and flushes while merges build
    /// (merge note, §3).
    ///
    /// # Panics
    ///
    /// If `pools` is empty: no merge would ever be built.
    pub fn building_on(pools: Vec<Arc<rayon::ThreadPool>>) -> Arc<Self> {
        Self::made(pools.len(), pools)
    }

    fn made(at_once: usize, pools: Vec<Arc<rayon::ThreadPool>>) -> Arc<Self> {
        assert!(at_once >= 1, "merges are built at least one at a time");
        Arc::new(Self {
            turns: Gate::new(at_once),
            room: OnceLock::new(),
            waited_for_room: AtomicU64::new(0),
            under_way: Mutex::default(),
            holding: Mutex::default(),
            let_go: Condvar::new(),
            held: AtomicUsize::new(0),
            held_let_go: AtomicU64::new(0),
            over_cap: AtomicU64::new(0),
            over_plan: AtomicU64::new(0),
            gathered_times_above_one: AtomicUsize::new(0),
            abandoned: AtomicUsize::new(0),
            released: AtomicUsize::new(0),
            last_gathered: AtomicUsize::new(0),
            parked_at_most: Mutex::new(PARKED_AT_MOST),
            idle_at_most: Mutex::new(TURN_IDLE_AT_MOST),
            held_at_most: Mutex::new(STORE_HELD_AT_MOST),
            last_planned: AtomicUsize::new(0),
            last_reckoned: AtomicUsize::new(0),
            queued: Arc::default(),
            probing: AtomicBool::new(false),
            probed: Mutex::default(),
            slots_free: Mutex::new((0..pools.len()).rev().collect()),
            pools,
            numbered: AtomicU64::new(0),
            plans: AtomicU64::new(0),
            #[cfg(test)]
            turns_free_at_slot: AtomicUsize::new(usize::MAX),
            largest: AtomicUsize::new(0),
            top_level_cpu: AtomicU64::new(0),
            flushing: AtomicUsize::new(0),
            last_flush_reckoned: AtomicUsize::new(0),
            curving: AtomicUsize::new(0),
            curves_skipped: AtomicU64::new(0),
        })
    }

    /// About how many bytes the largest build since the node started was
    /// reckoned to hold at its peak: what the node's memory, past its
    /// budget, may hold [`MERGE_BUILDS`] times over (merge note, §2.4).
    pub fn largest_reckoned(&self) -> usize {
        self.largest.load(Ordering::SeqCst)
    }

    /// The CPU merge builds have spent on their own threads, off any pool,
    /// since the node started: on the blocking thread each runs on, at the
    /// process's priority whatever pool they build on, from the start of
    /// its gather to the end of its build. Without pools of their own that
    /// is their sections too, the work rayon's global pool does for them
    /// apart; with them, it is the serial glue and what waits for a turn to
    /// tune. Nothing where a thread's CPU cannot be read.
    pub fn top_level_cpu(&self) -> Duration {
        Duration::from_micros(self.top_level_cpu.load(Ordering::SeqCst))
    }

    /// Note `spent`, CPU on a build's own thread.
    pub(crate) fn spent_on_top(&self, spent: Duration) {
        let spent = u64::try_from(spent.as_micros()).unwrap_or(u64::MAX);
        self.top_level_cpu.fetch_add(spent, Ordering::SeqCst);
    }

    /// About how many bytes the merges stopped and not yet ended hold:
    /// what each was reckoned to hold at its peak, until the last of its
    /// work has ended. Merges running unstopped are not counted, nor any
    /// stopped once past where a stop ends it, which commits instead, as
    /// one that gave its turn back does ([`Self::waiting_to_commit`]). With
    /// what stores keep of merges whose turns were let go for it
    /// ([`Self::abandoned`]).
    pub fn draining(&self) -> usize {
        let stopped: usize = lock(&self.under_way)
            .iter()
            .filter(|build| build.stop.is_stopped() && !build.committing.load(Ordering::SeqCst))
            .map(|build| build.bytes.load(Ordering::SeqCst))
            .sum();
        stopped + self.abandoned()
    }

    /// About how many bytes the builds holding a turn were reckoned to
    /// hold as they were planned, those [`Self::draining`] counts aside:
    /// with it, each build holding a turn is counted exactly once. One
    /// asked to stop past where a stop ends it is here, not there.
    #[doc(hidden)]
    pub fn planned_under_way(&self) -> usize {
        self.planned_and_draining().0
    }

    /// [`Self::planned_under_way`] and [`Self::draining`] as they are at one
    /// moment, so that no build stopped between two readings is counted in
    /// both or in neither.
    #[doc(hidden)]
    pub fn planned_and_draining(&self) -> (usize, usize) {
        let (mut planned, mut draining) = (0, 0);
        for build in lock(&self.under_way).iter() {
            if build.stop.is_stopped() && !build.committing.load(Ordering::SeqCst) {
                draining += build.bytes.load(Ordering::SeqCst);
            } else if !build.turn_given_back.load(Ordering::SeqCst) {
                planned += build.planned.load(Ordering::SeqCst);
            }
        }
        (planned, draining + self.abandoned())
    }

    /// How many builds are under way: each from its turn to the end of the
    /// last work that holds what it gathered or built, or until it gave
    /// that turn back. For tests.
    #[doc(hidden)]
    pub fn under_way(&self) -> usize {
        let under_way = lock(&self.under_way);
        let holding_turns = |build: &&Arc<Reckoned>| !build.turn_given_back.load(Ordering::SeqCst);
        under_way.iter().filter(holding_turns).count()
    }

    /// About how many bytes merges hold that gave their turns back to wait
    /// to commit: what each holds now, what it built, not its build's peak.
    /// They are running builds, past where a stop ends them, and leave in
    /// seconds by themselves, so that nothing here is in [`Self::draining`]
    /// or any total a sweep answers. Nothing limits how many there are but
    /// one to a writer.
    pub fn waiting_to_commit(&self) -> usize {
        lock(&self.under_way)
            .iter()
            .filter(|build| build.turn_given_back.load(Ordering::SeqCst))
            .map(|build| build.holding.load(Ordering::SeqCst))
            .sum()
    }

    /// How many times a merge has taken a turn, however it went. For tests.
    #[doc(hidden)]
    pub fn turns_taken(&self) -> u64 {
        self.numbered.load(Ordering::SeqCst)
    }

    /// How many turns are free. For tests.
    #[doc(hidden)]
    pub fn turns_free(&self) -> usize {
        self.turns.free()
    }

    /// Begin no merge from now on whose build is reckoned to take more
    /// than `room` has beside the builds under way (DW-1052): stopped at
    /// the line, one begun with no room for it allocates faster than it is
    /// stopped. Once set, it stays.
    pub fn fitting_in(&self, room: Arc<dyn Room>) {
        let _ = self.room.set(room);
    }

    /// The most a build begun now may be reckoned to hold: what is left
    /// under the line beside the builds under way, [`usize::MAX`] where
    /// nothing is measured.
    pub(crate) fn room(&self) -> usize {
        let Some(room) = self.room.get().and_then(|room| room.bytes()) else {
            return usize::MAX;
        };
        let under_way: usize = lock(&self.under_way)
            .iter()
            .map(|build| build.bytes.load(Ordering::SeqCst))
            .sum();
        room.saturating_sub(under_way)
            .saturating_sub(self.curving.load(Ordering::SeqCst))
    }

    /// Count a curve pass reckoned to hold `bytes` beside the builds, so
    /// that none is begun in memory the pass is about to take. `None`, and
    /// nothing counted, if it does not fit beside them now.
    pub(crate) fn curving(self: &Arc<Self>, bytes: usize) -> Option<CurveShare> {
        if bytes > self.room() {
            return None;
        }
        let charge = self.turns.try_charge(bytes)?;
        self.curving.fetch_add(bytes, Ordering::SeqCst);
        Some(CurveShare {
            builds: self.clone(),
            bytes,
            _charge: charge,
        })
    }

    /// How many times a segment's curve has been left for a later pass, for
    /// want of room in the merge memory.
    #[doc(hidden)]
    pub fn curves_skipped(&self) -> u64 {
        self.curves_skipped.load(Ordering::SeqCst)
    }

    /// Count one such: how many there have been with it.
    pub(crate) fn skip_curve(&self) -> u64 {
        self.curves_skipped.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Count a merge passed over for want of room.
    pub(crate) fn passed_over_for_room(&self) {
        self.waited_for_room.fetch_add(1, Ordering::SeqCst);
    }

    /// How many merges have been passed over for want of room in memory,
    /// each time one was: a smaller one may have been made instead.
    pub fn waited_for_room(&self) -> u64 {
        self.waited_for_room.load(Ordering::SeqCst)
    }

    /// Hold the builds' grants, with what else is charged, to `allowance`
    /// bytes from now on: each build takes its bytes with its turn.
    pub fn allow(&self, allowance: usize) {
        self.turns.allow(allowance);
    }

    /// Whether an allowance holds grants back.
    #[doc(hidden)]
    pub fn limited(&self) -> bool {
        self.turns.limited()
    }

    /// Hold `bytes` of the allowance with no turn, until what is given back
    /// is dropped.
    pub(crate) fn charge(&self, bytes: usize) -> Charge {
        self.turns.charge(bytes)
    }

    /// The bytes granted to builds and charged. For tests.
    #[doc(hidden)]
    pub fn bytes_taken(&self) -> usize {
        self.turns.taken()
    }

    /// Hold each merge's build from now on as `holding` says, or none, and
    /// let go of those held if `None`. For tests that make things happen
    /// while builds run.
    #[doc(hidden)]
    pub fn hold(&self, holding: Option<Holding>) {
        *lock(&self.holding) = holding;
        self.let_go.notify_all();
    }

    /// How many stale segments have been left as they were, their rewrite
    /// reckoned over the cap: each once by each writer that found it so.
    pub fn over_cap(&self) -> u64 {
        self.over_cap.load(Ordering::SeqCst)
    }

    pub(crate) fn left_over_cap(&self) {
        self.over_cap.fetch_add(1, Ordering::SeqCst);
    }

    /// How many merges have gathered what is reckoned over [`OVER_PLAN`]
    /// times what was planned for them, those that gathered no rows aside.
    pub fn over_plan(&self) -> u64 {
        self.over_plan.load(Ordering::SeqCst)
    }

    /// Count a merge that `planned` bytes and gathered `gathered` if that is
    /// over [`OVER_PLAN`] times its plan, cap or none, and say whether it
    /// was.
    pub(crate) fn gathered_over_plan(&self, planned: usize, gathered: usize) -> bool {
        let times = self.gathered_times_above_one.load(Ordering::SeqCst) + 1;
        let over = gathered.saturating_mul(times) as f64 > planned as f64 * OVER_PLAN;
        if over {
            self.over_plan.fetch_add(1, Ordering::SeqCst);
        }
        over
    }

    /// Add to [`Self::over_cap`] and [`Self::over_plan`], for a test of
    /// what reads them.
    #[doc(hidden)]
    pub fn count_over(&self, cap: u64, plan: u64) {
        self.over_cap.fetch_add(cap, Ordering::SeqCst);
        self.over_plan.fetch_add(plan, Ordering::SeqCst);
    }

    /// Have each merge's gathered reckoning read `times` what it is to the
    /// check against its plan, for a test.
    #[doc(hidden)]
    pub fn reckon_gathered_times(&self, times: usize) {
        self.gathered_times_above_one
            .store(times.saturating_sub(1), Ordering::SeqCst);
    }

    /// Wait here while a test holds builds `at` this point: see
    /// [`Self::hold`]. At most [`HELD_AT_MOST`].
    pub(crate) fn held_here(&self, stopping: &Stopping, at: HeldAt) {
        let mut holding = lock(&self.holding);
        let here = match *holding {
            None => false,
            Some(Holding::BuiltUntilLetGo) => at == HeldAt::Built,
            Some(Holding::UntilLetGo | Holding::UntilStopped) => at == HeldAt::Start,
            Some(Holding::GatheringUntilLetGo) => at == HeldAt::Gathering,
            Some(Holding::FlushUntilStopped) => at == HeldAt::Flush,
        };
        if !here {
            return;
        }
        self.held.fetch_add(1, Ordering::SeqCst);
        let until = Instant::now() + HELD_AT_MOST;
        loop {
            let goes_on = match *holding {
                None => true,
                Some(
                    Holding::UntilLetGo | Holding::BuiltUntilLetGo | Holding::GatheringUntilLetGo,
                ) => false,
                Some(Holding::UntilStopped | Holding::FlushUntilStopped) => stopping.is_stopped(),
            };
            let one_let_go = !goes_on
                && self
                    .released
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok();
            if goes_on || one_let_go || Instant::now() >= until {
                break;
            }
            holding = self
                .let_go
                .wait_timeout(holding, ASKS_EVERY)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
        self.held.fetch_sub(1, Ordering::SeqCst);
    }

    /// How many places are in the queue for a turn now. A merge makes its
    /// place once it has looked for a restore under way, as it takes its
    /// turn and building lock, so a test that counts one more place than it
    /// made knows a merge is past that look. Each is counted from when it is
    /// made until its turn is had, or its place goes:
    /// one granted at once is counted for the moment its task takes to
    /// acquire the turn, and one a merge keeps as it gives way to a flush
    /// is counted as it waits. For tests that order what they do on a merge
    /// being there.
    #[doc(hidden)]
    pub fn asking(&self) -> usize {
        self.queued.load(Ordering::SeqCst)
    }

    /// How many builds wait where a test holds them now. For tests.
    #[doc(hidden)]
    pub fn held(&self) -> usize {
        self.held.load(Ordering::SeqCst)
    }

    /// Let one build held go on, the first to ask, whichever it is. For
    /// tests that hand turns over one at a time.
    #[doc(hidden)]
    pub fn let_one_go(&self) {
        self.released.fetch_add(1, Ordering::SeqCst);
        self.let_go.notify_all();
    }

    /// Whether a build of `key`'s partition is under way. For tests.
    #[doc(hidden)]
    pub fn under_way_for(&self, key: &PartitionKey) -> bool {
        lock(&self.under_way).iter().any(|build| &build.key == key)
    }

    /// Let a turn held by what a store keeps of a stopped or failed merge's
    /// bytes go after `held`, instead of [`STORE_HELD_AT_MOST`]. For tests.
    #[doc(hidden)]
    pub fn let_go_held_after(&self, held: Duration) {
        *lock(&self.held_at_most) = held;
    }

    /// Keep a turn granted to a merge that gave way to a flush for its next
    /// attempt for at most `parked`, instead of [`PARKED_AT_MOST`]. For
    /// tests.
    #[doc(hidden)]
    pub fn park_for(&self, parked: Duration) {
        *lock(&self.parked_at_most) = parked;
    }

    /// Have a merge holding its turn wait for its partition's building
    /// lock for at most `idle`, instead of [`TURN_IDLE_AT_MOST`]. For tests.
    #[doc(hidden)]
    pub fn idle_for(&self, idle: Duration) {
        *lock(&self.idle_at_most) = idle;
    }

    /// How long a merge holding its turn waits for its partition's
    /// building lock, at the most.
    pub(crate) fn idle_at_most(&self) -> Duration {
        *lock(&self.idle_at_most)
    }

    /// How many times what a store kept of a stopped or failed merge's
    /// bytes held its turn so long that the turn was let go.
    pub fn held_let_go(&self) -> u64 {
        self.held_let_go.load(Ordering::SeqCst)
    }

    /// About how many bytes stores still keep of stopped or failed merges
    /// whose turns were let go for it: counted in [`Self::draining`].
    pub fn abandoned(&self) -> usize {
        self.abandoned.load(Ordering::SeqCst)
    }

    /// Count `bytes` as a store keeping them of an abandoned merge would.
    /// For tests: a store keeps them that long only after minutes.
    #[doc(hidden)]
    pub fn count_as_abandoned(&self, bytes: usize) {
        self.abandoned.fetch_add(bytes, Ordering::SeqCst);
    }

    /// How many rows the gather last to come to a chunk had copied by
    /// then. For tests that show how soon a gather gives up.
    #[doc(hidden)]
    pub fn last_gathered(&self) -> usize {
        self.last_gathered.load(Ordering::SeqCst)
    }

    /// What the last build to end was reckoned to hold at its peak. For
    /// tests that hold the reckoning to what a build is measured to hold.
    #[doc(hidden)]
    pub fn last_reckoned(&self) -> usize {
        self.last_reckoned.load(Ordering::SeqCst)
    }

    /// What the last build to end was reckoned to hold at its peak as it
    /// was planned, before its rows were gathered. For tests.
    #[doc(hidden)]
    pub fn last_planned(&self) -> usize {
        self.last_planned.load(Ordering::SeqCst)
    }

    /// Have what each build makes from now on carry a probe, or not. For
    /// tests that see how the builds stand as the last of it is dropped.
    #[doc(hidden)]
    pub fn probe(&self, probing: bool) {
        self.probing.store(probing, Ordering::SeqCst);
    }

    /// How the builds stood as the last probe was dropped, if one was. For
    /// tests.
    #[doc(hidden)]
    pub fn probed(&self) -> Option<Probed> {
        *lock(&self.probed)
    }

    /// What the flushes under way are reckoned to hold at their peaks, past
    /// the rows in memory they write, together (node memory note, M9): each
    /// from its start until its segment is adopted or it fails, and, dropped,
    /// until its build and uploads under way have ended.
    pub fn flush_build_bytes(&self) -> usize {
        self.flushing.load(Ordering::SeqCst)
    }

    /// What the last flush to start was reckoned to hold. For tests that
    /// hold the reckoning to what a flush is measured to hold.
    #[doc(hidden)]
    pub fn last_flush_reckoned(&self) -> usize {
        self.last_flush_reckoned.load(Ordering::SeqCst)
    }

    /// The place among the node's plans of the one made now.
    pub(crate) fn next_plan(&self) -> u64 {
        self.plans.fetch_add(1, Ordering::SeqCst)
    }

    /// A slot for a merge that has its turn, if there are pools to hold.
    fn slot_taken(&self) -> Option<usize> {
        if self.pools.is_empty() {
            return None;
        }
        let slot = lock(&self.slots_free).pop();
        Some(slot.expect("a slot goes back before the turn that held it"))
    }

    /// A turn to build the merge of `key`'s partition that `stopping`
    /// stops, with `bytes` of the allowance, once both are free; `None` if the merge is stopped first, or
    /// `flush_due` says its writer's flush is due first, when it never
    /// builds. Its place among those waiting is kept in `kept` should it
    /// give way to a flush: the turn that comes to it meanwhile waits there
    /// for the writer's next attempt, as [`Reservation`] says, and a merge
    /// that queued behind it doesn't take it.
    pub(crate) async fn turn(
        self: &Arc<Self>,
        key: &PartitionKey,
        stopping: &Stopping,
        flush_due: &(dyn Fn() -> bool + Sync),
        kept: &Mutex<Option<Reservation>>,
        bytes: usize,
    ) -> Result<Option<MergeBuild>> {
        let turn = loop {
            let reservation = lock(kept).take();
            let reservation = reservation.unwrap_or_else(|| Reservation::new(self, bytes));
            let flush_first = async {
                while !flush_due() {
                    tokio::time::sleep(ASKS_EVERY).await;
                }
            };
            let waited = async {
                tokio::select! {
                    biased;
                    turn = reservation.granted() => Some(turn),
                    () = flush_first => None,
                }
            };
            match stopping.unless_stopped(MergeStage::Queued, waited).await {
                // Stopped: its place, or the turn granted it, is given up.
                None => return Ok(None),
                // A flush first: its place is kept for its next attempt,
                // unless it was stopped meanwhile, seen under the lock a
                // stop gives the place up under.
                Some(None) => {
                    let mut place = lock(kept);
                    if !stopping.is_stopped() {
                        *place = Some(reservation);
                    }
                    return Ok(None);
                }
                Some(Some(Some(turn))) => break turn,
                // Kept past the park time and let go: asked for afresh.
                Some(Some(None)) => continue,
            }
        };
        Ok(Some(self.taken(key, stopping, turn)))
    }

    /// `turn` taken by the merge of `key`'s partition that `stopping` stops.
    fn taken(
        self: &Arc<Self>,
        key: &PartitionKey,
        stopping: &Stopping,
        turn: Permit,
    ) -> MergeBuild {
        let reckoned = Arc::new(Reckoned {
            key: key.clone(),
            stop: stopping.stop().clone(),
            bytes: AtomicUsize::new(0),
            planned: AtomicUsize::new(0),
            committing: AtomicBool::new(false),
            turn_given_back: AtomicBool::new(false),
            holding: AtomicUsize::new(0),
            made: AtomicUsize::new(0),
        });
        lock(&self.under_way).push(reckoned.clone());
        let slot = self.slot_taken();
        MergeBuild {
            counted: Counted {
                builds: self.clone(),
                reckoned,
                slot: Mutex::new(slot),
                number: self.numbered.fetch_add(1, Ordering::SeqCst),
            },
            turn: Mutex::new(Some(turn)),
            kept: Mutex::default(),
        }
    }
}

/// A writer's place among the merges waiting for a turn, asked for on a
/// task of its own, so that a merge that gives way to a flush keeps it:
/// the turn granted to it while the writer flushes waits for the writer's
/// next attempt, idling at most for a flush, which takes seconds where a
/// build takes minutes. A turn granted and not taken up within the park
/// time ([`MergeBuilds::park_for`]) is let go; and the place, or the turn
/// granted it, is given up as this is dropped, as when the writer's
/// merges are stopped, it restores, or it goes. Nothing is left behind.
#[derive(Debug)]
pub(crate) struct Reservation {
    kept: Arc<Kept>,
    asking: tokio::task::JoinHandle<()>,
}

/// Where a [`Reservation`]'s turn waits once granted.
#[derive(Debug, Default)]
struct Kept {
    turn: Mutex<Granted>,
    told: tokio::sync::Notify,
    /// The wait for the turn, held here and not in the task that polls it,
    /// so that giving the reservation up drops it, and with it the place in
    /// the gate's queue or the turn handed to it, before the drop
    /// returns, not whenever the task is next run (DW-987). Locked before
    /// `turn`, and `turn` before `counted`, by all.
    acquiring: Mutex<Option<Acquiring>>,
    /// The place's count, until the turn is had or the place is given up.
    counted: Mutex<Option<Place>>,
}

#[derive(Debug)]
struct Acquiring(Ask);

#[derive(Debug, Default)]
enum Granted {
    #[default]
    Asking,
    Turn(Permit),
    Gone,
}

impl Reservation {
    /// A place at the back of `builds`' queue.
    pub(crate) fn new(builds: &Arc<MergeBuilds>, bytes: usize) -> Self {
        let kept = Arc::new(Kept::default());
        let parked = *lock(&builds.parked_at_most);
        let granted = kept.clone();
        *lock(&kept.acquiring) = Some(Acquiring(builds.turns.ask(bytes)));
        *lock(&kept.counted) = Some(Place::counted(&builds.queued));
        let asking = tokio::spawn(async move {
            // Polled with the wait's lock held, and the turn put where it is
            // taken up from in the same step, so that a reservation given up
            // finds the turn in one place or the other, never in neither.
            let had = std::future::poll_fn(|cx| {
                let mut acquiring = lock(&granted.acquiring);
                let Some(waiting) = acquiring.as_mut() else {
                    return std::task::Poll::Ready(false);
                };
                match std::future::Future::poll(std::pin::Pin::new(&mut waiting.0), cx) {
                    std::task::Poll::Pending => std::task::Poll::Pending,
                    std::task::Poll::Ready(turn) => {
                        *acquiring = None;
                        *lock(&granted.turn) = Granted::Turn(turn);
                        lock(&granted.counted).take();
                        std::task::Poll::Ready(true)
                    }
                }
            })
            .await;
            if !had {
                return;
            }
            granted.told.notify_one();
            tokio::time::sleep(parked).await;
            let mut turn = lock(&granted.turn);
            if matches!(*turn, Granted::Turn(_)) {
                // Never taken up: let go.
                *turn = Granted::Gone;
            }
            drop(turn);
            granted.told.notify_one();
        });
        Self { kept, asking }
    }

    /// The turn, once granted; `None` if it was let go first.
    async fn granted(&self) -> Option<Permit> {
        loop {
            {
                let mut turn = lock(&self.kept.turn);
                match std::mem::take(&mut *turn) {
                    Granted::Turn(granted) => {
                        *turn = Granted::Gone;
                        return Some(granted);
                    }
                    Granted::Gone => {
                        *turn = Granted::Gone;
                        return None;
                    }
                    Granted::Asking => *turn = Granted::Asking,
                }
            }
            self.kept.told.notified().await;
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        // The wait, the turn and the place are all given up here, in this
        // call: the task's abort takes effect only when it next runs.
        let mut acquiring = lock(&self.kept.acquiring);
        *acquiring = None;
        *lock(&self.kept.turn) = Granted::Gone;
        lock(&self.kept.counted).take();
        drop(acquiring);
        self.asking.abort();
    }
}

/// A place in the queue for a turn, counted from when it is made until its
/// turn is had, or the task asking for it is aborted.
#[derive(Debug)]
struct Place(Arc<AtomicUsize>);

impl Place {
    fn counted(queued: &Arc<AtomicUsize>) -> Self {
        queued.fetch_add(1, Ordering::SeqCst);
        Self(queued.clone())
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// One merge's build: its count among the builds under way, and its turn.
/// Shared, as an `Arc`, by every piece of work that holds what the merge
/// gathered or built, and let go with the last: its count first, then its
/// turn, as fields drop in order, so that the builds under way never
/// count one more than there are turns. A merge waiting to commit may give
/// its turn back before that: see [`Self::give_turn_back`].
#[derive(Debug)]
pub(crate) struct MergeBuild {
    counted: Counted,
    turn: Mutex<Option<Permit>>,
    /// What it goes on holding of the allowance, its turn given back.
    kept: Mutex<Option<Charge>>,
}

impl MergeBuild {
    /// Reckon the build, as it is planned, to hold `bytes` at its peak.
    pub(crate) fn reckon_planned(&self, bytes: usize) {
        self.counted.reckoned.planned.store(bytes, Ordering::SeqCst);
        self.reckon(bytes);
    }

    /// Reckon the build to hold `bytes` at its peak, from now on.
    pub(crate) fn reckon(&self, bytes: usize) {
        self.counted.reckoned.bytes.store(bytes, Ordering::SeqCst);
        let builds = &self.counted.builds;
        builds.largest.fetch_max(bytes, Ordering::SeqCst);
    }

    /// Reckon what the segment built comes to in memory, its rows and
    /// indexes.
    pub(crate) fn reckon_made(&self, bytes: usize) {
        self.counted.reckoned.made.store(bytes, Ordering::SeqCst);
    }

    /// The bytes of the allowance held for what it built, weighed at
    /// `weighed`: that and what its rows and indexes are reckoned to, as
    /// the weighing reads well short of them, and only the weighing counts
    /// the vectors held in memory.
    pub(crate) fn charged_for(&self, weighed: usize) -> usize {
        weighed.saturating_add(self.counted.reckoned.made.load(Ordering::SeqCst))
    }

    /// The node's merge builds this is one of.
    pub(crate) fn builds(&self) -> &Arc<MergeBuilds> {
        &self.counted.builds
    }

    /// The pool of the slot this merge holds, if merges build on their own.
    fn pool(&self) -> Option<&rayon::ThreadPool> {
        let slot = (*lock(&self.counted.slot))?;
        Some(&*self.counted.builds.pools[slot])
    }

    /// Whether this merge holds its turn still.
    pub(crate) fn holds_turn(&self) -> bool {
        lock(&self.turn).is_some()
    }

    /// Give the turn back, with its slot, the build being over and `holding`
    /// bytes of what it made held: as a merge past loading does that has
    /// waited as long as a turn may for its building lock, however long
    /// that is held yet, so that another tenant's merge may take the turn.
    /// What it holds stays against the allowance until the last of its
    /// holders lets go, so that a merge is granted only what fits beside
    /// it. The merge goes on as a running build:
    /// [`MergeBuilds::waiting_to_commit`] says what it holds.
    pub(crate) fn give_turn_back(&self, holding: usize) {
        let reckoned = &self.counted.reckoned;
        reckoned.holding.store(holding, Ordering::SeqCst);
        reckoned.turn_given_back.store(true, Ordering::SeqCst);
        // The slot first, as ever: so that every turn finds one.
        self.counted.slot_back();
        if let Some(turn) = lock(&self.turn).take() {
            *lock(&self.kept) = Some(turn.give_back(self.charged_for(holding)));
        }
    }

    /// The bytes of the allowance its turn holds.
    pub(crate) fn granted(&self) -> usize {
        lock(&self.turn).as_ref().map_or(0, Permit::bytes)
    }

    /// Hold `bytes` of the allowance from now on: less at once, more only if
    /// it fits now. Whether it does hold them.
    pub(crate) fn resize(&self, bytes: usize) -> bool {
        lock(&self.turn)
            .as_mut()
            .is_none_or(|turn| turn.resize(bytes))
    }

    /// This merge's number, as it took its turn.
    pub(crate) fn number(&self) -> u64 {
        self.counted.number
    }

    /// A probe for what the build makes to carry, if a test asks: see
    /// [`MergeBuilds::probe`].
    pub(crate) fn probe(&self) -> Option<Probe> {
        let builds = &self.counted.builds;
        builds.probing.load(Ordering::SeqCst).then(|| Probe {
            builds: builds.clone(),
        })
    }

    /// Note the merge past where a stop ends it: what it holds is
    /// committed, not drained, however it is stopped from now on.
    pub(crate) fn past_stopping(&self) {
        self.counted
            .reckoned
            .committing
            .store(true, Ordering::SeqCst);
    }

    /// Note the gather come to a chunk, `rows` copied so far, and wait
    /// here while a test holds gathers part way through them.
    pub(crate) fn gathering(&self, rows: usize, stopping: &Stopping) {
        let builds = &self.counted.builds;
        builds.last_gathered.store(rows, Ordering::SeqCst);
        if rows > 0 {
            self.held_here(stopping, HeldAt::Gathering);
        }
    }

    /// Wait here while a test holds builds `at` this point: see
    /// [`MergeBuilds::hold`].
    pub(crate) fn held_here(&self, stopping: &Stopping, at: HeldAt) {
        self.counted.builds.held_here(stopping, at);
    }
}

/// A merge's share of its build carried by the bytes it uploads: held by
/// every copy of them, wherever it goes, a store's own threads included,
/// and let go with the last, so that what a store still holds of a stopped
/// merge's files holds its turn. Once the merge keeps its files to commit
/// them, what it built is the partition's, committed or, should the commit
/// fail, left for cleaning up, and the share is let go: a store that keeps
/// what it is given, as one in memory does, would otherwise hold the turn
/// for as long as it keeps the file.
///
/// A copy a store's thread keeps for as long as that thread is stuck, as on
/// a local disk that has stopped answering, keeps the turn as long: what it
/// holds is held, and letting the turn go would let another merge gather
/// beside it. Said in the log, a minute on and each minute after, once the
/// merge has given up and only such copies are left.
#[derive(Debug)]
pub(crate) struct Uploading {
    share: Mutex<Option<Arc<MergeBuild>>>,
    /// How many bytes were handed to the store carrying the share.
    bytes: AtomicUsize,
    /// What its build was reckoned to hold, counted as abandoned once the
    /// share was let go as a store held the bytes too long, until the last
    /// copy goes: see [`MergeBuilds::abandoned`].
    abandoned: Mutex<Option<(Arc<MergeBuilds>, usize)>>,
    /// The same, charged to the allowance until then.
    charged: Mutex<Option<Charge>>,
}

impl Drop for Uploading {
    /// The last copy of the bytes is gone: what was abandoned is no more.
    fn drop(&mut self) {
        if let Some((builds, bytes)) = lock(&self.abandoned).take() {
            builds.abandoned.fetch_sub(bytes, Ordering::SeqCst);
        }
    }
}

impl Uploading {
    pub(crate) fn new(build: Arc<MergeBuild>) -> Arc<Self> {
        Arc::new(Self {
            share: Mutex::new(Some(build)),
            bytes: AtomicUsize::new(0),
            abandoned: Mutex::new(None),
            charged: Mutex::default(),
        })
    }

    /// `bytes`, carrying the share: the same bytes, not a copy.
    pub(crate) fn carried_by(self: &Arc<Self>, bytes: &Bytes) -> Bytes {
        self.bytes.fetch_add(bytes.len(), Ordering::SeqCst);
        Bytes::from_owner(Carried {
            bytes: bytes.clone(),
            _uploading: self.clone(),
        })
    }

    /// Let the share go, as a store held the bytes too long, counting what
    /// its build was reckoned to hold as abandoned until the last copy of
    /// the bytes goes, so that it is counted against the budget still.
    fn abandon(&self) {
        let Some(build) = lock(&self.share).take() else {
            return;
        };
        let builds = build.counted.builds.clone();
        let bytes = build.counted.reckoned.bytes.load(Ordering::SeqCst);
        builds.abandoned.fetch_add(bytes, Ordering::SeqCst);
        builds.held_let_go.fetch_add(1, Ordering::SeqCst);
        // Charged before the turn goes with the share, as `build` drops.
        *lock(&self.charged) = Some(builds.charge(bytes));
        *lock(&self.abandoned) = Some((builds, bytes));
    }

    /// Let the share go, whatever still holds the bytes: the merge keeps
    /// them to commit, when they are the partition's from there, committed
    /// or left for cleaning up; or nothing is left to delete them from a
    /// store that keeps what it is given.
    pub(crate) fn let_go(&self) {
        lock(&self.share).take();
    }

    /// Watch, from now on, as the merge that uploaded the bytes has given
    /// up, what a store still keeps of them, and with them the turn: said in
    /// the log a minute on and each minute after, and let go once kept
    /// longer than [`STORE_HELD_AT_MOST`], when only a write that will not
    /// end can be keeping them.
    pub(crate) fn watched(self: Arc<Self>) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let held_at_most = match &*lock(&self.share) {
            Some(build) => *lock(&build.counted.builds.held_at_most),
            None => return,
        };
        let watching = Arc::downgrade(&self);
        drop(self);
        runtime.spawn(async move {
            let since = tokio::time::Instant::now();
            loop {
                let left = held_at_most.saturating_sub(since.elapsed());
                tokio::time::sleep(STILL_HELD_EVERY.min(left)).await;
                let Some(uploading) = watching.upgrade() else {
                    return;
                };
                if lock(&uploading.share).is_none() {
                    return;
                }
                let bytes = uploading.bytes.load(Ordering::SeqCst);
                if since.elapsed() >= held_at_most {
                    tracing::error!(
                        bytes,
                        "a store has held what a stopped merge uploaded for longer than any \
                         write of it may take: its merge turn is let go, and what it holds is \
                         counted as abandoned until the store lets it go"
                    );
                    uploading.abandon();
                    return;
                }
                tracing::warn!(
                    bytes,
                    "a store still holds what a stopped merge uploaded, and with it one of \
                     the node's merge turns: a write stuck, as on a local disk that has \
                     stopped answering"
                );
            }
        });
    }
}

/// How often a store still holding what a stopped merge uploaded is said
/// in the log.
const STILL_HELD_EVERY: Duration = Duration::from_secs(60);

/// A stopped merge's share in what it uploaded, let go as this is dropped
/// unless the deletes it waits for were done: should nothing be left to do
/// them, as when the runtime goes, a store that keeps what it is given
/// would otherwise hold the turn for good.
#[derive(Debug)]
pub(crate) struct UnlessDeleted(Option<Arc<Uploading>>);

impl UnlessDeleted {
    pub(crate) fn new(uploading: Arc<Uploading>) -> Self {
        Self(Some(uploading))
    }

    /// The deletes are done: what is left of the bytes is a store's own.
    pub(crate) fn deleted(mut self) {
        self.0.take();
    }
}

impl Drop for UnlessDeleted {
    fn drop(&mut self) {
        if let Some(uploading) = self.0.take() {
            uploading.let_go();
        }
    }
}

/// Bytes uploaded, and the share they carry.
struct Carried {
    bytes: Bytes,
    _uploading: Arc<Uploading>,
}

impl AsRef<[u8]> for Carried {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// A build's place among those under way, given up as it is dropped.
#[derive(Debug)]
struct Counted {
    builds: Arc<MergeBuilds>,
    reckoned: Arc<Reckoned>,
    /// The slot it holds, if merges build on pools of their own, until it
    /// gives its turn back or is let go.
    slot: Mutex<Option<usize>>,
    /// Its number, as it took its turn.
    number: u64,
}

impl Counted {
    /// The slot it holds, if any, given back.
    fn slot_back(&self) {
        if let Some(slot) = lock(&self.slot).take() {
            lock(&self.builds.slots_free).push(slot);
            #[cfg(test)]
            self.builds
                .turns_free_at_slot
                .store(self.builds.turns.free(), Ordering::SeqCst);
        }
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        let planned = self.reckoned.planned.load(Ordering::SeqCst);
        let bytes = self.reckoned.bytes.load(Ordering::SeqCst);
        self.builds.last_planned.store(planned, Ordering::SeqCst);
        self.builds.last_reckoned.store(bytes, Ordering::SeqCst);
        lock(&self.builds.under_way).retain(|build| !Arc::ptr_eq(build, &self.reckoned));
        // Before the turn is let go, which comes after: so that every turn
        // finds a slot.
        self.slot_back();
    }
}

/// `mutex` locked, whether or not a holder panicked: what each guards is
/// whole either way.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod over_plan {
    use super::MergeBuilds;

    /// M2-R4's threshold: over 2.6 times the plan, not at it.
    #[test]
    fn a_merge_is_over_its_plan_past_two_point_six_times_it() {
        let builds = MergeBuilds::new(1);
        assert!(!builds.gathered_over_plan(1_000, 2_600));
        assert!(builds.gathered_over_plan(1_000, 2_601));
        assert_eq!(builds.over_plan(), 1);
    }
}

#[cfg(test)]
mod nesting {
    use super::*;
    use vellev_core::{Partition as PartitionNumber, TenantId};

    /// `count` pools of `threads` threads each, named as a node's are.
    fn pools(count: usize, threads: usize) -> Vec<Arc<rayon::ThreadPool>> {
        vellev_index::pool::merge_slots(count, count * threads, 0)
            .into_iter()
            .map(Arc::new)
            .collect()
    }

    async fn turn_of(builds: &Arc<MergeBuilds>, tenant: &str) -> MergeBuild {
        let key = PartitionKey {
            tenant: TenantId::new(tenant).unwrap(),
            partition: PartitionNumber::DEFAULT,
        };
        let (kept, stopping) = (Mutex::new(None), Stopping::never());
        let turn = builds.turn(&key, &stopping, &|| false, &kept, 0);
        turn.await.unwrap().expect("a turn free")
    }

    /// Review of #169 (HIGH): a build whose own work is half a second, in
    /// a section of two halves, ends in about that though a section of
    /// three seconds of a second build is asked for while it waits in its
    /// own. Were the second queued on the first's pool, the thread waiting
    /// in the first would take it on, and the first build would end, or
    /// heed its stop, only once the second's section had.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_build_waiting_in_its_section_never_takes_on_anothers_section() {
        let builds = MergeBuilds::building_on(pools(2, 2));
        let (one, other) = (turn_of(&builds, "one").await, turn_of(&builds, "two").await);
        let first = std::thread::spawn(move || {
            let began = Instant::now();
            OnPool::merge(&one).section("first", || {
                rayon::join(
                    || std::thread::sleep(Duration::from_millis(50)),
                    || std::thread::sleep(Duration::from_millis(500)),
                )
            });
            began.elapsed()
        });
        std::thread::sleep(Duration::from_millis(20));
        let second = std::thread::spawn(move || {
            OnPool::merge(&other).section("second", || {
                std::thread::sleep(Duration::from_secs(3));
            });
        });
        let took = first.join().unwrap();
        second.join().unwrap();
        assert!(
            took < Duration::from_millis(1_500),
            "the first build took {took:?}, its own work half a second"
        );
    }

    /// Every turn finds a slot of its own, and the slot of a merge let go
    /// is free before its turn is: taken and let go over and over, two at
    /// a time, none is ever without one and none is shared.
    #[tokio::test(flavor = "multi_thread")]
    async fn each_merge_holds_a_slot_of_its_own_until_it_is_let_go() {
        let builds = MergeBuilds::building_on(pools(2, 1));
        for _ in 0..50 {
            let (one, two) = (turn_of(&builds, "one").await, turn_of(&builds, "two").await);
            let (first, second) = (*lock(&one.counted.slot), *lock(&two.counted.slot));
            assert!(first.is_some() && second.is_some());
            assert_ne!(first, second);
        }
        assert_eq!(lock(&builds.slots_free).len(), 2);
        // Off pools of their own, there are none to hold.
        let global = MergeBuilds::new(2);
        let unslotted = turn_of(&global, "one").await;
        assert_eq!(*lock(&unslotted.counted.slot), None);
    }

    /// A merge is counted asking for a turn from the moment its place is
    /// made until it has its turn, or its place goes while it asks.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_merge_asking_for_a_turn_is_counted_until_it_has_one_or_goes() {
        let builds = MergeBuilds::new(1);
        let held = turn_of(&builds, "one").await;
        assert_eq!(builds.asking(), 0, "a turn had at once is not asked for");
        let waiting = Reservation::new(&builds, 0);
        assert_eq!(builds.asking(), 1);
        drop(held);
        let granted = waiting.granted().await.expect("the turn let go");
        assert_eq!(builds.asking(), 0, "counted once it has its turn");
        let gone = Reservation::new(&builds, 0);
        assert_eq!(builds.asking(), 1);
        drop(gone);
        let counted_out = async {
            while builds.asking() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), counted_out)
            .await
            .expect("still counted once its place went");
        drop(granted);
    }

    /// A slot goes back before the turn that held it, so that a turn
    /// granted at once to a merge waiting finds it: told from the turns
    /// free as it goes back, none with the only one still held.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_slot_goes_back_before_its_turn() {
        let builds = MergeBuilds::building_on(pools(1, 1));
        drop(turn_of(&builds, "one").await);
        assert_eq!(builds.turns_free_at_slot.load(Ordering::SeqCst), 0);
    }

    /// A section that panics unwinds to its build, and leaves the slot
    /// usable by the merge that holds it next (review of #169).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_panicking_section_leaves_its_slot_usable() {
        let builds = MergeBuilds::building_on(pools(1, 2));
        let build = turn_of(&builds, "one").await;
        let panicked = tokio::task::spawn_blocking(move || {
            OnPool::merge(&build).section("panics", || panic!("as a test asks"));
        });
        assert!(panicked.await.is_err(), "the panic did not reach the build");
        let next = tokio::time::timeout(Duration::from_secs(5), turn_of(&builds, "two"));
        let next = next.await.expect("the slot not given back");
        let ran = tokio::task::spawn_blocking(move || {
            OnPool::merge(&next).section("after", || rayon::join(|| 1, || 2))
        });
        assert_eq!(ran.await.unwrap(), (1, 2));
    }
}

/// DW-987: a place in the queue, or a turn granted to it, is given back
/// before the drop that gives it up returns, not when a task that held it
/// is next run: a merge stopped with its turn reads its turn free at once.
#[cfg(test)]
mod giving_back {
    use super::*;

    /// Run the runtime's other tasks until `until` holds.
    async fn until(what: &str, until: impl Fn() -> bool) {
        for _ in 0..10_000 {
            if until() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("{what}");
    }

    /// The turn granted to a reservation, then the reservation dropped
    /// with nothing run in between: the turn is free.
    #[tokio::test]
    async fn a_reservation_dropped_with_its_turn_granted_gives_it_back_at_once() {
        let builds = MergeBuilds::new(1);
        let reservation = Reservation::new(&builds, 0);
        until("the turn was never granted", || builds.turns_free() == 0).await;
        until("the place was never given up", || builds.asking() == 0).await;
        drop(reservation);
        assert_eq!(builds.turns_free(), 1);
    }

    /// A turn handed to a waiting reservation by another's release, and the
    /// reservation dropped before its task has run to take it up: the turn
    /// is free, and the place is gone.
    #[tokio::test]
    async fn a_reservation_dropped_as_a_turn_is_handed_to_it_gives_it_back_at_once() {
        let builds = MergeBuilds::new(1);
        let holder = builds.turns.ask(0).await;
        let reservation = Reservation::new(&builds, 0);
        until("the place was never asked for", || builds.asking() == 1).await;
        // Its task has run once and is queued for the turn.
        tokio::task::yield_now().await;
        drop(holder);
        drop(reservation);
        assert_eq!(builds.turns_free(), 1);
        assert_eq!(builds.asking(), 0);
    }

    /// A reservation dropped while it waits leaves no place in the queue
    /// behind it: the next to ask is granted when the turn is free.
    #[tokio::test]
    async fn a_reservation_dropped_while_it_waits_leaves_no_place_behind() {
        let builds = MergeBuilds::new(1);
        let holder = builds.turns.ask(0).await;
        let reservation = Reservation::new(&builds, 0);
        until("the place was never asked for", || builds.asking() == 1).await;
        // Its task has run once and is queued for the turn.
        tokio::task::yield_now().await;
        drop(reservation);
        assert_eq!(builds.asking(), 0);
        drop(holder);
        assert_eq!(builds.turns_free(), 1);
    }

    /// An upload a store held too long, its turn let go for it, stays held
    /// against the allowance until the last copy of its bytes goes.
    #[tokio::test]
    async fn an_abandoned_upload_is_held_against_the_allowance_until_let_go() {
        let builds = MergeBuilds::new(1);
        builds.allow(1_000);
        let key = PartitionKey {
            tenant: vellev_core::TenantId::new("t").unwrap(),
            partition: vellev_core::Partition(0),
        };
        let build = builds
            .turn(&key, &Stopping::never(), &|| false, &Mutex::new(None), 40)
            .await
            .unwrap()
            .unwrap();
        build.reckon(100);
        let uploading = Uploading::new(Arc::new(build));
        let kept = uploading.carried_by(&Bytes::from_static(b"held"));
        uploading.abandon();
        drop(uploading);
        assert_eq!(builds.turns_free(), 1);
        assert_eq!((builds.abandoned(), builds.bytes_taken()), (100, 100));
        drop(kept);
        assert_eq!((builds.abandoned(), builds.bytes_taken()), (0, 0));
    }
}
