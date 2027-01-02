//! How long a node's background work waits and takes, timed where it
//! happens (merge note, §9): the building lock, by whoever holds it; a
//! merge, phase by phase, and how each ended; and how long rows wait in
//! memory once a flush of them is due, and how long a tenant sits at its
//! backlog. Every writer a node opens records into the node's one
//! [`Timings`]; a writer on its own has one of its own.
//!
//! Each measure is a histogram of seconds, from a millisecond to about 35
//! minutes in buckets twice as wide each time: a hold of the building lock
//! by a large merge's commit, or a spell at the backlog, runs for minutes.
//! A bench that needs each duration exactly, not its bucket, keeps them as
//! they come ([`Timings::keep_events`]).

use std::fmt::Display;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Who holds a partition's building lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Holder {
    /// A flush: from before it copies the memtable's rows to its commit.
    Flush,
    /// A merge committing: its flush along, and its checkpoint.
    MergeCommit,
    /// The curves of segments' rows committed.
    Curves,
    /// Cleaning up the files nothing needs any more.
    Clean,
    /// A restore, in place or from another store's files.
    Restore,
}

impl Holder {
    pub const ALL: [Holder; 5] = [
        Holder::Flush,
        Holder::MergeCommit,
        Holder::Curves,
        Holder::Clean,
        Holder::Restore,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Holder::Flush => "flush",
            Holder::MergeCommit => "merge_commit",
            Holder::Curves => "curves",
            Holder::Clean => "clean",
            Holder::Restore => "restore",
        }
    }
}

/// What a commit to the coordinator is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CommitKind {
    /// A write's log file.
    Write,
    /// A flush's checkpoint.
    Flush,
    /// The curves of segments' rows, committed as a checkpoint.
    Curves,
    /// A merge's checkpoint.
    Merge,
    /// A restore's checkpoint, in place or from another store's files.
    Restore,
}

impl CommitKind {
    pub const ALL: [CommitKind; 5] = [
        CommitKind::Write,
        CommitKind::Flush,
        CommitKind::Curves,
        CommitKind::Merge,
        CommitKind::Restore,
    ];

    pub fn name(self) -> &'static str {
        match self {
            CommitKind::Write => "write",
            CommitKind::Flush => "flush",
            CommitKind::Curves => "curves",
            CommitKind::Merge => "merge",
            CommitKind::Restore => "restore",
        }
    }
}

/// A phase of a merge, timed on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MergePhase {
    /// Waiting for a turn among the node's merge builds.
    Turn,
    /// Waiting for the building lock with a turn held, which nothing else
    /// may use meanwhile: each wait, however it ended, at most
    /// [`crate::TURN_IDLE_AT_MOST`].
    TurnIdle,
    /// Waiting, with one, for a turn among the work off the async threads.
    Working,
    /// Gathering the run's live rows, a chunk at a time with no lock held.
    Gather,
    /// Building the merged segment: indexing and encoding it, without the
    /// lock.
    Build,
    /// Encoding its clustered index, on an async thread and off any merge
    /// pool, once it is built.
    Encode,
    /// Uploading its files.
    Upload,
    /// Loading it back, and seeing it fit to adopt.
    Load,
}

impl MergePhase {
    pub const ALL: [MergePhase; 8] = [
        MergePhase::Turn,
        MergePhase::TurnIdle,
        MergePhase::Working,
        MergePhase::Gather,
        MergePhase::Build,
        MergePhase::Encode,
        MergePhase::Upload,
        MergePhase::Load,
    ];

    /// Those timed once given up: a turn given up is no work, and its wait
    /// is told by the merge not having one.
    pub const GIVEN_UP: [MergePhase; 6] = [
        MergePhase::Working,
        MergePhase::Gather,
        MergePhase::Build,
        MergePhase::Encode,
        MergePhase::Upload,
        MergePhase::Load,
    ];

    pub fn name(self) -> &'static str {
        match self {
            MergePhase::Turn => "turn",
            MergePhase::TurnIdle => "turn_idle",
            MergePhase::Working => "working",
            MergePhase::Gather => "gather",
            MergePhase::Build => "build",
            MergePhase::Encode => "encode",
            MergePhase::Upload => "upload",
            MergePhase::Load => "load",
        }
    }
}

/// What a bench is told beside the durations: see [`Timings::note`].
#[derive(Clone, Debug, PartialEq)]
pub enum Record {
    OpenStarted {
        open: u64,
        partition: String,
        kind: OpenKind,
        /// For a copy, the writer's entry on the node as it was asked for.
        writer: Option<EntryState>,
        at: Instant,
    },
    OpenEnded {
        open: u64,
        partition: String,
        kind: OpenKind,
        outcome: OpenOutcome,
        /// The rows of what was opened and what they are reckoned at, none
        /// unless it opened.
        rows: u64,
        bytes: u64,
        at: Instant,
    },
    /// A tenant a sweep let go: the merge under way as the sweep took it, or
    /// else one under way as its hold was about to be lost, and whether
    /// either stopped one. Nothing is recorded of a let-go dropped before its
    /// hold was lost.
    LetGo {
        partition: String,
        merge: Option<MergeAt>,
        stopped: bool,
        at: Instant,
    },
    /// A phase of a flush that ended well: one that failed or was dropped is
    /// not recorded, nor is a flush made along with a merge.
    FlushPhase {
        partition: String,
        phase: FlushPhase,
        took: Duration,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenKind {
    Writer,
    /// A read copy, opened for a read or by warming.
    Copy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenOutcome {
    /// Opened, though a writer may still be given up before it is handed to
    /// a caller.
    Opened,
    /// Ended in an error, one saying the tenant is another node's or unknown
    /// among them.
    Failed,
    /// Dropped with neither said, as by a panic.
    Cancelled,
}

/// How a writer's entry on a node stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryState {
    Opening,
    Open,
    /// Taken out by a sweep and not yet let go of.
    Closing,
}

/// How far a merge under way has come.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeAt {
    /// Not planned: queued for its turn, looking for something to merge, or
    /// an index repair, which takes a merge's place.
    Unplanned,
    /// Planned, and not past loading back what it built.
    Building,
    /// Past where a stop ends it.
    PastLoading,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushPhase {
    Copy,
    Build,
    Upload,
    Commit,
}

impl FlushPhase {
    pub const ALL: [FlushPhase; 4] = [
        FlushPhase::Copy,
        FlushPhase::Build,
        FlushPhase::Upload,
        FlushPhase::Commit,
    ];
}

/// An open being recorded: see [`Timings::opening`].
#[doc(hidden)]
#[must_use]
pub struct OpenSpan(Option<(Arc<Timings>, u64, String, OpenKind)>);

impl OpenSpan {
    pub fn opened(mut self, rows: u64, bytes: u64) {
        self.end(OpenOutcome::Opened, rows, bytes);
    }

    pub fn failed(mut self) {
        self.end(OpenOutcome::Failed, 0, 0);
    }

    fn end(&mut self, outcome: OpenOutcome, rows: u64, bytes: u64) {
        let Some((timings, open, partition, kind)) = self.0.take() else {
            return;
        };
        timings.note(|| Record::OpenEnded {
            open,
            partition,
            kind,
            outcome,
            rows,
            bytes,
            at: Instant::now(),
        });
    }
}

impl Drop for OpenSpan {
    fn drop(&mut self) {
        self.end(OpenOutcome::Cancelled, 0, 0);
    }
}

/// The rows a merge built into its segment: counted as lost when this is
/// dropped, unless the merge committed them, however it came not to.
#[must_use]
pub(crate) struct MergeRows {
    timings: Arc<Timings>,
    rows: u64,
    written: bool,
}

impl MergeRows {
    pub(crate) fn built(timings: &Arc<Timings>, rows: usize) -> Self {
        Self {
            timings: timings.clone(),
            rows: rows as u64,
            written: false,
        }
    }

    pub(crate) fn committed(mut self) {
        self.written = true;
    }
}

impl Drop for MergeRows {
    fn drop(&mut self) {
        let counted = match self.written {
            true => &self.timings.rows_written,
            false => &self.timings.rows_lost,
        };
        counted.fetch_add(self.rows, Ordering::Relaxed);
    }
}

/// How a merge that took a turn among the node's merge builds ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MergeEnd {
    /// Committed.
    Committed,
    /// Found nothing to merge once its turn is granted and it plans, with no
    /// lock, or refused then as its tenant is spared.
    Nothing,
    /// Planned at another epoch than it would commit at, or as a restore
    /// was under way, whether or not the restore went through.
    Stale,
    /// Its run was not as planned once it came to commit.
    Changed,
    /// A row its run holds live was missing from what it built.
    Uncovered,
    /// Stopped: its tenant let go, its lease lost, or the node stopping.
    Stopped,
    /// Skipped: no room for its vectors on local disk.
    NoRoom,
    /// Failed with an error.
    Failed,
}

impl MergeEnd {
    pub const ALL: [MergeEnd; 8] = [
        MergeEnd::Committed,
        MergeEnd::Nothing,
        MergeEnd::Stale,
        MergeEnd::Changed,
        MergeEnd::Uncovered,
        MergeEnd::Stopped,
        MergeEnd::NoRoom,
        MergeEnd::Failed,
    ];

    pub fn name(self) -> &'static str {
        match self {
            MergeEnd::Committed => "committed",
            MergeEnd::Nothing => "nothing",
            MergeEnd::Stale => "stale",
            MergeEnd::Changed => "changed",
            MergeEnd::Uncovered => "uncovered",
            MergeEnd::Stopped => "stopped",
            MergeEnd::NoRoom => "no_room",
            MergeEnd::Failed => "failed",
        }
    }
}

/// Why a sweep over the memory budget kept a tenant it chose to let go.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KeptFor {
    /// Something else held it: a request, a restore, a merge that has
    /// planned, or a rows pass.
    Held,
    /// Nothing else held it, but its building lock was busy.
    Building,
}

impl KeptFor {
    pub const ALL: [KeptFor; 2] = [KeptFor::Held, KeptFor::Building];

    pub fn name(self) -> &'static str {
        match self {
            KeptFor::Held => "held",
            KeptFor::Building => "building",
        }
    }
}

/// What is timed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Timed {
    /// Waiting for a partition's building lock.
    BuildingWait(Holder),
    /// Holding it.
    BuildingHeld(Holder),
    /// A phase of a merge, that it came through.
    Merge(MergePhase),
    /// As long as a phase of a merge ran before it was given up, stopped or
    /// failed: work spent, though no merge came of it.
    MergeGivenUp(MergePhase),
    /// From a tenant's rows unflushed reaching what a flush is due at to
    /// the commit of the checkpoint that took them out of memory.
    FlushDue,
    /// A spell at the backlog: from a tenant's rows unflushed reaching the
    /// most it may hold to the commit that took it below.
    Backlog,
    /// A let-go's flush: its wait for one of its sweep's flush slots,
    /// whether it had one or not. Not recorded if there was nothing to flush.
    LetGoFlushWait,
    /// The same flush's hold of the lock: its whole build and commit.
    LetGoFlushHeld,
    /// [`Timed::LetGoFlushWait`] of a let-go that had one of its sweep's
    /// flushes: its wait in the queue for it.
    LetGoFlushQueued,
    /// [`Timed::LetGoFlushWait`] of a let-go that its sweep's deadline
    /// reached before it had one of its flushes, so that it never began.
    LetGoFlushNotReached,
    /// A spell a tenant was kept by sweeps over the memory budget for one
    /// reason: from the first sweep that kept it so to the last. It ends at
    /// the first sweep that does not keep it so, as by taking it out,
    /// keeping it for the other reason, or finding the node no longer over
    /// its budget.
    Kept(KeptFor),
    /// The same spell's upper end: from the first sweep that kept the
    /// tenant so to the first that did not, or, for a spell still open, to
    /// when it is read. For a bench: no metric serves it.
    KeptUpTo(KeptFor),
    /// One try of a commit, from handing it to the coordinator to its
    /// answer or the bound that gave it up, whatever the answer: a refused
    /// commit and one never answered are as slow as the database was.
    Commit(CommitKind),
}

impl Timed {
    /// Everything timed, in a fixed order.
    pub fn all() -> Vec<Timed> {
        let mut all = Vec::new();
        all.extend(Holder::ALL.map(Timed::BuildingWait));
        all.extend(Holder::ALL.map(Timed::BuildingHeld));
        all.extend(MergePhase::ALL.map(Timed::Merge));
        all.extend(MergePhase::ALL.map(Timed::MergeGivenUp));
        all.extend([
            Timed::FlushDue,
            Timed::Backlog,
            Timed::LetGoFlushWait,
            Timed::LetGoFlushHeld,
            Timed::LetGoFlushQueued,
            Timed::LetGoFlushNotReached,
        ]);
        all.extend(KeptFor::ALL.map(Timed::Kept));
        all.extend(KeptFor::ALL.map(Timed::KeptUpTo));
        all.extend(CommitKind::ALL.map(Timed::Commit));
        all
    }

    fn slot(self) -> usize {
        let holders = Holder::ALL.len();
        let phases = MergePhase::ALL.len();
        let index = |holder: Holder| Holder::ALL.iter().position(|h| *h == holder).unwrap();
        let of = |phase: MergePhase| MergePhase::ALL.iter().position(|p| *p == phase).unwrap();
        let kept = |why: KeptFor| KeptFor::ALL.iter().position(|k| *k == why).unwrap();
        let kept_base = 2 * holders + 2 * phases + 6;
        match self {
            Timed::BuildingWait(holder) => index(holder),
            Timed::BuildingHeld(holder) => holders + index(holder),
            Timed::Merge(phase) => 2 * holders + of(phase),
            Timed::MergeGivenUp(phase) => 2 * holders + phases + of(phase),
            Timed::FlushDue => 2 * holders + 2 * phases,
            Timed::Backlog => 2 * holders + 2 * phases + 1,
            Timed::LetGoFlushWait => 2 * holders + 2 * phases + 2,
            Timed::LetGoFlushHeld => 2 * holders + 2 * phases + 3,
            Timed::LetGoFlushQueued => 2 * holders + 2 * phases + 4,
            Timed::LetGoFlushNotReached => 2 * holders + 2 * phases + 5,
            Timed::Kept(why) => kept_base + kept(why),
            Timed::KeptUpTo(why) => kept_base + KeptFor::ALL.len() + kept(why),
            Timed::Commit(kind) => {
                kept_base
                    + 2 * KeptFor::ALL.len()
                    + CommitKind::ALL.iter().position(|k| *k == kind).unwrap()
            }
        }
    }
}

const SLOTS: usize = 2 * Holder::ALL.len()
    + 2 * MergePhase::ALL.len()
    + 6
    + 2 * KeptFor::ALL.len()
    + CommitKind::ALL.len();

/// The bucket bounds, in seconds: a millisecond, and twice as long each
/// time, to 2,097 seconds, about 35 minutes. Past the last is counted only
/// in the whole.
pub const BOUNDS: [f64; 22] = {
    let mut bounds = [0.0; 22];
    let mut i = 0;
    let mut bound = 0.001;
    while i < bounds.len() {
        bounds[i] = bound;
        bound *= 2.0;
        i += 1;
    }
    bounds
};

/// One histogram of seconds.
#[derive(Debug, Default)]
pub(crate) struct Histogram {
    /// How many fell in each bucket: at most its bound and over the one
    /// before; the last, past every bound. The count is their sum, worked
    /// out as they are read, so that a read made while one is observed
    /// never counts it in the whole and not in a bucket (review of #169).
    buckets: [AtomicU64; BOUNDS.len() + 1],
    micros: AtomicU64,
    /// Where an observe waits, its bucket counted and nothing else yet,
    /// while a test reads it half observed.
    #[cfg(test)]
    paused: Mutex<Option<Arc<std::sync::Barrier>>>,
}

impl Histogram {
    pub(crate) fn observe(&self, took: Duration) {
        let seconds = took.as_secs_f64();
        let bucket = BOUNDS
            .iter()
            .position(|bound| seconds <= *bound)
            .unwrap_or(BOUNDS.len());
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        self.paused_here();
        let micros = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        self.micros.fetch_add(micros, Ordering::Relaxed);
    }

    /// Wait while a test reads this half observed, if one asked to.
    #[cfg(test)]
    fn paused_here(&self) {
        let paused = self.paused.lock().unwrap().clone();
        if let Some(paused) = paused {
            paused.wait();
            paused.wait();
        }
    }

    pub(crate) fn read(&self) -> Seconds {
        let each: [u64; BOUNDS.len() + 1] =
            std::array::from_fn(|bucket| self.buckets[bucket].load(Ordering::Relaxed));
        let mut cumulative = 0;
        let buckets = std::array::from_fn(|bucket| {
            cumulative += each[bucket];
            (BOUNDS[bucket], cumulative)
        });
        Seconds {
            count: each.iter().sum(),
            sum: self.micros.load(Ordering::Relaxed) as f64 / 1e6,
            buckets,
        }
    }
}

/// A histogram as read: as Prometheus takes one, each bucket counting
/// everything at most its bound.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Seconds {
    pub count: u64,
    pub sum: f64,
    pub buckets: [(f64, u64); BOUNDS.len()],
}

/// One duration as it was timed, kept for a bench (see
/// [`Timings::keep_events`]).
#[derive(Clone, Debug, PartialEq)]
pub struct Event {
    pub timed: Timed,
    pub took: Duration,
    /// The tenant's partition it was timed for.
    pub partition: String,
    /// When it ended.
    pub at: Instant,
}

/// The node's timings: see the module's documentation.
#[derive(Debug)]
pub struct Timings {
    histograms: [Histogram; SLOTS],
    ended: [AtomicU64; MergeEnd::ALL.len()],
    /// See [`Self::merge_rows_written`] and [`Self::merge_rows_lost`].
    rows_written: AtomicU64,
    rows_lost: AtomicU64,
    /// What checkpoints of the node's writers took out of memory and has
    /// yet to be freed: here, not on a writer, as a tenant let go goes on
    /// freeing.
    freeing: Arc<AtomicUsize>,
    /// Whether a bench keeps events: looked at before anything is made
    /// for one, so that a duration timed while none does takes no lock
    /// and allocates nothing.
    keeping: AtomicBool,
    /// Every duration as it is timed, while a bench keeps them.
    events: Mutex<Option<Vec<Event>>>,
    /// Every [`Record`] as it is made, while a bench keeps them.
    records: Mutex<Vec<Record>>,
    /// How many opens have been recorded: each one's number.
    opens: AtomicU64,
}

impl Default for Timings {
    fn default() -> Self {
        Self {
            histograms: std::array::from_fn(|_| Histogram::default()),
            ended: std::array::from_fn(|_| AtomicU64::new(0)),
            rows_written: AtomicU64::new(0),
            rows_lost: AtomicU64::new(0),
            freeing: Arc::default(),
            keeping: AtomicBool::new(false),
            events: Mutex::new(None),
            records: Mutex::default(),
            opens: AtomicU64::new(0),
        }
    }
}

impl Timings {
    /// Count `took` as `timed`, for `partition`, which is named only for
    /// an event kept: while no bench keeps them, this allocates nothing.
    pub fn record(&self, timed: Timed, partition: &(impl Display + ?Sized), took: Duration) {
        self.histograms[timed.slot()].observe(took);
        if !self.keeping.load(Ordering::Acquire) {
            return;
        }
        let event = Event {
            timed,
            took,
            partition: partition.to_string(),
            at: Instant::now(),
        };
        let mut events = self.events.lock().unwrap_or_else(|held| held.into_inner());
        // Kept until asked otherwise: one timed as keeping stopped is not.
        if let Some(events) = events.as_mut() {
            events.push(event);
        }
    }

    /// Where what a checkpoint took out of memory is counted until freed.
    pub(crate) fn freeing_counted(&self) -> &Arc<AtomicUsize> {
        &self.freeing
    }

    /// About how many bytes the node's writers' checkpoints took out of
    /// memory and have yet to free, those of tenants let go since among
    /// them.
    pub fn freeing(&self) -> usize {
        self.freeing.load(Ordering::SeqCst)
    }

    /// Count a merge that ended as `end`.
    pub fn ended(&self, end: MergeEnd) {
        let at = MergeEnd::ALL.iter().position(|e| *e == end).unwrap();
        self.ended[at].fetch_add(1, Ordering::Relaxed);
    }

    /// The rows of the segments merges committed.
    pub fn merge_rows_written(&self) -> u64 {
        self.rows_written.load(Ordering::Relaxed)
    }

    /// The rows merges built into segments and then did not commit, or whose
    /// commit was not known to have landed: one whose answer was lost, or
    /// that was dropped while it waited for it.
    pub fn merge_rows_lost(&self) -> u64 {
        self.rows_lost.load(Ordering::Relaxed)
    }

    /// The histogram of `timed` as it stands.
    pub fn seconds(&self, timed: Timed) -> Seconds {
        self.histograms[timed.slot()].read()
    }

    /// How many merges ended as `end`.
    pub fn merges_ended(&self, end: MergeEnd) -> u64 {
        let at = MergeEnd::ALL.iter().position(|e| *e == end).unwrap();
        self.ended[at].load(Ordering::Relaxed)
    }

    /// Keep every duration as it is timed from now on, until drained, or
    /// stop keeping them. For a bench, which holds its marks to exact
    /// durations rather than to buckets; not for use.
    #[doc(hidden)]
    pub fn keep_events(&self, keep: bool) {
        let mut events = self.events.lock().unwrap_or_else(|held| held.into_inner());
        *events = keep.then(Vec::new);
        self.records
            .lock()
            .unwrap_or_else(|held| held.into_inner())
            .clear();
        self.keeping.store(keep, Ordering::Release);
    }

    /// Keep what `record` makes, if a bench keeps records: nothing is made
    /// for it otherwise.
    #[doc(hidden)]
    pub fn note(&self, record: impl FnOnce() -> Record) {
        if !self.keeping.load(Ordering::Acquire) {
            return;
        }
        let record = record();
        self.records
            .lock()
            .unwrap_or_else(|held| held.into_inner())
            .push(record);
    }

    /// The records kept since the last drain, oldest first. For a bench.
    #[doc(hidden)]
    pub fn drain_records(&self) -> Vec<Record> {
        std::mem::take(&mut *self.records.lock().unwrap_or_else(|held| held.into_inner()))
    }

    /// Whether a bench keeps records, for what would be read or kept only
    /// for one.
    #[doc(hidden)]
    pub fn keeps_records(&self) -> bool {
        self.keeping.load(Ordering::Acquire)
    }

    /// Record an open of `partition` begun, beside `writer`'s entry for a
    /// copy's: its end is recorded as what this gives is told, or dropped.
    #[doc(hidden)]
    pub fn opening(
        self: &Arc<Self>,
        partition: impl FnOnce() -> String,
        kind: OpenKind,
        writer: Option<EntryState>,
    ) -> OpenSpan {
        if !self.keeping.load(Ordering::Acquire) {
            return OpenSpan(None);
        }
        let open = self.opens.fetch_add(1, Ordering::Relaxed);
        let partition = partition();
        self.note(|| Record::OpenStarted {
            open,
            partition: partition.clone(),
            kind,
            writer,
            at: Instant::now(),
        });
        OpenSpan(Some((self.clone(), open, partition, kind)))
    }

    /// The durations kept since the last drain, oldest first. For a bench.
    #[doc(hidden)]
    pub fn drain_events(&self) -> Vec<Event> {
        let mut events = self.events.lock().unwrap_or_else(|held| held.into_inner());
        events.as_mut().map(std::mem::take).unwrap_or_default()
    }
}

/// When a tenant's flush fell due and its backlog was reached, worked out
/// as rows are applied and checkpoints committed (merge note, §7.5 and
/// §9.4). Off until a node says what a flush is due at.
#[derive(Debug, Default)]
pub(crate) struct Lag {
    state: Mutex<LagState>,
    /// Where a note of rows applied waits, before it is made, while a test
    /// asks for a checkpoint beside it.
    #[cfg(test)]
    pub(crate) paused: Mutex<Option<Arc<std::sync::Barrier>>>,
}

#[derive(Debug, Default)]
struct LagState {
    /// The rows unflushed a flush is due at, and the most a tenant may
    /// hold: zero for none.
    due_at: usize,
    backlog: usize,
    /// When the rows not taken by a checkpoint under way came to `due_at`.
    due: Option<Instant>,
    /// When the rows unflushed came to `backlog`.
    capped: Option<Instant>,
    /// The checkpoint under way, if one is: how many rows it took, and
    /// when the rows it took had fallen due.
    taking: Option<(usize, Option<Instant>)>,
}

impl LagState {
    /// Note the rows unflushed as `unflushed`, at `now`.
    fn saw(&mut self, unflushed: usize, now: Instant) {
        let taken = self.taking.map_or(0, |(taken, _)| taken);
        if self.due_at > 0 && self.due.is_none() && unflushed.saturating_sub(taken) >= self.due_at {
            self.due = Some(now);
        }
        if self.backlog > 0 && self.capped.is_none() && unflushed >= self.backlog {
            self.capped = Some(now);
        }
    }
}

impl Lag {
    fn state(&self) -> std::sync::MutexGuard<'_, LagState> {
        self.state.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// Time flushes from when they fall due at `due_at` rows unflushed,
    /// and spells at a backlog of `backlog`, from now on; the partition
    /// holds `unflushed` now.
    pub(crate) fn due_at(&self, due_at: usize, backlog: usize, unflushed: usize) {
        let mut state = self.state();
        state.due_at = due_at;
        state.backlog = backlog;
        state.saw(unflushed, Instant::now());
    }

    /// Whether `unflushed` rows make a flush due: never, if nothing says
    /// when one is.
    pub(crate) fn due(&self, unflushed: usize) -> bool {
        let due_at = self.state().due_at;
        due_at > 0 && unflushed >= due_at
    }

    /// Rows were applied, and the partition holds `unflushed`.
    pub(crate) fn applied(&self, unflushed: usize) {
        #[cfg(test)]
        {
            let paused = self.paused.lock().unwrap().take();
            if let Some(paused) = paused {
                paused.wait();
                paused.wait();
            }
        }
        self.state().saw(unflushed, Instant::now());
    }

    /// A checkpoint took the `taken` rows the memtable held: those due are
    /// timed once it is committed. Given up unless committed.
    pub(crate) fn taking(&self, taken: usize) -> Taking<'_> {
        let mut state = self.state();
        let due = state.due.take();
        state.taking = Some((taken, due));
        Taking {
            lag: self,
            committed: false,
        }
    }

    /// The waits open now.
    pub(crate) fn open(&self) -> OpenWaits {
        let state = self.state();
        let taken = state.taking.and_then(|(_, due)| due);
        OpenWaits {
            flush_due: taken.into_iter().chain(state.due).collect(),
            backlog: state.capped,
        }
    }

    /// The partition was put back wholesale, holding `unflushed`: the rows
    /// that were due are not flushed but undone, and nothing is timed.
    pub(crate) fn put_back(&self, unflushed: usize) {
        let mut state = self.state();
        state.due = None;
        state.capped = None;
        state.taking = None;
        state.saw(unflushed, Instant::now());
    }
}

/// The waits a writer has open: those no checkpoint has ended, so that no
/// event times them.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct OpenWaits {
    /// When the rows waiting fell due: those a checkpoint under way has
    /// taken, and those it has not.
    pub flush_due: Vec<Instant>,
    /// When the spell at the backlog began.
    pub backlog: Option<Instant>,
}

/// A checkpoint under way that takes the memtable's rows, as
/// [`Lag::taking`] noted it.
pub(crate) struct Taking<'a> {
    lag: &'a Lag,
    committed: bool,
}

impl Taking<'_> {
    /// The checkpoint is committed, and the partition holds `unflushed`:
    /// how long the rows it took waited since they fell due, if they had,
    /// and how long the spell at the backlog it ended lasted, if it ended
    /// one.
    pub(crate) fn committed(mut self, unflushed: usize) -> (Option<Duration>, Option<Duration>) {
        self.committed = true;
        let now = Instant::now();
        let mut state = self.lag.state();
        let due = state.taking.take().and_then(|(_, due)| due);
        let waited = due.map(|due| now.saturating_duration_since(due));
        let capped = match state.capped {
            Some(capped) if unflushed < state.backlog => {
                state.capped = None;
                Some(now.saturating_duration_since(capped))
            }
            _ => None,
        };
        state.saw(unflushed, now);
        (waited, capped)
    }
}

impl Drop for Taking<'_> {
    /// Given up: the rows it took are still unflushed, and due from when
    /// they were.
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let mut state = self.lag.state();
        if let Some((_, due)) = state.taking.take() {
            state.due = match (due, state.due) {
                (Some(earlier), _) => Some(earlier),
                (None, since) => since,
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_measure_has_its_own_slot() {
        let all = Timed::all();
        let slots: std::collections::HashSet<usize> = all.iter().map(|t| t.slot()).collect();
        assert_eq!(slots.len(), all.len());
        assert_eq!(all.len(), SLOTS);
        assert!(slots.iter().all(|slot| *slot < SLOTS));
    }

    #[test]
    fn a_histogram_counts_each_duration_in_the_least_bucket_that_holds_it() {
        let timings = Timings::default();
        let timed = Timed::FlushDue;
        timings.record(timed, "p", Duration::from_micros(500));
        timings.record(timed, "p", Duration::from_millis(3));
        timings.record(timed, "p", Duration::from_secs(4_000));
        let read = timings.seconds(timed);
        assert_eq!(read.count, 3);
        assert_eq!(read.buckets[0], (0.001, 1));
        // 3 ms is over 2 ms and at most 4 ms.
        assert_eq!(read.buckets[1].1, 1);
        assert_eq!(read.buckets[2].1, 2);
        // Over the last bound: in the whole alone.
        assert_eq!(read.buckets[BOUNDS.len() - 1].1, 2);
        assert!((read.sum - 4_000.003_5).abs() < 1e-6);
    }

    /// Review of #169 (MEDIUM 1): a histogram read while a duration is
    /// half observed, its bucket counted and nothing else yet, is whole:
    /// its count is never less than its buckets hold. The observe is held
    /// there while it is read, so that the race is shown every time, not
    /// hoped for among millions of reads.
    #[test]
    fn a_histogram_read_half_observed_is_whole() {
        let timings = Arc::new(Timings::default());
        let timed = Timed::Backlog;
        let paused = Arc::new(std::sync::Barrier::new(2));
        *timings.histograms[timed.slot()].paused.lock().unwrap() = Some(paused.clone());
        let observing = {
            let timings = timings.clone();
            std::thread::spawn(move || timings.record(timed, "p", Duration::from_millis(3)))
        };
        // Its bucket is counted, and it waits there until read.
        paused.wait();
        let half = timings.seconds(timed);
        paused.wait();
        observing.join().unwrap();
        let in_buckets = half.buckets[BOUNDS.len() - 1].1;
        assert_eq!(in_buckets, 1, "{half:?}");
        assert!(half.count >= in_buckets, "{half:?}");
        let whole = timings.seconds(timed);
        assert_eq!((whole.count, whole.buckets[BOUNDS.len() - 1].1), (1, 1));
    }

    #[test]
    fn events_are_kept_only_while_asked_for() {
        let timings = Timings::default();
        timings.record(Timed::Backlog, "p", Duration::from_millis(1));
        timings.keep_events(true);
        timings.record(Timed::Backlog, "p", Duration::from_millis(2));
        let kept = timings.drain_events();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].took, Duration::from_millis(2));
        assert!(timings.drain_events().is_empty());
    }
}
