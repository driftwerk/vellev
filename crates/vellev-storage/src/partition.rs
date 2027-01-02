//! A partition and the writer that commits to it. The writer's test seams,
//! its gates and counts, are compiled in, as `merge_gate` first was, on
//! purpose: each costs an atomic or an uncontended lock, and the node's
//! tests, in another crate, need them.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::{join_all, try_join_all};
use futures::StreamExt;
use serde::Serialize;
use tokio::runtime::Handle;
use tokio::sync::{Mutex, MutexGuard, OwnedMutexGuard};
use tokio::time::Instant;
use vellev_core::{Collection, CollectionName, Embedding, ModelFault, ObjectError};

use crate::account;
use crate::backups::{Choices, Held};
use crate::blobs::{
    is_plain, Author, Blobs, Disk, Layout, Linked, Listed, Local, Spills, Transfers,
};
use crate::cache_counts::CacheCounts;
use crate::catalog::Catalog;
use crate::column::{self, Column, Gathering};
use crate::coordinator::{
    Cleaned, Clock, Commit, Committed, Coordinator, CoordinatorError, Epoch, Generation,
    Incarnation, Lease, Lineage, LogPosition, ManifestRef, PartitionKey, Prior, Restore,
    SystemClock,
};
use crate::decodes::Decodes;
use crate::draft::{Draft, Wanted};
use crate::format::{
    decode, decode_head, encode, encode_as, rekeyed_index, Answer, Answered, Came, CollectionId,
    Coming, Framed, Head, Kind, LogSegment, Manifest, Op, SegmentCurve, SegmentFile, SegmentIndex,
    SegmentMeta, DEFAULT_MAX_FORMAT, FORMAT_VERSION, SUMMED_AT_ONCE,
};
use crate::freed::{off_the_async_threads, FreedOff};
use crate::group::Kept;
use crate::merge_builds::{
    FlushShare, HeldAt, MergeBuild, MergeBuilds, OnPool, Probe, Reservation, UnlessDeleted,
    Uploading, ASKS_EVERY, MERGE_BUILDS,
};
use crate::mutation::{Batch, Mutation, Receipt, Unembedded, Vectorize, Weight};
use crate::published::{FreesHeld, Published};
use crate::state::{
    self, Discarded, Figures, Fit, Indexes, Loaded, Merge, Merging, Names, NotTaken, Reckoning,
    Run, Shape, Snapshot, State, Stored, PLANNED_FACTOR,
};
use crate::stopping::{MergeStage, Stopping};
use crate::timings::{
    CommitKind, FlushPhase, Holder, Lag, MergeAt, MergeEnd, MergePhase, MergeRows, OpenWaits,
    Record, Taking, Timed, Timings,
};
use crate::{Refusal, Result, StorageError};
use vellev_index::stop::Stop;

mod unreplayed;

/// How many times a commit whose outcome is unknown is tried. Repeating is
/// safe because the coordinator accepts an identical commit twice.
const COMMIT_ATTEMPTS: u32 = 3;
/// How long after a failed index repair the next is tried, at first.
const INDEX_REPAIR_AGAIN: Duration = Duration::from_secs(60);
/// And at the most, however many have failed in a row.
const INDEX_REPAIR_AGAIN_AT_MOST: Duration = Duration::from_secs(60 * 60);
/// The longest after the first try to put a head file that another is begun,
/// half the lease if that is shorter (DW-1170). It is under the time a node
/// waits for another it forwarded a write to, and under the time a stop
/// leaves the requests it admitted.
const PUT_AGAIN_WITHIN: Duration = Duration::from_secs(15);
/// The wait before the second try to put a head file, doubled before each
/// try after it, up to [`PUT_AGAIN_MOST`].
const PUT_AGAIN_FIRST: Duration = Duration::from_millis(500);
const PUT_AGAIN_MOST: Duration = Duration::from_secs(4);
/// How many rows a flush copies from memory while commits wait.
const COPIED_AT_ONCE: usize = 4_096;
/// How many segments a restore from another store is copying at once.
const SEGMENTS_COPIED_AT_ONCE: usize = 4;
/// How many segments a restore from another store decodes at once, as it
/// loads the state it puts back from its copies: few, for it holds them
/// beside the live state, which it keeps until it commits.
const RESTORED_DECODED_AT_ONCE: usize = 2;

/// How many segments an open fetches besides what the node has spare.
const FETCHED_AHEAD: usize = 2;

/// The share of a segment's bytes dead at which it is rewritten while dead
/// rows are being reclaimed. Small enough that a tenant let a twelfth past its
/// capacity to correct rows, with this much of every segment dead, is still
/// within the sixth over that it may hold with the dead: 13/12 / 0.95 is
/// under 7/6. Larger, such a tenant would be told to wait for ever. A
/// segment's indexes and what it keeps for merges do not change that: its
/// live rows are charged the same share of all it holds as the rows' own
/// bytes and vectors are live, so it holds under 1 / 0.95 of what is charged.
#[doc(hidden)]
pub const RECLAIMED_STALE: f64 = 0.05;
/// How many times in all a restore from another store tries a step on
/// local disk that did not answer in time, as it loads the state.
const RELOAD_TRIES: usize = 3;
/// How many of the files a clean deletes are being deleted at any moment.
const CLEANING_AT_ONCE: usize = 16;
/// How long a clean goes on finding what to delete, and how long again
/// asking for it to be deleted: long enough for all it deletes at once
/// from a store that answers as stores do, and no longer than anything
/// that waits for it can well wait.
const CLEANING_WITHIN: Duration = Duration::from_secs(60);
/// How many files a clean's walk reads ahead in one window, at the most.
const WALKED_AHEAD: usize = 4_096;
/// How many bytes of logs a clean reads at once, by their listed sizes: a
/// larger one is read alone, as is a checkpoint, which holds every answer
/// remembered when it was made (DW-1052).
const WALKED_AT_ONCE_BYTES: u64 = 4 << 20;
/// The most that all the writers of a process keep of their chains from one
/// clean to the next, between them, as reckoned here: the node's memory
/// budget does not count it.
const WALKED_KEPT_AT_MOST: usize = 16 << 20;
/// The most the one writer with the turn keeps besides, as reckoned here.
const WALKED_TURN_AT_MOST: usize = 64 << 20;
/// The turn ends once its holder has not called for this long, and a writer
/// waiting for it leaves the queue once it has not asked for as long.
const WALK_TURN_IDLE: Duration = Duration::from_secs(2 * 60 * 60);
/// The turn ends this long after it began, if another writer waits for it.
const WALK_TURN_AT_MOST: Duration = Duration::from_secs(6 * 60 * 60);
/// What a kept link is reckoned at beside the names of the files it says.
const WALKED_LINK_BYTES: usize = 256;
/// What a listed file's name is reckoned at beside its own length.
const WALKED_NAME_BYTES: usize = 96;
/// What a log passed in a kept run is reckoned at: its hash, and the room a
/// growing list leaves.
const WALKED_PASSED_BYTES: usize = 16;

/// How many times nodes with as much memory may die building lots of one
/// backlog before it is replayed with none (DW-1052).
const ATTEMPTS_WITH_LOTS: usize = 3;

/// How long a note of an attempt counts, by the store's times.
const NOTE_COUNTS_FOR: Duration = Duration::from_secs(24 * 60 * 60);

/// How long each request about a note of an attempt is waited for: no open
/// waits longer for one.
const NOTE_WITHIN: Duration = Duration::from_secs(5);

/// How many of a segment's rows a merge gathers between one asking of its
/// stop and the next: so that it gives up within this many rows, however
/// large the segment. For tests that hold it to that, not for use.
#[doc(hidden)]
pub const GATHERED_AT_ONCE: usize = 4_096;

/// A segment built and ready to write: its file without the rows'
/// vectors, which the column holds, its indexes, and the frames of the
/// file and the column.
struct Built {
    file: SegmentFile,
    vectors: Column,
    indexes: Indexes,
    segment: Bytes,
    column: Bytes,
    /// What its rows and indexes come to, for a later merge's reckoning.
    parts: state::Parts,
    /// How many rows' tokens indexing it held at once, at the most.
    tokenized_at_once: usize,
    /// How long it took to build: measured, not for merge.
    build_took: Duration,
    /// Carried as a test asks: see [`MergeBuilds::probe`].
    _probe: Option<Probe>,
}

/// The segment of `file` built, its vectors gathered in `vectors` or, without,
/// still in its rows: indexed and encoded, off the async threads, in its
/// `turn` among them. `None` once `stopping` is stopped: asked as the rows
/// are indexed, and before and after they are encoded. A merge's `build` may
/// hold it, as a test asks, at its start and once it is built.
#[allow(clippy::too_many_arguments)]
fn segment_built(
    turn: tokio::sync::OwnedSemaphorePermit,
    file: SegmentFile,
    vectors: Option<Gathering>,
    catalog: &Catalog,
    stopping: &Stopping,
    build: Option<&MergeBuild>,
    above: Option<usize>,
    format: u16,
    on: OnPool<'_>,
) -> Result<Option<Built>> {
    let _turn = turn;
    // Before the rows it was given are bound below it, as parameters are
    // dropped after locals: so that it is dropped last of all the build
    // holds, the rows gathered among them, however the build ends.
    let probe = build.and_then(MergeBuild::probe);
    let mut file = file;
    if let Some(build) = build {
        build.held_here(stopping, HeldAt::Start);
    }
    assert!(!stopping.panics(), "a merge's build panics, as a test asks");
    // Sealed and, spilled, read in place from here on, or given up.
    let vectors = match vectors {
        Some(gathered) => match on.section("finishing", || gathered.finish(format))? {
            Some(column) => Some(column),
            None => return Ok(None),
        },
        None => None,
    };
    let indexed = match &vectors {
        Some(column) => state::indexed_stopping(
            catalog,
            &file.rows,
            |row: usize| column.get(row),
            &Stored::default(),
            |_, _| {},
            above,
            stopping,
            on,
        ),
        None => state::indexed_stopping(
            catalog,
            &file.rows,
            |row: usize| file.rows[row].object.vector.as_deref(),
            &Stored::default(),
            |_, _| {},
            above,
            stopping,
            on,
        ),
    };
    let Some(state::Indexed {
        indexes,
        tokenized_at_once,
        ..
    }) = indexed
    else {
        return Ok(None);
    };
    if stopping.stopped(MergeStage::Encoding) {
        return Ok(None);
    }
    let vectors = vectors.unwrap_or_else(|| Column::taken_from(&mut file.rows));
    let segment = on.section("encoding", || encode_as(Kind::Segment, format, &file))?;
    if stopping.stopped(MergeStage::Encoding) {
        return Ok(None);
    }
    let column = on.section("encoding_vectors", || vectors.encode_as(format));
    // Here, off the async threads and the state's lock, once.
    let parts = on.section("parts", || state::Parts::of(&file, &indexes));
    if let Some(build) = build {
        build.held_here(stopping, HeldAt::Built);
    }
    Ok(Some(Built {
        file,
        vectors,
        indexes,
        segment,
        column,
        parts,
        tokenized_at_once,
        build_took: Duration::ZERO,
        _probe: probe,
    }))
}

/// A built segment as the manifest names it, with its index file's frame
/// if it has one.
struct Prepared {
    meta: SegmentMeta,
    built: Built,
    index: Option<Bytes>,
}
const COMMIT_RETRY_DELAY: Duration = Duration::from_millis(50);

/// How long a commit waits for the vectors it needs made.
const EMBEDDING_TIMEOUT: Duration = Duration::from_secs(300);

/// Vectors by the text they were made from and the way it was embedded.
pub type Embedded = HashMap<(Embedding, String), Vec<f32>>;

/// A partition's committed data in memory. It only ever moves forward, and
/// only through its [`Follower`] or [`Writer`].
#[derive(Debug)]
pub struct Partition {
    key: PartitionKey,
    /// Where what it holds as it loads again is counted, if anywhere.
    loads: std::sync::OnceLock<Arc<account::Loads>>,
    /// The partition as registered when this copy was loaded; a copy never
    /// follows it into another.
    incarnation: Incarnation,
    blobs: Arc<dyn Blobs>,
    /// The state, changed only so that what it comes to is published.
    /// Shared with a replay under way off the async threads.
    state: Arc<Published>,
    /// Serialises catch-up, and remembers the newest coordinator generation
    /// seen so an older reading of the committed state is recognised as stale.
    seen: Arc<Mutex<Generation>>,
    /// What a test has run as logs are replayed into this copy.
    #[cfg(test)]
    replaying: std::sync::Mutex<Option<Hook>>,
    /// Run by each decode of a walk back, as a test asks.
    #[cfg(test)]
    decoding: std::sync::Mutex<Option<Hook>>,
    /// Where the partition's commits are recorded, if known: so that the
    /// logs a load replays can be fetched together, named by the commits'
    /// rows, rather than one after another, each named by the next.
    commits: Option<Arc<dyn Coordinator>>,
    /// What replaying commits into this copy has done.
    replayed: std::sync::Mutex<Replayed>,
}

/// A weak, read-only look at a partition: it does not keep the partition in
/// memory, and looking is no use of it (a node's copy of a tenant is not
/// kept warm by it, nor counted as read). For a task that samples
/// partitions in the background.
#[derive(Debug, Clone)]
pub struct Observer {
    partition: std::sync::Weak<Partition>,
    incarnation: Incarnation,
}

impl Observer {
    /// An observer of a partition that is not there, as one is once its
    /// partition is let go. For tests of what holds observers.
    #[doc(hidden)]
    pub fn gone(incarnation: Incarnation) -> Self {
        Self {
            partition: std::sync::Weak::new(),
            incarnation,
        }
    }

    /// The incarnation of the partition as it was registered when this copy
    /// was loaded.
    pub fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Whether both look at the same copy of a partition.
    pub fn is_of(&self, other: &Observer) -> bool {
        std::sync::Weak::ptr_eq(&self.partition, &other.partition)
    }

    /// Run `f` against the partition's state and layer generation (see
    /// [`Partition::read_layers`]), or `None` if the partition is gone.
    pub fn observe<T>(&self, f: impl FnOnce(&State, u64) -> T) -> Option<T> {
        // The strong handle lives only as long as the look.
        let partition = self.partition.upgrade()?;
        Some(partition.read_layers(f))
    }
}

/// What loading a copy and replaying commits into it has done, since it
/// was made.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Replayed {
    /// How many threads coded rows at once, at the most, for the commits
    /// replayed together.
    pub coded_on_threads: usize,
    /// How many threads split rows' text into tokens at once, at the most,
    /// to index them: as a segment was loaded, or commits replayed.
    pub tokenized_on_threads: usize,
    /// How many of one segment's rows' tokens were held at once, at the
    /// most, as it was loaded. Each segment's own: an open loads many at
    /// once, each holding its chunk.
    pub tokenized_at_once: usize,
}

use crate::state::REPLAYED_TOGETHER;
/// How many fetches a load has under way at once, at the most.
const FETCHED_AT_ONCE: usize = 16;
/// How many commits back from the head a load first fetches together,
/// doubled each time the walk back reaches past what it fetched.
const FETCHED_FIRST: u64 = 64;
/// How many logs' sizes are asked at once.
const SIZES_ASKED_AT_ONCE: usize = 64;
/// The most logs an open in lots fetches ahead of the one it applies, however
/// few bytes they are.
const REPLAY_FETCHED_AHEAD: usize = 64;

/// The next size asked for, kept if the store could say it.
async fn hear(
    answers: &mut tokio::sync::mpsc::UnboundedReceiver<(String, Option<u64>)>,
    sizes: &mut HashMap<String, usize>,
) {
    if let Some((key, Some(size))) = answers.recv().await {
        sizes.insert(key, usize::try_from(size).unwrap_or(usize::MAX));
    }
}

/// A log fetched ahead: its key, what the walk back kept of it, and if that
/// is nothing what it is stored as. The partition it was fetched through is
/// last, so that one nobody takes lets the log go before the partition, and
/// with it what a state is freed with (DW-1214): a tuple drops in order.
type Fetched = Result<(String, Option<LogSegment>, Option<Bytes>, Arc<Partition>)>;

/// What a walk back from the head left to apply to an empty partition, a run
/// of logs at a time (DW-1052, DW-1214): see [`Partition::parts`].
struct InParts {
    partition: Arc<Partition>,
    threads: Arc<account::Threads>,
    rest: std::iter::Peekable<std::vec::IntoIter<(String, Option<LogSegment>)>>,
    fetching: futures::stream::FuturesOrdered<Spawned<Fetched>>,
    sizes: HashMap<String, usize>,
    answers: tokio::sync::mpsc::UnboundedReceiver<(String, Option<u64>)>,
    _asking: Spawned<()>,
    costs: VecDeque<usize>,
    queued: usize,
    heard: usize,
    taken: usize,
    run: Vec<(String, LogSegment)>,
    bytes: usize,
    applied: usize,
    checkpointed: usize,
    total: usize,
    ahead: usize,
    rewind: Option<LogPosition>,
    reached: Option<(String, LogPosition)>,
    together: state::Together,
}

impl InParts {
    /// Whether any log is left to apply.
    fn more(&self) -> bool {
        self.applied < self.total
    }

    /// Fetch and apply the next run of logs; `false` when none is left.
    async fn apply_next(&mut self) -> Result<bool> {
        let ahead = self.ahead;
        loop {
            while let Some((key, held)) = self.rest.peek() {
                if self.taken < self.checkpointed && self.heard == self.taken {
                    hear(&mut self.answers, &mut self.sizes).await;
                    self.heard += 1;
                }
                let cost = match held {
                    Some(_) => 0,
                    None => self.sizes.get(key).copied().unwrap_or(ahead + 1),
                };
                let full = self.queued.saturating_add(cost) > ahead
                    || self.fetching.len() == REPLAY_FETCHED_AHEAD;
                if full && !self.fetching.is_empty() {
                    break;
                }
                let Some((key, held)) = self.rest.next() else {
                    break;
                };
                self.taken += 1;
                self.queued += cost;
                self.costs.push_back(cost);
                // On a task of its own, so that it goes on while what the
                // caller does between runs goes on.
                let from = self.partition.clone();
                self.fetching.push_back(Spawned::new(async move {
                    let bytes = match held {
                        Some(_) => None,
                        None => Some(from.fetch(&key).await?),
                    };
                    Ok::<_, StorageError>((key, held, bytes, from))
                }));
            }
            let Some(next) = self.fetching.next().await else {
                return Ok(false);
            };
            self.queued -= self.costs.pop_front().unwrap_or(0);
            let (key, held, stored, _) = next??;
            // One the walk kept counts what it is stored as too.
            let length = match &stored {
                Some(bytes) => bytes.len(),
                None => self.sizes.get(&key).copied().unwrap_or(0),
            };
            let (key, log) = match (held, stored) {
                (Some(log), _) => (key, log),
                (None, Some(stored)) => {
                    let whole = self.partition.state.whole();
                    let (decoded, _whole) = blocking_held(whole, move || {
                        let log: Result<LogSegment> = decode(&key, Kind::Log, &stored);
                        log.map(|log| (key, log))
                    })
                    .await?;
                    decoded?
                }
                (None, None) => {
                    return Err(StorageError::corrupt(&key, "a log to replay was not read"));
                }
            };
            if let Some(after) = self.rewind.take() {
                let head = log.prev.clone();
                self.partition.changing(|now| now.rewound(after, head));
            }
            self.run.push((key, log));
            self.bytes += length;
            self.applied += 1;
            let ends_checkpoint = self.applied == self.checkpointed;
            if !(ends_checkpoint
                || self.applied == self.total
                || self.run.len() == REPLAYED_TOGETHER
                || self.bytes >= ahead)
            {
                continue;
            }
            let published = self.partition.state.clone();
            let logs = std::mem::take(&mut self.run);
            let threads = self.threads.clone();
            #[cfg(test)]
            let replaying = self.partition.replaying.lock().expect("hook lock").clone();
            let whole = published.whole();
            let (most, _whole) = blocking_held(whole, move || {
                let most = replay_runs(&published, &logs, &threads, || {
                    #[cfg(test)]
                    if let Some(Hook(then)) = &replaying {
                        then();
                    }
                });
                drop(logs);
                most
            })
            .await?;
            let most = most?;
            account::holding(self.partition.read(State::unflushed_bytes));
            self.together.tokenized_on = self.together.tokenized_on.max(most.tokenized_on);
            self.together.coded_on = self.together.coded_on.max(most.coded_on);
            self.bytes = 0;
            if ends_checkpoint {
                if let Some((key, position)) = self.reached.take() {
                    self.partition.changing(|now| now.reached(&key, position))?;
                }
            }
            return Ok(true);
        }
    }
}

/// Work on a task of its own, booked as its maker books, and given up if this
/// is let go before it ends.
struct Spawned<T>(tokio::task::JoinHandle<T>);

impl<T: Send + 'static> Spawned<T> {
    fn new(work: impl std::future::Future<Output = T> + Send + 'static) -> Self {
        Self(match account::current() {
            Some(account) => tokio::spawn(account.of(work)),
            None => tokio::spawn(work),
        })
    }
}

impl<T> std::future::Future for Spawned<T> {
    type Output = Result<T>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<T>> {
        std::pin::Pin::new(&mut self.0)
            .poll(context)
            .map(|ended| match ended {
                Ok(output) => {
                    account::stepped();
                    Ok(output)
                }
                Err(failed) => match failed.try_into_panic() {
                    Ok(panic) => std::panic::resume_unwind(panic),
                    // Cancelled, as the runtime shuts down.
                    Err(failed) => Err(StorageError::Background(failed.to_string())),
                },
            })
    }
}

impl<T> Drop for Spawned<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How much there is to load of what is committed, as [`backlog`] finds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backlog {
    /// A checkpoint with no log after it, or none for it to replay.
    None,
    /// Logs within the size asked about.
    Small,
    /// More than that, or a history that could not be walked: the open says
    /// what is wrong with it.
    Large,
}

/// Walk back from `committed`'s head for as long as the logs passed take no
/// more than `budget` bytes, decoded or as stored, whichever is more, and say
/// how what an open would replay compares with that (DW-1052). What a
/// checkpoint lists to replay counts as stored.
pub async fn backlog(
    blobs: Arc<dyn Blobs>,
    coordinator: Arc<dyn Coordinator>,
    key: &PartitionKey,
    committed: &Committed,
    budget: usize,
) -> Result<Backlog> {
    let mut partition = Partition::empty(key.clone(), blobs, committed.incarnation);
    partition.commits = Some(coordinator);
    let lean = Arc::new(Lean::stopping(budget));
    let start = LogPosition::default();
    let tail = partition
        .tail(committed, start, None, |_| {}, Some(lean.clone()))
        .await?;
    let Some(tail) = tail.filter(|_| !lean.over()) else {
        return Ok(Backlog::Large);
    };
    let listed = tail.checkpoint.map(|(_, manifest)| manifest.replay);
    let listed = listed.unwrap_or_default();
    if listed.is_empty() && tail.logs.is_empty() {
        return Ok(Backlog::None);
    }
    let mut spent = lean.spent.load(Ordering::Relaxed);
    let asked = &partition;
    let mut sizes = futures::stream::iter(listed)
        .map(|key| async move { asked.size_of(&key).await })
        .buffered(SIZES_ASKED_AT_ONCE);
    while let Some(size) = sizes.next().await {
        let Some(size) = size else {
            return Ok(Backlog::Large);
        };
        spent = spent.saturating_add(usize::try_from(size).unwrap_or(usize::MAX));
        if spent > budget {
            return Ok(Backlog::Large);
        }
    }
    Ok(Backlog::Small)
}

/// What a walk back from the head may hold of the logs it passes: past it,
/// what a log changes is not kept, and the log is read again as it is applied.
struct Lean {
    limit: usize,
    spent: AtomicUsize,
    /// The logs kept without what they change.
    stripped: std::sync::Mutex<HashSet<String>>,
    /// How many bytes each log read is stored as.
    sizes: std::sync::Mutex<HashMap<String, usize>>,
    /// The logs whose decoded size is counted: a head is trimmed again as
    /// the walk reaches it.
    weighed: std::sync::Mutex<HashSet<String>>,
    /// The walk only sizes what there is to load: it ends once past the
    /// limit, and fetches no file stored larger than that.
    stops: bool,
    /// Set as such a file was passed over.
    passed_over: AtomicBool,
}

impl Lean {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            spent: AtomicUsize::new(0),
            stripped: Default::default(),
            sizes: Default::default(),
            weighed: Default::default(),
            stops: false,
            passed_over: AtomicBool::new(false),
        }
    }

    fn stopping(limit: usize) -> Self {
        Self {
            stops: true,
            ..Self::new(limit)
        }
    }

    /// Whether more than may be held has been read, or was passed over.
    fn over(&self) -> bool {
        self.passed_over.load(Ordering::Relaxed) || self.spent.load(Ordering::Relaxed) > self.limit
    }

    /// Whether a walk that stops is not to fetch a file of `size` bytes.
    /// A checkpoint's manifest is never passed over, nor counted: it says
    /// where the replay begins and is no part of it, however large.
    fn passes_over(&self, key: &str, size: Option<u64>) -> bool {
        let over = self.stops
            && !crate::blobs::named_as_checkpoint(key)
            && size.is_some_and(|size| size > self.limit as u64);
        if over {
            self.passed_over.store(true, Ordering::Relaxed);
        }
        over
    }

    fn read(&self, key: &str, bytes: usize) {
        if !crate::blobs::named_as_checkpoint(key) {
            self.spent.fetch_add(bytes, Ordering::Relaxed);
        }
        let mut sizes = self.sizes.lock().expect("sizes lock");
        sizes.insert(key.to_string(), bytes);
    }

    /// How much of the limit a fetch of a file of `size` bytes takes, in
    /// KiB: all of it for one as large, or whose size is not known.
    fn share(&self, size: Option<u64>) -> u32 {
        let whole = u32::try_from(self.limit >> 10).unwrap_or(u32::MAX).max(1);
        let size = size.map(|size| u32::try_from(size.div_ceil(1024)).unwrap_or(u32::MAX));
        size.map_or(whole, |size| size.min(whole))
    }

    /// The fetches under way together: no more bytes of them than the limit,
    /// or one file.
    fn budget(&self) -> tokio::sync::Semaphore {
        tokio::sync::Semaphore::new(self.share(None) as usize)
    }

    /// Take what `head` changes out of it, if past the limit. A log counts
    /// for the more of what it is stored as and what its rows take decoded.
    fn trim(&self, key: &str, head: &mut Head) {
        let first = |key: &str| {
            let mut weighed = self.weighed.lock().expect("weighed lock");
            weighed.insert(key.to_string())
        };
        if let (Head::Log(log), true) = (&*head, first(key)) {
            let decoded: usize = log
                .ops
                .iter()
                .map(|op| match op {
                    Op::Upsert { object, .. } => state::object_bytes(object),
                    _ => 0,
                })
                .sum();
            let stored = self.sizes.lock().expect("sizes lock").get(key).copied();
            let past = decoded.saturating_sub(stored.unwrap_or(0));
            self.spent.fetch_add(past, Ordering::Relaxed);
        }
        if let (true, Head::Log(log)) = (self.over(), head) {
            log.ops = Vec::new();
            log.answered = Vec::new();
            let mut stripped = self.stripped.lock().expect("stripped lock");
            stripped.insert(key.to_string());
        }
    }
}

/// The heads of commits a walk back from a head fetched before it reached
/// them: the commits the coordinator records between a position and the
/// head, fetched and decoded together, a window at a time from the head
/// back, the window doubling each time the walk reaches past it.
struct Ahead {
    /// The heads fetched, by key: each decoded, or why not.
    fetched: HashMap<String, Result<Head>>,
    /// Down to which position commits have been asked for.
    from: u64,
    window: u64,
    incarnation: Incarnation,
    /// The newest checkpoint listed, by its name: nothing below it is asked
    /// for or fetched.
    floor: Option<u64>,
    /// What may be held of the logs, if the walk is bounded.
    lean: Option<Arc<Lean>>,
    /// Held by each of the walk's decodes under way, and let go after what
    /// it made: see [`blocking_held`].
    whole: Option<crate::freed::Whole>,
}

impl Ahead {
    fn new(committed: &Committed) -> Self {
        Self {
            fetched: HashMap::new(),
            from: committed.log_position.0 + 1,
            window: FETCHED_FIRST,
            incarnation: committed.incarnation,
            floor: None,
            lean: None,
            whole: None,
        }
    }

    /// The head of `key`, at `expected`, if it was or can now be fetched
    /// together with others; `None` to fetch it alone: the partition knows
    /// no coordinator to ask, or it names none of these commits.
    async fn take(
        &mut self,
        partition: &Partition,
        key: &str,
        expected: LogPosition,
        position: LogPosition,
    ) -> Option<Result<Head>> {
        if let Some(head) = self.fetched.remove(key) {
            return Some(head);
        }
        let commits = partition.commits.as_ref()?;
        // Asked for already as far down as this: the coordinator named
        // none of them by this key.
        if expected.0 >= self.from || expected <= position {
            return None;
        }
        // Below the checkpoint listed, the walk has ended or the name
        // misled: fetch alone.
        if self.floor.is_some_and(|at| expected.0 < at) {
            return None;
        }
        let (below, window) = next_window(self.from, self.window, position);
        let limit = (self.from - below) as usize;
        let (of, incarnation) = (&partition.key, self.incarnation);
        let asked = account::unaccounted(|| {
            commits.commits_after(of, incarnation, LogPosition(below), limit)
        })
        .await;
        let points = match asked {
            Ok(points) => account::taken(points),
            Err(error) => {
                tracing::warn!(partition = %partition.key, %error, "the commits to load could not be listed; fetching them one by one");
                self.from = 0;
                return None;
            }
        };
        self.from = below + 1;
        self.window = window;
        let listed: Vec<_> = points
            .into_iter()
            .filter(|point| point.position.0 < expected.0 + 1)
            .collect();
        // The walk back ends at the newest checkpoint: nothing from before
        // it is fetched, and no window is asked for below it. Should the
        // name mislead, the walk checks each head it reaches as ever, and
        // fetches what it was not given alone.
        let checkpoint = listed
            .iter()
            .filter(|point| crate::blobs::named_as_checkpoint(&point.head.0))
            .map(|point| point.position.0)
            .max();
        if let Some(at) = checkpoint {
            self.from = self.from.max(at);
            self.floor = Some(at);
        }
        let keys: Vec<String> = listed
            .into_iter()
            .filter(|point| checkpoint.is_none_or(|at| point.position.0 >= at))
            .map(|point| point.head.0)
            .filter(|key| !self.fetched.contains_key(key))
            .collect();
        let (lean, one) = (&self.lean, &tokio::sync::Mutex::new(()));
        let whole = &self.whole;
        let budget = lean.as_ref().map(|lean| lean.budget());
        let budget = &budget;
        // One file by itself is fetched beside nothing, whatever its size.
        let several = keys.len() > 1;
        let fetched = futures::stream::iter(keys)
            .map(|key| async move {
                let size = match lean {
                    Some(lean) if several || lean.stops => partition.size_of(&key).await,
                    _ => None,
                };
                (key, size)
            })
            // Asked ahead of the reads, so that neither waits for the other.
            .buffered(SIZES_ASKED_AT_ONCE)
            .map(|(key, size)| async move {
                // Not fetched by a walk that stops: that walk then asks for
                // it alone, sees it is too large and ends.
                if lean.as_ref().is_some_and(|lean| lean.passes_over(&key, size)) {
                    return None;
                }
                // Held until the bytes fetched are let go. One whose size
                // cannot be asked is fetched alone.
                let _room = match (lean, budget) {
                    (Some(lean), Some(budget)) => {
                        let taken = budget.acquire_many(lean.share(size)).await;
                        Some(taken.expect("the budget is never closed"))
                    }
                    _ => None,
                };
                let head = match partition.fetch(&key).await {
                    Ok(bytes) => {
                        if let Some(lean) = lean {
                            lean.read(&key, bytes.len());
                        }
                        // With a bound on what is held, decoded one at a
                        // time: each is counted, and stripped if past it,
                        // before the next is decoded.
                        let _one = match lean {
                            Some(_) => Some(one.lock().await),
                            None => None,
                        };
                        let decoding = key.clone();
                        let lean = lean.clone();
                        let whole = whole.clone();
                        #[cfg(test)]
                        let held = partition.decoding.lock().expect("hook lock").clone();
                        let (head, _whole) = tokio::task::spawn_blocking(account::carried(move || {
                            #[cfg(test)]
                            if let Some(Hook(then)) = held {
                                then();
                            }
                            let mut head = decode_head(&decoding, &bytes);
                            if let (Some(lean), Ok(head)) = (&lean, &mut head) {
                                lean.trim(&decoding, head);
                            }
                            // In this order: what was decoded goes first.
                            (head, whole)
                        }))
                        .await
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic.into_panic()));
                        head
                    }
                    Err(error) => Err(error),
                };
                Some((key, head))
            })
            .buffer_unordered(FETCHED_AT_ONCE)
            .filter_map(futures::future::ready)
            .collect::<Vec<_>>()
            .await;
        self.fetched.extend(fetched);
        self.fetched.remove(key)
    }
}

/// What a clean keeps of the chain below one of its files. Files are never
/// written over, so what one said it says for good.
enum Link {
    /// A log, or a run of them walked already: `to` is the next file below,
    /// and `passed` the hashes of the names of the run's other logs, by
    /// which one that has gone missing since is noticed.
    Logs {
        to: Option<String>,
        passed: Vec<u64>,
    },
    Checkpoint {
        prev: Option<String>,
        position: LogPosition,
    },
}

impl Link {
    fn bytes(&self, key: &str) -> usize {
        let (next, passed) = match self {
            Link::Logs { to, passed } => (to, passed.len()),
            Link::Checkpoint { prev, .. } => (prev, 0),
        };
        let next = next.as_ref().map_or(0, String::len);
        WALKED_LINK_BYTES + key.len() + next + passed * WALKED_PASSED_BYTES
    }
}

/// The hash of a file's name that a kept run holds of each log it passed.
fn hashed(key: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

impl std::fmt::Debug for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Link::Logs { passed, .. } => write!(f, "Logs({} passed)", passed.len()),
            Link::Checkpoint { position, .. } => write!(f, "Checkpoint({position:?})"),
        }
    }
}

/// Room for what writers keep of their chains from one clean to the next:
/// one limit for all that share it, as every writer of a process does, and
/// one turn, whose holder keeps what there is no room for.
#[doc(hidden)]
#[derive(Debug)]
pub struct WalkRoom {
    most: usize,
    taken: AtomicUsize,
    turn_most: usize,
    turns: std::sync::Mutex<Turns>,
}

/// Who has the turn, and who waits for it, first come first.
#[derive(Debug, Default)]
struct Turns {
    holder: Option<TurnHeld>,
    /// Each with when it last asked.
    waiting: VecDeque<(u64, Instant)>,
}

#[derive(Debug)]
struct TurnHeld {
    writer: u64,
    tenant: String,
    /// What the holder keeps between calls. A call takes it out and puts it
    /// back, and it is emptied here only between calls.
    slot: Arc<std::sync::Mutex<Links>>,
    /// Whether a call of the holder's is under way.
    calling: bool,
    since: Instant,
    called: Instant,
    /// How many links its walk had read at the end of its last call.
    read: usize,
}

impl Turns {
    fn purge(&mut self) {
        self.waiting
            .retain(|(_, asked)| asked.elapsed() < WALK_TURN_IDLE);
    }

    /// End the turn, saying why if the walk it was for has not finished.
    fn end(&mut self, why: Option<&str>) {
        let Some(held) = self.holder.take() else {
            return;
        };
        *lock(&held.slot) = Links::default();
        if let Some(why) = why {
            tracing::warn!(
                tenant = %held.tenant,
                links_read = held.read,
                why,
                "a clean's long walk lost its turn before it ended"
            );
        }
    }
}

impl WalkRoom {
    pub fn of(most: usize) -> Arc<Self> {
        Arc::new(Self {
            most,
            taken: AtomicUsize::new(0),
            turn_most: WALKED_TURN_AT_MOST,
            turns: std::sync::Mutex::default(),
        })
    }

    /// How much of it is taken.
    pub fn taken(&self) -> usize {
        self.taken.load(Ordering::SeqCst)
    }

    fn shared() -> Arc<Self> {
        static SHARED: std::sync::OnceLock<Arc<WalkRoom>> = std::sync::OnceLock::new();
        SHARED.get_or_init(|| Self::of(WALKED_KEPT_AT_MOST)).clone()
    }

    fn take(&self, bytes: usize) -> bool {
        let more = |taken: usize| taken.checked_add(bytes).filter(|after| *after <= self.most);
        self.taken
            .try_update(Ordering::SeqCst, Ordering::SeqCst, more)
            .is_ok()
    }

    fn give(&self, bytes: usize) {
        self.taken.fetch_sub(bytes, Ordering::SeqCst);
    }

    /// As a call begins: what `writer` keeps under the turn, if it has it.
    fn enter(&self, writer: u64) -> Option<Links> {
        let mut turns = lock(&self.turns);
        turns.purge();
        let others = !turns.waiting.is_empty();
        let held = turns.holder.as_mut().filter(|held| held.writer == writer)?;
        if others && held.since.elapsed() >= WALK_TURN_AT_MOST {
            turns.end(Some("it had had it for 6 h and another waits"));
            return None;
        }
        held.calling = true;
        held.called = Instant::now();
        let links = std::mem::take(&mut *lock(&held.slot));
        Some(links)
    }

    /// For `writer`, refused room part way through a call: whether the turn
    /// is its own now. If not, it waits in the queue.
    fn ask(&self, writer: u64, tenant: &str, slot: &Arc<std::sync::Mutex<Links>>) -> bool {
        let mut turns = lock(&self.turns);
        turns.purge();
        let lapsed = turns.holder.as_ref().and_then(|held| {
            if held.writer == writer || held.calling {
                None
            } else if held.called.elapsed() >= WALK_TURN_IDLE {
                Some("it did not call for 2 h")
            } else if held.since.elapsed() >= WALK_TURN_AT_MOST {
                Some("it had had it for 6 h and another waits")
            } else {
                None
            }
        });
        if lapsed.is_some() {
            turns.end(lapsed);
        }
        if let Some(held) = &turns.holder {
            if held.writer == writer {
                return true;
            }
        }
        let first = turns
            .waiting
            .front()
            .is_none_or(|(next, _)| *next == writer);
        if turns.holder.is_none() && first {
            turns.waiting.retain(|(waiting, _)| *waiting != writer);
            turns.holder = Some(TurnHeld {
                writer,
                tenant: tenant.to_string(),
                slot: slot.clone(),
                calling: true,
                since: Instant::now(),
                called: Instant::now(),
                read: 0,
            });
            return true;
        }
        match turns.waiting.iter_mut().find(|(next, _)| *next == writer) {
            Some((_, asked)) => *asked = Instant::now(),
            None => turns.waiting.push_back((writer, Instant::now())),
        }
        false
    }

    /// As a call of the holder's ends, however it does.
    fn leave(&self, writer: u64, links: Links, read: usize) {
        let mut turns = lock(&self.turns);
        if let Some(held) = turns.holder.as_mut().filter(|held| held.writer == writer) {
            *lock(&held.slot) = links;
            held.calling = false;
            held.called = Instant::now();
            held.read = read;
        }
    }

    /// `writer` waits for no turn: its walk has ended, or is getting nowhere.
    fn unqueue(&self, writer: u64) {
        lock(&self.turns)
            .waiting
            .retain(|(waiting, _)| *waiting != writer);
    }

    /// End `writer`'s turn, if it has it.
    fn end(&self, writer: u64, read: usize, why: Option<&str>) {
        let mut turns = lock(&self.turns);
        if let Some(held) = turns.holder.as_mut().filter(|held| held.writer == writer) {
            held.read = read;
            turns.end(why);
        }
    }

    fn holds(&self, writer: u64) -> bool {
        let turns = lock(&self.turns);
        turns
            .holder
            .as_ref()
            .is_some_and(|held| held.writer == writer)
    }

    /// `writer` is gone.
    fn quit(&self, writer: u64) {
        let mut turns = lock(&self.turns);
        turns.waiting.retain(|(waiting, _)| *waiting != writer);
        if turns
            .holder
            .as_ref()
            .is_some_and(|held| held.writer == writer)
        {
            turns.end(Some("its writer was closed"));
        }
    }
}

/// Links of a chain, and the files its checkpoints list.
#[derive(Default)]
struct Links {
    links: BTreeMap<String, Link>,
    /// Each file a checkpoint read lists, once, with the position of the
    /// newest that lists it: a clean that deletes below a position keeps the
    /// files listed at or above it.
    names: HashMap<String, LogPosition>,
    /// What both are reckoned at.
    bytes: usize,
}

impl std::fmt::Debug for Links {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Links")
            .field("links", &self.links.len())
            .field("names", &self.names.len())
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl Links {
    /// What adding `link` under `key`, listing `listed`, would add.
    fn cost(&self, key: &str, link: &Link, listed: &[String]) -> usize {
        let names = listed
            .iter()
            .filter(|name| !self.names.contains_key(name.as_str()))
            .map(|name| WALKED_NAME_BYTES + name.len());
        link.bytes(key) + names.sum::<usize>()
    }

    fn insert(&mut self, key: String, link: Link, listed: Vec<String>) {
        if let Link::Checkpoint { position, .. } = &link {
            for name in listed {
                match self.names.get_mut(&name) {
                    Some(at) => *at = (*at).max(*position),
                    None => {
                        self.bytes += WALKED_NAME_BYTES + name.len();
                        self.names.insert(name, *position);
                    }
                }
            }
        }
        self.remove(&key);
        self.bytes += link.bytes(&key);
        self.links.insert(key, link);
    }

    fn remove(&mut self, key: &str) -> Option<Link> {
        let link = self.links.remove(key)?;
        self.bytes -= link.bytes(key);
        Some(link)
    }

    /// Keep the links `wanted`. The names stay, which keeps no fewer files.
    fn retain(&mut self, wanted: impl Fn(&str, &Link) -> bool) {
        let bytes = &mut self.bytes;
        self.links.retain(|key, link| {
            let keep = wanted(key, link);
            if !keep {
                *bytes -= link.bytes(key);
            }
            keep
        });
    }

    /// Forget the files listed only below `base`.
    fn forget_below(&mut self, base: LogPosition) {
        let bytes = &mut self.bytes;
        self.names.retain(|name, at| {
            let keep = *at >= base;
            if !keep {
                *bytes -= WALKED_NAME_BYTES + name.len();
            }
            keep
        });
        self.names.shrink_to_fit();
    }

    /// Join the run of logs at `key`, which is next below that at `first`,
    /// to it.
    fn absorb(&mut self, first: &str, key: &str) -> bool {
        if !self.links.contains_key(first) {
            return false;
        }
        let Some(Link::Logs { to, passed }) = self.remove(key) else {
            return false;
        };
        let Some(Link::Logs {
            to: below,
            passed: run,
        }) = self.links.get_mut(first)
        else {
            return false;
        };
        let before = below.as_ref().map_or(0, String::len) + run.len() * WALKED_PASSED_BYTES;
        run.push(hashed(key));
        run.extend(passed);
        *below = to;
        let after = below.as_ref().map_or(0, String::len) + run.len() * WALKED_PASSED_BYTES;
        self.bytes = self.bytes + after - before;
        true
    }
}

/// What a writer's cleans have read of its partition's chain, kept from one
/// call to the next so that a walk longer than one call is given ends
/// after several.
struct Walked {
    /// This writer's name in the queue for the turn.
    id: u64,
    kept: Links,
    /// What `kept` takes its room from, and gives it back to.
    room: Arc<WalkRoom>,
    /// How much of the room it has taken.
    held: usize,
    /// Where the turn keeps this writer's links between calls.
    slot: Arc<std::sync::Mutex<Links>>,
    /// How many links have been read since a walk last ended.
    read: usize,
    /// How many this call has read and kept for the next.
    added: usize,
    /// Whether this call got as far as asking for the turn.
    asked: bool,
}

impl Walked {
    fn within(room: Arc<WalkRoom>) -> Self {
        static WRITERS: AtomicU64 = AtomicU64::new(0);
        Self {
            id: WRITERS.fetch_add(1, Ordering::Relaxed),
            kept: Links::default(),
            room,
            held: 0,
            slot: Arc::default(),
            read: 0,
            added: 0,
            asked: false,
        }
    }

    fn take(&mut self, bytes: usize) -> bool {
        let taken = self.room.take(bytes);
        if taken {
            self.held += bytes;
        }
        taken
    }

    /// Give back the room that `kept` no longer fills.
    fn settle(&mut self) {
        let spare = self.held.saturating_sub(self.kept.bytes);
        self.room.give(spare);
        self.held -= spare;
    }
}

impl Default for Walked {
    fn default() -> Self {
        Self::within(WalkRoom::shared())
    }
}

impl Drop for Walked {
    fn drop(&mut self) {
        self.room.give(self.held);
        self.room.quit(self.id);
    }
}

impl std::fmt::Debug for Walked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Walked")
            .field("kept", &self.kept)
            .field("read", &self.read)
            .finish_non_exhaustive()
    }
}

/// What is taken of a head as soon as it is decoded, and the rest of it let
/// go: a checkpoint holds every answer remembered when it was made, and a
/// log every row written (DW-1052).
enum HeadRead {
    Log(Option<String>),
    Checkpoint(Option<String>, LogPosition, Vec<String>),
}

/// Where a walk goes from a link.
enum Step {
    Logs(Option<String>),
    Checkpoint(Option<String>, LogPosition),
}

/// One call's walk. A link is in one of three places: kept by the writer in
/// the room; kept under the turn, by the writer that has it; or else held
/// for this call alone, and let go once walked.
struct Walk<'a> {
    walked: &'a mut Walked,
    tenant: &'a str,
    turn: Option<Links>,
    passing: Links,
    /// Whether this call has asked for the turn, and said it is full.
    asked: bool,
    said_full: bool,
}

impl Drop for Walk<'_> {
    fn drop(&mut self) {
        if let Some(links) = self.turn.take() {
            self.walked
                .room
                .leave(self.walked.id, links, self.walked.read);
        }
    }
}

impl Walk<'_> {
    fn all(&self) -> impl Iterator<Item = &Links> {
        [
            Some(&self.walked.kept),
            self.turn.as_ref(),
            Some(&self.passing),
        ]
        .into_iter()
        .flatten()
    }

    fn contains(&self, key: &str) -> bool {
        self.all().any(|links| links.links.contains_key(key))
    }

    /// Whether the link under `key` stays once this call ends.
    fn keeps(&self, key: &str) -> bool {
        self.walked.kept.links.contains_key(key)
            || self
                .turn
                .as_ref()
                .is_some_and(|turn| turn.links.contains_key(key))
    }

    fn step(&self, key: &str) -> Option<Step> {
        let link = self.all().find_map(|links| links.links.get(key))?;
        Some(match link {
            Link::Logs { to, .. } => Step::Logs(to.clone()),
            Link::Checkpoint { prev, position } => Step::Checkpoint(prev.clone(), *position),
        })
    }

    /// The walk has gone by `key`: let it go if nothing keeps it. The files
    /// it listed stay named.
    fn walked_past(&mut self, key: &str) {
        self.passing.remove(key);
    }

    /// Take in what the file under `key` says.
    fn keep(&mut self, key: String, head: HeadRead) {
        let (link, listed) = match head {
            HeadRead::Log(to) => {
                let passed = Vec::new();
                (Link::Logs { to, passed }, Vec::new())
            }
            HeadRead::Checkpoint(prev, position, listed) => {
                (Link::Checkpoint { prev, position }, listed)
            }
        };
        self.walked.read += 1;
        let cost = self.walked.kept.cost(&key, &link, &listed);
        if self.walked.take(cost) {
            self.walked.kept.insert(key, link, listed);
            self.walked.settle();
            self.walked.added += 1;
            return;
        }
        // Asked before anything read is let go for want of the turn.
        if self.turn.is_none() && !self.asked {
            self.asked = true;
            self.walked.asked = true;
            let walked = &self.walked;
            if walked.room.ask(walked.id, self.tenant, &walked.slot) {
                self.turn = Some(Links::default());
            }
        }
        if let Some(turn) = self.turn.as_mut() {
            if turn.bytes + turn.cost(&key, &link, &listed) <= self.walked.room.turn_most {
                turn.insert(key, link, listed);
                self.walked.added += 1;
                return;
            }
            if !self.said_full {
                self.said_full = true;
                tracing::warn!(
                    tenant = %self.tenant,
                    links_read = self.walked.read,
                    why = "the chain is longer than what can be kept of it",
                    "a clean's long walk cannot keep all it reads: it ends only if the rest \
                     can be read in one call"
                );
            }
        }
        self.passing.insert(key, link, listed);
    }

    fn absorb(&mut self, first: &str, key: &str) -> bool {
        if self.walked.kept.links.contains_key(first) {
            let joined = self.walked.kept.absorb(first, key);
            self.walked.settle();
            return joined;
        }
        self.turn
            .as_mut()
            .is_some_and(|turn| turn.absorb(first, key))
    }

    /// Whether a checkpoint at or above `base` lists `name`.
    fn listed_above(&self, name: &str, base: LogPosition) -> bool {
        self.all()
            .any(|links| links.names.get(name).is_some_and(|at| *at >= base))
    }
}

/// Fetch the head under `key` and take what a clean keeps of it.
async fn read_head(partition: &Partition, key: &str) -> Result<HeadRead> {
    let frame = partition.fetch(key).await?;
    let decoding = key.to_string();
    tokio::task::spawn_blocking(account::carried(move || {
        Ok::<_, StorageError>(match decode_head(&decoding, &frame)? {
            Head::Log(log) => HeadRead::Log(log.prev),
            Head::Manifest(manifest) => {
                let listed = listed_by(&manifest).map(str::to_string).collect();
                HeadRead::Checkpoint(manifest.prev, manifest.position, listed)
            }
        })
    }))
    .await
    .unwrap_or_else(|panic| std::panic::resume_unwind(panic.into_panic()))
}

/// What a clean reads ahead of its walk from: the logs and checkpoints it
/// listed, in order of position.
struct Listing<'a> {
    chain: Vec<(&'a Listed, LogPosition)>,
    /// How many files the next window takes.
    window: usize,
}

impl Listing<'_> {
    /// Read ahead of a walk that has reached `key`: what is listed from
    /// there down, newest first, a window of it, each taken in as soon as it
    /// is read, so that a call given up keeps it. A log names the file
    /// before it, so from a log it takes logs down to the next checkpoint.
    /// A checkpoint names the checkpoint before it, never a log, so from one
    /// it takes checkpoints down to the newest at or below `floor`. What
    /// cannot be read is left for the walk to fetch alone, and to fail on.
    async fn read_ahead(
        &mut self,
        partition: &Partition,
        walk: &mut Walk<'_>,
        key: &str,
        floor: LogPosition,
    ) {
        let Some(at) = Layout(&partition.key).position(key) else {
            return;
        };
        let upto = self.chain.partition_point(|(_, position)| *position <= at);
        let from_checkpoint = crate::blobs::named_as_checkpoint(key);
        let mut next: Vec<(String, u64)> = Vec::new();
        for (file, position) in self.chain[..upto].iter().rev() {
            let checkpoint = crate::blobs::named_as_checkpoint(&file.key);
            if from_checkpoint && !checkpoint {
                continue;
            }
            if !walk.contains(&file.key) {
                next.push((file.key.clone(), file.size));
            }
            let last = checkpoint && (!from_checkpoint || *position <= floor);
            if last || next.len() >= self.window {
                break;
            }
        }
        self.window = (self.window * 2).min(WALKED_AHEAD);
        let mut next = next.into_iter().peekable();
        let mut under_way = futures::stream::FuturesUnordered::new();
        let mut bytes = 0;
        // Whether what is under way is a checkpoint, which is read alone.
        let mut alone = false;
        loop {
            while !alone {
                let Some((key, size)) = next.peek() else {
                    break;
                };
                let checkpoint = crate::blobs::named_as_checkpoint(key);
                let room = under_way.is_empty()
                    || (!checkpoint
                        && under_way.len() < FETCHED_AT_ONCE
                        && bytes + size <= WALKED_AT_ONCE_BYTES);
                if !room {
                    break;
                }
                let Some((key, size)) = next.next() else {
                    break;
                };
                alone = checkpoint;
                bytes += size;
                under_way.push(async move {
                    let read = read_head(partition, &key).await;
                    (key, size, read)
                });
            }
            let Some((key, size, read)) = under_way.next().await else {
                break;
            };
            bytes -= size;
            alone = false;
            if let Ok(head) = read {
                walk.keep(key, head);
            }
        }
    }
}

/// The next window of commits a walk back fetches together: from above
/// `position` up to below `from`, `window` of them, and the window after
/// it twice as long, so that a tail of `n` commits takes about
/// `log2(n / FETCHED_FIRST)` asks of the coordinator.
fn next_window(from: u64, window: u64, position: LogPosition) -> (u64, u64) {
    let below = from.saturating_sub(window).max(position.0);
    (below, window.saturating_mul(2))
}

/// What a backup of a partition is of.
pub(crate) struct Contents {
    /// The files the partition is loaded from, as [`Partition::files`].
    pub files: Vec<String>,
    /// The names of the collections the partition has.
    pub names: Vec<CollectionName>,
    /// Whether what is left out is what the collections' settings say.
    pub as_set: bool,
    /// Whether something the settings hold is left out, as a request asked.
    pub partial: bool,
    /// The collections left out of backups that anything in those files may
    /// be of, dropped ones among them.
    pub left_out: Vec<CollectionId>,
    /// The names of those of them the partition has.
    pub left_out_names: Vec<CollectionName>,
}

/// Applies `logs` to `published`, [`REPLAYED_TOGETHER`] at a time, the codes
/// of each run made together on several threads while readers may still
/// read, and only stored under the lock, a log at a time. A run is coded as
/// the state is when it begins: a collection coded during it codes its rows
/// as they are applied. `beginning` is told as each run begins.
fn replay_runs(
    published: &Published,
    logs: &[(String, LogSegment)],
    threads: &account::Threads,
    beginning: impl Fn(),
) -> Result<state::Together> {
    let mut most = state::Together::default();
    for run in logs.chunks(REPLAYED_TOGETHER) {
        beginning();
        let prepared: Vec<state::Prepared> = published.read(|state| {
            let (prepared, tokenized) = threads.replay(|| state.prepared_together(run));
            most.tokenized_on = most.tokenized_on.max(tokenized);
            if state.coding_anything() {
                most.coded_on = most.coded_on.max(tokenized);
            }
            prepared
        });
        for ((key, log), prepared) in run.iter().zip(prepared) {
            published.applying(|state| state.apply_prepared(key, log, prepared))?;
        }
    }
    Ok(most)
}

/// The committed commits between a state and a newer head, oldest first, and
/// the checkpoint they start from when the chain reaches one before it
/// reaches the state.
struct Tail {
    checkpoint: Option<(String, Manifest)>,
    logs: Vec<(String, LogSegment)>,
}

/// What a load of a checkpoint takes as loaded already, and how it reads
/// the rest.
#[derive(Default)]
struct Loading<'a> {
    /// The segments loaded already, by key, each taken as it is: those of
    /// the copy being loaded into if none are given.
    held: Option<HashMap<String, Loaded>>,
    /// The right a restore from another store loads under, if this is
    /// one's load (see [`Partition::restore`]).
    reloading: Option<&'a dyn Held>,
}

impl Loading<'_> {
    /// What was made outside the load it is handed to, as that load's own.
    fn taken(self) -> Self {
        Self {
            held: self.held.map(account::taken),
            ..self
        }
    }
}

impl Partition {
    /// The texts `mutations` would leave to be embedded were they committed
    /// to this state, written in `format`, with how each is embedded: for a
    /// node that only follows the partition, to see what a write would need.
    pub fn wanted(&self, mutations: &[Mutation], format: u16) -> Vec<(Embedding, String)> {
        self.foreseen(mutations, format).0
    }

    /// [`State::foreseen`] of the partition as it is.
    pub fn foreseen(
        &self,
        mutations: &[Mutation],
        format: u16,
    ) -> (Vec<(Embedding, String)>, usize) {
        self.read(|state| state.foreseen(mutations, format))
    }

    pub fn key(&self) -> &PartitionKey {
        &self.key
    }

    pub fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// A weak, read-only look at this partition: see [`Observer`].
    pub fn observer(self: &Arc<Self>) -> Observer {
        Observer {
            partition: Arc::downgrade(self),
            incarnation: self.incarnation,
        }
    }

    /// Whether this copy has everything up to `position` of `incarnation`.
    /// A later incarnation has every point of an earlier one behind it.
    pub fn reached(&self, incarnation: Incarnation, position: LogPosition) -> bool {
        match self.incarnation.cmp(&incarnation) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Equal => self.read(State::position) >= position,
        }
    }

    /// As [`Self::reached`], by the position published with the last change:
    /// it takes no lock of the state's, so never waits behind a search.
    pub fn reached_as_published(&self, incarnation: Incarnation, position: LogPosition) -> bool {
        match self.incarnation.cmp(&incarnation) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Equal => self.figures().position >= position,
        }
    }

    /// Wait, holding no thread, until [`Self::read`] would not have to for
    /// a change of the partition: a request does before it reads on an
    /// async thread.
    pub async fn readable(&self) {
        self.state.readable().await;
    }

    /// Run `f` against a consistent view of the partition. The lock is a
    /// blocking one and is never held across an await.
    pub fn read<T>(&self, f: impl FnOnce(&State) -> T) -> T {
        self.state.read(f)
    }

    /// As [`Self::read`], also giving the layer generation of the state `f`
    /// sees: a count that changes with every change of the partition's
    /// layers (a flush, a merge, curves, a restore, a state loaded in its
    /// place), but not with a commit. Two looks that give one generation
    /// and one position saw the same layers: the position alone does not
    /// say, as a merge leaves it where it was.
    pub fn read_layers<T>(&self, f: impl FnOnce(&State, u64) -> T) -> T {
        self.state.read_layers(f)
    }

    /// What the partition comes to, as it was last changed: read without
    /// its lock, so never waiting on a change under way, as a node reads it
    /// of every tenant for its metrics and its memory budget.
    pub fn figures(&self) -> Figures {
        self.state.figures()
    }

    /// As [`Blobs::keeps_local`], of the store the partition's files are in.
    pub fn keeps_local(&self) -> bool {
        self.blobs.keeps_local()
    }

    /// About how many bytes a checkpoint took out of this partition's state
    /// and has yet to free: a merge's replaced segments, with the rows of
    /// the flush committed with it. Not in [`Self::figures`], and held to
    /// no budget: it goes by itself. Read without the lock, as those are.
    pub fn freeing(&self) -> usize {
        self.state.freeing()
    }

    /// Count full segments, and tell a merge due, in [`Self::figures`] as
    /// `merging` has them.
    fn merging_as(&self, merging: Merging) {
        let spills = self.blobs.spills();
        let spilled = spills.as_ref().map(Spills::held_going_up);
        self.state.merging_as(merging, spilled);
    }

    /// Hold the free of what a merge's commit takes out from now on, at the
    /// hold given back, until it lets go. For tests that make things happen
    /// meanwhile.
    #[doc(hidden)]
    pub fn hold_frees(&self) -> Arc<FreesHeld> {
        self.state.hold_frees()
    }

    /// Keep `gone` until this partition's state is freed with all it was
    /// made of, what is freed on another thread included, and whoever else
    /// still holds it has let it go. Nothing is sent on it: its receivers
    /// see it close. Only the first given is kept.
    pub fn closing_once_freed(&self, gone: Arc<tokio::sync::watch::Sender<()>>) {
        self.state.closing_once_freed(gone)
    }

    /// Change the state as `f` does, publishing all it then comes to: see
    /// [`Published::changing`].
    fn changing<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        self.state.changing(f)
    }

    /// Adopt a checkpoint as `f` does, publishing all the state then comes
    /// to: see [`Published::adopting`].
    fn adopting(&self, f: impl FnOnce(&mut State) -> Discarded) -> Discarded {
        self.state.adopting(f)
    }

    /// Apply a commit as `f` does, publishing what it changes: see
    /// [`Published::applying`].
    fn applying<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        self.state.applying(f)
    }

    async fn load(key: PartitionKey, blobs: Arc<dyn Blobs>, committed: &Committed) -> Result<Self> {
        Self::load_reusing(key, blobs, committed, Loading::default()).await
    }

    /// As [`Self::load`], the logs it replays found through `commits` and
    /// fetched together; and so is every catch-up after.
    async fn load_through(
        key: PartitionKey,
        blobs: Arc<dyn Blobs>,
        commits: Arc<dyn Coordinator>,
        committed: &Committed,
    ) -> Result<Self> {
        let mut partition = Self::empty(key, blobs, committed.incarnation);
        partition.commits = Some(commits);
        partition
            .advance_reusing(committed, Loading::default())
            .await?;
        Ok(partition)
    }

    /// As [`Self::advance_reusing`] for the first load of an empty
    /// partition: the walk back keeps at most about `part_bytes` of logs,
    /// decoded; a backlog larger than that may be read twice in full, the
    /// second time from the disk cache where it has room. Of the logs not
    /// kept, about a quarter of `part_bytes`, as stored, is held ahead of the
    /// one applied. No log is kept once applied (DW-1214).
    async fn load_in_parts(
        self: &Arc<Self>,
        committed: &Committed,
        part_bytes: usize,
    ) -> Result<()> {
        // Nothing committed, so nothing to hold in parts.
        if committed.manifest.is_none() {
            self.advance_reusing(committed, Loading::default()).await?;
            return Ok(());
        }
        let lean = Arc::new(Lean::new(part_bytes));
        let start = LogPosition::default();
        let tail = self
            .tail(committed, start, None, |_| {}, Some(lean.clone()))
            .await?
            .ok_or_else(|| {
                StorageError::corrupt(
                    &Layout(&self.key).prefix(),
                    "its history does not reach the start of the log",
                )
            })?;
        *self.seen.lock().await = committed.generation;
        let mut parts = self.parts(tail, &lean, part_bytes).await?;
        while parts.apply_next().await? {}
        self.with_epoch(committed.epoch);
        self.replayed_together(parts.together);
        // Only now does the load hold no more than the copy does.
        drop(parts);
        if let Some(holds) = account::net() {
            self.changing(|state| state.charge_memtable(holds));
        }
        Ok(())
    }

    /// What applies `tail`, walked back under `lean`, to this empty
    /// partition a run of logs at a time. The checkpoint, if the walk
    /// reached one, is loaded here.
    async fn parts(
        self: &Arc<Self>,
        tail: Tail,
        lean: &Lean,
        part_bytes: usize,
    ) -> Result<InParts> {
        let threads = account::Threads::of_the_current_account(Decodes::shared().slots());
        let threads = Arc::new(threads.map_err(StorageError::Background)?);
        let stripped = std::mem::take(&mut *lean.stripped.lock().expect("stripped lock"));
        let newer = tail.logs.into_iter().map(|(key, log)| {
            let log = (!stripped.contains(&key)).then_some(log);
            (key, log)
        });
        // The checkpoint's own logs to replay come first, applied to the
        // state its segments hold, which then stands at the checkpoint.
        let mut replay = Vec::new();
        let mut reached = None;
        let mut rewind = None;
        if let Some((key, mut manifest)) = tail.checkpoint {
            replay = std::mem::take(&mut manifest.replay);
            let (position, after) = (manifest.position, manifest.replay_after);
            let state = self.restore(&key, manifest, HashMap::new(), None).await?;
            self.changing(|now| *now = state);
            if !replay.is_empty() {
                (rewind, reached) = (Some(after), Some((key, position)));
            }
        }
        let checkpointed = replay.len();
        let logs: Vec<(String, Option<LogSegment>)> = replay
            .into_iter()
            .map(|key| (key, None))
            .chain(newer)
            .collect();
        let total = logs.len();
        // Fetched ahead of the one applied only as far as their stored
        // bytes keep within a part of a lot, and only decoded as each is
        // applied. The next is always fetched, however large. The walk back
        // read the sizes of the logs it passed; the store is asked for those
        // of the logs a checkpoint replays, and one it cannot say is taken
        // to fill the part alone.
        let ahead = part_bytes / 4;
        let sizes = std::mem::take(&mut *lean.sizes.lock().expect("sizes lock"));
        // The sizes of those a checkpoint replays are asked on a task of
        // their own, in the order they are read, while the reads go on.
        let listed: Vec<String> = logs[..checkpointed]
            .iter()
            .map(|(key, _)| key.clone())
            .collect();
        let (answer, answers) = tokio::sync::mpsc::unbounded_channel();
        let asked = self.clone();
        let asking = Spawned::new(async move {
            let mut sizes = futures::stream::iter(listed)
                .map(|key| {
                    let asked = asked.clone();
                    async move { (asked.size_of(&key).await, key) }
                })
                .buffered(SIZES_ASKED_AT_ONCE);
            while let Some((size, key)) = sizes.next().await {
                if answer.send((key, size)).is_err() {
                    break;
                }
            }
        });
        Ok(InParts {
            partition: self.clone(),
            threads,
            rest: logs.into_iter().peekable(),
            fetching: Default::default(),
            sizes,
            answers,
            _asking: asking,
            costs: VecDeque::new(),
            queued: 0,
            heard: 0,
            taken: 0,
            run: Vec::new(),
            bytes: 0,
            applied: 0,
            checkpointed,
            total,
            ahead,
            rewind,
            reached,
            together: state::Together::default(),
        })
    }

    /// Load the partition as committed, taking the segments `loading`
    /// holds as loaded already rather than reading them again.
    async fn load_reusing(
        key: PartitionKey,
        blobs: Arc<dyn Blobs>,
        committed: &Committed,
        loading: Loading<'_>,
    ) -> Result<Self> {
        let partition = Self::empty(key, blobs, committed.incarnation);
        partition.advance_reusing(committed, loading).await?;
        Ok(partition)
    }

    fn empty(key: PartitionKey, blobs: Arc<dyn Blobs>, incarnation: Incarnation) -> Self {
        Self {
            key,
            loads: Default::default(),
            incarnation,
            blobs,
            state: Arc::default(),
            seen: Arc::new(Mutex::new(Generation(0))),
            #[cfg(test)]
            replaying: std::sync::Mutex::new(None),
            #[cfg(test)]
            decoding: std::sync::Mutex::new(None),
            commits: None,
            replayed: std::sync::Mutex::default(),
        }
    }

    /// Say the content is at `epoch`, publishing it if it was not.
    fn with_epoch(&self, epoch: Epoch) {
        if self.read(State::epoch) != epoch {
            self.applying(|state| state.set_epoch(epoch));
        }
    }

    /// What replaying commits into this copy has done.
    pub fn replayed(&self) -> Replayed {
        *self.replayed.lock().expect("replayed lock")
    }

    /// What a backup of the partition as `committed` is of.
    pub(crate) async fn contents(
        key: PartitionKey,
        blobs: Arc<dyn Blobs>,
        committed: &Committed,
        choices: &Choices,
    ) -> Result<Contents> {
        // With no coordinator, so that the walk back fetches one log at a
        // time: given one, it would fetch a window of them and hold them all.
        let partition = Self::empty(key, blobs, committed.incarnation);
        // Of each log, only what says which collections there are: its rows
        // are not held while the walk goes on.
        let collections = |log: &mut LogSegment| {
            log.ops
                .retain(|op| matches!(op, Op::CreateCollection { .. } | Op::DropCollection { .. }));
            log.ops.shrink_to_fit();
            log.answered = Vec::new();
        };
        let Tail { checkpoint, logs } = partition
            .tail(committed, LogPosition::default(), None, collections, None)
            .await?
            .ok_or_else(|| {
                StorageError::corrupt(
                    &Layout(&partition.key).prefix(),
                    "its history reaches neither a checkpoint nor the start",
                )
            })?;
        let mut files = Vec::new();
        let mut schemas = BTreeMap::new();
        let mut dropped = Vec::new();
        let mut see = |log: &LogSegment| {
            let mut made = Vec::new();
            for op in &log.ops {
                match op {
                    Op::CreateCollection { id, schema } => {
                        made.push((*id, (**schema).clone()));
                    }
                    Op::DropCollection { collection } => dropped.push(*collection),
                    _ => {}
                }
            }
            made
        };
        // The ids left out, as the checkpoint and the logs after it say.
        let mut out = BTreeSet::new();
        for (_, log) in &logs {
            for op in &log.ops {
                if let Op::CreateCollection { id, schema } = op {
                    if !schema.backup {
                        out.insert(*id);
                    }
                }
            }
        }
        if let Some((key, manifest)) = &checkpoint {
            files.push(key.clone());
            files.extend(listed_by(manifest).map(str::to_string));
            schemas.extend(manifest.collections.iter().cloned());
            out.extend(manifest.left_out.iter().copied());
            // Read only if something is left out, which the checkpoint says
            // of what they make too: nothing more is read otherwise.
            if !out.is_empty() || !choices.is_empty() {
                for key in &manifest.replay {
                    let log = decode(key, Kind::Log, &partition.fetch(key).await?)?;
                    schemas.extend(see(&log));
                }
            }
        }
        for (key, log) in logs {
            schemas.extend(see(&log));
            files.push(key);
        }
        // A choice is of the collection there is by its name; one dropped
        // goes by its own setting.
        let held = |id: &CollectionId, schema: &Collection| {
            let chosen = choices.get(&schema.name).copied();
            chosen
                .filter(|_| !dropped.contains(id))
                .unwrap_or(schema.backup)
        };
        let as_set = schemas
            .iter()
            .all(|(id, schema)| held(id, schema) == schema.backup);
        let partial = schemas
            .iter()
            .any(|(id, schema)| schema.backup && !held(id, schema));
        for (id, schema) in &schemas {
            match held(id, schema) {
                true => out.remove(id),
                false => out.insert(*id),
            };
        }
        let left_out = out.into_iter().collect();
        schemas.retain(|id, _| !dropped.contains(id));
        let mut left_out_names = Vec::new();
        let mut names = Vec::with_capacity(schemas.len());
        for (id, schema) in &schemas {
            if !held(id, schema) {
                left_out_names.push(schema.name.clone());
            }
            names.push(schema.name.clone());
        }
        left_out_names.sort();
        Ok(Contents {
            files,
            names,
            as_set,
            partial,
            left_out,
            left_out_names,
        })
    }

    /// The files the partition as `committed` is loaded from: the logs back
    /// to its latest checkpoint, the checkpoint, and what that lists.
    pub async fn files(
        key: PartitionKey,
        blobs: Arc<dyn Blobs>,
        committed: &Committed,
    ) -> Result<Vec<String>> {
        let partition = Self::empty(key, blobs, committed.incarnation);
        let Tail { checkpoint, logs } = partition
            .tail(committed, LogPosition::default(), None, |_| {}, None)
            .await?
            .ok_or_else(|| {
                StorageError::corrupt(
                    &Layout(&partition.key).prefix(),
                    "its history reaches neither a checkpoint nor the start",
                )
            })?;
        let checkpoint = checkpoint
            .iter()
            .flat_map(|(key, manifest)| std::iter::once(key.as_str()).chain(listed_by(manifest)));
        Ok(checkpoint
            .map(str::to_string)
            .chain(logs.into_iter().map(|(key, _)| key))
            .collect())
    }

    /// The segments loaded, by key.
    fn held(&self) -> HashMap<String, Loaded> {
        self.read(|state| {
            state
                .loaded_segments()
                .map(|(key, loaded)| (key.to_string(), loaded))
                .collect()
        })
    }

    /// How many bytes the file under `key` holds, if the store says: one it
    /// does not is read alone, and says there what is wrong with it.
    async fn size_of(&self, key: &str) -> Option<u64> {
        self.own(key).ok()?;
        self.blobs.size(key).await.unwrap_or_else(|error| {
            tracing::warn!(key, %error, "a log's size could not be asked; it is read alone");
            None
        })
    }

    /// Fetch a file named by data rather than built by [`Layout`], which must
    /// be a plain key of this partition's.
    async fn fetch(&self, key: &str) -> Result<Bytes> {
        self.own(key)?;
        self.blobs.get(key).await
    }

    fn own(&self, key: &str) -> Result<()> {
        match is_plain(key) && key.starts_with(&Layout(&self.key).prefix()) {
            true => Ok(()),
            false => Err(StorageError::corrupt(
                key,
                "the key is not one of this partition's",
            )),
        }
    }

    /// The vectors under `key`, read in place from the store's copy on
    /// local disk, or `held`, the same vectors still in memory, when that
    /// copy is not there, is not whole or is not reached in time.
    ///
    /// With neither, a store that keeps copies fetches the file into its
    /// copy, a part at a time, and the copy is read in place. Vectors a
    /// store keeps copies of are not read whole into memory, but for the
    /// last case below: they may be more than it holds. A copy whose disk
    /// does not answer, or does not take the file, fails the load, to be
    /// tried again, and one that answers slowly is waited for as long as it
    /// gets on. Only from a store that keeps no copies at all, which a node
    /// is not run on, are they fetched and held in memory; anywhere but on
    /// Unix, where no file is read in place; and where each copy fetched is
    /// taken away before it is read, which is counted
    /// ([`CacheCounts::vectors_held`]).
    async fn column(&self, key: &str, held: Option<Column>) -> Result<Column> {
        self.own(key)?;
        let in_place = cfg!(unix);
        let copy = match self.blobs.local(key).await? {
            Some(local) if in_place => self.mapped(key, local, None).await.map(Mapped::read),
            _ => Ok(None),
        };
        match (copy, held) {
            (Ok(Some(column)), _) => return Ok(column),
            (Ok(None), Some(held)) => return Ok(held),
            (Err(error), Some(held)) => {
                tracing::warn!(key, %error, "vectors are held in memory, their copy on local disk not reached");
                return Ok(held);
            }
            (Err(unreached), None) => return Err(unreached),
            (Ok(None), None) => {}
        }
        let fetched = match in_place {
            true => self.fetched_and_mapped(key, None).await?,
            false => None,
        };
        match fetched {
            Some(Mapped::Read(column)) => Ok(column),
            Some(Mapped::NotWhole | Mapped::Stopped) => Err(StorageError::corrupt(
                key,
                "as fetched to local disk it is no vectors file",
            )),
            // Taken away each time it was fetched, as a cache with too
            // little room may: read from the store into memory, slowly,
            // and not failed as a damaged file.
            kept @ (None | Some(Mapped::Gone)) => {
                let (name, bytes) = (key.to_string(), self.blobs.get(key).await?);
                let whole = self.state.whole();
                let (column, _whole) =
                    blocking_held(whole, move || Column::decode(&name, &bytes)).await?;
                let column = column?;
                // None is a store that keeps no copy to vanish.
                if kept.is_some() {
                    CacheCounts::process().vector_held();
                }
                Ok(column)
            }
        }
    }

    /// As [`Self::column`] with nothing held; for a restore from another
    /// store loading under the right `reloading`, a step on local disk
    /// that did not answer in time is tried again, while the right is
    /// held, up to [`RELOAD_TRIES`] times in all. Nothing else is tried
    /// again: not a store that did not answer, nor a file that is not
    /// whole. Each try takes as long again as the disk is given, and
    /// writes are refused all the while.
    async fn column_reloaded(&self, key: &str, reloading: Option<&dyn Held>) -> Result<Column> {
        let Some(right) = reloading else {
            return self.column(key, None).await;
        };
        let mut tried = 1;
        loop {
            match self.column(key, None).await {
                Err(slow) if tried < RELOAD_TRIES && disk_timed_out(&slow) => {
                    tracing::warn!(key, error = %slow, tried, "vectors whose local disk did not answer in time are read again");
                    if !right.still() {
                        return Err(StorageError::Unheld(self.key.tenant.clone()));
                    }
                    tried += 1;
                }
                read => return read,
            }
        }
    }

    /// The column of a segment this writer has just built and put under
    /// `key`, read in place from the store's copy on local disk: the copy
    /// the put made, or, if that is not there or not whole, one fetched
    /// afresh, as a load would. `held`, the column as built, is kept only
    /// where the store keeps no copies at all, anywhere but on Unix, or
    /// where each copy fetched is taken away before it is read.
    ///
    /// A store meant to keep copies whose disk does not take one, or does
    /// not answer in time, fails the build at once: nothing is committed,
    /// the rows stay in memory as they were, and the next build tries
    /// again. It is not tried again here: a step that did not answer may
    /// still hold the disk's turn at large files, which a second try would
    /// wait on for as long as that step hangs. Held instead, the vectors
    /// would be in memory until the partition is next loaded, unseen under
    /// a cap on memory that counts on their being read in place.
    async fn column_built(
        &self,
        key: &str,
        held: FreedOff<Column>,
        stopping: Option<&Stopping>,
    ) -> Result<Column> {
        self.own(key)?;
        if !cfg!(unix) {
            return Ok(held.into_inner());
        }
        // A merge stopped as it sums the copy gives up at once: no warning,
        // and no copy fetched afresh, as the copy is whole for all it knows.
        let stopped = || StorageError::Background(format!("loading {key} back was stopped"));
        let read = async {
            if let Some(local) = self.blobs.local(key).await? {
                match self.mapped(key, local, stopping).await? {
                    Mapped::Read(column) => return Ok(Some(column)),
                    Mapped::Stopped => return Err(stopped()),
                    Mapped::NotWhole | Mapped::Gone => {}
                }
            }
            match self.fetched_and_mapped(key, stopping).await? {
                None => Ok(None),
                Some(Mapped::Read(column)) => Ok(Some(column)),
                Some(Mapped::Stopped) => Err(stopped()),
                Some(Mapped::NotWhole) => Err(StorageError::corrupt(
                    key,
                    "as fetched to local disk it is no vectors file",
                )),
                // Taken away each time it was fetched: the caller reads the
                // file as it reads one with no copy on local disk.
                Some(Mapped::Gone) => {
                    CacheCounts::process().vector_held();
                    Ok(None)
                }
            }
        };
        match read.await {
            Ok(Some(column)) => {
                drop(held.into_inner());
                Ok(column)
            }
            Ok(None) => Ok(held.into_inner()),
            Err(error) if stopping.is_some_and(Stopping::is_stopped) => Err(error),
            Err(error) => {
                tracing::error!(key, %error, "a segment just built is not kept: its vectors could not be read from local disk");
                Err(error)
            }
        }
    }

    /// The copy of `key` fetched to local disk and read in place. A cache
    /// with a size limit may take the copy away between its fetch and its
    /// map, when nothing yet holds it (DW-986): it is then fetched again,
    /// a few times, and no more, so that a file that is not whole is not
    /// fetched for ever. `None` where nothing is fetched.
    async fn fetched_and_mapped(
        &self,
        key: &str,
        stopping: Option<&Stopping>,
    ) -> Result<Option<Mapped>> {
        for _ in 0..FETCHED_TAKEN_AWAY_TRIES {
            let Some(local) = self.blobs.fetch_local(key).await? else {
                return Ok(None);
            };
            match self.mapped(key, local, stopping).await? {
                Mapped::Gone => continue,
                mapped => return Ok(Some(mapped)),
            }
        }
        Ok(Some(Mapped::Gone))
    }

    /// The vectors under `key` read in place from the store's copy `local`,
    /// on the disk the copy lies on, once the whole file is seen to sum to
    /// what it says: in its turn among the large files read there, for as
    /// long as that takes while it gets on, unless this process has summed
    /// the file before as it lies now. None if the copy is not a whole
    /// vectors file, and a failure if its disk gets nowhere with it.
    /// A merge's own `stopping`, if given, is asked before each piece of
    /// the file is summed: a stopped merge gives the disk's thread and turn
    /// back at once. Nothing else stops the summing: a load whose wait is
    /// given up at its bound, or dropped beside another that failed, sums
    /// on to the end, and the file is remembered as summed for the next.
    async fn mapped(&self, key: &str, local: Local, stopping: Option<&Stopping>) -> Result<Mapped> {
        let asked = stopping.cloned();
        let stopping = stopping.cloned();
        let Local {
            path,
            disk,
            lent: _lent,
        } = local;
        let unreached = |error: std::io::Error| StorageError::Blob {
            key: key.to_string(),
            source: error.into(),
        };
        // A file this process has summed as it lies now is only laid out
        // in place again, which reads its ends alone and needs no turn
        // among the large files being read.
        let looked_at = disk.run(0, {
            let path = path.clone();
            move || column::seen(&path)
        });
        let file = match looked_at.await {
            Ok(file) => file,
            Err(gone) if gone.kind() == std::io::ErrorKind::NotFound => return Ok(Mapped::Gone),
            Err(error) => return Err(unreached(error)),
        };
        let name = key.to_string();
        let summed = match column::summed_before(&file) {
            true => {
                let laid_out = move || Ok(Column::map(&name, &path));
                let column = disk.run(0, laid_out).await;
                column.map(|column| column.map(column::Unsummed::trusted_as_summed))
            }
            false => {
                // The turn goes with the step, to be kept until the thread
                // that reads the file is done with it, whoever stops
                // waiting first.
                let loading = disk.loading().await.map_err(unreached)?;
                let read = disk.run_while_it_gets_on(SUMMED_AT_ONCE, move |progress| {
                    let _loading = loading;
                    let column = Column::map(&name, &path);
                    let told = |bytes| progress.made(bytes);
                    let given_up = || {
                        stopping
                            .as_ref()
                            .is_some_and(|stopping| stopping.stopped(MergeStage::Summing))
                    };
                    Ok(column
                        .and_then(|column| column.summed_as_unless(&name, file, told, given_up)))
                });
                read.await
            }
        };
        match summed {
            Ok(Ok(column)) => Ok(Mapped::Read(column)),
            // Given up as the merge it was summed for was stopped: the copy
            // is not found wanting.
            Ok(Err(_)) if asked.as_ref().is_some_and(Stopping::is_stopped) => Ok(Mapped::Stopped),
            Ok(Err(error)) if column::taken_away(&error) => Ok(Mapped::Gone),
            Ok(Err(error)) => {
                tracing::warn!(key, %error, "a vectors file on local disk is not read in place");
                Ok(Mapped::NotWhole)
            }
            Err(error) => Err(unreached(error)),
        }
    }

    fn loading_into(&self, loads: Arc<account::Loads>) {
        // Set once, as the copy is first kept.
        let _ = self.loads.set(loads);
    }

    /// `load`, counted, unless it is already part of a load that is.
    /// Boxed by its caller: a load's future is large, and passed by value
    /// it overflows a thread's stack in a debug build.
    async fn counted<F: std::future::Future>(
        &self,
        load: impl FnOnce() -> std::pin::Pin<Box<F>>,
    ) -> F::Output {
        match self.loads.get() {
            Some(loads) if account::current().is_none() => loads.of(load).await,
            _ => load().await,
        }
    }

    /// Generations only grow, so a reading from an older generation than one
    /// already applied is out of date whatever its position, and so is a
    /// lower position from the same generation. A reading that is not ahead
    /// and not stale means the history this copy holds was replaced.
    async fn advance(&self, committed: &Committed) -> Result<LogPosition> {
        self.advance_reusing(committed, Loading::default()).await
    }

    /// As [`Self::advance`], taking the segments a checkpoint lists from
    /// what `loading` holds, rather than from this copy, and reading the
    /// rest as it says.
    async fn advance_reusing(
        &self,
        committed: &Committed,
        loading: Loading<'_>,
    ) -> Result<LogPosition> {
        match self.advance_judging(committed, loading).await? {
            CaughtUp::To(position) => Ok(position),
            CaughtUp::Behind(stood) => Ok(stood.position),
        }
    }

    /// As [`Self::advance_reusing`], saying which it found: this copy
    /// brought up to a position, or the reading older than the copy.
    async fn advance_judging(
        &self,
        committed: &Committed,
        loading: Loading<'_>,
    ) -> Result<CaughtUp> {
        let mut seen = self.seen.clone().lock_owned().await;
        let (position, head) = self.read(State::at);
        let target = committed.manifest.as_ref().map(|head| head.0.as_str());
        let stale = committed.generation < *seen
            || (committed.generation == *seen && committed.log_position < position);
        if stale {
            // Taken under the lock that judged it: where the copy was then.
            return Ok(CaughtUp::Behind(Stood {
                generation: *seen,
                position,
            }));
        }
        if committed.incarnation != self.incarnation {
            return Err(StorageError::Diverged { head });
        }
        let lost = || match (&head, target) {
            (Some(_), _) => StorageError::Diverged { head: head.clone() },
            (None, Some(target)) => {
                StorageError::corrupt(target, "its history does not reach the start of the log")
            }
            (None, None) => StorageError::corrupt(
                &Layout(&self.key).prefix(),
                format!("{:?} is committed with no head", committed.log_position),
            ),
        };
        if committed.log_position == position && target == head.as_deref() {
            *seen = committed.generation;
            self.with_epoch(committed.epoch);
            return Ok(CaughtUp::To(position));
        }
        if committed.log_position <= position {
            return Err(lost());
        }
        // Whether what is read here is read for a load already counted, as a
        // first load is: a copy following along is not yet known to load.
        let ours = account::booking();
        let tail = self
            .tail(committed, position, head.as_deref(), |_| {}, None)
            .await?
            .ok_or_else(lost)?;
        *seen = committed.generation;
        match tail.checkpoint {
            Some((key, manifest)) => {
                self.counted(|| {
                    Box::pin(async {
                        let Loading { held, reloading } = loading;
                        let held = held.unwrap_or_else(|| self.held());
                        let manifest = match ours {
                            true => manifest,
                            false => account::taken(manifest),
                        };
                        let mut state = self.restore(&key, manifest, held, reloading).await?;
                        state.set_epoch(committed.epoch);
                        let threads =
                            account::Threads::of_the_current_account(Decodes::shared().slots());
                        let threads = threads.map_err(StorageError::Background)?;
                        let logs = match ours {
                            true => tail.logs,
                            false => account::taken(tail.logs),
                        };
                        #[cfg(test)]
                        let replaying = self.replaying.lock().expect("hook lock").clone();
                        // The turn to catch up is held until what is replayed is
                        // published, or this is given up and the replay ends.
                        let whole = self.state.whole();
                        let (replayed, _whole) = blocking_held(whole, move || {
                            #[cfg(test)]
                            if let Some(Hook(then)) = replaying {
                                then();
                            }
                            let together = threads.replay(|| state.apply_together(&logs));
                            drop(logs);
                            Ok::<_, StorageError>((state, together?, seen))
                        })
                        .await?;
                        let (state, together, _seen) = replayed?;
                        self.replayed_together(together);
                        let mut state = state;
                        if let Some(holds) = account::net() {
                            state.charge_memtable(holds);
                        }
                        let replaced = self.changing(|now| std::mem::replace(now, state));
                        // What is replaced was not this load's to hold, and its
                        // going is not booked to it.
                        account::unbooked(|| {
                            crate::freed::carrying(self.state.whole(), || {
                                off_the_async_threads(move || drop(replaced))
                            })
                        });
                        Ok::<_, StorageError>(())
                    })
                })
                .await?;
            }
            None => {
                // A run of logs at a time, the codes of each made together
                // on several threads while readers may still read, and
                // only stored under the lock, a log at a time. A run is
                // coded as the state is when it begins: a collection coded
                // during it codes its rows as they are applied.
                let threads = account::Threads::of_the_current_account(Decodes::shared().slots());
                let threads = threads.map_err(StorageError::Background)?;
                // Off the async threads, holding the turn to catch up until
                // it ends: given up or not, no other replay runs beside it.
                let (published, logs) = (self.state.clone(), tail.logs);
                let epoch = committed.epoch;
                // A first load's alone: a copy following along charges
                // nothing for the logs it applies.
                let first = ours && position == LogPosition::default();
                #[cfg(test)]
                let replaying = self.replaying.lock().expect("hook lock").clone();
                let whole = published.whole();
                let (together, _whole) = blocking_held(whole, move || {
                    let _seen = seen;
                    let most = replay_runs(&published, &logs, &threads, || {
                        #[cfg(test)]
                        if let Some(Hook(then)) = &replaying {
                            then();
                        }
                    });
                    drop(logs);
                    let most = most?;
                    if published.read(State::epoch) != epoch {
                        published.applying(|state| state.set_epoch(epoch));
                    }
                    Ok::<_, StorageError>(most)
                })
                .await?;
                self.replayed_together(together?);
                if let Some(holds) = account::net().filter(|_| first) {
                    self.changing(|state| state.charge_memtable(holds));
                }
            }
        }
        Ok(CaughtUp::To(committed.log_position))
    }

    /// Walk back from the committed head until reaching the head this copy
    /// is at, or a checkpoint; `None` when the chain leads to neither. Each
    /// file must sit exactly one position below the one that named it, so the
    /// walk is bounded and cannot loop.
    async fn tail(
        &self,
        committed: &Committed,
        position: LogPosition,
        known: Option<&str>,
        kept: fn(&mut LogSegment),
        lean: Option<Arc<Lean>>,
    ) -> Result<Option<Tail>> {
        let mut logs = Vec::new();
        let mut cursor = committed.manifest.as_ref().map(|head| head.0.clone());
        let mut expected = committed.log_position;
        let mut ahead = Ahead::new(committed);
        ahead.lean = lean.clone();
        ahead.whole = self.state.whole();
        let checkpoint = loop {
            let key = match cursor {
                reached if reached.as_deref() == known && expected == position => break None,
                Some(key) if expected > position => key,
                _ => return Ok(None),
            };
            // Fetched together with the commits before it when the
            // coordinator names them; the walk back checks each as it
            // would one fetched alone.
            let mut head = match ahead.take(self, &key, expected, position).await {
                Some(head) => head?,
                None => {
                    if let Some(lean) = lean.as_ref().filter(|lean| lean.stops) {
                        if lean.over() || lean.passes_over(&key, self.size_of(&key).await) {
                            return Ok(None);
                        }
                    }
                    let bytes = self.fetch(&key).await?;
                    if let Some(lean) = &lean {
                        lean.read(&key, bytes.len());
                    }
                    decode_head(&key, &bytes)?
                }
            };
            if let Some(lean) = &lean {
                lean.trim(&key, &mut head);
                if lean.stops && lean.over() {
                    return Ok(None);
                }
            }
            let found = match &head {
                Head::Log(log) => log.position,
                Head::Manifest(manifest) => manifest.position,
            };
            if found != expected {
                let reason = format!("it is at {found:?} where {expected:?} was committed");
                return Err(StorageError::corrupt(&key, reason));
            }
            match head {
                Head::Manifest(manifest) => break Some((key, manifest)),
                Head::Log(mut log) => {
                    expected = LogPosition(expected.0 - 1);
                    cursor = log.prev.clone();
                    kept(&mut log);
                    logs.push((key, log));
                }
            }
        };
        logs.reverse();
        Ok(Some(Tail { checkpoint, logs }))
    }

    /// The state as `manifest`, under `key`, says, taking each segment
    /// `held` holds as it is. Loading for a restore from another store,
    /// under the right `reloading`, it decodes few segments at once, and
    /// tries a step on local disk again that did not answer in time (see
    /// [`Self::column_reloaded`]).
    async fn restore(
        &self,
        key: &str,
        manifest: Manifest,
        held: HashMap<String, Loaded>,
        reloading: Option<&dyn Held>,
    ) -> Result<State> {
        use futures::{StreamExt, TryStreamExt};
        // Each segment is decoded and indexed on a thread of its own as it
        // arrives, rather than all of them in turn once every one has.
        let catalog = Arc::new(
            Catalog::restore(manifest.next_collection_id, manifest.collections.clone())
                .map_err(|reason| StorageError::corrupt(key, reason))?
                .leaving_out(&manifest.left_out),
        );
        // Each segment is decoded and indexed holding one of the process's
        // slots, taken once its files are fetched, so that a slow store
        // holds none. A segment's segment and index files are fetched on
        // one of the open's own two leaves or one of the node's spare, one
        // for each slot, held until it is decoded (M6a).
        let decodes = Decodes::shared();
        let threads = account::Threads::of_the_current_account(decodes.slots());
        let threads = Arc::new(threads.map_err(StorageError::Background)?);
        let open = decodes.open();
        // Segments held whose indexes a collection brought back is missing
        // from are indexed again before any segment is read, one at a time,
        // so that what each takes is told apart.
        let mut held = held;
        let mut again = 0;
        // Which lack an index is looked at in one piece of work, not one for
        // each segment held.
        let mut lacking = HashSet::new();
        if !held.is_empty() {
            let asked = catalog.clone();
            let wanted: HashSet<_> = manifest.segments.iter().map(|m| m.key.clone()).collect();
            // What is held is part of what the state is freed with, also where
            // this is given up (DW-1214).
            let whole = self.state.whole();
            let (looked, _whole) = blocking_held(whole, move || {
                let lacking = held
                    .iter()
                    .filter(|(key, loaded)| wanted.contains(*key) && loaded.to_index_again(&asked))
                    .map(|(key, _)| key.clone())
                    .collect();
                (held, lacking)
            })
            .await?;
            (held, lacking) = looked;
        }
        for meta in &manifest.segments {
            if !lacking.contains(&meta.key) {
                continue;
            }
            let Some(loaded) = held.remove(&meta.key) else {
                continue;
            };
            let slot = decodes
                .slot(open)
                .await
                .ok_or_else(|| StorageError::Background("no slot to decode in".to_string()))?;
            let (key, catalog) = (meta.key.clone(), catalog.clone());
            let (threads, working) = (threads.clone(), decodes.clone());
            let whole = self.state.whole();
            let (indexed, _whole) = blocking_held(whole, move || {
                let _slot = slot;
                working.held_here();
                threads.run(move || loaded.indexed_again(&key, &catalog))
            })
            .await?;
            let (indexed, took) = indexed?;
            again += took;
            held.insert(meta.key.clone(), indexed);
        }
        // What the load holds before it reads a segment: the manifest and
        // the log tails, which are not the segments' to be charged with.
        let before = account::net();
        let own = tokio::sync::Semaphore::new(FETCHED_AHEAD);
        let segment =
            |meta: &SegmentMeta| {
                let (decodes, own) = (decodes.clone(), &own);
                let held = held.get(&meta.key).cloned();
                let catalog = catalog.clone();
                let meta = meta.clone();
                let threads = threads.clone();
                async move {
                    if let Some(mut loaded) = held {
                        // One whose entry names another index file than it was
                        // loaded with, as one given the file it lacked, takes up
                        // that file alone: its other files never change.
                        let named = meta.index.as_ref();
                        let Some(index) = named.filter(|_| loaded.index_key != meta.index) else {
                            loaded.not_taken = None;
                            return Ok::<_, StorageError>(loaded);
                        };
                        let waits = loaded.not_taken.as_ref().is_some_and(|note| {
                            note.index == *index && note.until > Instant::now()
                        });
                        if waits {
                            return Ok(loaded);
                        }
                        let _fetching = decodes.fetching(own).await.ok_or_else(|| {
                            StorageError::Background("no leave to fetch".to_string())
                        })?;
                        return self.taking_index(loaded, index, &meta.key, &catalog).await;
                    }
                    // Every segment's vectors are loaded at once, outside the
                    // bound on fetching ahead: a node maps them from its disk
                    // cache, and where a load fails on a slow disk, the checks
                    // under way run on and are remembered.
                    let vectors = async {
                        match &meta.vectors {
                            Some(key) => self.column_reloaded(key, reloading).await.map(Some),
                            None => Ok(None),
                        }
                    };
                    let files = async {
                        let fetching = decodes.fetching(own).await.ok_or_else(|| {
                            StorageError::Background("no leave to fetch".to_string())
                        })?;
                        let bytes = self.fetch(&meta.key).await?;
                        let stored = match &meta.index {
                            Some(index) => self.stored(index, &meta.key).await,
                            None => Stored::default(),
                        };
                        Ok::<_, StorageError>((fetching, bytes, stored))
                    };
                    let (vectors, (fetching, bytes, stored)) = futures::try_join!(vectors, files)?;
                    let key = meta.key.clone();
                    let slot = decodes.slot(open).await.ok_or_else(|| {
                        StorageError::Background("no slot to decode in".to_string())
                    })?;
                    let working = decodes.clone();
                    // What is decoded is part of what the state is freed with,
                    // also where the load ends first (DW-1214).
                    let whole = self.state.whole();
                    let (loaded, _whole) = blocking_held(whole, move || {
                        // Held until the work ends, whoever stops waiting for it.
                        let _slot = slot;
                        working.held_here();
                        threads.run(move || {
                            let mut file: SegmentFile = decode(&key, Kind::Segment, &bytes)?;
                            let vectors =
                                vectors.unwrap_or_else(|| Column::taken_from(&mut file.rows));
                            Loaded::fresh(file, vectors, stored).indexed_now(&key, &catalog)
                        })
                    })
                    .await?;
                    // Held until it is decoded, unless the open ends first.
                    drop(fetching);
                    loaded
                }
            };
        let segments = match reloading {
            None => try_join_all(manifest.segments.iter().map(segment)).await?,
            Some(_) => {
                futures::stream::iter(manifest.segments.iter().map(segment))
                    .buffered(RESTORED_DECODED_AT_ONCE)
                    .try_collect()
                    .await?
            }
        };
        let took = before.zip(account::net()).map(|(before, now)| now - before);
        let tokenized_on = segments
            .iter()
            .map(|loaded: &Loaded| loaded.tokenized_on)
            .max()
            .unwrap_or(0);
        let tokenized_at_once = segments
            .iter()
            .map(|loaded: &Loaded| loaded.tokenized_at_once)
            .max()
            .unwrap_or(0);
        {
            let mut replayed = self.replayed.lock().expect("replayed lock");
            replayed.tokenized_on_threads = replayed.tokenized_on_threads.max(tokenized_on);
            replayed.tokenized_at_once = replayed.tokenized_at_once.max(tokenized_at_once);
        }
        let replay = try_join_all(manifest.replay.iter().map(|key| async move {
            let log: LogSegment = decode(key, Kind::Log, &self.fetch(key).await?)?;
            Ok::<_, StorageError>((key.clone(), log))
        }))
        .await?;
        // With the manifest's replay logs, which are not part of what is
        // built next.
        let read = account::net();
        let key = key.to_string();
        let whole = self.state.whole();
        let (replayed, _whole) = blocking_held(whole, move || {
            let (position, after) = (manifest.position, manifest.replay_after);
            threads.replay(move || {
                let state = State::from_manifest(&key, manifest, segments)?;
                // What the state holds of the segments' rows, before any log
                // is replayed.
                let built = read.zip(account::net()).map(|(read, now)| now - read);
                let (state, together) = state.replayed(&key, position, after, &replay)?;
                Ok::<_, StorageError>((state, together, built))
            })
        })
        .await?;
        let (state, together, built) = replayed?;
        let mut state = state;
        if let (Some(took), Some(built)) = (took, built) {
            state.charge_segments(took, built, again);
        }
        self.replayed_together(together);
        Ok(state)
    }

    /// `loaded`, held of the segment under `segment`, searching with the
    /// clustered indexes of the file under `index`, if that file is of this
    /// segment and fits its rows. Otherwise as it is held, noting on it that
    /// the file was not taken, to be tried again at a load after a wait that
    /// doubles each time.
    async fn taking_index(
        &self,
        mut loaded: Loaded,
        index: &str,
        segment: &str,
        catalog: &Arc<Catalog>,
    ) -> Result<Loaded> {
        match self.read_index(index, segment).await {
            Ok(stored) => {
                let (catalog, key, held) = (catalog.clone(), index.to_string(), loaded.clone());
                // What is taken up is part of what the state is freed with,
                // also where this is given up (DW-1214).
                let whole = self.state.whole();
                let (taken, _whole) =
                    blocking_held(whole, move || held.with_index(&stored, key, &catalog)).await?;
                match taken {
                    Some(taken) => return Ok(taken),
                    None => tracing::warn!(key = %index, "a segment's index file does not fit it"),
                }
            }
            Err(error) => {
                tracing::warn!(key = %index, %error, "a segment's index file is not taken up");
            }
        }
        let before = loaded.not_taken.filter(|note| note.index == index);
        let tries = before.map_or(0, |note| note.tries).saturating_add(1);
        loaded.not_taken = Some(NotTaken {
            index: index.to_string(),
            tries,
            until: Instant::now() + index_wait(tries),
        });
        loaded.index_key = None;
        Ok(loaded)
    }

    /// Counts in [`Replayed`] how many threads made what logs applied
    /// together were applied with.
    fn replayed_together(&self, together: state::Together) {
        let mut replayed = self.replayed.lock().expect("replayed lock");
        replayed.tokenized_on_threads = replayed.tokenized_on_threads.max(together.tokenized_on);
        replayed.coded_on_threads = replayed.coded_on_threads.max(together.coded_on);
    }

    /// The clustered indexes kept under `key` for the segment under
    /// `segment`, or none if they cannot be read or are another segment's,
    /// in which case the segment is searched by a scan of its codes until
    /// it is next loaded.
    async fn stored(&self, key: &str, segment: &str) -> Stored {
        match self.read_index(key, segment).await {
            Ok(index) => index,
            Err(error) => {
                tracing::warn!(key, %error, "a segment's index file is not used");
                Stored::default()
            }
        }
    }

    /// As [`Self::stored`], saying why where the file cannot be used.
    async fn read_index(&self, key: &str, segment: &str) -> Result<Stored> {
        let index = decode::<SegmentIndex>(key, Kind::Index, &self.fetch(key).await?)?;
        match index.segment == segment {
            true => Ok(index.into()),
            false => Err(StorageError::corrupt(key, "it indexes another segment")),
        }
    }
}

/// What a batch's request was answered by before this commit, if
/// anything.
enum Earlier {
    None,
    /// A commit before this one, which made it or refused it.
    Answered(std::result::Result<Receipt, Refusal>),
    /// The batch at this place in the same group.
    InGroup(usize),
}

/// How many pieces of work run at once off the async threads, all the
/// partitions of the process together, apart from what commits do there.
/// The runtime has so many threads for such work and no more (512 unless
/// it is built otherwise), and work that finds none free waits for one:
/// were loading and building segments to take them all, as many tenants
/// opened at once would, a commit would wait behind them with its writer
/// held. Kept to this many they leave the rest free for a commit's own
/// steps (see [`at_once`]).
///
/// A pool of threads apart for commits would do as much, but would be a
/// second thing to size, and time under test would no longer stand still
/// while a commit works on it, as the runtime's clock does for its own.
/// What else uses the runtime's threads is not counted here: a read of a
/// tenant, a request to a store on local disk. Against those nothing is
/// kept free, so a commit may still wait for a thread, which is then not
/// held against its writer (see [`Turn::at_once`]).
const WORKING_AT_ONCE: usize = 128;

fn working() -> Arc<tokio::sync::Semaphore> {
    static WORKING: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    let working = || Arc::new(tokio::sync::Semaphore::new(WORKING_AT_ONCE));
    WORKING.get_or_init(working).clone()
}

/// Run `work`, which takes long enough to hold up the async threads, on
/// one of its own, in its turn among at most [`WORKING_AT_ONCE`]: kept
/// until the work ends, whoever stops waiting for it.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    /// Turns given back: what one waiting for a turn watches.
    static WORKED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let turn = account::while_others_get_on(&WORKED, working().acquire_owned()).await;
    let turn = turn.map_err(|error| StorageError::Background(error.to_string()))?;
    at_once(move || {
        let done = work();
        drop(turn);
        WORKED.fetch_add(1, Ordering::Relaxed);
        done
    })
    .await
}

/// As [`blocking`], for work that makes part of what a state is freed with:
/// `whole` is let go after what `work` made is, also where nobody waits for
/// it any more (DW-1214). A tuple drops in order.
async fn blocking_held<T: Send + 'static>(
    whole: Option<crate::freed::Whole>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<(T, Option<crate::freed::Whole>)> {
    blocking(move || (work(), whole)).await
}

/// Run `work` off the async threads without waiting for a turn: for what
/// a commit does with its writer held, which must not wait behind
/// whatever else is being loaded or built.
async fn at_once<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    let done = tokio::task::spawn_blocking(account::carried(work))
        .await
        .map_err(StorageError::unjoined);
    account::stepped();
    done
}

/// How many times a copy fetched to local disk, and taken away before it
/// is mapped, is fetched again before the read fails.
const FETCHED_TAKEN_AWAY_TRIES: usize = 3;

/// What reading a vectors file's local copy in place came to.
enum Mapped {
    Read(Column),
    /// Not a whole vectors file, or not there: to be fetched afresh.
    NotWhole,
    /// Taken away from under the open, by the cache's size limit or a put
    /// over it: to be fetched afresh, and, if that is the copy taken, again.
    Gone,
    /// Given up, its summing cut short by the stop of the merge it was read
    /// back for.
    Stopped,
}

impl Mapped {
    /// The column, if it was read: for a load no merge stops.
    fn read(self) -> Option<Column> {
        match self {
            Mapped::Read(column) => Some(column),
            Mapped::NotWhole | Mapped::Gone | Mapped::Stopped => None,
        }
    }
}

/// Where a copy stood as it judged a committed state older than itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stood {
    /// The newest generation the copy has applied.
    pub generation: Generation,
    /// The position the copy is at.
    pub position: LogPosition,
}

/// What bringing a copy up to a committed state found (DW-1190).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaughtUp {
    /// The copy is at this position, brought there or already there.
    To(LogPosition),
    /// The committed state read is older than the copy: its generation is
    /// lower than one the copy applied, or the same with a lower position.
    /// Nothing was changed. Whether the copy has been moved on by another
    /// catch-up since that was read, or the database was restored to before
    /// it, this does not say.
    Behind(Stood),
}

/// A read-only copy of a partition that follows what the writer commits.
#[derive(Debug, Clone)]
pub struct Follower(Arc<Partition>);

impl Follower {
    /// Load the partition exactly as committed.
    pub async fn open(
        key: PartitionKey,
        blobs: Arc<dyn Blobs>,
        committed: &Committed,
    ) -> Result<Self> {
        Partition::load(key, blobs, committed)
            .await
            .map(Arc::new)
            .map(Self)
    }

    /// As [`Self::open`], finding the logs it replays through `commits`,
    /// the coordinator that recorded them, so that they can be fetched
    /// together rather than one after another.
    pub async fn open_through(
        key: PartitionKey,
        blobs: Arc<dyn Blobs>,
        commits: Arc<dyn Coordinator>,
        committed: &Committed,
    ) -> Result<Self> {
        Partition::load_through(key, blobs, commits, committed)
            .await
            .map(Arc::new)
            .map(Self)
    }

    /// A copy's first load (DW-1214). With `part_bytes`, the walk back keeps
    /// at most about that of logs, decoded; a backlog larger than that may be
    /// read twice in full, the second time from the disk cache where it has
    /// room. Those not kept are read no further ahead than a quarter of
    /// `part_bytes`, and no log is kept once applied, so that a long backlog
    /// is not in memory twice over; with none, as [`Self::open_through`].
    /// `gone` is kept from before anything is read (see
    /// [`Partition::closing_once_freed`]), so that what a load that fails
    /// part way holds is waited for too.
    pub async fn open_closing(
        key: PartitionKey,
        blobs: Arc<dyn Blobs>,
        commits: Arc<dyn Coordinator>,
        committed: &Committed,
        part_bytes: Option<usize>,
        gone: &Arc<tokio::sync::watch::Sender<()>>,
    ) -> Result<Self> {
        let mut partition = Partition::empty(key, blobs, committed.incarnation);
        partition.commits = Some(commits);
        partition.closing_once_freed(gone.clone());
        let partition = Arc::new(partition);
        match part_bytes {
            Some(part) => partition.load_in_parts(committed, part.max(1)).await?,
            None => {
                partition
                    .advance_reusing(committed, Loading::default())
                    .await?;
            }
        }
        Ok(Self(partition))
    }

    pub fn partition(&self) -> &Arc<Partition> {
        &self.0
    }

    /// Bring this copy up to `committed`, reading only files reachable from
    /// its head, and return the position it is now at. A reading of the
    /// committed state older than one already applied is ignored.
    pub async fn catch_up(&self, committed: &Committed) -> Result<LogPosition> {
        self.0.advance(committed).await
    }

    /// As [`Self::catch_up`], saying which it found: the copy brought up to
    /// a position, or the reading older than the copy, with the generation
    /// and position the copy had when that was judged, taken under the lock
    /// that judged it (DW-1190). A reading older than the copy is, by
    /// itself, either a reading made before the copy moved on, or one of a
    /// database restored to an earlier time: the caller reads again to tell.
    pub async fn catch_up_judging(&self, committed: &Committed) -> Result<CaughtUp> {
        self.0.advance_judging(committed, Loading::default()).await
    }

    /// Count in `loads` what this copy holds as it loads again.
    pub fn loading_into(&self, loads: Arc<account::Loads>) {
        self.0.loading_into(loads);
    }
}

/// How many merges passed over in a row are said.
const SAID_PASSED_OVER: u64 = 8;

/// What a test has run at a step.
#[cfg(test)]
#[derive(Clone)]
struct Hook(Arc<dyn Fn() + Send + Sync>);

#[cfg(test)]
impl std::fmt::Debug for Hook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hook")
    }
}

/// The one node allowed to change a partition, for as long as its lease's
/// generation is current. Nothing it writes is visible, here or anywhere,
/// until the coordinator has accepted the commit.
///
/// A file is named by its position and its author, and is never rewritten.
/// The writer therefore never attempts a position twice: an attempt runs
/// from its first upload until it is applied in memory, and only one that
/// runs to the end and succeeds leaves the writer open. An error, or a
/// caller that stops waiting, leaves it closed for good.
///
/// Every try to commit is given up after a share of the lease, so a writer
/// needs a Tokio runtime with its time driver enabled. Its requests to the
/// store are given up as the store says, as
/// [`ObjectBlobs`](crate::blobs::ObjectBlobs) does by [`Transfers`], and its
/// steps on local disk as its [`Disk`] says.
#[derive(Debug)]
pub struct Writer {
    partition: Arc<Partition>,
    coordinator: Arc<dyn Coordinator>,
    lease: Lease,
    author: Author,
    vectorize: Option<Arc<dyn Vectorize>>,
    merging: Merging,
    /// How the store gives requests up, by which an attempt that outlives
    /// every bound on its steps is known to be stuck.
    transfers: Transfers,
    /// What tells the time of day when [`Self::clean`] asks how old a file
    /// is, which the store says the other half of: when it was written.
    clock: Arc<dyn Clock>,
    /// See [`Self::counting_lots_off`].
    lots_off: Arc<AtomicU64>,
    /// See [`Self::opening_until`].
    stopped: Arc<AtomicBool>,
    /// See [`Self::committed_lots`].
    in_lots: AtomicBool,
    /// Held by whatever is deciding or making a commit, one at a time.
    writing: Mutex<()>,
    /// Set for good once an attempt fails or is given up part way.
    closed: AtomicBool,
    /// Whether a panic is what closed it: see [`Self::closed_by_panic`].
    panicked: AtomicBool,
    /// Set while the group under way only asks who is current, and left set
    /// if it is dropped there: see [`Self::only_asking`].
    asking: AtomicBool,
    /// Held while a flush builds its segment without `writing`, and while
    /// a merge plans and while it commits, so that what replaces segments
    /// goes one at a time, and a flush never builds on a state a merge is
    /// about to replace. An `Arc`, as a sweep holds it for as long as it
    /// lets a tenant go: see [`Self::building_if_free`].
    building: Arc<Mutex<()>>,
    /// Set while a restore runs, when writes are refused. Shared with a
    /// gather, which a restore ends.
    restoring: Arc<AtomicBool>,
    /// When the turn now held, if any, was taken, and how long it may be
    /// held in all.
    held: Arc<std::sync::Mutex<Option<Holding>>>,
    /// The file format the cluster writes, as far as this release writes
    /// it: what every file this writer puts is stamped as.
    format: Arc<AtomicU16>,
    /// How many times this writer's state has been put back wholesale or
    /// merged: see [`Self::epoch`]. Shared with a gather, which a change
    /// of it ends.
    epoch: Arc<AtomicU64>,
    /// Held while a merge plans, builds and commits, so that a partition
    /// builds one merge at a time, as it did when merges held `building`
    /// throughout: what bounds the memory merges take in it.
    merge_build: Mutex<()>,
    /// The files a merge under way has uploaded and not yet committed or
    /// dropped: [`Self::clean`] leaves them, however old.
    keeping: Arc<std::sync::Mutex<HashSet<String>>>,
    /// What [`Self::clean`] has read of the chain.
    walked: Mutex<Walked>,
    /// Whether the last clean ran out of time having got further.
    clean_unfinished: AtomicBool,
    /// How many wait for the building lock to do something but clean, and
    /// what tells a clean that gives way of one.
    building_wanted: AtomicUsize,
    building_asked: tokio::sync::Notify,
    /// A gate a merge waits at between its build and its commit, if a test
    /// has set one: see [`Self::hold_merges_before_commit`].
    merge_gate: std::sync::Mutex<Option<Arc<MergeGate>>>,
    /// Where a test holds each merge as it has planned, with its turn and
    /// no lock: see [`Self::hold_merges_at_plan`].
    plan_gate: std::sync::Mutex<Option<Arc<MergeGate>>>,
    /// See [`Self::hold_merges_as_asked`].
    asked_gate: std::sync::Mutex<Option<Arc<MergeGate>>>,
    /// Where a test holds each rows pass off the async threads: see
    /// [`Self::hold_rows_passes`].
    rows_pass_gate: std::sync::Mutex<Option<Arc<MergeGate>>>,
    /// Where a test holds each index repair, its file uploaded and nothing
    /// committed: see [`Self::hold_index_repairs`].
    index_gate: std::sync::Mutex<Option<Arc<MergeGate>>>,
    /// For each segment whose index repair has failed or been stopped: how
    /// many times in a row it has failed, and until when it is not tried
    /// again.
    index_failed: std::sync::Mutex<HashMap<String, (u32, Instant)>>,
    /// For each segment whose index repair has been stopped: how many times
    /// in a row, apart from failures, which it waits the longer for each
    /// time. Gone once its repair is made.
    index_stopped: std::sync::Mutex<HashMap<String, u32>>,
    /// Until when no index repair is tried, one having been refused for
    /// memory.
    index_held_off: std::sync::Mutex<Option<Instant>>,
    /// How many index repair passes in a row have found no room.
    index_short: AtomicU64,
    /// See [`Self::index_repairs_given_up`].
    index_given_up: AtomicU64,
    /// The segments an index repair leaves as they are, each said once, by
    /// the index file their entry names: over the cap on a build, or that
    /// file written by a newer release. An entry that names another file
    /// is looked at again.
    index_left: std::sync::Mutex<HashSet<(String, Option<String>)>>,
    /// How many flushes have asked for the building lock: see
    /// [`Self::flushes_asked_for_building`].
    flushes_asked: AtomicUsize,
    /// How many cleans have asked for the building lock: see
    /// [`Self::cleans_asked_for_building`].
    cleans_asked: AtomicUsize,
    /// A gate a checkpoint waits at once adopted, with what it took out of
    /// memory, if a test has set one: where one may be dropped. See
    /// [`Self::hold_checkpoints_once_adopted`].
    adopted_gate: std::sync::Mutex<Option<Arc<MergeGate>>>,
    /// A probe for what the next checkpoint takes out of memory, if a test
    /// has set one.
    #[cfg(test)]
    discarded_probe: std::sync::Mutex<Option<Arc<state::Probe>>>,
    /// A probe for what the next merge or flush builds, if a test has set one.
    #[cfg(test)]
    built_probe: std::sync::Mutex<Option<Arc<state::Probe>>>,
    /// What a test has run where a segment is encoded, just before it is.
    #[cfg(test)]
    encoding: std::sync::Mutex<Option<Hook>>,
    /// What a test has run before an encode waits for its turn.
    #[cfg(test)]
    before_encoding: std::sync::Mutex<Option<Hook>>,
    /// Run under the state's lock as a commit that is made changes the
    /// state, if a test has set one.
    #[cfg(test)]
    changing_hook: std::sync::Mutex<Option<Hook>>,
    /// The stop of the merge under way, if one is: see
    /// [`Self::stop_merges`].
    merge_stop: Arc<std::sync::Mutex<Option<Stop>>>,
    /// The stage a test has each merge stop itself in, if any: see
    /// [`Self::stop_merges_at`].
    merge_stop_at: std::sync::Mutex<Option<MergeStage>>,
    /// How many times merges were stopped: a merge waiting its turn when
    /// they were is stopped too, as it finds this moved once its turn
    /// comes.
    merges_stopped: AtomicU64,
    /// Whether each merge's build panics, as a test asks: see
    /// [`Self::panic_merges_in_build`].
    merge_panics: AtomicBool,
    /// How many rows' tokens the last flush or merge held at once, at the
    /// most, as it indexed its rows.
    last_tokenized_at_once: AtomicUsize,
    /// How many bytes of vectors the last merge gathered on local disk.
    last_spilled: Arc<AtomicUsize>,
    /// How many merges were stopped only once they had loaded back what
    /// they built, past where a stop ends them.
    stops_past_loading: AtomicU64,
    /// Whether the merge under way is past loading back what it built,
    /// from where a stop no longer ends it.
    merge_past_loading: AtomicBool,
    /// Whether the merge under way has planned, holding its turn: read only
    /// under `merge_stop`'s lock, and meaning nothing unless it holds a stop.
    merge_planned_mark: AtomicBool,
    /// Set while the merge under way has found work: see
    /// [`Self::merge_found`].
    merge_found: Arc<AtomicBool>,
    /// Its place among all the node's plans, the later the greater: set with
    /// the planned mark, and meaning nothing without it.
    merge_planned_order: AtomicU64,
    /// The stale segments found over the cap, by key, each counted once.
    over_cap: std::sync::Mutex<HashSet<String>>,
    /// How many merges in a row have been passed over for want of room.
    passed_over: AtomicU64,
    /// Whether the writer is being let go, so that no merge or rows pass is
    /// to begin on it: set and read only under `merge_stop`'s lock, and
    /// never cleared.
    merges_closed: AtomicBool,
    /// Set while the writer was opened where what is committed is lost,
    /// and nothing has yet been put back: see [`Self::open_lost`].
    lost: AtomicBool,
    /// See [`Self::unread`].
    unread: usize,
    /// See [`Self::checkpoint_unreached`].
    checkpoint_unreached: bool,
    /// Set while a sweep spares the tenant for the merge under way, so that
    /// no other merge or rows pass begins: read and set under `merge_stop`'s
    /// lock, and cleared by a use of the tenant.
    merges_spared: AtomicBool,
    /// Merges refused for that.
    merges_refused: AtomicU64,
    /// How many rows passes hold the writer's segments off the async
    /// threads: one begins only under `merge_stop`'s lock, and is read
    /// under it.
    rows_passes: Arc<AtomicUsize>,
    /// The task the merge under way runs on, if it runs on one.
    merge_task: std::sync::Mutex<Option<tokio::task::Id>>,
    /// The merge builds this writer's merges take turns among: the node's,
    /// or, on its own, its own.
    merge_builds: Arc<MergeBuilds>,
    /// Its place among the merges waiting for a turn, kept while a merge
    /// gives way to a flush: see [`Reservation`].
    merge_place: std::sync::Mutex<Option<Reservation>>,
    /// Whether the place kept there is an index repair's, which a merge
    /// round with nothing to do leaves: see [`Self::give_up_repair_place`].
    place_is_repairs: AtomicBool,
    /// The stop of the index repair that has its turn and is not yet past
    /// stopping: clearing dead rows stops it.
    repair_stop: std::sync::Mutex<Option<Stop>>,
    /// Where its background work is timed: the node's, or its own.
    timings: Arc<Timings>,
    /// When its flushes fell due, and its backlog was reached.
    lag: Arc<Lag>,
}

/// The stop of the merge under way, there until the merge ends, however it
/// ends.
struct MergeStopped {
    under_way: Arc<std::sync::Mutex<Option<Stop>>>,
    found: Arc<AtomicBool>,
}

/// What a sweep finds as it takes the merges of a tenant it means to let go.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergesEnded {
    /// A merge has planned: nothing was changed, and the tenant is not
    /// to be let go for now.
    Planned,
    /// A rows pass holds the writer's segments off the async threads, where
    /// letting the tenant go would not free them: nothing was changed, as
    /// for [`Self::Planned`].
    RowsPassing,
    /// No merge has planned, and no rows pass is under way. None of either
    /// begins on the writer from now on, and the merge under way, if any,
    /// is stopped; `stopped` says this call stopped it.
    Ended { stopped: bool },
}

/// What [`Writer::stop_planned`] did.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoppedPlanned {
    /// Nothing: the merge is no longer one a stop ends.
    Not,
    /// The merge was stopped, and the writer goes on merging.
    Kept,
    /// The merge was stopped, and none begins on the writer from now on.
    Closed,
}

/// A rows pass under way, counted in its writer's `rows_passes` until it
/// is dropped with what it holds of the segments.
struct RowsPassUnderWay(Arc<AtomicUsize>);

impl Drop for RowsPassUnderWay {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// What asking merges to stop found.
struct MergesStopping {
    /// A merge was under way.
    under_way: bool,
    /// This stopped it.
    stopped: bool,
}

impl Drop for MergeStopped {
    /// The merge's stop is stopped too, however the merge ended: work it
    /// leaves running, as a build whose merge was dropped unstopped, gives
    /// up rather than running on, holding its turn, for nobody.
    fn drop(&mut self) {
        // After any commit of the merge's published what it left due.
        self.found.store(false, Ordering::SeqCst);
        if let Some(stop) = lock(&self.under_way).take() {
            stop.stop();
        }
    }
}

/// What a segment is left as, for a repair to leave alone: the segment and the
/// index file its entry names, so that an entry that names another is looked
/// at again.
fn left_as(unindexed: &crate::state::Unindexed) -> (String, Option<String>) {
    (unindexed.key.clone(), unindexed.listed.clone())
}

/// How long an index file is left after `failures` in a row to build, write
/// or read it, or after as many stops of its repair.
fn index_wait(failures: u32) -> Duration {
    INDEX_REPAIR_AGAIN
        .saturating_mul(1 << failures.saturating_sub(1).min(16))
        .min(INDEX_REPAIR_AGAIN_AT_MOST)
}

/// The stop an index repair can be ended by, noted until this is dropped.
struct Stoppable<'a>(&'a std::sync::Mutex<Option<Stop>>);

impl<'a> Stoppable<'a> {
    fn by(noted: &'a std::sync::Mutex<Option<Stop>>, stop: Stop) -> Self {
        *lock(noted) = Some(stop);
        Self(noted)
    }
}

impl Drop for Stoppable<'_> {
    fn drop(&mut self) {
        lock(self.0).take();
    }
}

/// `mutex` locked, whether or not a holder panicked: what it guards, a
/// merge's stop, is whole either way.
fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Where a test holds a merge between its build and its commit: `reached`
/// is told when a merge arrives, and the merge waits for `release`.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct MergeGate {
    pub reached: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
    /// What the merge that last arrived would hold of the allowance for
    /// what it built.
    pub weighed: AtomicUsize,
}

/// A writer's building lock held, for whom and since when: the hold is
/// timed as it is let go.
struct Building<'a> {
    /// The lock, unless whoever asked holds it, and goes on holding it past
    /// this: see [`BuildingHeld::flush`].
    _guard: Option<MutexGuard<'a, ()>>,
    holder: Holder,
    since: Instant,
    writer: &'a Writer,
    /// Whether its hold is timed as it is let go: not when it built
    /// nothing, as a flush with nothing to flush.
    timed: bool,
}

impl Building<'_> {
    /// How long it has been held.
    fn held(&self) -> Duration {
        self.since.elapsed()
    }

    /// It built nothing: its hold is not timed as one of its holder's.
    fn built_nothing(&mut self) {
        self.timed = false;
    }
}

impl Drop for Building<'_> {
    fn drop(&mut self) {
        if self.timed {
            let held = self.since.elapsed();
            self.writer.timed(Timed::BuildingHeld(self.holder), held);
        }
    }
}

/// A writer's building lock, held from outside the writer for as long as
/// this is kept, and the writer whose lock it is, which flushes under it:
/// see [`Writer::building_if_free`]. For a node and its tests.
#[doc(hidden)]
#[derive(Debug)]
pub struct BuildingHeld {
    writer: Arc<Writer>,
    _guard: OwnedMutexGuard<()>,
    /// See [`Self::adopted`].
    adopted: AtomicBool,
}

impl BuildingHeld {
    fn new(writer: Arc<Writer>, guard: OwnedMutexGuard<()>) -> Self {
        Self {
            writer,
            _guard: guard,
            adopted: AtomicBool::new(false),
        }
    }

    /// As [`Writer::flush`], whatever the rows, under this lock, which is
    /// held on past it. Says how long it held the lock, or `None` if it
    /// found nothing to flush. Its build and upload, off the async threads,
    /// give up once `stop` is stopped: dropping the flush does not reach
    /// them. `&mut`, so that one hold makes one flush at a time.
    pub async fn flush(&mut self, stop: &Stop) -> Result<Option<Duration>> {
        let (writer, adopted) = (&self.writer, &self.adopted);
        adopted.store(false, Ordering::SeqCst);
        let stopping = Stopping::flush(stop.clone());
        let mut flushing = Cuttable {
            building: Building {
                _guard: None,
                holder: Holder::Flush,
                since: Instant::now(),
                writer,
                timed: true,
            },
            ended: false,
        };
        let flushed = writer
            .flushing_held(&mut flushing.building, &|| false, &stopping, Some(adopted))
            .await;
        flushing.ended = true;
        flushed?;
        let building = &flushing.building;
        Ok(building.timed.then(|| building.held()))
    }

    /// Whether the last flush under this lock had its checkpoint committed
    /// and adopted, whether or not it was waited for to its end.
    pub fn adopted(&self) -> bool {
        self.adopted.load(Ordering::SeqCst)
    }
}

/// A let-go's flush's hold of the building lock, timed only if the flush
/// ends, gone through or failed: one cut short, dropped where it waits, is
/// no flush's hold.
struct Cuttable<'a> {
    building: Building<'a>,
    ended: bool,
}

impl Drop for Cuttable<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.building.built_nothing();
        }
    }
}

/// What came of marking a merge as planned.
enum Marking {
    Planned,
    Stopped,
    Spared,
}

/// What [`Writer::merge_giving_way`] came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeOutcome {
    /// A checkpoint was made, at this position: ask again.
    Made(LogPosition),
    /// There was nothing to merge, or the merge was dropped with no
    /// checkpoint made for another reason than a stop, as a flush due.
    Nothing,
    /// It was stopped, or refused, before it was made.
    Stopped,
}

/// How a merge that had its turn ended.
enum Ended {
    Committed(LogPosition),
    Dropped(MergeEnd),
    /// Dropped having flushed first, at the position: a checkpoint was
    /// made, and whatever it makes due has yet to be looked at.
    DroppedFlushed(MergeEnd, LogPosition),
    /// Its plan came to more than its turn took of the allowance, with no
    /// room for the rest: nothing built, and to be asked for again.
    Short,
    /// Refused before it planned, as its tenant is spared: counted as
    /// finding nothing, and told as stopped.
    Refused,
}

/// What whoever merges is asked and told of the flush a merge makes before
/// its commit: a flush as any other, whose backoff it keeps, and which is
/// not the merge's to decide on.
#[derive(Clone, Copy)]
pub struct FlushFirst<'a> {
    /// Whether a flush may be tried now.
    pub may_be_tried: &'a (dyn Fn() -> bool + Sync),
    /// Told how one went: whether it went through.
    pub tried: &'a (dyn Fn(bool) + Sync),
}

impl std::fmt::Debug for FlushFirst<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlushFirst").finish_non_exhaustive()
    }
}

impl Default for FlushFirst<'_> {
    /// With no backoff, and nobody told.
    fn default() -> Self {
        Self {
            may_be_tried: &|| true,
            tried: &|_| {},
        }
    }
}

/// The rows a build is of, ready to index, with what else their making
/// says: `None` if there are to be none, as a merge's gather given up.
type RowsToBuild<T> = Result<Option<(SegmentFile, Option<Gathering>, T)>>;

/// A merge as it was planned, with all it takes of the state to build.
struct MergePlanned {
    merge: Merge,
    /// Its run, to gather from with no lock held.
    run: Run,
    /// What it is reckoned to hold at its peak, as it is planned.
    reckoning: Reckoning,
    /// The position its files are named at, and its rows taken at.
    named_at: LogPosition,
    catalog: Catalog,
}

/// A merge's uploads kept from [`Writer::clean`] while it is under way,
/// and let go of however it ends, a panic included.
struct Keeping {
    keeping: Arc<std::sync::Mutex<HashSet<String>>>,
    keys: Vec<String>,
}

impl Drop for Keeping {
    fn drop(&mut self) {
        let mut keeping = self.keeping.lock().unwrap_or_else(|held| held.into_inner());
        for key in &self.keys {
            keeping.remove(key);
        }
    }
}

/// A writer held for longer than it was allowed: see [`Writer::stuck`].
#[derive(Debug, Clone, Copy)]
pub struct Stuck {
    /// How long it has been held.
    pub held: Duration,
    /// How long it was allowed to be, as it is judged now.
    pub allowed: Duration,
    /// Whether a commit had been made in the turn that holds it.
    pub commit_made: bool,
}

/// A turn being held: since when, how long it may be in all, how much of
/// that is for what it does in memory, since when it has been waiting for a
/// thread to work on, if it is, and how long such a wait may be before it
/// counts against the turn like any other.
///
/// Once its commit is made `allowed` is cut to what is left to do in memory
/// ([`Turn::published`]), and `before_cut` keeps what it was allowed until
/// then, which is what a wait, for a thread or for the state's lock
/// (`locking`), is still judged against: a healthy writer may be kept
/// waiting by others for long, and only its own work has the short bound.
#[derive(Debug, Clone, Copy)]
struct Holding {
    since: Instant,
    allowed: Duration,
    in_memory: Duration,
    before_cut: Option<Duration>,
    locking: bool,
    queued: Option<Instant>,
    unheld: Duration,
}

impl Holding {
    /// How long the turn may be held by now: what it was allowed, or what it
    /// was allowed before the cut if it is waiting, and the wait it is in for
    /// a thread, as far as that is not held against it.
    fn allowed_now(&self) -> Duration {
        let allowed = match self.before_cut {
            Some(before) if self.locking || self.queued.is_some() => before,
            _ => self.allowed,
        };
        allowed.saturating_add(self.waited())
    }

    /// How much of the wait it is in for a thread is not held against it.
    fn waited(&self) -> Duration {
        let waiting = self
            .queued
            .map_or(Duration::ZERO, |queued| queued.elapsed());
        waiting.min(self.unheld)
    }

    /// A wait is over and the turn's work runs: what was not held against it
    /// of a wait for a thread is its own for good. After the cut the work is
    /// allowed what it may take in memory from here, however long it waited,
    /// and never more than it was allowed before the cut.
    fn running(&mut self) {
        let waited = self.waited();
        self.queued = None;
        self.locking = false;
        match &mut self.before_cut {
            None => self.allowed = self.allowed.saturating_add(waited),
            Some(before) => {
                *before = before.saturating_add(waited);
                let again = self.since.elapsed().saturating_add(self.in_memory);
                self.allowed = self.allowed.max(again.min(*before));
            }
        }
    }
}

/// How long what a turn does in memory may take whatever the partition
/// holds, and how many live rows a second it gets through at the least.
/// The most a turn does in memory is to write a checkpoint's manifest and
/// adopt it, which walks every live row once. On a tenant of 4.3 million
/// live rows (`examples/apply_timing.rs`, twice, the slower with its
/// vectors in memory) the writer was held 0.07s and 0.22s by a flush of
/// 50,000 rows and 0.21s and 0.79s by a merge: at the slowest over five
/// million rows a second, of which this allows a twenty-fifth.
const IN_MEMORY_FLOOR: Duration = Duration::from_secs(5);
const IN_MEMORY_ROWS_PER_SECOND: u64 = 200_000;

/// How long a turn on a partition of `rows` live rows may spend in memory.
fn in_memory_within(rows: usize) -> Duration {
    IN_MEMORY_FLOOR + Duration::from_millis(rows as u64 * 1_000 / IN_MEMORY_ROWS_PER_SECOND)
}

/// How many mutations a second, and how many of their bytes, a commit gets
/// through at the least while it resolves them, encodes their log and
/// applies it. On the tenant above, with rows like its own, a group of
/// 2,310 mutations and one of 5,310, each of 12 MiB, were committed in
/// 0.15s and 0.16s, some 0.1s of it applying them, and one of 8,192
/// deletes in 0.02s: at the slowest fifteen thousand mutations and 76 MiB
/// a second, of which this allows less than a seventh and a nineteenth,
/// and both at once.
const GROUP_ROWS_PER_SECOND: u64 = 2_000;
const GROUP_BYTES_PER_SECOND: u64 = 4 * 1024 * 1024;

/// How long a commit of `weight` may spend on it in memory, over what any
/// turn may.
fn group_within(weight: Weight) -> Duration {
    let (rows, bytes) = (weight.rows as u64, weight.bytes as u64);
    Duration::from_millis(rows.saturating_mul(1_000) / GROUP_ROWS_PER_SECOND)
        + Duration::from_millis(bytes.saturating_mul(1_000) / GROUP_BYTES_PER_SECOND)
}

impl Writer {
    /// The most files one call to [`Self::clean`] deletes. A call that
    /// deleted as many may have left some, which another finds.
    pub const CLEANED_AT_ONCE: usize = 1_000;

    /// How many of those files a call deletes in one lot, all at once: once a
    /// lot is asked for, [`Self::clean_giving_way`] does not stop it. For
    /// tests.
    #[doc(hidden)]
    pub const CLEANED_IN_A_LOT: usize = CLEANING_AT_ONCE;

    /// Start writing from the state the lease was taken at: `committed` must
    /// be what the coordinator returned together with `lease`.
    pub async fn open(
        blobs: Arc<dyn Blobs>,
        coordinator: Arc<dyn Coordinator>,
        lease: Lease,
        committed: &Committed,
    ) -> Result<Self> {
        let partition = Arc::new(
            Partition::load_through(lease.key.clone(), blobs, coordinator.clone(), committed)
                .await?,
        );
        Ok(Self::of(partition, coordinator, lease))
    }

    /// As [`Self::open`], holding about `lot_bytes` at the most of the rows
    /// replayed and not yet in a segment, however many logs are to be replayed
    /// (not all the open holds): each time that many are unflushed, they are
    /// built into a segment held by this writer alone, and once all are
    /// applied one flush commits every segment with what is left. Nothing is
    /// committed before that, so an open that ends part way leaves the
    /// partition as it was, and the files are those any flush writes. With
    /// less to replay, nothing is built or committed.
    ///
    /// `set` sets the writer up before anything is replayed, as what is
    /// committed here is committed as it says.
    pub async fn open_in_lots(
        blobs: Arc<dyn Blobs>,
        coordinator: Arc<dyn Coordinator>,
        lease: Lease,
        committed: &Committed,
        lot_bytes: usize,
        set: impl FnOnce(Self) -> Self,
    ) -> Result<Self> {
        let mut partition = Partition::empty(lease.key.clone(), blobs, committed.incarnation);
        partition.commits = Some(coordinator.clone());
        let writer = set(Self::of(Arc::new(partition), coordinator, lease));
        writer
            .partition
            .counted(|| Box::pin(writer.replay_in_lots(committed, lot_bytes.max(1))))
            .await?;
        Ok(writer)
    }

    /// Whether this writer's open committed segments it built as it
    /// replayed, which may leave a merge due.
    pub fn committed_lots(&self) -> bool {
        self.in_lots.load(Ordering::SeqCst)
    }

    /// Load an empty partition as `committed`, as [`Self::open_in_lots`] says.
    async fn replay_in_lots(&self, committed: &Committed, lot_bytes: usize) -> Result<()> {
        let blobs = self.partition.blobs.clone();
        let lots_off = self.lots_off.clone();
        let mut attempts = Attempts::new(blobs, &self.lease.key, committed, lot_bytes, lots_off);
        let ended = self
            .replayed_in_lots(committed, lot_bytes, &mut attempts)
            .await;
        match ended {
            Ok(true) => attempts.forget_all().await,
            Ok(false) | Err(_) => attempts.forget_own().await,
        }
        ended.map(drop)
    }

    /// [`Self::replay_in_lots`], saying whether it committed.
    async fn replayed_in_lots(
        &self,
        committed: &Committed,
        lot_bytes: usize,
        attempts: &mut Attempts,
    ) -> Result<bool> {
        let partition = &self.partition;
        let lean = Arc::new(Lean::new(lot_bytes));
        let start = LogPosition::default();
        let tail = partition
            .tail(committed, start, None, |_| {}, Some(lean.clone()))
            .await?
            .ok_or_else(|| {
                StorageError::corrupt(
                    &Layout(&partition.key).prefix(),
                    "its history does not reach the start of the log",
                )
            })?;
        *partition.seen.lock().await = committed.generation;
        let checkpoint = tail.checkpoint.as_ref();
        let has_logs = !tail.logs.is_empty()
            || checkpoint.is_some_and(|(_, manifest)| !manifest.replay.is_empty());
        let lots_off = has_logs && attempts.off().await;
        let mut parts = partition.parts(tail, &lean, lot_bytes).await?;
        // The files of the segments built so far, which go again if this
        // ends before they are committed.
        let (mut lots, mut built) = (self.staging(), false);
        while parts.apply_next().await? {
            // The last of the logs are left for the flush that commits.
            if !lots_off && parts.more() && partition.read(State::unflushed_bytes) >= lot_bytes {
                self.open_wanted()?;
                attempts.note().await;
                built |= self.lot(committed.log_position, &mut lots).await?;
                account::holding(partition.read(State::unflushed_bytes));
            }
        }
        partition.with_epoch(committed.epoch);
        partition.replayed_together(parts.together);
        drop(parts);
        if !built {
            // With no lot built, what was replayed is all in the memtable.
            if let Some(holds) = account::net() {
                partition.changing(|state| state.charge_memtable(holds));
            }
            // What is replayed counts toward when a flush is due, as `set`
            // saw the partition while it was empty.
            self.lag.applied(partition.read(State::unflushed));
            return Ok(false);
        }
        let mut building = self.building(Holder::Flush).await;
        tracing::info!(partition = %self.lease.key, "replayed; committing what was built");
        // No hold to ask here: the node drops an open whose lease is lost,
        // and one its node has shut down is refused at `open_wanted`. A commit
        // under a lease since taken or released is refused as fenced.
        self.flushing_after(
            &mut building,
            &|| false,
            &Stopping::never(),
            None,
            Some(&mut lots),
        )
        .await?;
        tracing::info!(partition = %self.lease.key, "committed what was replayed");
        self.in_lots.store(true, Ordering::SeqCst);
        Ok(true)
    }

    /// Build what is unflushed into a segment and adopt it in memory alone,
    /// its files named at `at` and added to `lots` until they are committed.
    /// Whether there was anything to build.
    async fn lot(&self, at: LogPosition, lots: &mut Staged) -> Result<bool> {
        let Some(mut snapshot) = self.partition.read(State::snapshot) else {
            return Ok(false);
        };
        snapshot.position = at;
        let mut staged = self.staging();
        let (snapshot, segment) = self
            .flushing(snapshot, &mut staged, &Stopping::never(), None)
            .await?;
        let kept = self.partition.read(|state| state.kept(&snapshot));
        let mut adopted = self
            .partition
            .adopting(|state| state.adopted_uncommitted(snapshot, segment, kept));
        adopted.count_in(self.timings.freeing_counted());
        adopted.charge_to(&self.merge_builds);
        #[cfg(test)]
        {
            let held = self.partition.state.lot_frees_held.lock();
            adopted.held = held.expect("frees held lock").clone();
        }
        // Waited for, so that the next lot does not grow beside the rows of
        // this one.
        at_once(move || adopted.free()).await?;
        tracing::info!(partition = %self.lease.key, "built a segment while replaying");
        lots.keys.append(&mut staged.keys);
        Ok(true)
    }

    /// Start a writer at what is committed without loading it: for a
    /// partition whose files in the store are lost, to be put back from
    /// another store by [`Self::restore_from`] and nothing else. It knows
    /// the committed position and head, so that what it commits follows
    /// them as the coordinator requires, and holds no data: every other
    /// write, flush, merge and clean is refused until a restore has been
    /// committed, after which it is a writer like any other. The restore's
    /// checkpoint takes its collection ids, and its requests answered,
    /// from the target alone, so that what was committed in the lost range
    /// is lost with it.
    pub async fn open_lost(
        blobs: Arc<dyn Blobs>,
        coordinator: Arc<dyn Coordinator>,
        lease: Lease,
        committed: &Committed,
    ) -> Result<Self> {
        let partition = Partition::empty(lease.key.clone(), blobs, committed.incarnation);
        let head = committed.manifest.as_ref().map(|head| head.0.clone());
        partition.applying(|state| state.lost_at(committed.log_position, head));
        partition.with_epoch(committed.epoch);
        let writer = Self::of(Arc::new(partition), coordinator, lease);
        writer.lost.store(true, Ordering::SeqCst);
        Ok(writer)
    }

    /// Refuse what a writer opened lost may not do until it is put back.
    fn not_lost(&self) -> Result<()> {
        match self.lost.load(Ordering::SeqCst) {
            true => Err(StorageError::Closed),
            false => Ok(()),
        }
    }

    fn of(partition: Arc<Partition>, coordinator: Arc<dyn Coordinator>, lease: Lease) -> Self {
        let author = Author {
            generation: lease.generation,
            writer: uuid::Uuid::new_v4(),
        };
        Self {
            partition,
            coordinator,
            lease,
            author,
            vectorize: None,
            merging: Merging::default(),
            transfers: Transfers::default(),
            clock: Arc::new(SystemClock),
            lots_off: Default::default(),
            stopped: Default::default(),
            in_lots: AtomicBool::new(false),
            writing: Mutex::new(()),
            closed: AtomicBool::new(false),
            panicked: AtomicBool::new(false),
            asking: AtomicBool::new(false),
            building: Arc::new(Mutex::new(())),
            restoring: Arc::default(),
            held: Arc::default(),
            format: Arc::new(AtomicU16::new(DEFAULT_MAX_FORMAT)),
            epoch: Arc::default(),
            merge_build: Mutex::new(()),
            keeping: Arc::default(),
            walked: Mutex::default(),
            clean_unfinished: AtomicBool::new(false),
            building_wanted: AtomicUsize::new(0),
            building_asked: tokio::sync::Notify::new(),
            merge_gate: std::sync::Mutex::new(None),
            plan_gate: std::sync::Mutex::new(None),
            asked_gate: std::sync::Mutex::new(None),
            rows_pass_gate: std::sync::Mutex::new(None),
            index_gate: std::sync::Mutex::new(None),
            index_failed: std::sync::Mutex::default(),
            index_stopped: std::sync::Mutex::default(),
            index_held_off: std::sync::Mutex::new(None),
            index_short: AtomicU64::new(0),
            index_given_up: AtomicU64::new(0),
            index_left: std::sync::Mutex::default(),
            flushes_asked: AtomicUsize::new(0),
            cleans_asked: AtomicUsize::new(0),
            adopted_gate: std::sync::Mutex::new(None),
            #[cfg(test)]
            discarded_probe: std::sync::Mutex::new(None),
            #[cfg(test)]
            built_probe: std::sync::Mutex::new(None),
            #[cfg(test)]
            encoding: std::sync::Mutex::new(None),
            #[cfg(test)]
            before_encoding: std::sync::Mutex::new(None),
            #[cfg(test)]
            changing_hook: std::sync::Mutex::new(None),
            merge_stop: Arc::default(),
            merge_stop_at: std::sync::Mutex::new(None),
            merges_stopped: AtomicU64::new(0),
            merge_panics: AtomicBool::new(false),
            last_tokenized_at_once: AtomicUsize::new(0),
            last_spilled: Arc::default(),
            stops_past_loading: AtomicU64::new(0),
            merge_past_loading: AtomicBool::new(false),
            merge_planned_mark: AtomicBool::new(false),
            merge_found: Arc::default(),
            merge_planned_order: AtomicU64::new(0),
            over_cap: std::sync::Mutex::default(),
            passed_over: AtomicU64::new(0),
            merges_closed: AtomicBool::new(false),
            lost: AtomicBool::new(false),
            unread: 0,
            checkpoint_unreached: false,
            merges_spared: AtomicBool::new(false),
            merges_refused: AtomicU64::new(0),
            rows_passes: Arc::default(),
            merge_task: std::sync::Mutex::new(None),
            merge_builds: MergeBuilds::new(MERGE_BUILDS),
            merge_place: std::sync::Mutex::new(None),
            place_is_repairs: AtomicBool::new(false),
            repair_stop: std::sync::Mutex::new(None),
            timings: Arc::default(),
            lag: Arc::default(),
        }
    }

    /// Write the format `format` holds, as it is when each file is
    /// written, instead of [`DEFAULT_MAX_FORMAT`]: a node shares the
    /// format the cluster writes with every writer it opens.
    pub fn writing_format(self, format: Arc<AtomicU16>) -> Self {
        Self { format, ..self }
    }

    /// The format this writer writes now: no older than 1, and no newer
    /// than this release writes.
    pub fn writes(&self) -> u16 {
        self.format.load(Ordering::SeqCst).clamp(1, FORMAT_VERSION)
    }

    /// `value`, which format `least` can hold, framed as `kind` in the
    /// format this writer writes.
    fn stamped<T: Serialize>(&self, kind: Kind, value: &T, least: u16) -> Result<Bytes> {
        stamped(kind, value, least, self.writes())
    }

    /// Embed with `vectorize` for the collections that embed their own
    /// objects. Without it, a write that needs a vector made is refused.
    pub fn embedding_with(self, vectorize: Arc<dyn Vectorize>) -> Self {
        Self {
            vectorize: Some(vectorize),
            ..self
        }
    }

    /// Merge and index segments as `merging` says, instead of as by default.
    pub fn merging_with(self, merging: Merging) -> Self {
        self.partition.merging_as(merging);
        Self { merging, ..self }
    }

    /// Build merges in turns among `builds`, shared with the other writers
    /// of the node, instead of among this writer's own.
    pub fn merging_among(self, builds: Arc<MergeBuilds>) -> Self {
        Self {
            merge_builds: builds,
            ..self
        }
    }

    /// Take requests to the store to be given up as `transfers` says, the
    /// store's own, instead of as by default.
    pub fn transferring(self, transfers: Transfers) -> Self {
        Self { transfers, ..self }
    }

    /// Tell how old a file is by `clock` when cleaning up
    /// ([`Self::clean`]), instead of by the machine's.
    pub fn timed_by(self, clock: Arc<dyn Clock>) -> Self {
        Self { clock, ..self }
    }

    /// Count in `lots_off` each replay that builds no lots, as nodes died
    /// building those of its backlog (DW-1052). The count goes with the
    /// process: the line logged is the sure sign, as the node may be killed
    /// before anything reads the count.
    pub fn counting_lots_off(self, lots_off: Arc<AtomicU64>) -> Self {
        Self { lots_off, ..self }
    }

    /// Once `stopped` is set, an open in lots builds no further lot and
    /// commits none: its node has shut down, and writes no checkpoint. A
    /// commit already on its way as it is set may still be made, as one of a
    /// flush may (DW-1052).
    pub fn opening_until(self, stopped: Arc<AtomicBool>) -> Self {
        Self { stopped, ..self }
    }

    /// Whether an open in lots may go on to write.
    fn open_wanted(&self) -> Result<()> {
        match self.stopped.load(Ordering::SeqCst) {
            true => Err(StorageError::Closed),
            false => Ok(()),
        }
    }

    /// Count in `loads` what this writer holds as it loads again, as it is
    /// restored.
    pub fn loading_into(self, loads: Arc<account::Loads>) -> Self {
        self.partition.loading_into(loads);
        self
    }

    /// Time this writer's background work into `timings`, shared with the
    /// other writers of the node, instead of into its own.
    pub fn measured_by(self, timings: Arc<Timings>) -> Self {
        Self { timings, ..self }
    }

    /// Time how long rows wait from when a flush of them falls due, at
    /// `rows` unflushed, to the checkpoint that takes them out of memory,
    /// and each spell at a backlog of `backlog` rows unflushed, from now
    /// on: as a node flushes and refuses writes. Zero times neither.
    pub fn flushing_due_at(self, rows: usize, backlog: usize) -> Self {
        let unflushed = self.partition.read(State::unflushed);
        self.lag.due_at(rows, backlog, unflushed);
        self
    }

    /// The waits this writer has open: see [`OpenWaits`].
    #[doc(hidden)]
    pub fn waits_open(&self) -> OpenWaits {
        self.lag.open()
    }

    /// Where this writer's background work is timed.
    pub fn timings(&self) -> &Arc<Timings> {
        &self.timings
    }

    /// The building lock, for `holder`, its wait and then its hold timed.
    async fn building(&self, holder: Holder) -> Building<'_> {
        let asked = Instant::now();
        if holder == Holder::Clean {
            self.cleans_asked.fetch_add(1, Ordering::SeqCst);
        }
        if holder == Holder::Flush {
            self.flushes_asked.fetch_add(1, Ordering::SeqCst);
        }
        let wanted = (holder != Holder::Clean).then(|| {
            let wanted = Wanting::new(&self.building_wanted);
            self.building_asked.notify_waiters();
            wanted
        });
        let guard = self.building.lock().await;
        drop(wanted);
        self.timed(Timed::BuildingWait(holder), asked.elapsed());
        Building {
            _guard: Some(guard),
            holder,
            since: Instant::now(),
            writer: self,
            timed: true,
        }
    }

    /// What has been committed since the last checkpoint, as a checkpoint
    /// that flushes it along takes it ([`State::taken`]), and the note
    /// that it is taken, made under the same lock.
    fn taken_noted(&self) -> (Snapshot, Taking<'_>) {
        self.partition.read(|state| {
            let snapshot = state.taken();
            let taking = self.lag.taking(snapshot.held());
            (snapshot, taking)
        })
    }

    /// Count `took` as `timed` of this writer's partition.
    fn timed(&self, timed: Timed, took: Duration) {
        self.timings.record(timed, &self.lease.key, took);
    }

    pub fn partition(&self) -> &Arc<Partition> {
        &self.partition
    }

    pub fn lease(&self) -> &Lease {
        &self.lease
    }

    pub fn author(&self) -> &Author {
        &self.author
    }

    /// Whether the writer can write no more: an attempt to commit failed,
    /// or was given up part way, so its outcome is unknown or the lease is
    /// lost; or, asked who is current before it answered with no commit, the
    /// coordinator said the partition is no longer its own (DW-1261).
    /// Anything else that fails leaves the writer as it was.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Whether a commit that panicked closed the writer, on its own task or
    /// off the async threads: never one that failed any other way.
    pub fn closed_by_panic(&self) -> bool {
        self.panicked.load(Ordering::SeqCst)
    }

    /// Whether this writer was opened over a partition whose files were
    /// lost, and has not yet restored it (see [`Self::open_lost`]).
    pub fn is_primary_lost(&self) -> bool {
        self.lost.load(Ordering::SeqCst)
    }

    /// Wait until nothing else is committing, unless the writer is closed.
    /// From then until the turn is given back the writer is known to be
    /// held, and for how long it may be: what is done in memory while it
    /// is, which takes about as long as the partition has rows, and every
    /// step the turn then waits on, each of which allows itself its bound
    /// first (see [`Turn::allow`]).
    async fn turn(&self) -> Result<Turn<'_>> {
        let guard = self.writing.lock().await;
        if self.is_closed() {
            return Err(StorageError::Closed);
        }
        let (taken, in_memory) = (
            Instant::now(),
            in_memory_within(self.partition.read(State::rows)),
        );
        *self.held.lock().expect("held lock") = Some(Holding {
            since: taken,
            allowed: in_memory,
            in_memory,
            before_cut: None,
            locking: false,
            queued: None,
            unheld: self.commit_within(),
        });
        Ok(Turn {
            _guard: guard,
            taken,
            held: self.held.clone(),
        })
    }

    /// Run one write attempt, closing the writer unless it runs to
    /// completion and succeeds.
    async fn attempt<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let mut attempt = Attempt {
            closed: &self.closed,
            panicked: &self.panicked,
            succeeded: false,
        };
        let done = work.await;
        match &done {
            Ok(_) => attempt.succeeded = true,
            Err(error) if matches!(error.root(), StorageError::Panicked(_)) => {
                self.panicked.store(true, Ordering::SeqCst);
            }
            Err(_) => {}
        }
        done
    }

    /// Commit `mutations` as one atomic step. A rejected mutation fails the
    /// whole batch and changes nothing.
    pub async fn commit(&self, mutations: Vec<Mutation>) -> Result<Receipt> {
        self.commit_group(vec![mutations])
            .await?
            .pop()
            .expect("one result per batch")
    }

    /// Commit several callers' batches as one log segment. Each batch is
    /// atomic on its own and sees the batches before it; a rejected batch is
    /// left out with its own error and does not affect the others. Every
    /// accepted batch becomes visible at the same position.
    ///
    /// A batch that needs a vector which cannot be made is rejected like
    /// any other, and the rest are resolved again without it.
    pub async fn commit_group(&self, batches: Vec<Vec<Mutation>>) -> Result<Vec<Result<Receipt>>> {
        self.commit_group_with(batches, Embedded::new()).await
    }

    /// The collections `mutations` would make, were they committed now:
    /// none for one that is there already exactly so, and none at all if
    /// the batch would be refused, since none of a batch that is refused
    /// joins the draft. A commit made meanwhile may change that, and the
    /// commit of these still decides what is made.
    pub fn creates(&self, mutations: &[Mutation]) -> Vec<vellev_core::Collection> {
        self.partition.read(|state| {
            let mut draft = Draft::new(state, self.writes());
            let _ = draft.batch(mutations);
            let (ops, _) = draft.finish();
            ops.into_iter()
                .filter_map(|op| match op {
                    Op::CreateCollection { schema, .. } => Some(*schema),
                    _ => None,
                })
                .collect()
        })
    }

    /// The texts `mutations` would leave to be embedded if they were
    /// committed now, with how each is embedded. A caller can make their
    /// vectors ahead of the commit and hand them to
    /// [`Self::commit_group_with`], rather than have the commit make them
    /// while every other write waits.
    pub fn wanted(&self, mutations: &[Mutation]) -> Vec<(Embedding, String)> {
        self.partition.wanted(mutations, self.writes())
    }

    /// [`State::cannot_be_made`] of a write made now.
    pub fn cannot_be_made(&self, mutations: &[Mutation]) -> Option<StorageError> {
        let format = self.writes();
        self.partition
            .read(|state| state.cannot_be_made(mutations, format))
    }

    /// [`State::replaced`] of a write made now.
    pub fn replaced(&self, mutations: &[Mutation]) -> Option<usize> {
        let format = self.writes();
        self.partition
            .read(|state| state.replaced(mutations, format))
    }

    /// [`State::foreseen`] of a write made now.
    pub fn foreseen(&self, mutations: &[Mutation]) -> (Vec<(Embedding, String)>, usize) {
        self.partition.foreseen(mutations, self.writes())
    }

    /// As [`Self::commit_group`], using `made` for any vector the commit
    /// needs that it holds: one is used only for the very text and way of
    /// embedding the commit itself arrives at, and only if the collection
    /// can hold it.
    pub async fn commit_group_with(
        &self,
        batches: Vec<Vec<Mutation>>,
        made: Embedded,
    ) -> Result<Vec<Result<Receipt>>> {
        let batches = batches.into_iter().map(Batch::from).collect();
        self.commit_batches(batches, made).await
    }

    /// As [`Self::commit_group_with`], for batches that may name the
    /// request they came in. A request this partition answered lately is
    /// answered again as it was and nothing of it is made, and so is a
    /// request that comes twice in one group, the second time. A request
    /// is answered by the commit that makes it, refuses it or finds it
    /// changes nothing, and is recorded with that commit, so that a writer
    /// which takes the partition over answers it alike. One that fails in
    /// a way that may pass, an embedding that could not be made, is not
    /// answered and may be tried again.
    ///
    /// Whatever fails a batch without the writer trying to commit, a
    /// refusal, a vector not made or a restore under way, is that batch's
    /// own result. A group that changes nothing and records no request
    /// makes no commit, so the coordinator is asked whether this writer is
    /// still the partition's before any of it is answered (DW-1261): where
    /// it is not, or the coordinator does not say, each such batch fails.
    ///
    /// An error for the whole group means the writer is closed:
    /// it was already, or the commit failed or was given up part way; or,
    /// with nothing tried, that the runtime is shutting down.
    ///
    /// The batches are resolved, their log encoded and the commit applied
    /// in memory with the writer held, each on a thread for work that takes
    /// a while, never one of the async ones, and the writer is allowed as
    /// long for it as so many mutations and bytes take. How many share one
    /// commit is for the caller to bound, as [`GroupCommitter`] does.
    ///
    /// [`GroupCommitter`]: crate::GroupCommitter
    pub async fn commit_batches(
        &self,
        batches: Vec<Batch>,
        made: Embedded,
    ) -> Result<Vec<Result<Receipt>>> {
        self.commit_batches_keeping(batches, made, Vec::new()).await
    }

    /// As [`Self::commit_batches`], keeping `kept` while this or any work it
    /// sends off holds the batches, what they come to or the file. A store's
    /// own work on the file, as its copy to local disk, can outlive the
    /// commit and does not keep it.
    pub(crate) async fn commit_batches_keeping(
        &self,
        batches: Vec<Batch>,
        made: Embedded,
        kept: Vec<Kept>,
    ) -> Result<Vec<Result<Receipt>>> {
        let kept = Arc::new(kept);
        self.not_lost()?;
        let turn = self.turn().await?;
        // Only with the turn held: before it, another caller of this writer
        // may yet be dropped while asking, and leave it set.
        self.asking.store(false, Ordering::SeqCst);
        if self.restoring.load(Ordering::SeqCst) {
            return Ok(batches
                .iter()
                .map(|_| Err(StorageError::Restoring))
                .collect());
        }
        let weight: Weight = batches.iter().map(Batch::weight).sum();
        turn.allow_in_memory(group_within(weight));
        let batches = Arc::new(batches);
        let receipt = |position, outcomes| Receipt {
            incarnation: self.partition.incarnation,
            position,
            outcomes,
        };
        // Each batch either answered already, or the first of its request
        // in the group, if it is not that first itself.
        let earlier: Vec<Earlier> = self.partition.read(|state| {
            batches
                .iter()
                .enumerate()
                .map(|(at, batch)| {
                    let Some(request) = batch.request else {
                        return Earlier::None;
                    };
                    if let Some((position, answer)) = state.answer(request) {
                        return Earlier::Answered(match answer {
                            Answer::Made(outcomes) => Ok(receipt(position, outcomes.clone())),
                            Answer::Refused(refusal) => Err(refusal.clone()),
                        });
                    }
                    match batches[..at]
                        .iter()
                        .position(|before| before.request == Some(request))
                    {
                        Some(first) => Earlier::InGroup(first),
                        None => Earlier::None,
                    }
                })
                .collect()
        });
        let mut unembedded: Vec<Option<(String, Unembedded)>> = vec![None; batches.len()];
        let mut made: Embedded = made
            .into_iter()
            .filter_map(|((embedding, text), vector)| {
                let vector = embedding.checked(vector).ok()?;
                Some(((embedding, text), vector))
            })
            .collect();
        let mut failed: HashMap<Embedding, Unembedded> = HashMap::new();
        // One format for the whole commit, drafted and logged alike, though
        // the cluster's rise meanwhile.
        let format = self.writes();
        let ((position, prev), outcomes, ops) = loop {
            let decided: Vec<bool> = unembedded
                .iter()
                .zip(&earlier)
                .map(|(unembedded, earlier)| {
                    unembedded.is_some() || !matches!(earlier, Earlier::None)
                })
                .collect();
            let (partition, batches) = (self.partition.clone(), batches.clone());
            let held = kept.clone();
            let resolved = turn.at_once(move || {
                // Freed before what holds them is let go.
                let (_held, batches) = (held, batches);
                partition.read(|state| {
                    let mut draft = Draft::new(state, format);
                    let outcomes: Vec<_> = batches
                        .iter()
                        .zip(decided)
                        .map(|(batch, decided)| match decided {
                            false => draft.batch(&batch.mutations),
                            true => draft.batch(&[]),
                        })
                        .collect();
                    (state.at(), outcomes, draft.finish())
                })
            });
            let (at, outcomes, (mut ops, wanted)) = resolved.await?;
            self.make(&turn, &wanted, &mut made, &mut failed).await;
            let unmade = |wanted: &&Wanted| failed.contains_key(&wanted.embedding);
            if !wanted.iter().any(|wanted| unmade(&wanted)) {
                for Wanted {
                    op,
                    embedding,
                    text,
                    ..
                } in wanted
                {
                    if let Op::Upsert { object, .. } = &mut ops[op] {
                        object.vector = made.get(&(embedding, text)).cloned();
                    }
                }
                break (at, outcomes, ops);
            }
            let rejected = |unembedded: &[Option<_>]| unembedded.iter().flatten().count();
            let before = rejected(&unembedded);
            for wanted in wanted.iter().filter(unmade) {
                let why = failed[&wanted.embedding].clone();
                unembedded[wanted.batch] = Some((wanted.embedding.model.clone(), why));
            }
            // A vector that cannot be made for no batch of its own is the
            // failure of every batch still undecided, and the next round
            // commits what the rest decided.
            if rejected(&unembedded) == before {
                let (model, reason) = failed
                    .iter()
                    .next()
                    .map(|(embedding, reason)| (embedding.model.clone(), reason.clone()))
                    .unwrap_or_default();
                unembedded
                    .iter_mut()
                    .zip(&earlier)
                    .filter(|(unembedded, earlier)| {
                        unembedded.is_none() && matches!(earlier, Earlier::None)
                    })
                    .for_each(|(unembedded, _)| {
                        *unembedded = Some((model.clone(), reason.clone()));
                    });
            }
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64);
        let at = self.partition.read(|state| state.stamp(now));
        // Every request whose fate this commit decides, made or refused,
        // even if it changed nothing, so that no later try makes it.
        let answered: Vec<Answered> = batches
            .iter()
            .zip(&outcomes)
            .zip(unembedded.iter().zip(&earlier))
            .filter_map(|((batch, outcomes), decided)| {
                let answer = match (outcomes, decided) {
                    (Ok(outcomes), (None, Earlier::None)) => Answer::Made(outcomes.clone()),
                    (Err(error), (None, Earlier::None)) => Answer::Refused(error.refusal()?),
                    _ => return None,
                };
                Some(Answered {
                    request: batch.request?,
                    at,
                    answer,
                })
            })
            .collect();
        // Nothing after this reads them: not held while the log is encoded
        // and applied, which each take a copy of their own.
        drop(batches);
        // The batches answered from the state as it is here, not from a
        // commit before this one. One failed for want of a vector is such
        // where the failure is lasting, and it is not one to be tried again.
        let drafted: Vec<bool> = unembedded
            .iter()
            .zip(&earlier)
            .map(|(unembedded, earlier)| {
                unembedded
                    .as_ref()
                    .is_none_or(|(_, why)| why.lasting.is_some())
                    && matches!(earlier, Earlier::None)
            })
            .collect();
        // Why they cannot be answered, where no commit is made to say.
        let mut unsure = None;
        let position = if ops.is_empty() && answered.is_empty() {
            // Answers already recorded are of commits made: a group of those
            // alone asks nothing.
            if drafted.contains(&true) {
                self.asking.store(true, Ordering::SeqCst);
                unsure = self.still_current(&turn).await.err();
                self.asking.store(false, Ordering::SeqCst);
            }
            position
        } else {
            self.attempt(async {
                let position = following(position)?;
                let key = Layout(&self.lease.key).log(position, &self.author);
                let resolved = turn.taken.elapsed();
                let held = kept.clone();
                let (log, frame) = turn
                    .at_once(move || {
                        let _held = held;
                        let log = LogSegment {
                            position,
                            prev,
                            ops,
                            answered,
                        };
                        let least = log.least_format();
                        stamped(Kind::Log, &log, least, format).map(|frame| (log, frame))
                    })
                    .await??;
                let (encoded, bytes) = (turn.taken.elapsed(), frame.len());
                let filed = Filed {
                    kind: CommitKind::Write,
                    key: &key,
                    frame,
                    position,
                };
                self.publish(&turn, filed, None, None).await?;
                let published = turn.taken.elapsed();
                // Applied to its end even if whoever waits here stops
                // waiting, which closes the writer: the commit is made.
                let (partition, applied) = (self.partition.clone(), key.clone());
                let lag = self.lag.clone();
                let wait = turn.lock_wait();
                #[cfg(test)]
                let hook = self.changing_hook.lock().expect("hook lock").clone();
                let held = kept.clone();
                turn.at_once(move || {
                    let (_held, log) = (held, log);
                    // Coded first, while readers may still read; the apply
                    // under the lock then only stores the codes.
                    let prepared = partition.read(|state| state.prepared(&log));
                    // Noted under the state's lock, as a checkpoint notes
                    // what it takes under it: so that no checkpoint comes
                    // between the rows applied and their note (review of
                    // #169). The partition's lock, then the lag's, always.
                    wait.begins();
                    partition.applying(|state| {
                        wait.over();
                        #[cfg(test)]
                        if let Some(Hook(hung)) = hook {
                            hung();
                        }
                        let made = state.apply_prepared(&applied, &log, prepared);
                        if made.is_ok() {
                            lag.applied(state.unflushed());
                        }
                        made
                    })
                })
                .await??;
                tracing::debug!(
                    partition = %self.lease.key,
                    ?position,
                    mutations = weight.rows,
                    bytes,
                    ?resolved,
                    encoding = ?encoded.saturating_sub(resolved),
                    publishing = ?published.saturating_sub(encoded),
                    applying = ?turn.taken.elapsed().saturating_sub(published),
                    "committed a group"
                );
                Ok(position)
            })
            .await?
        };
        let mut results: Vec<Result<Receipt>> = outcomes
            .into_iter()
            .zip(unembedded)
            .map(|(outcomes, unembedded)| match unembedded {
                Some((model, reason)) => Err(StorageError::unembedded(model, reason)),
                None => outcomes.map(|outcomes| receipt(position, outcomes)),
            })
            .collect();
        if let Some(unsure) = unsure {
            // Nothing was tried to be committed, so each batch has it for its
            // own: a refusal drawn from that state is no surer than an OK.
            let unsure = Arc::new(unsure);
            for (result, drafted) in results.iter_mut().zip(drafted) {
                if drafted {
                    *result = Err(told_unsure(&unsure));
                }
            }
        }
        for (at, earlier) in earlier.into_iter().enumerate() {
            results[at] = match earlier {
                Earlier::None => continue,
                Earlier::Answered(answer) => answer.map_err(StorageError::Refused),
                Earlier::InGroup(first) => told_again(&mut results[first]),
            };
        }
        Ok(results)
    }

    /// Make the vectors `wanted` that are not `made` yet, each way of
    /// embedding at the same time as the others, and note in `failed` why
    /// for each way that could not make all of its own. A way that has
    /// failed is not asked again.
    ///
    /// The writer is held meanwhile, so that no other write can change a
    /// text a vector is being made for.
    async fn make(
        &self,
        turn: &Turn<'_>,
        wanted: &[Wanted],
        made: &mut Embedded,
        failed: &mut HashMap<Embedding, Unembedded>,
    ) {
        let mut missing: HashMap<&Embedding, Vec<&String>> = HashMap::new();
        for Wanted {
            embedding, text, ..
        } in wanted
        {
            let known = failed.contains_key(embedding)
                || made.contains_key(&(embedding.clone(), text.clone()));
            let texts = missing.entry(embedding).or_default();
            if !known && !texts.contains(&text) {
                texts.push(text);
            }
        }
        if missing.values().any(|texts| !texts.is_empty()) {
            turn.allow(EMBEDDING_TIMEOUT);
        }
        let asked = missing
            .into_iter()
            .filter(|(_, texts)| !texts.is_empty())
            .map(|(embedding, texts)| async move {
                let texts: Vec<String> = texts.into_iter().cloned().collect();
                let vectors = self.vectors(embedding, texts.clone()).await;
                (embedding, vectors.map(|vectors| (texts, vectors)))
            });
        for (embedding, outcome) in join_all(asked).await {
            match outcome {
                Ok((texts, vectors)) => made.extend(
                    texts
                        .into_iter()
                        .zip(vectors)
                        .map(|(text, vector)| ((embedding.clone(), text), vector)),
                ),
                Err(why) => {
                    failed.insert(embedding.clone(), why);
                }
            }
        }
    }

    /// A vector the collection can hold for each of `texts`, or why not.
    /// A vector of another size than the collection's means the model is
    /// not the one it was made for; one that is not finite may be one
    /// text's misfortune.
    async fn vectors(
        &self,
        embedding: &Embedding,
        texts: Vec<String>,
    ) -> std::result::Result<Vec<Vec<f32>>, Unembedded> {
        let vectorize = self.vectorize.as_ref().ok_or_else(|| {
            Unembedded::for_good(ModelFault::Setup, "this writer has nothing to embed with")
        })?;
        let asked = texts.len();
        let vectors = tokio::time::timeout(EMBEDDING_TIMEOUT, vectorize.vectors(embedding, texts))
            .await
            .map_err(|_| {
                Unembedded::for_now(format!("no vectors within {EMBEDDING_TIMEOUT:?}"))
            })??;
        if vectors.len() != asked {
            return Err(Unembedded::for_now(format!(
                "{} vectors for {asked} texts",
                vectors.len()
            )));
        }
        vectors
            .into_iter()
            .map(|vector| {
                embedding.checked(vector).map_err(|error| match error {
                    ObjectError::VectorLength { .. } => {
                        Unembedded::for_good(ModelFault::Provider, error.to_string())
                    }
                    _ => Unembedded::for_now(error.to_string()),
                })
            })
            .collect()
    }

    /// Write a checkpoint: move the rows held in memory into a segment and
    /// commit a manifest, so recovery no longer needs the log before it.
    /// The segment is built from the partition as it is now and written
    /// while commits go on; the manifest then names the logs committed
    /// meanwhile, which are replayed over it. Returns the position the
    /// checkpoint was committed at, or the current one when nothing needed
    /// flushing or a checkpoint made meanwhile left nothing to do.
    pub async fn flush(&self) -> Result<LogPosition> {
        self.flush_giving_way(&|| false).await
    }

    /// As [`Self::flush`], giving way to a caller that wants no flush made
    /// any more, as once its hold on the tenant is lost: refused with
    /// [`StorageError::Closed`], with nothing committed and its rows left in
    /// memory and in the log. `given_up` is asked once this flush holds the
    /// building lock, before it builds, and again once nothing else can
    /// commit, before its own commit. Nothing stops a build under way, which
    /// runs to its end and is then thrown away.
    pub async fn flush_giving_way(
        &self,
        given_up: &(dyn Fn() -> bool + Sync),
    ) -> Result<LogPosition> {
        let mut building = self.building(Holder::Flush).await;
        self.flushing_held(&mut building, given_up, &Stopping::never(), None)
            .await
    }

    /// As [`Self::flush`], if it still holds `rows` rows unflushed once it
    /// has the building lock; `None` if not, and nothing done. What was
    /// counted before it may be what another flush has taken, not yet
    /// adopted: rows that flush is about to take out, and flushing what is
    /// left of them would make a small segment of a few.
    pub async fn flush_if_holding(&self, rows: usize) -> Result<Option<LogPosition>> {
        let mut building = self.building(Holder::Flush).await;
        if self.partition.read(State::unflushed) < rows {
            building.built_nothing();
            return Ok(None);
        }
        self.flushing_held(&mut building, &|| false, &Stopping::never(), None)
            .await
            .map(Some)
    }

    /// The building lock, if nothing holds it or queues for it this moment,
    /// to hold for as long as what is returned is kept. It never waits. For
    /// a node and its tests.
    #[doc(hidden)]
    pub fn building_if_free(self: &Arc<Self>) -> Option<BuildingHeld> {
        let guard = self.building.clone().try_lock_owned().ok()?;
        Some(BuildingHeld::new(self.clone(), guard))
    }

    /// Test hook: wait for the building lock, and hold it for as long as
    /// what is returned is kept.
    #[doc(hidden)]
    pub async fn building_when_free(self: &Arc<Self>) -> BuildingHeld {
        let guard = self.building.clone().lock_owned().await;
        BuildingHeld::new(self.clone(), guard)
    }

    /// What [`Self::flush`] does once it holds the building lock, as
    /// `building`: which built nothing if there is nothing to flush, or if it
    /// gives way at its first look at `given_up`. It gives up before its
    /// commit once `stopping` is stopped, and sets `adopted`, if given, as
    /// its checkpoint is adopted. It gives way to `given_up` as
    /// [`Self::flush_giving_way`] says.
    async fn flushing_held(
        &self,
        building: &mut Building<'_>,
        given_up: &(dyn Fn() -> bool + Sync),
        stopping: &Stopping,
        adopted: Option<&AtomicBool>,
    ) -> Result<LogPosition> {
        self.flushing_after(building, given_up, stopping, adopted, None)
            .await
    }

    /// As [`Self::flushing_held`], the commit naming too the files `earlier`
    /// has, which are kept from where its own are.
    async fn flushing_after(
        &self,
        building: &mut Building<'_>,
        given_up: &(dyn Fn() -> bool + Sync),
        stopping: &Stopping,
        adopted: Option<&AtomicBool>,
        earlier: Option<&mut Staged>,
    ) -> Result<LogPosition> {
        self.not_lost()?;
        if given_up() {
            building.built_nothing();
            return Err(StorageError::Closed);
        }
        // Noted under the lock it is taken under, so that no rows are
        // applied between: the rows it takes are exactly those it notes.
        let taken = self.partition.read(|state| {
            let snapshot = state.snapshot()?;
            let taking = self.lag.taking(snapshot.held());
            Some((snapshot, taking))
        });
        let Some((snapshot, taking)) = taken else {
            building.built_nothing();
            return Ok(self.partition.read(State::position));
        };
        let mut staged = self.staging();
        staged.recorded = true;
        let at = Some(HeldAt::Flush);
        let (snapshot, segment) = self.flushing(snapshot, &mut staged, stopping, at).await?;
        // Not committed, as when giving way below, it is freed off the
        // async threads, as a merge's is.
        let segment = FreedOff::new(segment);
        let turn = self.turn().await?;
        if given_up() {
            return Err(StorageError::Closed);
        }
        let position = following(self.partition.read(State::position))?;
        let key = Layout(&self.lease.key).manifest(position, &self.author);
        let manifest = self
            .partition
            .read(|state| state.flushed_manifest(position, &snapshot, segment.as_ref()))?;
        let frame = self.stamped(Kind::Manifest, &manifest, manifest.least_format())?;
        // Asked after the last upload, which may have taken long, and before
        // the files are kept: refused, they go.
        if earlier.is_some() {
            self.open_wanted()?;
        }
        staged.keep();
        if let Some(earlier) = earlier {
            earlier.keep();
        }
        // The memtable it keeps, made while readers may still read: with
        // the turn held, nothing is committed before it is adopted.
        let kept = self.partition.read(|state| state.kept(&snapshot));
        let filed = Filed {
            kind: CommitKind::Flush,
            key: &key,
            frame,
            position,
        };
        self.checkpoint(filed, turn, Some(taking), |state| {
            let segment = segment.into_inner();
            let discarded = state.flushed(&key, position, snapshot, segment, Some(kept));
            // Committed, as `adopt` runs only once it is: told before the
            // checkpoint frees what it took out, where a cut may yet fall.
            if let Some(adopted) = adopted {
                adopted.store(true, Ordering::SeqCst);
            }
            discarded
        })
        .await?;
        Ok(position)
    }

    /// Commit the checkpoint `frame` under `key` at `position` and adopt it
    /// in memory as `adopt` does, which is all a checkpoint does while the
    /// writer is held; then give the turn back and free what the checkpoint
    /// took out of memory, off the async threads. Once the commit is made
    /// nothing is left to fail: what `adopt` adopts was seen to be fit
    /// before the writer was held.
    ///
    /// `taking`, the memtable's rows the checkpoint takes out of memory, is
    /// timed as it is adopted: how long those rows waited once due, and
    /// the spell at the backlog it ends.
    async fn checkpoint(
        &self,
        filed: Filed<'_>,
        turn: Turn<'_>,
        taking: Option<Taking<'_>>,
        adopt: impl FnOnce(&mut State) -> Discarded,
    ) -> Result<()> {
        let position = filed.position;
        let committing = (filed.kind == CommitKind::Flush).then(Instant::now);
        let discarded = self
            .attempt(async {
                self.publish(&turn, filed, None, None).await?;
                let adopting = Instant::now();
                let wait = turn.lock_wait();
                #[cfg(test)]
                let hook = self.changing_hook.lock().expect("hook lock").clone();
                wait.begins();
                let mut adopted = self.partition.adopting(|state| {
                    wait.over();
                    #[cfg(test)]
                    if let Some(Hook(run)) = hook {
                        run();
                    }
                    adopt(state)
                });
                adopted.count_in(self.timings.freeing_counted());
                adopted.charge_to(&self.merge_builds);
                if let Some(taking) = taking {
                    let unflushed = self.partition.read(State::unflushed);
                    let (waited, capped) = taking.committed(unflushed);
                    if let Some(waited) = waited {
                        self.timed(Timed::FlushDue, waited);
                    }
                    if let Some(capped) = capped {
                        self.timed(Timed::Backlog, capped);
                    }
                }
                tracing::debug!(
                    partition = %self.lease.key,
                    ?position,
                    rows = self.partition.read(State::rows),
                    adopting = ?adopting.elapsed(),
                    held = ?turn.taken.elapsed(),
                    "adopted a checkpoint"
                );
                Ok(adopted)
            })
            .await?;
        if let Some(committing) = committing {
            self.record_flush_phase(FlushPhase::Commit, committing);
        }
        #[cfg(test)]
        let mut discarded = discarded;
        #[cfg(test)]
        {
            discarded.probe = self.discarded_probe.lock().expect("probe lock").take();
        }
        let gate = self.adopted_gate.lock().expect("gate lock").clone();
        if let Some(gate) = gate {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
        drop(turn);
        // The building lock is held here. All that a merge's commit took out
        // goes off on its own, the flushed rows with the segments: it takes
        // seconds to free, and whatever waits for that lock is not to wait
        // for it (see `Discarded`'s `drop`). What a plain flush took out is
        // gone by the time it ends, with no turn among the work to wait for.
        match discarded.replaced() {
            true => drop(discarded),
            false => at_once(move || discarded.free()).await?,
        }
        Ok(())
    }

    /// What a checkpoint does before the writer is held: copy the rows of
    /// `snapshot` out of memory, a part at a time so that commits are not
    /// held up while all of them are, and build, upload and load back the
    /// segment of them, if there are any, which is then seen to be fit to
    /// adopt. Its build, upload and load give up once `stopping` is stopped.
    /// Its build is held where a test holds builds at `held_at`, if given:
    /// a flush's, not a merge's or the curve commit's.
    async fn flushing(
        &self,
        mut snapshot: Snapshot,
        staged: &mut Staged,
        stopping: &Stopping,
        held_at: Option<HeldAt>,
    ) -> Result<(Snapshot, Option<Fit>)> {
        // Counted from here until the snapshot is adopted or dropped (M9):
        // every flush comes this way, a merge's flush-along among them.
        let reckoned = self
            .partition
            .read(|state| state.flush_reckoning(&snapshot, self.merging.clustered_above));
        snapshot.share = Some(FlushShare::new(&self.merge_builds, reckoned));
        let copying = Instant::now();
        while self
            .partition
            .read(|state| state.copy_rows(&mut snapshot, COPIED_AT_ONCE))
        {
            tokio::task::yield_now().await;
        }
        self.flush_phase(staged, FlushPhase::Copy, copying);
        let named_at = snapshot.position;
        let uploaded = self.uploaded(&mut snapshot, named_at, staged, stopping, held_at);
        let segment = match uploaded.await? {
            Some(prepared) => {
                #[cfg(test)]
                let prepared = {
                    let mut prepared = prepared;
                    prepared.built.parts.probe =
                        self.built_probe.lock().expect("probe lock").take();
                    prepared
                };
                let prepared = FreedOff::new(prepared);
                Some(
                    self.fit(prepared, &snapshot.catalog, Some(stopping))
                        .await?,
                )
            }
            None => None,
        };
        Ok((snapshot, segment))
    }

    /// Put the partition back as it stood when `head`, committed at
    /// `position`, was its head; with none, as it was before anything was
    /// committed.
    /// Nothing is rewound: the state then becomes a checkpoint after the
    /// partition's position and the target's both, of the segments it had
    /// and the rows it held in memory, written as one segment. Every state
    /// before stays as restorable as it was, and the requests answered
    /// lately stay answered. Writes are refused while it runs, so that none
    /// is answered only to be undone. Returns the checkpoint's position.
    ///
    /// It holds the building lock throughout, as cleaning up does, so the
    /// target's files are not deleted while it is read, and the segment,
    /// named at the position the checkpoint is committed at, stays until
    /// committed.
    pub async fn restore(
        &self,
        head: Option<&ManifestRef>,
        position: LogPosition,
    ) -> Result<LogPosition> {
        // A restore is always a recorded one, so that the coordinator
        // counts it: none goes back with its content's identity unchanged.
        let restore = Restore {
            request: vellev_core::RequestId::generate(),
            asked: [0; 32],
            from: position,
            from_at: self.clock.now(),
        };
        self.restore_recorded(head, restore, None).await
    }

    /// As [`Self::restore`] to `head` at `restore.from`, recording `restore`
    /// with the commit that makes it, so that the coordinator answers its
    /// request as it was from then on; and, `adopting`, making the tenant
    /// of that lineage with it, as the coordinator was told it would, or
    /// not committing at all.
    pub async fn restore_recorded(
        &self,
        head: Option<&ManifestRef>,
        restore: Restore,
        adopting: Option<Lineage>,
    ) -> Result<LogPosition> {
        let to = Some((head, restore.from));
        self.put_back(to, LogPosition(0), Some(restore), adopting)
            .await
    }

    /// Commit a checkpoint of the partition as it is, with nothing to
    /// replay, at a position past `floor`, recording `restore` with it
    /// (DW-1139). Nothing the partition holds changes: what it is put back
    /// to is read with writes already refused. Returns the position the
    /// commit was made at.
    pub async fn checkpoint_past(
        &self,
        floor: LogPosition,
        restore: Restore,
    ) -> Result<LogPosition> {
        self.put_back(None, floor, Some(restore), None).await
    }

    async fn put_back(
        &self,
        // None for the partition as it is.
        to: Option<(Option<&ManifestRef>, LogPosition)>,
        floor: LogPosition,
        restore: Option<Restore>,
        adopting: Option<Lineage>,
    ) -> Result<LogPosition> {
        self.not_lost()?;
        let _restoring = Restoring::begun(self).await;
        self.abreast().await?;
        let (position, head) = match to {
            Some((head, position)) => (position, head.cloned()),
            None => {
                let (position, head) = self.partition.read(State::at);
                (position, head.map(ManifestRef))
            }
        };
        let at = Committed {
            generation: self.lease.generation,
            incarnation: self.partition.incarnation,
            log_position: position,
            manifest: head,
            epoch: Default::default(),
        };
        let loading = Loading {
            held: Some(self.partition.held()),
            reloading: None,
        };
        // Not yet a copy of anyone's, so counted by the one it is for.
        let key = self.lease.key.clone();
        let blobs = self.partition.blobs.clone();
        let target = self
            .partition
            .counted(|| {
                let loading = loading.taken();
                Box::pin(Partition::load_reusing(key, blobs, &at, loading))
            })
            .await?;
        let mut held = target.held();
        let mut staged = self.staging();
        // With writes refused and the building lock held nothing commits,
        // so the position the partition is at is the one it will be
        // restored from, and all but the commit is done before the writer
        // is held. The segment is named at the position the restore
        // commits, past the latest checkpoint: at that checkpoint's own, it
        // would be a young file there, and a clean would walk past it to
        // the checkpoint before, which an earlier clean may have deleted.
        let current = self.partition.read(State::position);
        let restored = following(current.max(position).max(floor))?;
        let segment = match target.read(State::snapshot) {
            Some(mut snapshot) => {
                target.read(|state| state.copy_rows(&mut snapshot, usize::MAX));
                match self
                    .uploaded(
                        &mut snapshot,
                        restored,
                        &mut staged,
                        &Stopping::never(),
                        None,
                    )
                    .await?
                {
                    Some(prepared) => {
                        let (meta, loaded) = self.loaded(FreedOff::new(prepared), None).await?;
                        held.insert(meta.key.clone(), loaded);
                        Some(meta)
                    }
                    None => None,
                }
            }
            None => None,
        };
        let key = Layout(&self.lease.key).manifest(restored, &self.author);
        let manifest = self.partition.read(|current| {
            target.read(|target| current.restored_manifest(restored, target, segment))
        });
        let frame = self.stamped(Kind::Manifest, &manifest, manifest.least_format())?;
        let state = self
            .partition
            .counted(|| {
                let (manifest, held) = (account::taken(manifest), account::taken(held));
                Box::pin(target.restore(&key, manifest, held, None))
            })
            .await?;
        let turn = self.turn().await?;
        // Were the partition anywhere else, what was made above would put
        // back over commits it never saw; nothing is committed, and the
        // segment uploaded for it is deleted.
        if self.partition.read(State::position) != current {
            return Err(StorageError::Diverged {
                head: self.partition.read(State::at).1,
            });
        }
        staged.keep();
        let replaced = self
            .attempt(async {
                let filed = Filed {
                    kind: CommitKind::Restore,
                    key: &key,
                    frame,
                    position: restored,
                };
                let committed = self.publish(&turn, filed, restore, adopting).await?;
                // What the coordinator counted with this very commit.
                let state = state.with_epoch(committed.epoch);
                let wait = turn.lock_wait();
                #[cfg(test)]
                let hook = self.changing_hook.lock().expect("hook lock").clone();
                wait.begins();
                let replaced = self.partition.changing(|now| {
                    wait.over();
                    #[cfg(test)]
                    if let Some(Hook(run)) = hook {
                        run();
                    }
                    std::mem::replace(now, state)
                });
                self.epoch.fetch_add(1, Ordering::SeqCst);
                self.lag.put_back(self.partition.read(State::unflushed));
                Ok(replaced)
            })
            .await?;
        drop(turn);
        blocking(move || drop((replaced, target))).await?;
        Ok(restored)
    }

    /// Make ready to put the partition back as `source` holds it at `head`,
    /// at `restore.from`, from files that were in another store: a backup
    /// of this tenant or of the one it is to become, `adopting`. `source`
    /// answers by the keys the files had there, and nothing is written to
    /// it. The restore is made by [`RestoreFrom::commit`].
    ///
    /// Nothing is brought in under the key it had (DW-680): every segment,
    /// index and vectors file is copied into this partition's store under
    /// a key drawn for this restore, and the logs and checkpoint of the
    /// source's head are read into memory and never put. The state is
    /// loaded from those copies alone, read back from the store, as a node
    /// with nothing would load it, two segments at a time; but for a
    /// segment the live state holds, which is taken as it is for the copy
    /// of a source's segment once that copy is proved to be the very file
    /// the live state was loaded from (see [`Self::reused`]). A copy is
    /// never trusted unread: each is read back whole, to be decoded or to
    /// be proved.
    ///
    /// The copies are named at the position of the checkpoint the restore
    /// is to commit, past where the partition and the source are: never at
    /// the source's, which would put young files below what a clean has
    /// let go, and never at the partition's, which may be its latest
    /// checkpoint's own. A file young at a position has a clean keep the
    /// checkpoints from one before it on, and from one before the latest
    /// the walk would reach a checkpoint an earlier clean deleted.
    ///
    /// Writes are refused, and the building lock held, from the start
    /// until the restore is committed or fails. Dropped, the value made
    /// gives both up and deletes the copies.
    pub async fn restore_from<'a>(
        &'a self,
        source: Arc<dyn Blobs>,
        head: Option<&ManifestRef>,
        restore: Restore,
        adopting: Option<Lineage>,
        held: &dyn Held,
    ) -> Result<RestoreFrom<'a>> {
        let restoring = Restoring::begun(self).await;
        self.abreast().await?;
        // With writes refused and the building lock held nothing commits
        // and no checkpoint is made, so the copies, named at the position
        // of the checkpoint to be committed, lie past the latest one until
        // the restore is committed, as every upload not yet published does.
        let (current, rested_on) = self.partition.read(|state| {
            let rested_on = state.checkpoint().map(str::to_string);
            (state.position(), rested_on)
        });
        let restored = following(current.max(restore.from))?;
        let key = self.lease.key.clone();
        let at = Committed {
            generation: self.lease.generation,
            incarnation: self.partition.incarnation,
            log_position: restore.from,
            manifest: head.cloned(),
            epoch: Default::default(),
        };
        self.still(held)?;
        let chain = Partition::empty(key.clone(), source.clone(), self.partition.incarnation);
        let Tail { checkpoint, logs } = chain
            .tail(&at, LogPosition::default(), None, |_| {}, None)
            .await?
            .ok_or_else(|| {
                let reason = format!(
                    "the source's history at {:?} reaches neither a checkpoint nor the start",
                    restore.from
                );
                StorageError::corrupt(&Layout(&key).prefix(), reason)
            })?;
        let mut memory = HashMap::new();
        let mut sourced = HashSet::new();
        for (key, log) in &logs {
            memory.insert(key.clone(), encode(Kind::Log, log)?);
            sourced.insert(key.clone());
        }
        let mut staged = self.staging();
        let mut put = HashSet::new();
        let mut reused = HashMap::new();
        if let Some((checkpoint_key, manifest)) = checkpoint {
            sourced.insert(checkpoint_key.clone());
            sourced.extend(listed_by(&manifest).map(str::to_string));
            // The logs it replays are read with it, by the keys they had.
            for log in &manifest.replay {
                self.still(held)?;
                memory.insert(log.clone(), chain.fetch(log).await?);
            }
            let copies: Vec<(SegmentMeta, Names)> = manifest
                .segments
                .iter()
                .map(|meta| (meta.clone(), self.named(restored, "-restored")))
                .collect();
            for (meta, names) in &copies {
                let named = [
                    meta.vectors.as_ref().map(|_| &names.vectors),
                    meta.index.as_ref().map(|_| &names.index),
                    Some(&names.segment),
                ];
                staged.keys.extend(named.into_iter().flatten().cloned());
            }
            use futures::{StreamExt, TryStreamExt};
            let indexing = Mutex::new(());
            // Writes are refused and the building lock held, so the live
            // state holds just these until the restore is done.
            let donors: HashMap<String, Donor> = self.partition.read(|state| {
                let held = state.loaded_with_vectors();
                held.map(|(key, vectors, loaded)| {
                    let vectors = vectors.map(str::to_string);
                    (key.to_string(), Donor { vectors, loaded })
                })
                .collect()
            });
            let copied: Vec<Copied> = futures::stream::iter(copies)
                .map(|(meta, names)| {
                    let donor = donors.get(&meta.key).cloned();
                    self.copied(&*source, meta, names, donor, &indexing, held)
                })
                .buffered(SEGMENTS_COPIED_AT_ONCE)
                .try_collect()
                .await?;
            drop(donors);
            let segments = copied.len();
            let mut fresh = HashMap::new();
            let mut dropped = HashSet::new();
            for copied in copied {
                put.extend(copied.files.iter().map(|(_, to)| to.clone()));
                fresh.extend(copied.files);
                dropped.extend(copied.unused);
                reused.extend(copied.reused);
            }
            tracing::info!(
                partition = ?self.lease.key,
                segments,
                taken_as_held = reused.len(),
                decoded = segments - reused.len(),
                "a restore from another store copied the source's segments"
            );
            let loading = loading(&checkpoint_key, manifest, &fresh, &dropped)?;
            memory.insert(checkpoint_key, encode(Kind::Manifest, &loading)?);
        }
        // The state is loaded from the copies alone, read back from the
        // store and summed, as a node with nothing would read them: the
        // one check that each came out whole. A segment taken as the live
        // state holds it had its copy read back and proved already.
        let overlay = Overlay {
            memory,
            put: put.clone(),
            primary: self.partition.blobs.clone(),
        };
        let loading = Loading {
            held: Some(reused),
            reloading: Some(held),
        };
        let target = self
            .partition
            .counted(|| {
                let (blobs, loading) = (Arc::new(overlay), loading.taken());
                Box::pin(Partition::load_reusing(key, blobs, &at, loading))
            })
            .await?;
        Ok(RestoreFrom {
            writer: self,
            _restoring: restoring,
            staged,
            target,
            put,
            source: sourced,
            rested_on,
            current,
            restored,
            restore,
            adopting,
        })
    }

    /// `Unheld` unless `held` still is.
    fn still(&self, held: &dyn Held) -> Result<()> {
        match held.still() {
            true => Ok(()),
            false => Err(StorageError::Unheld(self.lease.key.tenant.clone())),
        }
    }

    /// Copy the segment `meta` names in `source`, with its vectors and its
    /// index, under `names`: the vectors and the segment a part at a time,
    /// the segment last, as an upload puts it, and the index, read whole
    /// and given the copy's key, one at a time of all a restore copies, by
    /// `indexing`. An index that cannot be read as one, that the source
    /// gives as damaged, or that indexes another segment, is passed over,
    /// as every load of the source passed it over; one the source cannot
    /// give fails the copy, as any file it cannot give does. A whole one
    /// stamped newer than this release reads, or the index of this segment
    /// stamped newer than this writer writes, fails it too. A backup gives
    /// an index it does not list as damaged, so that one is passed over. A
    /// segment whose index is passed over has none in the copy.
    ///
    /// The segment the live state holds under the key the source's had,
    /// `donor`, is taken for the copy if the copy is proved to be that
    /// very file (see [`Self::reused`]).
    async fn copied(
        &self,
        source: &dyn Blobs,
        meta: SegmentMeta,
        names: Names,
        donor: Option<Donor>,
        indexing: &Mutex<()>,
        held: &dyn Held,
    ) -> Result<Copied> {
        let blobs = &self.partition.blobs;
        let mut files = Vec::new();
        let mut unused = None;
        let mut sent = Vec::new();
        if let Some(vectors) = meta.vectors.clone() {
            self.still(held)?;
            let (came, stamp) = self.put_copy(source, &vectors, &names.vectors).await?;
            sent.push((Kind::Vectors, names.vectors.clone(), came));
            self.copy_stamped(&vectors, stamp)?;
            files.push((vectors, names.vectors.clone()));
        }
        if let Some(index) = meta.index {
            self.still(held)?;
            let _one = indexing.lock().await;
            let read = match source.get(&index).await {
                // What was shipped is summed as it is read, so that a
                // damaged file is said here.
                Err(error) if !matches!(error, StorageError::Corrupt { .. }) => return Err(error),
                read => read,
            };
            // The stamp is acted on only once decoding has seen the file
            // to be whole: a damaged one that reads as newer is as
            // unreadable as any other. A segment or its vectors damaged so
            // fail the restore whatever their stamp says.
            let stamp = read.as_deref().ok().and_then(crate::format::stamp);
            match read.and_then(|frame| rekeyed_index(&index, &frame, &meta.key, &names.segment)) {
                Ok(rekeyed) => {
                    self.copy_stamped(&index, stamp)?;
                    blobs.put(&names.index, rekeyed).await?;
                    files.push((index, names.index));
                }
                Err(error) => {
                    // Whole, and written by a release newer than this one.
                    if matches!(error, StorageError::UnsupportedVersion { .. }) {
                        self.copy_stamped(&index, stamp)?;
                    }
                    tracing::warn!(key = index, %error, "a segment's index file is not copied");
                    unused = Some(index);
                }
            }
        }
        self.still(held)?;
        let (came, stamp) = self.put_copy(source, &meta.key, &names.segment).await?;
        sent.push((Kind::Segment, names.segment.clone(), came));
        self.copy_stamped(&meta.key, stamp)?;
        let copied_index = files
            .iter()
            .find(|(_, to)| to.ends_with(".index"))
            .map(|(_, to)| to.clone());
        let linked = meta.vectors.clone().zip(Some(names.vectors));
        // Nor is the live state's file the source's where the source reads
        // something else under its key.
        let written = std::iter::once(&meta.key)
            .chain(meta.vectors.as_ref())
            .all(|key| source.as_written(key));
        let reused = match donor {
            Some(donor) if written && donor.vectors == meta.vectors => {
                let reused = self.reused(donor, &sent, linked, held).await?;
                reused.map(|loaded| {
                    let index_key = copied_index;
                    (
                        names.segment.clone(),
                        Loaded {
                            index_key,
                            ..loaded
                        },
                    )
                })
            }
            _ => None,
        };
        files.push((meta.key, names.segment));
        Ok(Copied {
            files,
            unused,
            reused,
        })
    }

    /// Refuse a copy of the source's file `key`, stamped as format
    /// `version`, that is newer than this writer writes: a copy keeps the
    /// stamp it came with, and one newer than the cluster writes is one the
    /// release before, which the cluster's format still lets roll back to,
    /// cannot read. The copy already put is staged, so it is cleaned up.
    /// A stamp that cannot be read is left to the load, which reads every
    /// copy and fails the restore on one that is not whole.
    fn copy_stamped(&self, key: &str, version: Option<u16>) -> Result<()> {
        let writes = self.writes();
        let Some(version) = version.filter(|version| *version > writes) else {
            return Ok(());
        };
        let remedy = match version <= FORMAT_VERSION {
            true => format!(
                "If a newer node wrote it, let every node write format {version} \
                 (VELLEV_MAX_FORMAT={version}) first"
            ),
            false => format!(
                "This release reads formats up to {FORMAT_VERSION}: restore with the release \
                 that wrote it"
            ),
        };
        // An index is here only once its checksum has held.
        let damaged = match key.ends_with(".index") {
            true => "",
            false => ". If none did, the file is damaged",
        };
        Err(StorageError::InvalidMutation(format!(
            "{key} is stamped as file format {version}, and this cluster writes format \
             {writes}: a restore from it would leave files the release before cannot read. \
             {remedy}{damaged}"
        )))
    }

    /// Put the file under `from` in `source` into the partition's store
    /// under `to`, a part at a time; what it came to as the source sent it,
    /// and the format its frame is stamped as, if it is long enough to say.
    async fn put_copy(
        &self,
        source: &dyn Blobs,
        from: &str,
        to: &str,
    ) -> Result<(Came, Option<u16>)> {
        use futures::{StreamExt, TryStreamExt};
        let coming = std::sync::Mutex::new((Coming::default(), Vec::new()));
        let parts = source.parts(from).map_ok(|part| {
            let (came, head) = &mut *coming.lock().expect("coming");
            came.update(&part);
            let wanted = crate::format::STAMPED_WITHIN.saturating_sub(head.len());
            head.extend_from_slice(&part[..wanted.min(part.len())]);
            part
        });
        self.partition.blobs.put_parts(to, parts.boxed()).await?;
        let (came, head) = coming.into_inner().expect("coming");
        Ok((came.came(), crate::format::stamp(&head)))
    }

    /// The segment the live state holds, `donor`, if the copies a restore
    /// made of the source's segment of the same key, and of its vectors of
    /// the same key, are proved to be the very files the live state was
    /// loaded from; none, for the copy to be decoded, if they are not.
    ///
    /// Each copy, `sent` with its kind and what the source sent of it, is
    /// read back from the store a part at a time, kept nowhere, and must be
    /// one whole frame of its kind and come to just what the source sent.
    /// That proves the copy is what the source sent: its frame alone
    /// proves only that it is whole, and what the source sent may itself
    /// be damaged. The source's file is the live state's because the key
    /// is the same and a key is written once (K1), and the live state's
    /// was summed when it was loaded. A copy that cannot be read back is
    /// not proved; it is decoded, which reads it again, and fails the
    /// restore if it is not whole.
    ///
    /// The vectors the donor holds may be read in place from its copy on
    /// local disk, under the key it had. Its column is taken only once the
    /// store gives that copy to the new key too, `linked` (see
    /// [`Blobs::link_local`]), or has no copy read in place at all: never
    /// is a file read in place under a key the state does not name.
    async fn reused(
        &self,
        donor: Donor,
        sent: &[(Kind, String, Came)],
        linked: Option<(String, String)>,
        held: &dyn Held,
    ) -> Result<Option<Loaded>> {
        for (kind, key, came) in sent {
            self.still(held)?;
            match self.streamed_back(key, *kind).await {
                Ok(back) if back == *came => {}
                Ok(_) => {
                    tracing::warn!(key, "a copy read back is not what the source sent");
                    return Ok(None);
                }
                Err(error) => {
                    tracing::warn!(key, %error, "a copy read back is not proved whole");
                    return Ok(None);
                }
            }
        }
        if let Some((from, to)) = linked {
            self.still(held)?;
            match self.partition.blobs.link_local(&from, &to).await? {
                Linked::Linked(_) | Linked::Unmapped => {}
                Linked::Unlinked => return Ok(None),
            }
        }
        Ok(Some(donor.loaded))
    }

    /// What the file under `key` in the partition's store comes to, read
    /// back a part at a time and kept nowhere, if it is one whole frame of
    /// `kind`.
    async fn streamed_back(&self, key: &str, kind: Kind) -> Result<Came> {
        use futures::TryStreamExt;
        let mut framed = Framed::default();
        let mut parts = self.partition.blobs.parts(key);
        while let Some(part) = parts.try_next().await? {
            framed.update(&part);
        }
        framed.came(key, kind)
    }

    /// See that the partition is committed just where this writer has it,
    /// and under its lease, as it is for the one writer of a lease still
    /// current.
    ///
    /// A writer is left behind in two ways. Its lease is taken by another
    /// node, which the coordinator fences: every commit of the old
    /// generation is refused. Or a second writer is opened on the very
    /// lease it holds, which no generation tells apart; a node opens one
    /// writer for each lease it takes, so only something that opens two on
    /// one lease, as a test or a tool might, makes that happen, and then
    /// each commit is refused unless it follows what is committed (see
    /// [`Commit`]). Either way the coordinator refuses the commit, and
    /// this is not what keeps a writer left behind from committing. It
    /// tells one so before it has built and uploaded a restore's segment
    /// for nothing, with its writer left open; and it is what cleaning up,
    /// which commits nothing, goes by (see [`Self::current`]).
    async fn abreast(&self) -> Result<()> {
        let (position, head) = self.partition.read(State::at);
        let committed = self.asked_committed().await?;
        let here = committed.is_some_and(|committed| {
            let at = committed.manifest.as_ref().map(|head| head.0.as_str());
            committed.generation == self.lease.generation
                && committed.log_position == position
                && at == head.as_deref()
        });
        match here {
            true => Ok(()),
            false => Err(StorageError::Diverged { head }),
        }
    }

    /// What the coordinator says is committed, asked once and waited for as
    /// long as one try to commit is.
    async fn asked_committed(&self) -> Result<Option<Committed>> {
        let within = self.commit_within();
        let asked = self.coordinator.committed(&self.lease.key);
        let committed = tokio::time::timeout(within, asked).await.map_err(|_| {
            let reason = format!("the coordinator did not say what is committed within {within:?}");
            CoordinatorError::backend(std::io::Error::new(std::io::ErrorKind::TimedOut, reason))
        })??;
        Ok(committed)
    }

    /// Whether the group under way, or the one last given up, was asking
    /// who is current: such a group makes no commit (DW-1261).
    pub(crate) fn only_asking(&self) -> bool {
        self.asking.load(Ordering::SeqCst)
    }

    /// Ask whether this writer is still the partition's, for a caller about
    /// to refuse a write for good from what the writer holds. The
    /// wait for the turn and the asking share one limit, that of the asking:
    /// past it the caller is told to try again, and the writer stays open.
    pub async fn confirm_current(&self) -> Result<()> {
        let waits = (1..COMMIT_ATTEMPTS)
            .map(|tries| COMMIT_RETRY_DELAY * tries)
            .sum::<Duration>();
        let within = self.commit_within() * COMMIT_ATTEMPTS + waits;
        let asking = async {
            let turn = self.turn().await?;
            self.still_current(&turn).await?;
            Ok::<_, StorageError>(())
        };
        tokio::time::timeout(within, asking).await.map_err(|_| {
            let reason =
                format!("it was not learned within {within:?} whether this writer is current");
            CoordinatorError::backend(std::io::Error::new(std::io::ErrorKind::TimedOut, reason))
        })?
    }

    /// See that this writer is still the partition's before it answers from
    /// its own state with no commit to be refused (DW-1261): nothing else
    /// would tell it that it was overtaken. Asked as often, and waited for
    /// as long, as a commit is.
    ///
    /// The turn is held, so that no commit of this writer's own lands
    /// between what it holds and what the coordinator is asked.
    ///
    /// Told the writer is no longer the partition's, it is closed. Told
    /// nothing, it stays open: nothing was tried.
    async fn still_current(&self, turn: &Turn<'_>) -> Result<()> {
        let waits = (1..COMMIT_ATTEMPTS)
            .map(|tries| COMMIT_RETRY_DELAY * tries)
            .sum::<Duration>();
        turn.allow(self.commit_within() * COMMIT_ATTEMPTS + waits);
        let mut tries = 1;
        let committed = loop {
            match self.asked_committed().await {
                Err(StorageError::Coordinator(error))
                    if error.is_retryable() && tries < COMMIT_ATTEMPTS =>
                {
                    tokio::time::sleep(COMMIT_RETRY_DELAY * tries).await;
                    tries += 1;
                }
                asked => break asked?,
            }
        };
        let (position, head) = self.partition.read(State::at);
        let left_behind = match committed {
            None => CoordinatorError::UnknownPartition(self.lease.key.clone()).into(),
            Some(committed) if committed.generation != self.lease.generation => {
                CoordinatorError::Fenced {
                    key: self.lease.key.clone(),
                    held: self.lease.generation,
                    current: committed.generation,
                }
                .into()
            }
            Some(committed)
                if committed.log_position != position
                    || committed.manifest.as_ref().map(|head| head.0.as_str())
                        != head.as_deref() =>
            {
                StorageError::Diverged { head }
            }
            Some(_) => return Ok(()),
        };
        self.closed.store(true, Ordering::SeqCst);
        Err(left_behind)
    }

    /// Build and upload a segment of the rows taken out of `snapshot` and
    /// its tombstones, its files named at `named_at`; none if it has
    /// neither. Given up, a failure, once `stopping` is stopped: asked as
    /// the rows are indexed, and before and while each file goes up. Its
    /// build is held at `held_at`, if a test holds builds there.
    async fn uploaded(
        &self,
        snapshot: &mut Snapshot,
        named_at: LogPosition,
        staged: &mut Staged,
        stopping: &Stopping,
        held_at: Option<HeldAt>,
    ) -> Result<Option<Prepared>> {
        if snapshot.rows.is_empty() && snapshot.tombstones.is_empty() {
            return Ok(None);
        }
        let names = self.named(named_at, "");
        let rows = std::mem::take(&mut snapshot.rows);
        let vectors = snapshot.gathered();
        let above = self.merging.clustered_above;
        let tombstones = snapshot.tombstones.len();
        let shape = Shape::of_gathered(&snapshot.catalog, &rows, &vectors, tombstones, above);
        let file = SegmentFile {
            position: snapshot.position,
            rows,
            tombstones: snapshot.tombstones.clone(),
        };
        let stopped = || StorageError::Background(format!("the build at {named_at:?} was stopped"));
        let rows = move |_: &Stopping, _: Option<&MergeBuild>, _: OnPool<'_>| {
            Ok(Some((file, Some(vectors), ())))
        };
        let catalog = snapshot.catalog.clone();
        // The build holds its share too, so that one no longer awaited is
        // counted until it ends.
        let share = snapshot.share.clone();
        let rows = move |stopping: &Stopping, build: Option<&MergeBuild>, on: OnPool<'_>| {
            rows(stopping, build, on)
                .map(|made| made.map(|(file, vectors, ())| (file, vectors, share)))
        };
        let building = Instant::now();
        let built = self.built_stopping(rows, catalog, stopping, None, held_at);
        let built = built.await?;
        let Some((built, _share)) = built else {
            return Err(stopped());
        };
        let share = snapshot.share.clone();
        let prepared = self.prepared(names.meta(shape), built, None, share, stopping);
        let Some(prepared) = prepared.await? else {
            return Err(stopped());
        };
        let prepared = prepared.into_inner();
        self.flush_phase(staged, FlushPhase::Build, building);
        staged.flushing = snapshot.share.clone();
        let uploading = Instant::now();
        let uploaded = self
            .upload_stopping(&prepared, staged, stopping, None)
            .await;
        // Each upload under way holds its own: once they are waited for,
        // the snapshot's is the flush's.
        staged.flushing = None;
        if !uploaded? {
            return Err(stopped());
        }
        self.flush_phase(staged, FlushPhase::Upload, uploading);
        Ok(Some(prepared))
    }

    /// The files this writer uploads for a commit it has yet to attempt,
    /// none so far.
    fn staging(&self) -> Staged {
        Staged {
            blobs: self.partition.blobs.clone(),
            keys: Vec::new(),
            putting: Vec::new(),
            carrying: None,
            flushing: None,
            recorded: false,
            again_if_cut_short: false,
            cut_short: false,
        }
    }

    /// Names for the files of a segment at `position`, apart from those of
    /// any other build there, each ending in `marker`. That is at or past
    /// the latest checkpoint: a flush's or a merge's at the position of the
    /// partition it was built from, a restore's at the position it commits.
    fn named(&self, position: LogPosition, marker: &str) -> Names {
        self.named_drawing(position, marker, uuid::Uuid::new_v4().as_u64_pair().0)
    }

    /// As [`Self::named`], with `nonce` as drawn: so that what a writer
    /// names its files is pinned to [`Layout::nonced`], whatever it draws.
    fn named_drawing(&self, position: LogPosition, marker: &str, nonce: u64) -> Names {
        let layout = Layout(&self.lease.key);
        let named = |kind| layout.nonced(kind, position, &self.author, nonce, marker);
        Names {
            segment: named("segment"),
            index: named("index"),
            vectors: named("vectors"),
        }
    }

    /// Index the segment of the rows `rows` comes to, their vectors gathered
    /// or, without, still in the rows, to be taken from them into their
    /// column; then encode both, sealing the gathered frame, off the async
    /// threads and out of the state's lock, before anything is written, so
    /// that neither readers nor commits wait while a large segment is
    /// indexed. With what else `rows` says, giving up, `None`, if it comes
    /// to none, or once `stopping` is stopped: asked as the rows are
    /// indexed, and before and after they are encoded. `rows` is the work's
    /// first step, in the same turn off the async threads, with no lock
    /// held: a merge gathers there, where nothing waits on it. A merge's
    /// `build` is held by the work until it ends, whoever stops waiting for
    /// it. The work is held at `held_at`, if a test holds builds there.
    async fn built_stopping<T: Send + 'static>(
        &self,
        rows: impl FnOnce(&Stopping, Option<&MergeBuild>, OnPool<'_>) -> RowsToBuild<T> + Send + 'static,
        catalog: Catalog,
        stopping: &Stopping,
        build: Option<Arc<MergeBuild>>,
        held_at: Option<HeldAt>,
    ) -> Result<Option<(Built, T)>> {
        let above = Some(self.merging.clustered_above);
        let format = self.writes();
        let (timings, key) = (self.timings.clone(), self.lease.key.clone());
        // Its turn among the work off the async threads is waited for as
        // the merge's stop is: given up before it begins, the work never
        // runs. Once begun it is waited for to its end, which comes at the
        // stop as it asks it: so that the merge gives up only once what the
        // work holds is let go, not while it runs on unseen.
        let waiting = Instant::now();
        let turn = working().acquire_owned();
        let turn = stopping.unless_stopped(MergeStage::Turn, turn).await;
        if build.is_some() {
            self.phase_ended(MergePhase::Working, turn.is_some(), waiting);
        }
        let turn = match turn {
            Some(turn) => turn.map_err(|error| StorageError::Background(error.to_string()))?,
            None => return Ok(None),
        };
        let stopping = stopping.clone();
        let builds = self.merge_builds.clone();
        // The merge's share of its build is let go only after everything the
        // work made or holds, whether or not anyone awaits it: it is the
        // closure's first local, so that it drops last should the work
        // unwind, and it goes back beside what was built, which, as a
        // tuple's fields drop in order, is dropped first should nobody take
        // it. Never left to the closure's captures, whose order is not set.
        let built = at_once(move || {
            let build = build;
            // A merge's build's sections on the pool its node gives merge
            // builds, if not the global one, the rest here; a flush's where
            // it is. Its gather and its build each timed where they run, so
            // that neither counts the other.
            let on = match &build {
                Some(build) => OnPool::merge(build),
                None => OnPool::global(),
            };
            if let Some(at) = held_at {
                builds.held_here(&stopping, at);
            }
            let cpu = vellev_index::pool::thread_cpu();
            let built = match rows(&stopping, build.as_deref(), on) {
                Ok(Some((file, vectors, with))) => {
                    let building = Instant::now();
                    let built = segment_built(
                        turn,
                        file,
                        vectors,
                        &catalog,
                        &stopping,
                        build.as_deref(),
                        above,
                        format,
                        on,
                    );
                    let phase = match &built {
                        Ok(Some(_)) => Timed::Merge(MergePhase::Build),
                        Ok(None) | Err(_) => Timed::MergeGivenUp(MergePhase::Build),
                    };
                    if build.is_some() {
                        timings.record(phase, &key, building.elapsed());
                    }
                    let took = building.elapsed();
                    built.map(|built| {
                        built.map(|mut built| {
                            built.build_took = took;
                            (built, with)
                        })
                    })
                }
                Ok(None) => Ok(None),
                Err(unbuilt) => Err(unbuilt),
            };
            if let (Some(build), Some(before), Some(after)) =
                (&build, cpu, vellev_index::pool::thread_cpu())
            {
                build.builds().spent_on_top(after.saturating_sub(before));
            }
            (built, build)
        });
        let built = built.await?.0?;
        if let Some((built, _)) = &built {
            let held = built.tokenized_at_once;
            self.last_tokenized_at_once.store(held, Ordering::SeqCst);
        }
        Ok(built)
    }

    /// A built segment as `meta` names it, with its index file's frame if
    /// it has one, and its indexes' curves: encoded off the async threads,
    /// an index of 300k rows taking 0.2 to 0.6 s. The encode holds what was
    /// built, so it holds a merge's `build`, its turn and reckoning, or a
    /// flush's `share` until it ends, awaited or not; and what it makes is
    /// freed off the async threads however it is let go. `None` if
    /// `stopping` is stopped as it waits its turn.
    async fn prepared(
        &self,
        meta: SegmentMeta,
        built: Built,
        build: Option<Arc<MergeBuild>>,
        share: Option<Arc<FlushShare>>,
        stopping: &Stopping,
    ) -> Result<Option<FreedOff<Prepared>>> {
        let built = FreedOff::new(built).of(build);
        let format = self.writes();
        #[cfg(test)]
        if let Some(Hook(before)) = self.before_encoding.lock().expect("hook lock").clone() {
            before();
        }
        let turn = working().acquire_owned();
        let Some(turn) = stopping.unless_stopped(MergeStage::Encoding, turn).await else {
            return Ok(None);
        };
        let turn = turn.map_err(|error| StorageError::Background(error.to_string()))?;
        #[cfg(test)]
        let encoding = self.encoding.lock().expect("hook lock").clone();
        at_once(move || {
            // Declared first, so let go last: after what was built.
            let (_turn, _share) = (turn, share);
            let build = built.build();
            let built = built.into_inner();
            #[cfg(test)]
            if let Some(Hook(encoding)) = encoding {
                encoding();
            }
            Self::encoded(meta, built, format).map(|prepared| FreedOff::new(prepared).of(build))
        })
        .await?
        .map(Some)
    }

    fn encoded(mut meta: SegmentMeta, built: Built, format: u16) -> Result<Prepared> {
        // A clustered index built here scans as the curve of the rows it
        // was tuned on says, and the segment keeps that curve.
        if meta.index.is_some() {
            meta.probes = state::curves(&built.indexes);
        }
        let index = meta
            .index
            .is_some()
            .then(|| {
                encode_as(
                    Kind::Index,
                    format,
                    &state::stored(&meta.key, &built.indexes),
                )
            })
            .transpose()?;
        Ok(Prepared { meta, built, index })
    }

    /// Upload a segment's files, the segment's own last so that it never
    /// sits in the store without its companions, noting each in `staged`
    /// before it goes up; giving up, `false`, once `stopping` is
    /// stopped: asked before each file, and while each goes up. A file
    /// given up part way is aborted as its upload is dropped, its parts
    /// discarded ([`crate::Transfers`]); those that went up are deleted
    /// as `staged` is dropped. A merge's bytes go up `carrying` its share
    /// of its build, held by every copy of them.
    async fn upload_stopping<'a>(
        &self,
        prepared: &'a Prepared,
        staged: &mut Staged,
        stopping: &Stopping,
        carrying: Option<&Arc<Uploading>>,
    ) -> Result<bool> {
        let Prepared { meta, built, index } = prepared;
        let file = |key: &'a str, bytes: &'a Bytes| (key, bytes, None);
        let files = [
            meta.vectors
                .as_deref()
                .map(|key| (key, &built.column, built.vectors.spill())),
            meta.index
                .as_deref()
                .zip(index.as_ref())
                .map(|(key, bytes)| file(key, bytes)),
            Some(file(meta.key.as_str(), &built.segment)),
        ];
        for (key, bytes, spill) in files.into_iter().flatten() {
            let up = self.put_stopping(key, bytes, spill, staged, stopping, carrying);
            if !up.await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// One file of [`Self::upload_stopping`].
    async fn put_stopping(
        &self,
        key: &str,
        bytes: &Bytes,
        spill: Option<Arc<crate::blobs::Spill>>,
        staged: &mut Staged,
        stopping: &Stopping,
        carrying: Option<&Arc<Uploading>>,
    ) -> Result<bool> {
        if stopping.stopped(MergeStage::Uploading) {
            return Ok(false);
        }
        // Noted before it goes up, with the task it goes up on: however
        // this ends, given up, stopped or dropped, the file is deleted
        // once the upload has settled, never before.
        staged.keys.push(key.to_string());
        let bytes = match carrying {
            Some(carrying) => carrying.carried_by(bytes),
            None => bytes.clone(),
        };
        let (blobs, owned) = (self.partition.blobs.clone(), key.to_string());
        let flushing = staged.flushing.clone();
        let put = async move {
            let _flushing = flushing;
            match spill {
                Some(spill) => blobs.put_spilled(&owned, bytes, spill).await,
                None => blobs.put(&owned, bytes).await,
            }
        };
        // Booked as whoever builds is, where that is an open: each part
        // that goes up is it getting on (DW-1052).
        staged.putting.push(match account::current() {
            Some(account) => tokio::spawn(account.of(put)),
            None => tokio::spawn(put),
        });
        let put = staged.putting.last_mut().expect("just pushed");
        match stopping.unless_stopped(MergeStage::Uploading, put).await {
            Some(Ok(put)) => {
                staged.putting.pop();
                // A failed upload may have sent a write that lands yet.
                staged.cut_short |= put.is_err();
                put?;
            }
            Some(Err(failed)) => {
                staged.putting.pop();
                // It may have sent a write before it ended.
                staged.cut_short = true;
                match failed.try_into_panic() {
                    Ok(panic) => std::panic::resume_unwind(panic),
                    // Cancelled, as the runtime shuts down.
                    Err(failed) => return Err(StorageError::Background(failed.to_string())),
                }
            }
            None => return Ok(false),
        }
        Ok(true)
    }

    /// An uploaded segment as the state holds it, with its vectors read
    /// from local disk where the store keeps a copy.
    async fn loaded(
        &self,
        prepared: FreedOff<Prepared>,
        stopping: Option<&Stopping>,
    ) -> Result<(SegmentMeta, Loaded)> {
        let build = prepared.build();
        let Prepared { meta, built, index } = prepared.into_inner();
        let Built {
            file,
            vectors,
            indexes,
            segment,
            column,
            parts,
            tokenized_at_once: _,
            build_took: _,
            _probe,
        } = built;
        // What is held across the wait, sent off the async threads should
        // the wait be given up.
        let held = FreedOff::new((file, indexes, parts, segment, column, index, _probe));
        let held = held.of(build.clone());
        let vectors = FreedOff::new(vectors).of(build);
        let vectors = match &meta.vectors {
            Some(key) => self.partition.column_built(key, vectors, stopping).await?,
            None => vectors.into_inner(),
        };
        let (file, indexes, parts, _segment, _column, _index, _probe) = held.into_inner();
        let index_key = meta.index.clone();
        let loaded = Loaded {
            index_key,
            not_taken: None,
            charged: Some(0),
            file: Arc::new(file),
            vectors: Arc::new(vectors),
            indexes: Some(Arc::new(indexes)),
            stored: Stored::default(),
            tokenized_on: 0,
            tokenized_at_once: 0,
            parts: Some(parts),
        };
        Ok((meta, loaded))
    }

    /// As [`Self::loaded`], and seen to be fit to adopt under the
    /// collections of `catalog`: here, before the writer is held, so that
    /// a segment that is not fails with nothing committed or changed.
    async fn fit(
        &self,
        prepared: FreedOff<Prepared>,
        catalog: &Catalog,
        stopping: Option<&Stopping>,
    ) -> Result<Fit> {
        // Measured, not for merge: the encoded bytes are kept, to load from.
        let rows = prepared.built.file.rows.len();
        let build = prepared.built.build_took;
        let encoded = crate::measure::LOAD_BACK
            .load(Ordering::SeqCst)
            .then(|| (prepared.built.segment.clone(), prepared.index.clone()));
        let (meta, loaded) = self.loaded(prepared, stopping).await?;
        let (fit, load_back) = match encoded {
            None => (loaded.fit(meta, catalog)?, None),
            Some((segment, index)) => {
                let began = std::time::Instant::now();
                let fit = self
                    .loaded_back(meta, loaded, segment, index, catalog)
                    .await?;
                let charged = fit.charged;
                (fit, Some((began.elapsed(), charged)))
            }
        };
        crate::measure::record(crate::measure::Cost {
            rows,
            build,
            load_back,
        });
        Ok(fit)
    }

    /// Drop what was `built`, then decode the segment from a copy of its
    /// encoded bytes as a load does, under an account of its own.
    async fn loaded_back(
        &self,
        meta: SegmentMeta,
        built: Loaded,
        segment: Bytes,
        index: Option<Bytes>,
        catalog: &Catalog,
    ) -> Result<Fit> {
        at_once(move || drop(built)).await?;
        let account = account::Account::new();
        let vectors = match &meta.vectors {
            Some(key) => Some(
                account
                    .of(self.partition.column_reloaded(key, None))
                    .await?,
            ),
            None => None,
        };
        let (key, named) = (meta.key.clone(), meta.index.clone());
        let (booked, asked) = (account.clone(), catalog.clone());
        let loaded = at_once(move || {
            booked.during(|| -> Result<Loaded> {
                let slots = Decodes::shared().slots();
                let threads = account::Threads::of_the_current_account(slots)
                    .map_err(StorageError::Background)?;
                threads.run(|| {
                    let bytes = Bytes::copy_from_slice(&segment);
                    let mut file: SegmentFile = decode(&key, Kind::Segment, &bytes)?;
                    let stored = match (&named, &index) {
                        (Some(name), Some(index)) => {
                            let bytes = Bytes::copy_from_slice(index);
                            let index: SegmentIndex = decode(name, Kind::Index, &bytes)?;
                            Stored::from(index)
                        }
                        _ => Stored::default(),
                    };
                    let vectors = vectors.unwrap_or_else(|| Column::taken_from(&mut file.rows));
                    Loaded::fresh(file, vectors, stored).indexed_now(&key, &asked)
                })
            })
        })
        .await??;
        let mut fit = account.during(|| loaded.fit(meta, catalog))?;
        let reckoned = at_once(fit.weighing()).await?;
        fit.charged = account.held() - reckoned as isize;
        Ok(fit)
    }

    /// Make and commit the curve of its rows for every clustered index of a
    /// segment that has none, as a segment written before curves (recall
    /// note, R9.5): the curve its build would have given, made off the
    /// async threads, then committed as [`Self::commit_curves`] commits.
    /// What is missing is worked out afresh at each call, from the segments
    /// there are, so a pass cut short, by the tenant being let go or the
    /// lease lost, is made again by the next. Returns the position
    /// committed, or None if nothing was missing or the writer is being let
    /// go.
    ///
    /// Counted as under way until the work off the async threads ends,
    /// however long after the caller stops waiting for it, so that no sweep
    /// lets the tenant go while that work holds its segments.
    ///
    /// Then, as [`Self::indexes_pass`], gives a segment the index file it
    /// lacks, one at a call.
    pub async fn rows_pass(&self) -> Result<Option<LogPosition>> {
        let curves = self.curves_pass().await?;
        let indexed = self.indexes_pass(&|| false).await?;
        Ok(indexed.or(curves))
    }

    /// The curves alone of [`Self::rows_pass`]: for a caller beside whose
    /// merges it runs, which an index build would hold up.
    pub async fn curves_pass(&self) -> Result<Option<LogPosition>> {
        let Some(passing) = self.rows_passing() else {
            return Ok(None);
        };
        let missing = self.partition.read(State::curves_missing);
        if missing.is_empty() {
            return Ok(None);
        }
        let mut gate = lock(&self.rows_pass_gate)
            .clone()
            .map(|gate| (gate, Handle::current()));
        let builds = self.merge_builds.clone();
        let curves = blocking(move || {
            let mut curves = Vec::new();
            for missing in missing {
                // It may run beside an index repair: each is counted against
                // the merge memory as it is made, and one that does not fit
                // now is left for a later pass, the others made.
                let Some(share) = builds.curving(missing.reckoned()) else {
                    let skipped = builds.skip_curve();
                    if skipped % SAID_PASSED_OVER == 1 {
                        tracing::warn!(
                            key = %missing.key,
                            skipped,
                            "a segment's curve is not made: there is no room in memory for it"
                        );
                    }
                    continue;
                };
                if let Some((gate, runtime)) = gate.take() {
                    gate.reached.notify_one();
                    runtime.block_on(gate.release.notified());
                }
                if let Some(curve) = missing.curve() {
                    curves.push((missing.key.clone(), curve));
                }
                drop(share);
            }
            drop(passing);
            curves
        })
        .await?;
        if curves.is_empty() {
            return Ok(None);
        }
        self.commit_curves(curves).await
    }

    /// Give the oldest segment that lacks an index file it is due
    /// ([`State::index_missing`]) that file, built from the vectors the
    /// segment holds, and commit a checkpoint that names it, with its curve.
    /// Built with a turn among the node's merge builds, reckoned and stopped
    /// as a merge is, the turn kept until the commit (or given back, should
    /// the building lock be slow to come), with no lock that holds up writes
    /// or flushes. One segment at a call; `None` while it waits, if
    /// `flush_due` says a flush is due. `None` too where there is nothing to
    /// do, a merge of this writer is under way, dead rows are being cleared,
    /// or the segment was replaced meanwhile. A segment whose repair fails
    /// waits, a minute after the first failure, twice as long after each in a
    /// row, an hour at most, one whose repair is stopped waits a minute after
    /// the first stop, and twice as long after each in a row, an hour at
    /// most, counted apart from failures, and those behind it are tried
    /// meanwhile.
    pub async fn indexes_pass(
        &self,
        flush_due: &(dyn Fn() -> bool + Sync),
    ) -> Result<Option<LogPosition>> {
        if lock(&self.index_held_off).is_some_and(|until| until > Instant::now()) {
            return Ok(None);
        }
        let mut chosen = None;
        let repaired = self.index_repaired(flush_due, &mut chosen).await;
        if let Some(key) = chosen {
            let mut failed = lock(&self.index_failed);
            match &repaired {
                Ok(Some(_)) => {
                    failed.remove(&key);
                    lock(&self.index_stopped).remove(&key);
                }
                Ok(None) => {}
                Err(_) => {
                    let failures = failed.get(&key).map_or(0, |(failures, _)| *failures);
                    let failures = failures.saturating_add(1);
                    let wait = index_wait(failures);
                    failed.insert(key, (failures, Instant::now() + wait));
                    self.index_given_up.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
        repaired
    }

    /// Count the passes in a row that found a segment's index too large for
    /// the room there is, and say so at the first and every
    /// [`SAID_PASSED_OVER`] after it: a minute apart at the least where
    /// nothing else fits.
    fn note_repair_short(&self, short: bool) {
        if !short {
            self.index_short.store(0, Ordering::SeqCst);
            return;
        }
        let times = self.index_short.fetch_add(1, Ordering::SeqCst) + 1;
        if times % SAID_PASSED_OVER == 1 {
            tracing::warn!(
                partition = %self.lease.key,
                times,
                "a segment is not given its index file: there is no room in memory to build it"
            );
        }
    }

    /// Take an index repair past where a stop ends it, unless stopped
    /// already: until here a sweep treats it as it does a merge, and from
    /// here, a commit being all that is left, as a rows pass, which keeps
    /// the tenant.
    fn repair_past_stopping(
        &self,
        stopping: &Stopping,
        build: &MergeBuild,
    ) -> Option<RowsPassUnderWay> {
        let _under_way = lock(&self.merge_stop);
        if stopping.is_stopped() {
            return None;
        }
        self.merge_past_loading.store(true, Ordering::SeqCst);
        build.past_stopping();
        lock(&self.repair_stop).take();
        self.rows_passes.fetch_add(1, Ordering::SeqCst);
        Some(RowsPassUnderWay(self.rows_passes.clone()))
    }

    /// Give up the place an index repair kept as it gave way, there being
    /// no repair to take it up soon: a turn granted it would sit idle.
    #[doc(hidden)]
    pub fn give_up_repair_place(&self) {
        if self.place_is_repairs.swap(false, Ordering::SeqCst) {
            lock(&self.merge_place).take();
        }
    }

    /// Try the segment `key` again only after a while, its repair having
    /// been stopped, and those behind it meanwhile: no failure of its, so
    /// none is counted. The while doubles with each stop in a row, as a
    /// failure's does, so that a repair the memory line keeps stopping is
    /// not built again every minute.
    fn wait_after_stopped_repair(&self, key: &str) {
        let stops = {
            let mut stopped = lock(&self.index_stopped);
            let stops = stopped.entry(key.to_string()).or_insert(0);
            *stops = stops.saturating_add(1);
            *stops
        };
        let until = Instant::now() + index_wait(stops);
        let mut failed = lock(&self.index_failed);
        failed.entry(key.to_string()).or_insert((0, until)).1 = until;
        self.index_given_up.fetch_add(1, Ordering::SeqCst);
    }

    /// How long until a round should try for a missing index file again:
    /// until the soonest wait ends of those a repair could make, or a wait
    /// from now for one that none holds, as one not yet tried. None while
    /// there is none to make: nothing is missing, or all that is missing is
    /// too large for the cap or set aside as a newer release's. Never zero,
    /// so that whoever sleeps this long and finds no repair made does not
    /// spin.
    #[doc(hidden)]
    pub fn index_repair_due_in(&self) -> Option<Duration> {
        if self.is_closed() || self.partition.figures().index_missing == 0 {
            return None;
        }
        let above = self.merging.clustered_above;
        let found = self.partition.read(|state| state.unindexed(above));
        let cap = self.merging.build_at_most;
        let now = Instant::now();
        let held_off = *lock(&self.index_held_off);
        let failed = lock(&self.index_failed);
        let left = lock(&self.index_left);
        found
            .iter()
            .filter(|unindexed| !left.contains(&left_as(unindexed)) && unindexed.peak() <= cap)
            .map(|unindexed| {
                let failed = failed.get(&unindexed.key).map(|(_, until)| *until);
                failed
                    .max(held_off)
                    .map(|until| until.saturating_duration_since(now))
                    .filter(|wait| !wait.is_zero())
                    .unwrap_or(INDEX_REPAIR_AGAIN)
            })
            .min()
    }

    /// How many index repairs have failed, been stopped or been set aside,
    /// their file being a newer release's.
    #[doc(hidden)]
    pub fn index_repairs_given_up(&self) -> u64 {
        self.index_given_up.load(Ordering::SeqCst)
    }

    /// Whether a round asked for now would come to a segment no repair has
    /// yet failed or been stopped on: one lacks its index file that is not
    /// among those, left, or too large for the cap or the room, and nothing
    /// holds repairs off. One given up on is left to the timed rounds, so
    /// that two that keep being stopped do not ask for rounds by turns for
    /// ever.
    #[doc(hidden)]
    pub fn index_repair_due(&self) -> bool {
        let held = self.restoring.load(Ordering::SeqCst)
            || self.is_primary_lost()
            || self.is_closed()
            || self.partition.state.reclaiming()
            || self.merges_closed.load(Ordering::SeqCst)
            || self.merges_spared.load(Ordering::SeqCst);
        let now = Instant::now();
        if held || lock(&self.index_held_off).is_some_and(|until| until > now) {
            return false;
        }
        let above = self.merging.clustered_above;
        let found = self.partition.read(|state| state.unindexed(above));
        let most = self.merging.build_at_most.min(self.merge_builds.room());
        let failed = lock(&self.index_failed);
        let left = lock(&self.index_left);
        found.iter().any(|unindexed| {
            !left.contains(&left_as(unindexed))
                && !failed.contains_key(&unindexed.key)
                && unindexed.peak() <= most
        })
    }

    /// Try no index repair for a while, one having been refused for memory:
    /// not a failure of its segment's.
    fn hold_off_index_repairs(&self) {
        *lock(&self.index_held_off) = Some(Instant::now() + INDEX_REPAIR_AGAIN);
    }

    /// The longest wait still to come, after a failed or stopped repair of
    /// a segment or a refusal for memory. For tests.
    #[doc(hidden)]
    pub fn index_repair_waits(&self) -> Option<Duration> {
        let now = Instant::now();
        let held_off = *lock(&self.index_held_off);
        let failed = lock(&self.index_failed);
        let untils = failed.values().map(|(_, until)| *until).chain(held_off);
        untils
            .map(|until| until.saturating_duration_since(now))
            .filter(|left| !left.is_zero())
            .max()
    }

    /// Try the next index repair at once, the failures before it still
    /// counted. For tests.
    #[doc(hidden)]
    pub fn retry_index_repairs(&self) {
        *lock(&self.index_held_off) = None;
        for (_, until) in lock(&self.index_failed).values_mut() {
            *until = Instant::now();
        }
    }

    /// Hold every index repair from now on once its file is uploaded, with
    /// no lock held but its turn kept, and nothing committed, at the gate
    /// given back, until it is released. For tests.
    #[doc(hidden)]
    pub fn hold_index_repairs(&self) -> Arc<MergeGate> {
        let gate = Arc::new(MergeGate::default());
        *lock(&self.index_gate) = Some(gate.clone());
        gate
    }

    /// What [`Self::indexes_pass`] does when it is not backing off.
    async fn index_repaired(
        &self,
        flush_due: &(dyn Fn() -> bool + Sync),
        chosen: &mut Option<String>,
    ) -> Result<Option<LogPosition>> {
        if self.restoring.load(Ordering::SeqCst) || self.is_primary_lost() || self.is_closed() {
            return Ok(None);
        }
        // Dead rows come first: writes are refused until they are cleared.
        if self.partition.state.reclaiming() {
            return Ok(None);
        }
        // Not beside this writer's own merge, which may replace the segment,
        // and whose memory this would add to.
        let Ok(unmerging) = self.merge_build.try_lock() else {
            return Ok(None);
        };
        let above = self.merging.clustered_above;
        let found = self.partition.read(|state| state.unindexed(above));
        lock(&self.index_failed)
            .retain(|key, _| found.iter().any(|unindexed| unindexed.key == *key));
        lock(&self.index_stopped)
            .retain(|key, _| found.iter().any(|unindexed| unindexed.key == *key));
        if found.is_empty() {
            self.give_up_repair_place();
            return Ok(None);
        }
        let cap = self.merging.build_at_most;
        let room = self.merge_builds.room();
        let mut short_of_room = false;
        let now = Instant::now();
        let fits = found.into_iter().find(|unindexed| {
            // One that failed waits, and those behind it go on.
            let failed = lock(&self.index_failed);
            if failed
                .get(&unindexed.key)
                .is_some_and(|(_, until)| *until > now)
            {
                return false;
            }
            let mut left = lock(&self.index_left);
            if left.contains(&left_as(unindexed)) {
                return false;
            }
            let peak = unindexed.peak();
            if peak > cap {
                tracing::warn!(
                    key = %unindexed.key,
                    peak,
                    cap,
                    "a segment is left with no index: building it is over the cap"
                );
                left.insert(left_as(unindexed));
            }
            short_of_room |= peak <= cap && peak > room;
            peak <= cap.min(room)
        });
        self.note_repair_short(short_of_room);
        let Some(unindexed) = fits else {
            self.give_up_repair_place();
            if short_of_room {
                self.hold_off_index_repairs();
            }
            return Ok(None);
        };
        *chosen = Some(unindexed.key.clone());
        // Stopped as a merge is, by whoever lets the tenant go or finds the
        // node at its line.
        let stopping = Stopping::merge(*lock(&self.merge_stop_at), false);
        {
            let mut under_way = lock(&self.merge_stop);
            if self.merges_closed.load(Ordering::SeqCst)
                || self.merges_spared.load(Ordering::SeqCst)
            {
                return Ok(None);
            }
            self.merge_past_loading.store(false, Ordering::SeqCst);
            self.merge_planned_mark.store(false, Ordering::SeqCst);
            *lock(&self.merge_task) = tokio::task::try_id();
            *under_way = Some(stopping.stop().clone());
        }
        let stopped = MergeStopped {
            under_way: self.merge_stop.clone(),
            found: self.merge_found.clone(),
        };
        let peak = unindexed.peak();
        let bytes = match self.merge_builds.limited() {
            true => peak.saturating_mul(PLANNED_FACTOR),
            false => 0,
        };
        // A build stopped, as at the memory line, or refused as the tenant
        // is spared, waits before it is tried again. One still queued gives
        // way to a flush due, to dead rows being cleared, and to a merge
        // that comes due as it waits: the merge takes its place in the
        // queue. One already due was left by the round's merges, as for want
        // of room, and is not waited for.
        let merge_was_due = self.partition.figures().merge_due;
        let gives_way = || {
            flush_due()
                || self.partition.state.reclaiming()
                || !merge_was_due && self.partition.figures().merge_due
        };
        let Some(build) = self.merge_turn(&stopping, &gives_way, bytes).await? else {
            if stopping.is_stopped() {
                self.wait_after_stopped_repair(&unindexed.key);
            }
            // Its place is not kept for the merge that clears them.
            if self.partition.state.reclaiming() {
                lock(&self.merge_place).take();
            } else if !stopping.is_stopped() {
                self.place_is_repairs.store(true, Ordering::SeqCst);
            }
            return Ok(None);
        };
        // Before dead rows are looked for again, so that clearing them
        // begun from here on stops it.
        // Dropped before `unmerging` is, past which the next repair may
        // note its own stop, which is not this one's to clear.
        let stoppable = Stoppable::by(&self.repair_stop, stopping.stop().clone());
        if self.partition.state.reclaiming() {
            return Ok(None);
        }
        // A place kept from before may have been asked for fewer bytes.
        if self.merge_builds.limited() && !build.resize(bytes) {
            self.hold_off_index_repairs();
            return Ok(None);
        }
        // The room may have gone while it queued. Its own build, not yet
        // reckoned, is not counted against it.
        if peak > self.merge_builds.room() {
            self.hold_off_index_repairs();
            return Ok(None);
        }
        match self.marked_planned(&stopping) {
            Marking::Planned => {}
            Marking::Stopped => {
                self.wait_after_stopped_repair(&unindexed.key);
                return Ok(None);
            }
            Marking::Spared => {
                self.hold_off_index_repairs();
                return Ok(None);
            }
        }
        build.reckon_planned(peak);
        // A file named already is tried first: one that could not be read
        // for a passing fault of the store's is not built again. Read only
        // with the turn held, being counted in what the build holds.
        let mut listed = Stored::default();
        // Whether the file named is of no use, and another is to be written
        // even if every index for it is held already.
        let mut unusable_file = false;
        if let Some(index) = &unindexed.listed {
            let read = self.partition.read_index(index, &unindexed.key);
            let Some(read) = stopping.unless_stopped(MergeStage::Turn, read).await else {
                self.wait_after_stopped_repair(&unindexed.key);
                return Ok(None);
            };
            match read {
                Ok(read) => listed = read,
                Err(error) => {
                    let newer = matches!(error.root(), StorageError::UnsupportedVersion { .. });
                    if newer {
                        tracing::warn!(
                            key = %unindexed.key,
                            index = %index,
                            "a segment is left with no index: its index file is a newer release's"
                        );
                        lock(&self.index_left).insert(left_as(&unindexed));
                        // Counted, so that those behind it get a round.
                        self.index_given_up.fetch_add(1, Ordering::SeqCst);
                        return Ok(None);
                    }
                    let unusable = matches!(
                        error.root(),
                        StorageError::Corrupt { .. } | StorageError::Missing { .. }
                    );
                    if !unusable {
                        return Err(error);
                    }
                    unusable_file = true;
                }
            }
        }
        let turn = working().acquire_owned();
        let Some(turn) = stopping.unless_stopped(MergeStage::Turn, turn).await else {
            self.wait_after_stopped_repair(&unindexed.key);
            return Ok(None);
        };
        let turn = turn.map_err(|error| StorageError::Background(error.to_string()))?;
        let format = self.writes();
        let panics = self.merge_panics.load(Ordering::SeqCst);
        let stop = stopping.stop().clone();
        let (key, listed_key) = (unindexed.key.clone(), unindexed.listed.clone());
        // The build holds its turn and reckoning until it ends, whoever
        // stops waiting for it, and they are held on until it commits.
        let (made, build) = at_once(move || {
            let _turn = turn;
            if panics {
                panic!("as a test asks");
            }
            let rebuilt = unindexed.build(&listed, &stop, OnPool::merge(&build)).ok();
            let made = rebuilt.map(|rebuilt| {
                let file = SegmentIndex {
                    segment: unindexed.key.clone(),
                    vectors: rebuilt.indexes.clone(),
                };
                let new = rebuilt.built || unusable_file || unindexed.listed.is_none();
                let frame = new.then(|| encode_as(Kind::Index, format, &file));
                Ok::<_, StorageError>((rebuilt, frame.transpose()?))
            });
            (made.transpose(), build)
        })
        .await?;
        let Some((rebuilt, frame)) = made? else {
            self.wait_after_stopped_repair(&key);
            return Ok(None);
        };
        let build = Arc::new(build);
        if rebuilt.indexes.is_empty() {
            return Err(StorageError::Background(format!(
                "no index could be built for segment {key}"
            )));
        }
        let listed = listed_key.as_deref();
        let Some(frame) = frame else {
            // The file named is whole and fits: only this copy lacked it.
            let Some(_passing) = self.repair_past_stopping(&stopping, &build) else {
                self.wait_after_stopped_repair(&key);
                return Ok(None);
            };
            drop(stopped);
            drop(stoppable);
            drop(unmerging);
            let indexes: Vec<_> = rebuilt.indexes.iter().map(|(_, i)| i.clone()).collect();
            let weighing = move || -> usize { indexes.iter().map(|index| index.resident()).sum() };
            let (guard, waited) = self.lock_to_commit(&build, weighing).await;
            let Some(guard) = guard else {
                return Ok(None);
            };
            self.timed(Timed::BuildingWait(Holder::Curves), waited);
            let _building = Building {
                _guard: Some(guard),
                holder: Holder::Curves,
                since: Instant::now(),
                writer: self,
                timed: true,
            };
            if let Some(index) = listed {
                if self.partition.read(|state| state.names_index(&key, listed)) {
                    self.partition
                        .changing(|state| state.reindexed(&key, index, &rebuilt.indexes, &[]));
                    lock(&self.index_failed).remove(&key);
                    lock(&self.index_stopped).remove(&key);
                }
            }
            return Ok(None);
        };
        let there = self.partition.read(|state| {
            let meta = state.segments().find(|meta| meta.key == key);
            meta.cloned()
        });
        let Some(meta) = there else {
            return Ok(None);
        };
        let position = self.partition.read(State::position);
        let name = self.named(position, "-merged").index;
        let _keeping = self.keep(&SegmentMeta {
            index: Some(name.clone()),
            ..meta
        });
        let mut staged = self.staging();
        // Named with a nonce of its own, so never another upload's name.
        staged.again_if_cut_short = true;
        // As a merge's files go up: carrying its share of the build, and
        // given up if it is stopped.
        let uploading = Uploading::new(build.clone());
        staged.carrying = Some(uploading.clone());
        let up = self.put_stopping(
            &name,
            &frame,
            None,
            &mut staged,
            &stopping,
            Some(&uploading),
        );
        if !up.await? {
            self.wait_after_stopped_repair(&key);
            return Ok(None);
        }
        drop(frame);
        let Some(_passing) = self.repair_past_stopping(&stopping, &build) else {
            self.wait_after_stopped_repair(&key);
            return Ok(None);
        };
        drop(stopped);
        drop(stoppable);
        drop(unmerging);
        let gate = lock(&self.index_gate).clone();
        if let Some(gate) = gate {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
        let indexes: Vec<_> = rebuilt.indexes.iter().map(|(_, i)| i.clone()).collect();
        let weighing = move || -> usize { indexes.iter().map(|index| index.resident()).sum() };
        let (guard, waited) = self.lock_to_commit(&build, weighing).await;
        let Some(guard) = guard else {
            return Ok(None);
        };
        self.timed(Timed::BuildingWait(Holder::Curves), waited);
        let _building = Building {
            _guard: Some(guard),
            holder: Holder::Curves,
            since: Instant::now(),
            writer: self,
            timed: true,
        };
        if self.restoring.load(Ordering::SeqCst)
            || !self.partition.read(|state| state.names_index(&key, listed))
        {
            return Ok(None);
        }
        let (snapshot, taking) = self.taken_noted();
        let (snapshot, segment) = self
            .flushing(snapshot, &mut staged, &Stopping::never(), None)
            .await?;
        let turn = self.turn().await?;
        let position = following(self.partition.read(State::position))?;
        let manifest_key = Layout(&self.lease.key).manifest(position, &self.author);
        let Some(manifest) = self.partition.read(|state| {
            state.reindexed_manifest(
                position,
                &snapshot,
                segment.as_ref(),
                &key,
                listed,
                &name,
                &rebuilt.curves,
            )
        })?
        else {
            return Ok(None);
        };
        let frame = self.stamped(Kind::Manifest, &manifest, manifest.least_format())?;
        staged.keep();
        let kept = self.partition.read(|state| state.kept(&snapshot));
        let filed = Filed {
            kind: CommitKind::Curves,
            key: &manifest_key,
            frame,
            position,
        };
        self.checkpoint(filed, turn, Some(taking), |state| {
            state.reindexed(&key, &name, &rebuilt.indexes, &rebuilt.curves);
            state.flushed(&manifest_key, position, snapshot, segment, Some(kept))
        })
        .await?;
        Ok(Some(position))
    }

    /// A rows pass counted as under way, unless the writer is being let go.
    fn rows_passing(&self) -> Option<RowsPassUnderWay> {
        let _under_way = lock(&self.merge_stop);
        let ended =
            self.merges_closed.load(Ordering::SeqCst) || self.merges_spared.load(Ordering::SeqCst);
        (!ended).then(|| {
            self.rows_passes.fetch_add(1, Ordering::SeqCst);
            RowsPassUnderWay(self.rows_passes.clone())
        })
    }

    /// Commit `curves`, each for the segment its key names (recall note,
    /// R7 and R9.2): a checkpoint at the next position, as a merge commits
    /// one, the memtable flushed along, every segment as it is but those
    /// named, which hold their new curves. Only what holds the building
    /// lock replaces segments, and this holds it too, so a curve made for a
    /// segment that a merge has replaced since is not committed, and a
    /// merge after keeps the curves of the segments it does not replace.
    /// Returns the position committed, or None if no segment named is still
    /// there.
    pub async fn commit_curves(
        &self,
        curves: Vec<(String, SegmentCurve)>,
    ) -> Result<Option<LogPosition>> {
        let _building = self.building(Holder::Curves).await;
        let there: HashSet<String> = self
            .partition
            .read(|state| state.segments().map(|meta| meta.key.clone()).collect());
        let curves: Vec<(String, SegmentCurve)> = curves
            .into_iter()
            .filter(|(key, _)| there.contains(key))
            .collect();
        if curves.is_empty() {
            return Ok(None);
        }
        // A curve is of a clustered index: one for a collection its segment
        // has none of is a caller's mistake, and none of what was given is
        // committed.
        if let Some((key, curve)) = self.partition.read(|state| {
            curves
                .iter()
                .find(|(key, curve)| !state.clustered_in(key, curve.collection))
                .cloned()
        }) {
            return Err(StorageError::InvalidMutation(format!(
                "a curve for collection {} of segment {key}, which has no clustered index of it",
                curve.collection.0
            )));
        }
        let mut staged = self.staging();
        let (snapshot, taking) = self.taken_noted();
        let (snapshot, segment) = self
            .flushing(snapshot, &mut staged, &Stopping::never(), None)
            .await?;
        let turn = self.turn().await?;
        let position = following(self.partition.read(State::position))?;
        let key = Layout(&self.lease.key).manifest(position, &self.author);
        let Some(manifest) = self
            .partition
            .read(|state| state.tuned_manifest(position, &snapshot, segment.as_ref(), &curves))?
        else {
            return Ok(None);
        };
        let frame = self.stamped(Kind::Manifest, &manifest, manifest.least_format())?;
        staged.keep();
        let kept = self.partition.read(|state| state.kept(&snapshot));
        let filed = Filed {
            kind: CommitKind::Curves,
            key: &key,
            frame,
            position,
        };
        self.checkpoint(filed, turn, Some(taking), |state| {
            state.tuned(&curves);
            state.flushed(&key, position, snapshot, segment, Some(kept))
        })
        .await?;
        Ok(Some(position))
    }

    /// Whether a merge has found work and not yet ended. It is planned in the
    /// room there is, and so may be one [`Figures::merge_due`], which takes no
    /// account of room, does not say.
    pub fn merge_found(&self) -> bool {
        self.merge_found.load(Ordering::SeqCst)
    }

    /// Look again at whether a merge is due, for [`Partition::figures`] to
    /// say: deaths since the last change of segments are not told there.
    pub fn look_for_merge(&self) {
        self.partition.state.republish();
    }

    /// Carry out the merge the partition most needs, if any: replace a run
    /// of segments with one holding their live rows, in a checkpoint that
    /// also flushes what is unflushed, as [`Self::flush`] does. Both
    /// segments are built from the partition as it is now and written while
    /// commits go on; a row that dies meanwhile is dead in the new segment
    /// too. Returns the position of a checkpoint it made, or `None` when
    /// there was nothing to merge or it was dropped with none made. A
    /// position says to ask again, not that the merge landed: one dropped
    /// once it had flushed first returns that flush's, as what the flush
    /// made due has yet to be looked at.
    pub async fn merge(&self) -> Result<Option<LogPosition>> {
        self.merge_planned_at(None).await
    }

    /// As [`Self::merge`], giving way to a flush: while it waits for a turn
    /// among the node's merge builds, having gathered and built nothing, it
    /// gives the wait up, `None`, once `flush_due` says a flush of this
    /// writer is due, so that the flush is not held behind other tenants'
    /// merges. Planned afresh when next asked. Once its turn has come it
    /// goes on, as [`Self::merge`] does. `flush_first` is asked of the flush
    /// it makes before its commit, and told how it went. A merge dropped
    /// once it had flushed first is [`MergeOutcome::Made`], as a checkpoint was:
    /// what that made due is for the next to look at. One that was stopped,
    /// or refused as its writer's tenant is spared or let go, is
    /// [`MergeOutcome::Stopped`], whatever it had flushed: there may be a merge
    /// due still.
    ///
    /// `given_up` says whether the caller wants no merge made any more, as
    /// once its hold on the tenant is lost. It is asked once this merge is
    /// where a stop finds it, so a caller that has it say so before it stops
    /// the writer's merges is either heard here or stops this one.
    pub async fn merge_giving_way(
        &self,
        given_up: &(dyn Fn() -> bool + Sync),
        flush_due: &(dyn Fn() -> bool + Sync),
        flush_first: FlushFirst<'_>,
    ) -> Result<MergeOutcome> {
        self.merging(None, given_up, flush_due, flush_first).await
    }

    /// Time a merge's `phase`, begun at `began`, as come through or not.
    fn phase_ended(&self, phase: MergePhase, through: bool, began: Instant) {
        let timed = match through {
            true => Timed::Merge(phase),
            false => Timed::MergeGivenUp(phase),
        };
        self.timed(timed, began.elapsed());
    }

    /// Whether a merge planned at epoch `planned` is stale now, and so is
    /// to be dropped; said if so.
    fn stale(&self, planned: u64) -> bool {
        let now = self.epoch();
        if now != planned {
            tracing::warn!(
                planned,
                now,
                "a merge planned before the partition was put back is dropped"
            );
        }
        now != planned
    }

    /// How many times this writer has put its state back wholesale (a
    /// restore in place, or from another store) or committed a merge. A
    /// merge is committed only at the epoch it was planned at: one
    /// planned before a restore that brought back the same segments, with
    /// other rows live in them, would otherwise describe rows that are
    /// not there. Flushes, curves and writes leave it as it is: they add
    /// segments after a run, or change entries, or kill rows, which a
    /// merge's commit already takes as it finds them.
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    /// As [`Self::merge`], committed only if the epoch is still `planned`
    /// (the one read at planning if `None`): how a test shows that a
    /// merge planned at another epoch commits nothing. Not for use.
    #[doc(hidden)]
    pub async fn merge_planned_at(&self, planned: Option<u64>) -> Result<Option<LogPosition>> {
        let merged = self
            .merging(planned, &|| false, &|| false, FlushFirst::default())
            .await?;
        Ok(match merged {
            MergeOutcome::Made(position) => Some(position),
            MergeOutcome::Nothing | MergeOutcome::Stopped => None,
        })
    }

    /// As [`Self::merge_planned_at`], giving way to a flush and asking of
    /// its flush first as [`Self::merge_giving_way`] says.
    async fn merging(
        &self,
        planned: Option<u64>,
        given_up: &(dyn Fn() -> bool + Sync),
        flush_due: &(dyn Fn() -> bool + Sync),
        flush_first: FlushFirst<'_>,
    ) -> Result<MergeOutcome> {
        self.not_lost()?;
        let gate = self.asked_gate.lock().expect("gate lock").clone();
        if let Some(gate) = gate {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
        let asked = self.merges_stopped.load(Ordering::SeqCst);
        let _merging = self.merge_build.lock().await;
        // Stopped by whoever lets the tenant go, or finds the lease lost,
        // from here to the end of loading back what it built: it then gives
        // up where it is, and leaves nothing (merge note, step 3).
        let panics = self.merge_panics.load(Ordering::SeqCst);
        let stopping = Stopping::merge(*lock(&self.merge_stop_at), panics);
        {
            let mut under_way = lock(&self.merge_stop);
            // None begins on a writer being let go: before a stop is in
            // place, so that none is left for a sweep to find.
            if self.merges_closed.load(Ordering::SeqCst) {
                return Ok(MergeOutcome::Stopped);
            }
            if self.merges_spared.load(Ordering::SeqCst) {
                self.refuse_merge();
                return Ok(MergeOutcome::Stopped);
            }
            self.merge_past_loading.store(false, Ordering::SeqCst);
            self.merge_planned_mark.store(false, Ordering::SeqCst);
            *lock(&self.merge_task) = tokio::task::try_id();
            *under_way = Some(stopping.stop().clone());
        }
        let _stopped = MergeStopped {
            under_way: self.merge_stop.clone(),
            found: self.merge_found.clone(),
        };
        let may_merge = async {
            // Stopped while it waited its turn: the stop is looked for once
            // this merge's own is where a stop finds it, so none is missed.
            if self.merges_stopped.load(Ordering::SeqCst) != asked || given_up() {
                return Ok(Err(MergeOutcome::Stopped));
            }
            if stopping.stopped(MergeStage::Planning) {
                return Ok(Err(MergeOutcome::Stopped));
            }
            // A lease another writer holds now: the merge could never
            // commit, and is not built for nothing.
            if !self.still_leased().await? {
                tracing::warn!("a merge is not made on a lease another writer has taken");
                return Ok(Err(MergeOutcome::Nothing));
            }
            // A merge with nothing to do waits for no turn among the node's
            // merge builds. One that finds work plans it again, with its turn and no
            // lock, as the partition may have changed meanwhile.
            let spills = self.partition.blobs.spills();
            let spilled = spills.as_ref().map(Spills::held_going_up);
            // And what its turn takes of the allowance, if there is one.
            let limited = self.merge_builds.limited();
            let (merging, reclaiming) = self.merging_in_room();
            let ((reckoned, over_cap), passed_over) = self.partition.read(|state| {
                let plan = |merging: &Merging| match reclaiming {
                    true => state.merge_reclaiming(merging, spilled),
                    false => state.merge_within(merging, spilled),
                };
                let (merge, over_cap) = plan(&merging);
                // Whether the merge due was passed over for want of room,
                // for another or for none.
                let passed_over = merging.room != usize::MAX && {
                    let unbounded = Merging {
                        room: usize::MAX,
                        ..merging
                    };
                    plan(&unbounded).0 != merge
                };
                // Only by a round that planned with it set: one planned
                // before rows were to be reclaimed found nothing of theirs.
                // And only where none is left with all the room there could
                // be: one passed over is still to be made. Under this read,
                // so that no delete comes between.
                if reclaiming && merge.is_none() && !passed_over {
                    self.partition.state.stop_reclaiming(state);
                }
                let reckoned = merge.map(|merge| match limited {
                    true => {
                        let above = merging.clustered_above;
                        state.merge_reckoning(&merge, above, spilled).peak()
                    }
                    false => 0,
                });
                ((reckoned, over_cap), passed_over)
            });
            self.note_over_cap(over_cap);
            self.note_passed_over(passed_over);
            let bytes = reckoned.map(|reckoned| match limited {
                true => reckoned.saturating_mul(PLANNED_FACTOR),
                false => 0,
            });
            Ok::<_, StorageError>(bytes.ok_or(MergeOutcome::Nothing))
        };
        // Ended before it asks for its turn, however it ends: the place
        // kept for this writer's merges, and a turn kept there, are given
        // up, not left idle until they are let go.
        let may_merge = may_merge.await;
        let mut bytes = match may_merge {
            Ok(Ok(bytes)) => bytes,
            unmade => {
                // Not a place an index repair kept: it is the repair's to
                // take up, however many rounds find nothing to merge.
                if !self.place_is_repairs.load(Ordering::SeqCst) {
                    lock(&self.merge_place).take();
                }
                return unmade.map(|unmade| unmade.err().unwrap_or(MergeOutcome::Nothing));
            }
        };
        self.merge_found.store(true, Ordering::SeqCst);
        // Its turn among the node's merge builds, with which it plans, with
        // no lock, in one read; gathered, built, uploaded and loaded
        // without the lock, so that flushes go on meanwhile;
        // committed under it again, only if nothing put the partition back
        // since and the run is as it was (merge note, step 2). The turn is
        // held, with what the build is reckoned to hold, by every piece of
        // work that holds what the merge gathers or builds, and let go with
        // the last of them, not when the merge is dropped (§7.7).
        // Counted by what ended it, once it has its turn: a stop too late
        // to end it, as one past loading back, hides nothing of what did.
        let mut asked_again = false;
        let epoch = self.epoch();
        let ended = loop {
            // A repair's place is this merge's to take.
            self.place_is_repairs.store(false, Ordering::SeqCst);
            let Some(build) = self.merge_turn(&stopping, flush_due, bytes).await? else {
                // One that had a turn is counted by what ended it.
                if asked_again {
                    // Under way first, as in `merged_in_turn`: one that has
                    // ended moved the epoch before it cleared this.
                    let restoring = self.restoring.load(Ordering::SeqCst) || self.stale(epoch);
                    self.timings
                        .ended(match (restoring, stopping.is_stopped()) {
                            (true, _) => MergeEnd::Stale,
                            (false, true) => MergeEnd::Stopped,
                            (false, false) => MergeEnd::Nothing,
                        });
                }
                return Ok(match stopping.is_stopped() {
                    true => MergeOutcome::Stopped,
                    false => MergeOutcome::Nothing,
                });
            };
            let ended = self.merged_in_turn(build, planned, &stopping, flush_first);
            match ended.await {
                // Its plan grew past what it asked, with no room for the
                // rest: asked again for what the cap lets any plan come to,
                // which its next plan is within.
                Ok(Ended::Short) => {
                    asked_again = true;
                    bytes = self.merging.build_at_most.saturating_mul(PLANNED_FACTOR);
                }
                ended => break ended,
            }
        };
        let end = match &ended {
            Ok(Ended::Committed(_)) => MergeEnd::Committed,
            Ok(Ended::Dropped(end) | Ended::DroppedFlushed(end, _)) => *end,
            Ok(Ended::Short | Ended::Refused) => MergeEnd::Nothing,
            Err(_) => MergeEnd::Failed,
        };
        self.timings.ended(end);
        ended.map(|ended| match ended {
            Ended::Committed(position) => MergeOutcome::Made(position),
            Ended::Refused
            | Ended::Dropped(MergeEnd::Stopped)
            | Ended::DroppedFlushed(MergeEnd::Stopped, _) => MergeOutcome::Stopped,
            Ended::Dropped(_) | Ended::Short => MergeOutcome::Nothing,
            Ended::DroppedFlushed(_, position) => MergeOutcome::Made(position),
        })
    }

    /// Mark the merge under way planned, unless it is stopped or the tenant
    /// has been spared since it began, when it is refused.
    fn marked_planned(&self, stopping: &Stopping) -> Marking {
        let _under_way = lock(&self.merge_stop);
        if stopping.is_stopped() {
            return Marking::Stopped;
        }
        if self.merges_spared.load(Ordering::SeqCst) {
            self.refuse_merge();
            return Marking::Spared;
        }
        let order = self.merge_builds.next_plan();
        self.merge_planned_order.store(order, Ordering::SeqCst);
        self.merge_planned_mark.store(true, Ordering::SeqCst);
        Marking::Planned
    }

    /// Count a merge refused as its tenant is spared, and give up its place
    /// among those waiting for a turn, or the turn kept for it. Under
    /// `merge_stop`'s lock.
    fn refuse_merge(&self) {
        self.merges_refused.fetch_add(1, Ordering::SeqCst);
        lock(&self.merge_place).take();
    }

    /// How far the merge under way has come, if one is. For a bench.
    #[doc(hidden)]
    pub fn merge_at(&self) -> Option<MergeAt> {
        let under_way = lock(&self.merge_stop);
        under_way.as_ref()?;
        Some(if self.merge_past_loading.load(Ordering::SeqCst) {
            MergeAt::PastLoading
        } else if self.merge_planned_mark.load(Ordering::SeqCst) {
            MergeAt::Building
        } else {
            MergeAt::Unplanned
        })
    }

    /// Record `phase` of making `staged` as ending now, begun at `begun`,
    /// if it is a flush.
    fn flush_phase(&self, staged: &Staged, phase: FlushPhase, begun: Instant) {
        if staged.recorded {
            self.record_flush_phase(phase, begun);
        }
    }

    fn record_flush_phase(&self, phase: FlushPhase, begun: Instant) {
        let took = begun.elapsed();
        self.timings.note(|| Record::FlushPhase {
            partition: self.lease.key.to_string(),
            phase,
            took,
        });
    }

    /// How many merges have been refused as the tenant was spared.
    #[doc(hidden)]
    pub fn merges_refused(&self) -> u64 {
        self.merges_refused.load(Ordering::SeqCst)
    }

    /// Have merges rewrite a segment with even a small share of its rows or
    /// bytes dead, until none is left to merge: for a tenant whose dead rows take
    /// memory it is short of. Each rewrite needs room for its build, as any
    /// merge does.
    pub fn reclaim_dead(&self) {
        self.partition.state.start_reclaiming();
        // An index repair building or uploading would hold up the merges
        // that clear them for as long: stopped, and tried again later.
        if let Some(stop) = lock(&self.repair_stop).as_ref() {
            stop.stop();
        }
    }

    /// Whether dead rows are held that no merge will give back: a rewrite of
    /// their segment is reckoned past the most a merge may build, however
    /// long it waits for room.
    pub fn reclaim_never_fits(&self) -> bool {
        let spills = self.partition.blobs.spills();
        let spilled = spills.as_ref().map(Spills::held_going_up);
        let merging = Merging {
            room: usize::MAX,
            ..self.merging.reclaiming()
        };
        self.partition.read(|state| {
            let (merge, over_cap) = state.merge_reclaiming(&merging, spilled);
            merge.is_none() && !over_cap.is_empty()
        })
    }

    /// Whether the tenant is spared: see [`Self::spare_merges`].
    #[doc(hidden)]
    pub fn merges_spared(&self) -> bool {
        self.merges_spared.load(Ordering::SeqCst)
    }

    /// Have no merge plan and no rows pass begin from now on, until
    /// [`Self::unspare_merges`]: a merge that has planned goes on. As a
    /// sweep does with a tenant it would let go and whose building lock is
    /// busy.
    #[doc(hidden)]
    pub fn spare_merges(&self) {
        let under_way = lock(&self.merge_stop);
        self.merges_spared.store(true, Ordering::SeqCst);
        if under_way.is_none() || !self.merge_planned_mark.load(Ordering::SeqCst) {
            lock(&self.merge_place).take();
        }
    }

    /// Let merges and rows passes begin again.
    #[doc(hidden)]
    pub fn unspare_merges(&self) {
        let _under_way = lock(&self.merge_stop);
        self.merges_spared.store(false, Ordering::SeqCst);
    }

    /// Have no merge or rows pass begin ever again, and stop the merge under
    /// way, planned or not, as for a tenant taken out at the end of its
    /// spare. Says whether this stopped one.
    #[doc(hidden)]
    pub fn close_merges(&self) -> bool {
        let under_way = lock(&self.merge_stop);
        self.merges_closed.store(true, Ordering::SeqCst);
        self.stopping_merges_under(&under_way).stopped
    }

    /// How a merge planned at the epoch `planned` ended, that gave up as it
    /// was stopped or as a restore began: stale if a restore was made or is
    /// under way, as a merge stopped by one, or both, could never have
    /// committed. One whose gather a restore ended, that then failed before
    /// this is asked, reads as stopped.
    fn given_up(&self, planned: u64) -> Ended {
        let restoring = self.restoring.load(Ordering::SeqCst);
        Ended::Dropped(match self.stale(planned) || restoring {
            true => MergeEnd::Stale,
            false => MergeEnd::Stopped,
        })
    }

    /// What [`Self::merging`] does with its turn: plan, with no lock, and gather, build, upload and load back, and
    /// commit, each phase timed.
    async fn merged_in_turn(
        &self,
        build: MergeBuild,
        planned: Option<u64>,
        stopping: &Stopping,
        flush_first: FlushFirst<'_>,
    ) -> Result<Ended> {
        let build = Arc::new(build);
        let planned = planned.unwrap_or_else(|| self.epoch());
        // Stopped by a take while it held its turn: nothing is walked for a
        // tenant being let go.
        if stopping.is_stopped() {
            return Ok(self.given_up(planned));
        }
        let Some(plan) = self.merge_planned() else {
            return Ok(Ended::Dropped(MergeEnd::Nothing));
        };
        let gate = self.plan_gate.lock().expect("gate lock").clone();
        if let Some(gate) = gate {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
        // The plan was read with no lock held, after the epoch: a restore
        // made since moved the epoch, and one under way has `restoring` set,
        // so either drops it here, before it is marked or reckoned. A restore
        // replaces the state, then moves the epoch, then clears `restoring`:
        // so `restoring` is read first, and the epoch second, and no order of
        // a restore's three steps lets a plan read from its state through.
        // One that begins after this is the gather's to see, and the commit's.
        if self.restoring.load(Ordering::SeqCst) || self.stale(planned) {
            return Ok(Ended::Dropped(MergeEnd::Stale));
        }
        // Its bytes go by this plan, before it is marked planned, so that one
        // that goes back to the queue never reads as planned.
        let bytes = plan.reckoning.peak().saturating_mul(PLANNED_FACTOR);
        if self.merge_builds.limited() && !build.resize(bytes) {
            return Ok(Ended::Short);
        }
        // Marked planned, under the lock a stop is asked under, and the stop
        // looked at first, so that a merge a sweep stopped before this is
        // dropped here and never reckoned.
        match self.marked_planned(stopping) {
            Marking::Planned => {}
            Marking::Stopped => return Ok(self.given_up(planned)),
            Marking::Spared => return Ok(Ended::Refused),
        }
        let MergePlanned {
            merge,
            run,
            reckoning,
            named_at,
            catalog,
        } = plan;
        build.reckon_planned(reckoning.peak());
        let dead = run.dead();
        let names = self.named(named_at, "-merged");
        let gather = self.gathered(
            run,
            planned,
            reckoning,
            named_at,
            names.vectors.clone(),
            catalog.clone(),
        );
        let build_of = Some(build.clone());
        let built = self.built_stopping(gather, catalog.clone(), stopping, build_of, None);
        let built = match built.await {
            // Skipped, not failed: what it would have written would have
            // filled the disk, and what frees that disk comes next. Tried
            // again in a later round.
            Err(StorageError::NoRoom { key, free, wanted }) => {
                tracing::warn!(
                    key,
                    free,
                    wanted,
                    "a merge is skipped: no room on local disk"
                );
                return Ok(Ended::Dropped(MergeEnd::NoRoom));
            }
            built => built?,
        };
        let Some((built, shape)) = built else {
            return Ok(self.given_up(planned));
        };
        let written = MergeRows::built(&self.timings, built.file.rows.len());
        // Both segments, however large, are uploaded without the writer,
        // under names of their own at the position each was built from;
        // `clean` leaves the merge's while it is under way.
        let mut staged = self.staging();
        let encoding = Instant::now();
        let build_of = Some(build.clone());
        let merged = self
            .prepared(names.meta(shape), built, build_of, None, stopping)
            .await;
        let through = matches!(merged, Ok(Some(_)));
        self.phase_ended(MergePhase::Encode, through, encoding);
        let Some(merged) = merged? else {
            return Ok(self.given_up(planned));
        };
        #[cfg(test)]
        let merged = {
            let mut merged = merged;
            merged.built.parts.probe = self.built_probe.lock().expect("probe lock").take();
            merged
        };
        if stopping.stopped(MergeStage::Encoding) {
            return Ok(self.given_up(planned));
        }
        let _keeping = self.keep(&merged.meta);
        let uploading = Uploading::new(build.clone());
        staged.carrying = Some(uploading.clone());
        let upload = Instant::now();
        let uploaded = self
            .upload_stopping(&merged, &mut staged, stopping, Some(&uploading))
            .await;
        self.phase_ended(MergePhase::Upload, matches!(uploaded, Ok(true)), upload);
        if !uploaded? {
            return Ok(self.given_up(planned));
        }
        let loading = Instant::now();
        let fit = self.fit(merged, &catalog, Some(stopping));
        let Some(merged) = stopping.unless_stopped(MergeStage::Loading, fit).await else {
            self.phase_ended(MergePhase::Load, false, loading);
            return Ok(self.given_up(planned));
        };
        let merged = merged.map(|fit| FreedOff::new(fit).of(Some(build.clone())));
        // From here the merge commits, or is dropped by what it finds under
        // the building lock: a stop no longer ends it. Marked so under the
        // lock a stop is asked under, so that every stop is either heeded
        // here or found too late by whoever asked it.
        let heeded = {
            let _under_way = lock(&self.merge_stop);
            let heeded = stopping.is_stopped();
            if !heeded {
                self.merge_past_loading.store(true, Ordering::SeqCst);
                build.past_stopping();
            }
            heeded
        };
        // A stop heeded here wins over what loading back came to: a load
        // given up as it was stopped fails, and is no failure of the merge.
        self.phase_ended(MergePhase::Load, !heeded && merged.is_ok(), loading);
        if heeded {
            return Ok(self.given_up(planned));
        }
        let merged = merged?;
        let gate = self.merge_gate.lock().expect("gate lock").clone();
        if let Some(gate) = gate {
            let charged = build.charged_for((merged.weighing())());
            gate.weighed.store(charged, Ordering::SeqCst);
            gate.reached.notify_one();
            gate.release.notified().await;
        }
        // Flush first what is due, if it has the lock with its turn and is
        // not to be dropped: see `lock_to_commit`, and `flushed_first`.
        let (guard, mut waited) = self.lock_to_commit(&build, merged.weighing()).await;
        let Some(mut guard) = guard else {
            return Ok(self.dropped_for_restore());
        };
        let mut flushed = None;
        let due = self.lag.due(self.partition.read(State::unflushed));
        if due && build.holds_turn() && self.epoch() == planned && (flush_first.may_be_tried)() {
            self.timed(Timed::BuildingWait(Holder::Flush), waited);
            flushed = self.flushed_first(guard, flush_first).await?;
            let again = self.lock_to_commit(&build, merged.weighing()).await;
            let Some(locked) = again.0 else {
                return Ok(match flushed {
                    Some(position) => Ended::DroppedFlushed(MergeEnd::Stale, position),
                    None => self.dropped_for_restore(),
                });
            };
            (guard, waited) = (locked, again.1);
        }
        self.timed(Timed::BuildingWait(Holder::MergeCommit), waited);
        let _building = Building {
            _guard: Some(guard),
            holder: Holder::MergeCommit,
            since: Instant::now(),
            writer: self,
            timed: true,
        };
        let dropped = |end| match flushed {
            Some(position) => Ended::DroppedFlushed(end, position),
            None => Ended::Dropped(end),
        };
        // Not at another epoch than it was planned at: a restore since may
        // have brought the same segments back with other rows live.
        if self.stale(planned) {
            return Ok(dropped(MergeEnd::Stale));
        }
        // Nor with a row the run holds live missing from the merged file,
        // which carrying it out could not place: checked before the turn
        // is taken, as no row comes back to life without a restore, which
        // moves the epoch, and the building lock is held.
        if !self
            .partition
            .read(|state| state.covers(&merge, &dead, &merged))
        {
            tracing::error!(
                "a merged segment lacks a row its run holds live; the merge is dropped"
            );
            return Ok(dropped(MergeEnd::Uncovered));
        }
        let (snapshot, taking) = self.taken_noted();
        let (snapshot, segment) = self
            .flushing(snapshot, &mut staged, &Stopping::never(), None)
            .await?;
        let segment = FreedOff::new(segment);
        let turn = self.turn().await?;
        let position = following(self.partition.read(State::position))?;
        let key = Layout(&self.lease.key).manifest(position, &self.author);
        // Only what holds the building lock replaces segments: a flush
        // since the plan adds segments after the run, and the run is as it
        // was. Were it not, the merged segment would describe nothing there
        // is: nothing is committed, and what was uploaded is deleted.
        let Some(manifest) = self.partition.read(|state| {
            let flushed = segment.as_ref();
            state.merged_manifest(position, &snapshot, flushed, &merge, merged.meta.clone())
        })?
        else {
            return Ok(dropped(MergeEnd::Changed));
        };
        let frame = self.stamped(Kind::Manifest, &manifest, manifest.least_format())?;
        // Kept from here, and let go by the merge: see `Staged::keep`.
        staged.keep();
        let kept = self.partition.read(|state| state.kept(&snapshot));
        let filed = Filed {
            kind: CommitKind::Merge,
            key: &key,
            frame,
            position,
        };
        self.checkpoint(filed, turn, Some(taking), |state| {
            // Run as soon as the commit is known to have landed, with no
            // await between: a merge dropped later has written its rows.
            written.committed();
            let replaced = state.compacted(&merge, merged.into_inner());
            let segment = segment.into_inner();
            let flushed = state.flushed(&key, position, snapshot, segment, Some(kept));
            flushed.and(replaced)
        })
        .await?;
        self.epoch.fetch_add(1, Ordering::SeqCst);
        Ok(Ended::Committed(position))
    }

    /// Flush what is due as a plain flush, under `guard`, the lock a merge
    /// waited for to commit, and give it back: right before the commit, so
    /// that the commit's hold is its checks, its state change and the few
    /// rows since, not a flush of up to a backlog that a tenant's flushes
    /// would wait behind. Returns the position, if it went through.
    ///
    /// A flush that holds the lock goes on to its end, as cut off it would
    /// leave what it built running, beside the commit's build of the same
    /// rows, and its commit given up halfway closes the writer. If it fails
    /// the rows go with the commit, as they always did, and nothing is
    /// lost. If it closed the writer the merge ends here, as a commit
    /// would be refused once it had built the rows again. A stop can't end
    /// it, being past where a stop ends a merge, nor is it asked whether the
    /// hold is lost, as the merge it goes before commits all the same. Losing
    /// the hold aborts it only where it aborts the task that runs the merge,
    /// one of the tenant's own: a request's merge goes on, this flush with
    /// it, and commits if the lease is still this writer's. Either way the
    /// rows are in the log.
    async fn flushed_first(
        &self,
        guard: MutexGuard<'_, ()>,
        flush_first: FlushFirst<'_>,
    ) -> Result<Option<LogPosition>> {
        let mut building = Building {
            _guard: Some(guard),
            holder: Holder::Flush,
            since: Instant::now(),
            writer: self,
            timed: true,
        };
        let flushed = self
            .flushing_held(&mut building, &|| false, &Stopping::never(), None)
            .await;
        (flush_first.tried)(flushed.is_ok());
        match flushed {
            Ok(position) => Ok(Some(position)),
            Err(error) if self.is_closed() => Err(error),
            Err(error) => {
                tracing::warn!(partition = %self.lease.key, %error, "a flush before a merge's commit failed; its rows go with the commit");
                Ok(None)
            }
        }
    }

    /// The building lock for a merge past loading, holding `merged`, to
    /// flush and commit under, and how long it waited: one place in the
    /// lock's queue from the first, so that nothing behind it goes first.
    /// With its turn it waits at most [`crate::TURN_IDLE_AT_MOST`], and
    /// until a restore is seen to hold the lock, which holds it for longer
    /// than that. Then the turn goes back, and the merge waits on: it has
    /// done its work, and only commits, unless a restore is seen, when no
    /// guard is given back and the merge is dropped, so that what it holds
    /// is not held through the restore. A merge with no turn, or one that
    /// gave it back here, flushes its rows along with its commit, however
    /// many, up to the backlog, as what waited this long is no flush's
    /// place to add to.
    async fn lock_to_commit(
        &self,
        build: &MergeBuild,
        weighing: impl FnOnce() -> usize + Send + 'static,
    ) -> (Option<MutexGuard<'_, ()>>, Duration) {
        let asked = Instant::now();
        // Counted, so that a clean that gives way does so to this too.
        let _wanted = Wanting::new(&self.building_wanted);
        self.building_asked.notify_waiters();
        let building = self.building.lock();
        tokio::pin!(building);
        if build.holds_turn() {
            let at_most = build.builds().idle_at_most();
            let with_its_turn = async {
                tokio::select! {
                    biased;
                    guard = &mut building => Some(guard),
                    () = self.restore_seen() => None,
                    () = tokio::time::sleep(at_most) => None,
                }
            };
            let held = with_its_turn.await;
            self.timed(Timed::Merge(MergePhase::TurnIdle), asked.elapsed());
            if let Some(guard) = held {
                return (Some(guard), asked.elapsed());
            }
            // Weighed first, or it would read as holding nothing meanwhile.
            // Not weighed, it goes on holding what its turn took.
            let weighed = at_once(weighing).await;
            let holding = weighed.unwrap_or_else(|_| build.granted());
            build.give_turn_back(holding);
        }
        // With no turn, what it holds stays against the allowance, and a
        // restore would have it held until it ends, for a merge that could
        // not then commit: none is waited out.
        let guard = if build.holds_turn() {
            Some(building.await)
        } else {
            tokio::select! {
                biased;
                () = self.restore_seen() => None,
                guard = &mut building => Some(guard),
            }
        };
        (guard, asked.elapsed())
    }

    /// A merge that gave its turn back, dropped as a restore began: what it
    /// built and uploaded goes, and should the restore fail, its segments
    /// are there to be merged again.
    fn dropped_for_restore(&self) -> Ended {
        tracing::info!(
            partition = %self.lease.key,
            "a merge waiting to commit is dropped for a restore"
        );
        Ended::Dropped(MergeEnd::Stale)
    }

    /// Done once a restore is seen to have begun, which holds the building
    /// lock from before that until it ends.
    async fn restore_seen(&self) {
        while !self.restoring.load(Ordering::SeqCst) {
            tokio::time::sleep(ASKS_EVERY).await;
        }
    }

    /// [`Self::merging`], held to the room in memory there is now, and
    /// whether dead rows are being reclaimed: a merge is then planned by
    /// [`State::merge_reclaiming`].
    fn merging_in_room(&self) -> (Merging, bool) {
        let reclaiming = self.partition.state.reclaiming();
        let merging = match reclaiming {
            true => self.merging.reclaiming(),
            false => self.merging,
        };
        let merging = Merging {
            room: self.merge_builds.room(),
            ..merging
        };
        (merging, reclaiming)
    }

    /// Count a merge passed over for want of room, and say so once it has
    /// been passed over [`SAID_PASSED_OVER`] times in a row, and as often
    /// again: it is not to be stuck unseen.
    fn note_passed_over(&self, passed_over: bool) {
        if !passed_over {
            self.passed_over.store(0, Ordering::SeqCst);
            return;
        }
        self.merge_builds.passed_over_for_room();
        let times = self.passed_over.fetch_add(1, Ordering::SeqCst) + 1;
        if times.is_multiple_of(SAID_PASSED_OVER) {
            tracing::warn!(
                partition = %self.lease.key,
                times,
                "a merge due keeps being passed over: there is no room in memory for it"
            );
        }
    }

    /// Count and tell of each stale segment of `keys`, left over the cap,
    /// the first time it is found so.
    fn note_over_cap(&self, keys: Vec<String>) {
        let mut seen = lock(&self.over_cap);
        for key in keys {
            if seen.insert(key.clone()) {
                self.merge_builds.left_over_cap();
                tracing::warn!(
                    partition = %self.lease.key,
                    segment = %key,
                    "a segment with dead rows is not rewritten: its rewrite is reckoned over the cap"
                );
            }
        }
    }

    /// The merge most worth doing, as the state stands, with all it takes
    /// of the state: all a merge does, with no lock but the state's read, before
    /// it gathers, a walk of its run's segments, and of each run the plan
    /// tries where a cap is set.
    fn merge_planned(&self) -> Option<MergePlanned> {
        let spills = self.partition.blobs.spills();
        let spilled = spills.as_ref().map(Spills::held_going_up);
        let (merging, reclaiming) = self.merging_in_room();
        self.partition.read(|state| {
            let merge = match reclaiming {
                true => state.merge_reclaiming(&merging, spilled),
                false => state.merge_within(&merging, spilled),
            };
            let merge = merge.0?;
            let above = self.merging.clustered_above;
            Some(MergePlanned {
                run: state.merge_run(&merge),
                reckoning: state.merge_reckoning(&merge, above, spilled),
                named_at: state.position(),
                catalog: state.catalog().clone(),
                merge,
            })
        })
    }

    /// The work of gathering `run`'s rows at `named_at`, with what they
    /// come to in a segment's shape, for a merge planned at the epoch
    /// `planned`: for the merge's own work off the async threads, with no
    /// lock held, so that flushes, commits and searches go on through it,
    /// and no async thread waits on it. Copied a chunk at a time, it gives
    /// up within a chunk of a stop, or of a restore that has begun or been
    /// made since the plan, which would only drop the merge at its commit:
    /// and, last of all, before its frame is sealed. Its vectors go into
    /// the store's cache if it has one, each write waited for where a stop
    /// finds it, and a disk that fails one fails the merge, whose plan
    /// counted on their not being held.
    fn gathered(
        &self,
        run: Run,
        planned: u64,
        reckoning: Reckoning,
        named_at: LogPosition,
        vectors_key: String,
        catalog: Catalog,
    ) -> impl FnOnce(&Stopping, Option<&MergeBuild>, OnPool<'_>) -> RowsToBuild<Shape> + Send + 'static
    {
        let (epoch, restoring) = (self.epoch.clone(), self.restoring.clone());
        let above = self.merging.clustered_above;
        let (timings, key) = (self.timings.clone(), self.lease.key.clone());
        let (spills, runtime) = (self.partition.blobs.spills(), Handle::current());
        let last_spilled = self.last_spilled.clone();
        let builds = self.merge_builds.clone();
        move |stopping, build, on| {
            // On the pool of the merge's slot, as the rest of the build is,
            // and timed as the copy.
            on.section("gathering", || {
                let gathering = Instant::now();
                let mut goes_on = |rows| {
                    if let Some(build) = build {
                        build.gathering(rows, stopping);
                    }
                    let stopped = stopping.stopped(MergeStage::Gathering);
                    let restoring =
                        restoring.load(Ordering::SeqCst) || epoch.load(Ordering::SeqCst) != planned;
                    !stopped && !restoring
                };
                let given_up = |gathering: Instant| {
                    let phase = Timed::MergeGivenUp(MergePhase::Gather);
                    timings.record(phase, &key, gathering.elapsed());
                };
                let spill =
                    spills.map(|spills| spills.asked(runtime, stopping.clone(), vectors_key));
                let merged = run.merged(named_at, GATHERED_AT_ONCE, spill, &mut goes_on);
                if !matches!(merged, Ok(Some(_))) {
                    given_up(gathering);
                }
                let Some((file, vectors, copied)) = merged? else {
                    return Ok(None);
                };
                last_spilled.store(vectors.spilled_bytes(), Ordering::SeqCst);
                let tombstones = file.tombstones.len();
                let shape = Shape::of_gathered(&catalog, &file.rows, &vectors, tombstones, above);
                // Asked once more, as what comes next, sealing the frame,
                // sums every vector with nothing to ask it.
                if !goes_on(file.rows.len()) {
                    given_up(gathering);
                    return Ok(None);
                }
                if let Some(build) = build {
                    let planned = reckoning.peak();
                    let reckoning = reckoning.gathered(copied, &vectors);
                    // With no rows it may plan nothing, and the buffer of an
                    // empty gathering is over 2.6 times that.
                    if !file.rows.is_empty() && builds.gathered_over_plan(planned, reckoning.peak())
                    {
                        tracing::error!(
                            partition = %key,
                            planned,
                            ?reckoning,
                            "a merge gathered far more than it planned; it is built all the same"
                        );
                    }
                    build.reckon_made((reckoning.rows + reckoning.indexed) as usize);
                    build.reckon(reckoning.peak());
                }
                timings.record(Timed::Merge(MergePhase::Gather), &key, gathering.elapsed());
                Ok(Some((file, Some(vectors), shape)))
            })
        }
    }

    /// A merge's turn among the node's merge builds: `None` if the merge is
    /// stopped first, or a flush falls due while it waits for one, or the
    /// writer is restoring as it is asked for or, under an allowance, begins
    /// to as it waits, when the merge would only be dropped. It plans
    /// with the turn and no lock, so a flush, a clean or a restore holding
    /// the building lock costs it neither the turn nor an idle one: the
    /// plan is one read of the state, as it was under the lock.
    async fn merge_turn(
        &self,
        stopping: &Stopping,
        flush_due: &(dyn Fn() -> bool + Sync),
        bytes: usize,
    ) -> Result<Option<MergeBuild>> {
        if self.restoring.load(Ordering::SeqCst) {
            // Its place, or a turn kept for it, is given up too.
            lock(&self.merge_place).take();
            return Ok(None);
        }
        let asked_turn = Instant::now();
        let turn = self.merge_builds.turn(
            &self.lease.key,
            stopping,
            flush_due,
            &self.merge_place,
            bytes,
        );
        // Under an allowance, a restore seen as it waits ends the wait and
        // gives up its place, so that nothing behind it waits for bytes it
        // will not use.
        let turn = tokio::select! {
            biased;
            () = self.restore_seen(), if self.merge_builds.limited() => {
                lock(&self.merge_place).take();
                None
            }
            turn = turn => turn?,
        };
        if turn.is_some() {
            self.timed(Timed::Merge(MergePhase::Turn), asked_turn.elapsed());
        }
        Ok(turn)
    }

    /// Stop the merge under way, if one is: it gives up at the next row or
    /// block of rows it comes to, or at once if it waits on the store or the
    /// disk, and leaves nothing behind. One past loading back what it built
    /// commits, or is dropped, as it would have been. A merge begun after
    /// this is not stopped. Returns whether a merge was under way to stop.
    pub fn stop_merges(&self) -> bool {
        self.stopping_merges().under_way
    }

    /// As [`Self::stop_merges`], for whoever counts merges stopped. Returns
    /// whether this stopped a merge: one was under way, not stopped already
    /// nor past where a stop ends it, so that a merge is counted once,
    /// however often it is asked. An attempt that has yet to find out there
    /// is nothing to merge is under way too, for the moment it takes to.
    pub fn stop_merges_counted(&self) -> bool {
        self.stopping_merges().stopped
    }

    fn stopping_merges(&self) -> MergesStopping {
        let under_way = lock(&self.merge_stop);
        self.stopping_merges_under(&under_way)
    }

    /// As [`Self::stopping_merges`], with `merge_stop`'s lock held by the
    /// caller, as `under_way`.
    fn stopping_merges_under(&self, under_way: &Option<Stop>) -> MergesStopping {
        self.merges_stopped.fetch_add(1, Ordering::SeqCst);
        let stopping = if let Some(stop) = under_way {
            // Too late for one past loading back: counted, for tests that
            // tell a stop too late from one not heeded.
            let too_late = self.merge_past_loading.load(Ordering::SeqCst);
            if too_late {
                self.stops_past_loading.fetch_add(1, Ordering::SeqCst);
            }
            let stopped_already = stop.is_stopped();
            stop.stop();
            MergesStopping {
                under_way: true,
                stopped: !stopped_already && !too_late,
            }
        } else {
            MergesStopping {
                under_way: false,
                stopped: false,
            }
        };
        // A place kept among those waiting for a turn, or a turn kept for
        // the next merge, is given up: once stopped, so that a merge giving
        // way meanwhile, which keeps its place only unstopped, as it sees
        // under this lock, leaves none behind.
        lock(&self.merge_place).take();
        stopping
    }

    /// As [`Self::stop_merges_counted`], for a caller that is about to abort
    /// the tasks `aborting` says, after which a stop is not all that ends a
    /// merge: one past loading back what it built, on one of those tasks,
    /// is lost with it. Such a merge is lost at once, or as its commit is
    /// cut, and that may close the writer; if the commit lands first it was
    /// not lost after all, and there is no telling from here. Returns
    /// whether this stopped a merge, or is about to cut one off. A merge on
    /// any other task, as a request's, goes on to its commit.
    pub fn stop_merges_aborting(&self, aborting: impl Fn(tokio::task::Id) -> bool) -> bool {
        let stopped = self.stop_merges_counted();
        // Stopped now: a merge past loading stays so until it ends.
        let cut_off = lock(&self.merge_stop).is_some()
            && self.merge_past_loading.load(Ordering::SeqCst)
            && lock(&self.merge_task).is_some_and(aborting);
        stopped || cut_off
    }

    /// What a sweep does to the merges of a tenant it takes out to let go,
    /// in one call under the lock a merge's stop is asked under.
    ///
    /// A merge that has planned, unless stopped already, has the tenant
    /// spared for it (see [`Self::spare_merges`]); a rows pass under way
    /// leaves the writer as it is. Otherwise no merge or rows pass begins on the
    /// writer from now on, and the merge under way, queued for a turn or
    /// yet to find there is nothing to do, is stopped: this says whether it
    /// was this that stopped it, so that it is counted once. The lock a
    /// place kept for a turn is given up under is taken with
    /// `merge_stop`'s held, which nothing else takes in the other order.
    #[doc(hidden)]
    pub fn end_merges_unless_held(&self) -> MergesEnded {
        let under_way = lock(&self.merge_stop);
        let planned = under_way.as_ref().is_some_and(|stop| !stop.is_stopped())
            && self.merge_planned_mark.load(Ordering::SeqCst);
        if planned {
            self.merges_spared.store(true, Ordering::SeqCst);
            return MergesEnded::Planned;
        }
        if self.rows_passes.load(Ordering::SeqCst) > 0 {
            return MergesEnded::RowsPassing;
        }
        self.merges_closed.store(true, Ordering::SeqCst);
        let stopping = self.stopping_merges_under(&under_way);
        MergesEnded::Ended {
            stopped: stopping.stopped,
        }
    }

    /// The merge under way that a stop would end and that has planned, as
    /// its place among the node's plans: the later the greater. None queued
    /// for a turn, stopped already, or past loading back what it built.
    #[doc(hidden)]
    pub fn planned_at(&self) -> Option<u64> {
        let under_way = lock(&self.merge_stop);
        self.planned_at_under(&under_way)
    }

    fn planned_at_under(&self, under_way: &Option<Stop>) -> Option<u64> {
        let stoppable = under_way.as_ref().is_some_and(|stop| !stop.is_stopped())
            && self.merge_planned_mark.load(Ordering::SeqCst)
            && !self.merge_past_loading.load(Ordering::SeqCst);
        stoppable.then(|| self.merge_planned_order.load(Ordering::SeqCst))
    }

    /// Stop the merge [`Self::planned_at`] gave as `order`, if it still is
    /// one a stop ends, all under the lock it is asked under. That merge and
    /// no other: one waiting behind it goes on. With `close`, and no rows
    /// pass under way, no merge or rows pass begins on the writer from now
    /// on, as for a tenant being let go.
    #[doc(hidden)]
    pub fn stop_planned(&self, order: u64, close: bool) -> StoppedPlanned {
        let under_way = lock(&self.merge_stop);
        if self.planned_at_under(&under_way) != Some(order) {
            return StoppedPlanned::Not;
        }
        if let Some(stop) = under_way.as_ref() {
            stop.stop();
        }
        if !close || self.rows_passes.load(Ordering::SeqCst) > 0 {
            return StoppedPlanned::Kept;
        }
        self.merges_closed.store(true, Ordering::SeqCst);
        StoppedPlanned::Closed
    }

    /// Have each merge's build panic from now on, or not. For tests that
    /// show a merge that panics leaves no stop behind.
    #[doc(hidden)]
    pub fn panic_merges_in_build(&self, panics: bool) {
        self.merge_panics.store(panics, Ordering::SeqCst);
    }

    /// How many bytes of vectors the last merge this writer gathered on
    /// local disk, none if it gathered them in memory. For tests.
    #[doc(hidden)]
    pub fn last_spilled(&self) -> usize {
        self.last_spilled.load(Ordering::SeqCst)
    }

    /// How many rows' tokens the last flush or merge held at once, at the
    /// most, as it indexed its rows: split and not yet indexed. Counts what
    /// the build says it holds; only the allocator tells of tokens kept
    /// after they are indexed. For tests.
    #[doc(hidden)]
    pub fn last_tokenized_at_once(&self) -> usize {
        self.last_tokenized_at_once.load(Ordering::SeqCst)
    }

    /// How many stops came too late: to a merge already past loading back
    /// what it built, from where it commits whatever comes. For tests.
    #[doc(hidden)]
    pub fn stops_past_loading(&self) -> u64 {
        self.stops_past_loading.load(Ordering::SeqCst)
    }

    /// Whether a merge is under way, its stop where [`Self::stop_merges`]
    /// finds it. For tests.
    #[doc(hidden)]
    pub fn merge_under_way(&self) -> bool {
        lock(&self.merge_stop).is_some()
    }

    /// Have each merge from now on stop itself the first time it asks in
    /// `stage`, or none if `None`. For tests that show each stage asks.
    #[doc(hidden)]
    pub fn stop_merges_at(&self, stage: Option<MergeStage>) {
        *lock(&self.merge_stop_at) = stage;
    }

    /// Whether the coordinator says this writer's lease is the one
    /// committed under still. Only the generation is compared: commits
    /// under way may have moved the position meanwhile.
    async fn still_leased(&self) -> Result<bool> {
        let within = self.commit_within();
        let asked = self.coordinator.committed(&self.lease.key);
        let committed = tokio::time::timeout(within, asked).await.map_err(|_| {
            let reason = format!("the coordinator did not say what is committed within {within:?}");
            CoordinatorError::backend(std::io::Error::new(std::io::ErrorKind::TimedOut, reason))
        })??;
        Ok(committed.is_some_and(|committed| committed.generation == self.lease.generation))
    }

    /// Keep `meta`'s files from [`Self::clean`] until what is given back is
    /// dropped.
    fn keep(&self, meta: &SegmentMeta) -> Keeping {
        let keys: Vec<String> = [Some(&meta.key), meta.index.as_ref(), meta.vectors.as_ref()]
            .into_iter()
            .flatten()
            .cloned()
            .collect();
        self.keeping
            .lock()
            .expect("keeping lock")
            .extend(keys.iter().cloned());
        Keeping {
            keeping: self.keeping.clone(),
            keys,
        }
    }

    /// How many files merges under way keep from [`Self::clean`] now. For
    /// tests.
    #[doc(hidden)]
    pub fn kept_while_merging(&self) -> usize {
        self.keeping.lock().expect("keeping lock").len()
    }

    /// How many flushes have asked for the building lock since the writer
    /// opened, each counted as it begins to wait for it, not one a node
    /// makes under a lock it holds already. For tests that need a flush
    /// to be queued for the lock.
    #[doc(hidden)]
    pub fn flushes_asked_for_building(&self) -> usize {
        self.flushes_asked.load(Ordering::SeqCst)
    }

    /// How many a clean that gives way would give way to are waiting for the
    /// building lock. For tests.
    #[doc(hidden)]
    pub fn waiting_for_building(&self) -> usize {
        self.building_wanted.load(Ordering::SeqCst)
    }

    /// How many cleans have asked for the building lock since the writer
    /// opened, as [`Self::flushes_asked_for_building`] counts flushes.
    #[doc(hidden)]
    pub fn cleans_asked_for_building(&self) -> usize {
        self.cleans_asked.load(Ordering::SeqCst)
    }

    /// Hold every checkpoint from now on once it is committed and adopted,
    /// before it frees what it took out of memory, at the gate given back,
    /// until it is released. For tests that cut a flush there.
    #[doc(hidden)]
    pub fn hold_checkpoints_once_adopted(&self) -> Arc<MergeGate> {
        let gate = Arc::new(MergeGate::default());
        *self.adopted_gate.lock().expect("gate lock") = Some(gate.clone());
        gate
    }

    /// Hold no checkpoint from now on, as before
    /// [`Self::hold_checkpoints_once_adopted`]. One held already waits
    /// until its gate is released.
    #[doc(hidden)]
    pub fn stop_holding_checkpoints(&self) {
        *self.adopted_gate.lock().expect("gate lock") = None;
    }

    /// Hold every merge from now on between its build and its commit, at
    /// the gate given back, until it is released. For tests that make
    /// things happen meanwhile.
    #[doc(hidden)]
    pub fn hold_merges_before_commit(&self) -> Arc<MergeGate> {
        let gate = Arc::new(MergeGate::default());
        *self.merge_gate.lock().expect("gate lock") = Some(gate.clone());
        gate
    }

    /// Hold every merge from now on as it has planned, with its turn, no
    /// lock held and its plan not yet marked, at the gate given back, until
    /// it is released. For tests that make a sweep meet a merge there.
    #[doc(hidden)]
    pub fn hold_merges_at_plan(&self) -> Arc<MergeGate> {
        let gate = Arc::new(MergeGate::default());
        *self.plan_gate.lock().expect("gate lock") = Some(gate.clone());
        gate
    }

    /// Hold every merge from now on as it is asked for, before it has looked
    /// for any stop, at the gate given back, until it is released. For tests
    /// that lose a hold there.
    #[doc(hidden)]
    pub fn hold_merges_as_asked(&self) -> Arc<MergeGate> {
        let gate = Arc::new(MergeGate::default());
        *self.asked_gate.lock().expect("gate lock") = Some(gate.clone());
        gate
    }

    /// Hold every rows pass from now on off the async threads, holding what
    /// it passes over of the segments, at the gate given back, until it is
    /// released. For tests that make a sweep meet a rows pass there.
    #[doc(hidden)]
    pub fn hold_rows_passes(&self) -> Arc<MergeGate> {
        let gate = Arc::new(MergeGate::default());
        *lock(&self.rows_pass_gate) = Some(gate.clone());
        gate
    }

    /// Hold merges no more: a merge from now on goes straight from its
    /// build to its commit. For tests.
    #[doc(hidden)]
    pub fn stop_holding_merges(&self) {
        *self.merge_gate.lock().expect("gate lock") = None;
    }

    /// Delete the partition's files that nothing needs any more: a stale
    /// writer's uploads, and the segments and manifests that merges and
    /// checkpoints have replaced. Everything reached from any head written
    /// in the last `grace` stays, and from the head just before the oldest
    /// of them, so that the partition can be put back as it was at any
    /// moment in that window and as it stood when the window began, and a
    /// reader that took the committed position within it still finds its
    /// files. Nothing at or ahead of this writer's position is touched,
    /// which keeps a newer writer's uploads safe whatever the clocks say.
    /// Returns how many files were deleted.
    ///
    /// `grace` is taken as it is given, and nothing here checks it: it is
    /// the whole margin between this and a restore to a point of the
    /// partition's restore window, which names files this takes for litter
    /// once they are older. Whoever calls this with less than that window
    /// and, on top, the time a file may be in the store before its commit,
    /// a restore may wait behind a call of this, and the clocks may differ
    /// by, may delete files such a restore needs, and that is the caller's
    /// breach. The first of those is as long as a publish may take: the
    /// time within which a failed put of the head file is tried again, 15
    /// seconds or half the lease if that is shorter, then the upload, one
    /// request to the store for a file of one part and as many as its parts
    /// and three more for a larger one, plus its copy to local disk, which
    /// is made once the store has it, plus three tries to commit, each a
    /// quarter of the lease or as long as the coordinator is given if that
    /// is less, and the waits between them.
    /// The second is the minute a call of this is given to find what to
    /// delete, in which it reads the clock: it may hold the building lock
    /// for longer, but deletes only what it found then. A reader of a
    /// committed position has that window and the margin to fetch its
    /// files in, each given two requests a part
    /// ([`Transfers::read_within`]), which a file of several parts may
    /// outlast where the window is short. A node refuses a margin under
    /// a quarter of an hour, or under three requests to the store, which
    /// covers a head file of one part under a lease and a coordinator's
    /// bound near their defaults and no more; nor does any margin cover a
    /// clock wrong by more than it, or a flush or a merge that holds the
    /// building lock for longer. Deciding this by the coordinator's rows
    /// instead of by time is the clean floor's, a change of its own.
    ///
    /// What is needed is decided by the committed chain alone: it is walked
    /// back to the latest checkpoint before the oldest recent file, and
    /// everything before that checkpoint which no checkpoint on the way
    /// lists goes. A restore's checkpoint lists segments far older than
    /// itself, which stay for as long as it is on the way.
    ///
    /// What a clean has deleted stays deleted, and nothing else is taken
    /// for it (DW-681). Each clean deletes the checkpoint before the one it
    /// deletes below, and a later one that keeps more, because a file under
    /// an old position is young to it or because it is given more grace or
    /// reckons by a clock behind, walks back to that checkpoint. Before its
    /// first delete a clean therefore records, in the coordinator and as
    /// the holder of its lease, the checkpoint it deletes below, and the
    /// record is only ever raised; so every checkpoint a clean has deleted
    /// lies below the one recorded. A walk that has passed the recorded
    /// checkpoint and finds a checkpoint's predecessor missing ends there,
    /// as a walk whose floor were that checkpoint would. Anywhere else a
    /// predecessor missing is a file lost by something other than a clean,
    /// and the clean fails for it and deletes nothing, as does one whose
    /// predecessor cannot be read, or whose record cannot be. A record that
    /// names no checkpoint of this chain is never passed, and is said so.
    ///
    /// While the partition's history is shipped to a backup store, nothing
    /// at or above the cap the run holds cleans to is deleted (DW-668 PR
    /// 6): the clean's base is the newest checkpoint at or below it, and
    /// every checkpoint above it, each on the chain, is walked and keeps
    /// what it lists, old keys a restore put back included. The cap trails
    /// what the run has shipped, so a run that lags, or has stalled, pins
    /// every file from the cap up and the partition's storage grows until
    /// it ships on: the node's lag and stall alarm is for that, and must
    /// be in place before shipping is switched on.
    ///
    /// Nothing younger than `grace` by this node's clock against the
    /// store's date is deleted, whatever the chain says: a walk that ends
    /// at what an earlier clean deleted has young files below it, which a
    /// writer left behind or a put that landed late put there, or a restore
    /// from a backup that fetches files back before it commits them.
    /// The files are listed first, and the head read after, with the
    /// writer held for just that reading so that no commit is in flight: a
    /// file this writer uploaded and had not yet published when the
    /// listing was taken is reached by then or belongs to a commit that
    /// failed.
    ///
    /// A flush, a merge and a restore upload their segments' files without
    /// the writer, under a name of their own: a flush's and a merge's under
    /// the position of the partition they were built from, a restore's
    /// under the position it commits, which is past that.
    /// - A flush and a restore hold the building lock from before they read
    ///   the partition until they commit or fail. Only what holds it commits
    ///   checkpoints, so none is committed past the partition's position
    ///   while their files wait to be published, and log commits do not move
    ///   the checkpoint this deletes below: their files sit at or past the
    ///   latest checkpoint, never below it.
    /// - A merge does not: it plans with no lock, gathers,
    ///   builds, uploads and loads its segment without it, and takes it
    ///   again only to commit (merge note, step 2). Meanwhile flushes commit checkpoints
    ///   past the position its files are named at, so they can sit below the
    ///   latest checkpoint, and this could reach them. Two things keep them:
    ///   while the merge is under way its files are in the writer's
    ///   keep-set, which this never deletes from, however old; and the
    ///   young-file floor, a file younger than `grace` holding what this
    ///   deletes below to under its position (the merge's planned position,
    ///   less one). A writer that takes over from another has its own,
    ///   empty, keep-set and may delete the other's merge files once they
    ///   are older than `grace`: safe only because the old writer's commit
    ///   is fenced (`publish` refuses a commit of the old lease), so no head
    ///   ever names them.
    ///
    /// None of these files is deleted until a checkpoint after them has
    /// been committed and, if they were never published, until they are
    /// older than `grace` and kept by no merge under way.
    ///
    /// The building lock is held until the last file is deleted, not only
    /// while what to delete is worked out. Let go before, a restore could
    /// commit meanwhile a checkpoint that lists segments older than the
    /// one this deletes below, which nothing on the way listed when the
    /// chain was walked, and they would be deleted from under it. So that
    /// a flush, a merge or a restore never waits long for it, one call
    /// deletes at most [`Self::CLEANED_AT_ONCE`] files, several at a time,
    /// and stops asking for more after a minute; what is left goes with
    /// the next call, which finds it again. Finding what to delete is
    /// given a minute too, and a call that takes longer fails. What it had
    /// read of the chain by then is kept, as far as there is room
    /// (`WALKED_KEPT_AT_MOST` for all the writers of a process, and
    /// `WALKED_TURN_AT_MOST` more for the one with the turn), and the next
    /// goes on from it. Nothing is deleted until one call has
    /// the whole chain above the checkpoint it deletes below.
    pub async fn clean(&self, grace: Duration) -> Result<usize> {
        self.clean_giving_way(grace, &|| false).await
    }

    /// As [`Self::clean`], giving way to a caller that wants nothing more
    /// deleted, as once its hold on the tenant is lost: refused with
    /// [`StorageError::Closed`]. `given_up` is asked once this holds the
    /// building lock, again once what to delete is found, and before each
    /// lot it deletes.
    pub async fn clean_giving_way(
        &self,
        grace: Duration,
        given_up: &(dyn Fn() -> bool + Sync),
    ) -> Result<usize> {
        self.cleaning(grace, false, given_up).await
    }

    /// As [`Self::clean_giving_way`], and it also stops as soon as anything
    /// else waits for the building lock: what it had read is kept, and it
    /// returns what it had deleted. For a clean tried again between rounds.
    #[doc(hidden)]
    pub async fn clean_yielding(
        &self,
        grace: Duration,
        given_up: &(dyn Fn() -> bool + Sync),
    ) -> Result<usize> {
        self.cleaning(grace, true, given_up).await
    }

    /// Whether the last clean stopped with work left that is worth trying
    /// again soon: its walk ran out of time having got further, it gave
    /// way, or it stopped part way through its deletions.
    #[doc(hidden)]
    pub fn clean_unfinished(&self) -> bool {
        self.clean_unfinished.load(Ordering::SeqCst)
    }

    /// Until something but a clean waits for the building lock.
    async fn another_waits(&self) {
        loop {
            let told = self.building_asked.notified();
            tokio::pin!(told);
            told.as_mut().enable();
            if self.building_wanted.load(Ordering::SeqCst) > 0 {
                return;
            }
            told.await;
        }
    }

    async fn cleaning(
        &self,
        grace: Duration,
        giving_way: bool,
        given_up: &(dyn Fn() -> bool + Sync),
    ) -> Result<usize> {
        let wanted = || match given_up() {
            true => Err(StorageError::Closed),
            false => Ok(()),
        };
        self.not_lost()?;
        let mut building = self.building(Holder::Clean).await;
        if let Err(refused) = wanted() {
            building.built_nothing();
            return Err(refused);
        }
        // Before the minute begins: a call that runs out while still listing
        // has read nothing, whatever the last one read.
        {
            let mut walked = self.walked.lock().await;
            walked.added = 0;
            walked.asked = false;
        }
        let unneeded = tokio::time::timeout(CLEANING_WITHIN, self.unneeded(grace));
        let found = tokio::select! {
            biased;
            () = self.another_waits(), if giving_way => {
                self.clean_unfinished.store(true, Ordering::SeqCst);
                return Ok(0);
            }
            found = unneeded => found,
        };
        let Ok(found) = found else {
            self.walk_timed_out().await;
            return Err(StorageError::Blob {
                key: Layout(&self.lease.key).prefix(),
                source: format!("what to clean up was not found within {CLEANING_WITHIN:?}").into(),
            });
        };
        let deleted = match found.and_then(|found| wanted().map(|()| found)) {
            Ok(found) => self.deleted(found, giving_way, given_up).await,
            Err(error) => Err(error),
        };
        match deleted {
            Ok(Deleted {
                count,
                cut_short,
                full,
            }) => {
                self.clean_unfinished.store(cut_short, Ordering::SeqCst);
                // The turn is kept until there is no more to delete, as a
                // walk begun afresh would read the whole chain again.
                if !cut_short && !full {
                    let mut walked = self.walked.lock().await;
                    walked.room.end(walked.id, walked.read, None);
                    walked.read = 0;
                }
                Ok(count)
            }
            Err(error) => {
                self.clean_unfinished.store(false, Ordering::SeqCst);
                let walked = self.walked.lock().await;
                walked
                    .room
                    .end(walked.id, walked.read, Some("the clean failed"));
                // Nor does it hold back those behind it in the queue.
                walked.room.unqueue(walked.id);
                Err(error)
            }
        }
    }

    /// A walk ran out of time: worth trying again soon if it got further,
    /// and the turn is another's if it did not.
    async fn walk_timed_out(&self) {
        let walked = self.walked.lock().await;
        let further = walked.added > 0;
        self.clean_unfinished.store(further, Ordering::SeqCst);
        if !further {
            walked.room.end(
                walked.id,
                walked.read,
                Some("a call ran out of time having read nothing further"),
            );
        }
        // A call that never came to ask for the turn leaves the queue for it:
        // it found room, or got nowhere, and one left there would hold back
        // those behind it. One that asked stays, though it kept nothing, as
        // one waiting does however well it reads.
        if !walked.asked {
            walked.room.unqueue(walked.id);
        }
    }

    async fn deleted(
        &self,
        found: Unneeded,
        giving_way: bool,
        given_up: &(dyn Fn() -> bool + Sync),
    ) -> Result<Deleted> {
        let Unneeded {
            orphans,
            notes,
            below,
        } = found;
        if let (Some(below), false) = (below, orphans.is_empty()) {
            self.recorded(below).await?;
        }
        // A few at a time, each lot only once the coordinator has said
        // again that the partition is this writer's still and where it has
        // it: see `current`.
        let blobs = &self.partition.blobs;
        let out_of_time = tokio::time::sleep(CLEANING_WITHIN);
        tokio::pin!(out_of_time);
        let mut deleted = 0;
        for lot in orphans
            .chunks(CLEANING_AT_ONCE)
            .chain(notes.chunks(CLEANING_AT_ONCE))
        {
            self.current().await?;
            if given_up() {
                return Err(StorageError::Closed);
            }
            let deleting = try_join_all(lot.iter().map(|key| blobs.delete(key)));
            tokio::select! {
                biased;
                () = &mut out_of_time => break,
                done = deleting => done.map(|_| deleted += lot.len())?,
            }
            if giving_way && self.building_wanted.load(Ordering::SeqCst) > 0 {
                break;
            }
        }
        tracing::debug!(partition = %self.lease.key, deleted, "cleaned");
        Ok(Deleted {
            count: deleted,
            cut_short: deleted < orphans.len() + notes.len(),
            full: orphans.len() == Self::CLEANED_AT_ONCE,
        })
    }

    /// Where the partition is, once the coordinator has said that it is
    /// this writer's still and committed just there: asked with the writer
    /// held, so that no commit of its own is under way.
    ///
    /// Cleaning up commits nothing, so no coordinator refuses it, and what
    /// it deletes is decided by the chain as its writer has it. A writer
    /// whose lease another has taken has not seen what that one committed:
    /// a restore since may have put back into use segments this one takes
    /// for litter. So it asks before it works out what to delete, and
    /// again before each lot it deletes. What is left is a lot already
    /// asked for when the lease is lost, which may land after another
    /// writer has taken the lease. A restore from a backup by that writer
    /// names none of those files, whatever it restores: its files are
    /// copies under keys of its own ([`Self::restore_from`]). A restore to
    /// a point in the window may name one, and is kept clear of it only by
    /// the grace: a lease is taken from a node only once it has run out,
    /// by when the node has long stopped whatever was working on the
    /// tenant, this included, and what such a restore may go back to only
    /// shrinks with time.
    async fn current(&self) -> Result<(LogPosition, Option<String>)> {
        let turn = self.turn().await?;
        turn.allow(self.commit_within());
        self.abreast().await?;
        Ok(self.partition.read(State::at))
    }

    /// See that the coordinator holds a record at or above the checkpoint
    /// a clean is about to delete below, raising it if it is lower, before
    /// anything is deleted: asked as the lots are, with the partition seen
    /// to be this writer's still. A record it answers with that names
    /// another checkpoint at or above this one is said so: the partition
    /// then keeps to what a clean with no record does.
    async fn recorded(&self, below: Below) -> Result<()> {
        let Below {
            base,
            position,
            recorded,
            passed,
        } = below;
        let raised = match recorded {
            Some(recorded) if recorded.position >= position => recorded,
            _ => {
                self.current().await?;
                let within = self.commit_within();
                let asked = self.coordinator.clean_below(&self.lease, &base, position);
                tokio::time::timeout(within, asked).await.map_err(|_| {
                    let reason =
                        format!("the coordinator did not record a clean within {within:?}");
                    CoordinatorError::backend(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        reason,
                    ))
                })??
            }
        };
        // A record on this chain at or above the base is the base itself,
        // or one the walk passed on its way down to it.
        if raised.base != base && !passed {
            tracing::warn!(
                partition = %self.lease.key,
                recorded = %raised.base.0,
                base = %base.0,
                "what a clean recorded it deletes below is no checkpoint on this chain; \
                 a clean here takes no missing checkpoint for a clean's work until it is \
                 passed"
            );
        }
        Ok(())
    }

    /// What the coordinator records a clean of this partition deleted
    /// below, if any: a clean that cannot be told fails.
    async fn cleaned(&self) -> Result<Option<Cleaned>> {
        let within = self.commit_within();
        let asked = self.coordinator.cleaned(&self.lease.key);
        Ok(tokio::time::timeout(within, asked).await.map_err(|_| {
            let reason = format!("the coordinator did not say what was cleaned within {within:?}");
            CoordinatorError::backend(std::io::Error::new(std::io::ErrorKind::TimedOut, reason))
        })??)
    }

    /// The cap a run of shipping holds this partition's cleans to, if it is
    /// held for shipping (DW-668 PR 6): a clean that cannot be told fails,
    /// and deletes nothing, as one that cannot read what was cleaned does.
    async fn ship_cap(&self) -> Result<Option<LogPosition>> {
        let within = self.commit_within();
        let asked = self.coordinator.shipping(&self.lease.key);
        let shipping = tokio::time::timeout(within, asked).await.map_err(|_| {
            let reason = format!("the coordinator did not say how it is shipped within {within:?}");
            CoordinatorError::backend(std::io::Error::new(std::io::ErrorKind::TimedOut, reason))
        })??;
        Ok(shipping.cap)
    }

    /// The files [`Self::clean`] with `grace` deletes, as many as it does
    /// at once: every file listed, set against the committed chain. Each
    /// request it makes is given up by the store, but a partition of a
    /// great many files, or of a long chain, takes many, so whoever asks
    /// gives the whole of it up after a while.
    async fn unneeded(&self, grace: Duration) -> Result<Unneeded> {
        let layout = Layout(&self.lease.key);
        let listed = self.partition.blobs.list(&layout.prefix()).await?;
        let (position, head) = self.current().await?;
        // A head passed is never returned to, so its notes are of no use.
        // Listed before the head was read: none is of a later head.
        let current = notes_under(&self.lease.key, head.as_deref());
        let replays = format!("{}replay/", layout.prefix());
        let notes: Vec<String> = listed
            .iter()
            .map(|file| &file.key)
            .filter(|key| key.starts_with(&replays) && !key.starts_with(&current))
            .take(Self::CLEANED_AT_ONCE)
            .cloned()
            .collect();
        let recorded = self.cleaned().await?;
        let cap = self.ship_cap().await?;
        let cutoff = chrono::Duration::from_std(grace)
            .ok()
            .and_then(|grace| self.clock.now().checked_sub_signed(grace));
        let Some(cutoff) = cutoff else {
            return Ok(Unneeded::default());
        };
        let files: Vec<(&Listed, LogPosition)> = listed
            .iter()
            .filter_map(|file| Some((file, layout.position(&file.key)?)))
            .collect();
        let young = files
            .iter()
            .filter(|(file, _)| file.modified >= cutoff)
            .map(|(_, at)| *at);
        // Held below what a run of shipping has yet to ship (DW-668 PR 6):
        // every checkpoint above the cap, and so every file one lists, is
        // walked and kept.
        let floor = young
            .map(|at| LogPosition(at.0.saturating_sub(1)))
            .chain(cap)
            .fold(position, std::cmp::min);
        // Held in place, so that a call given up leaves what it has read.
        let mut walked = self.walked.lock().await;
        let mut turn = walked.room.enter(walked.id);
        // What an earlier call read of files not all still there is not
        // taken. The sets this takes are as large as the listing, and are
        // made and dropped with nothing waited for between.
        let under_turn = turn.as_ref().is_some_and(|turn| !turn.links.is_empty());
        if !walked.kept.links.is_empty() || under_turn {
            let there: HashSet<&str> = listed.iter().map(|file| file.key.as_str()).collect();
            let runs = |links: &Links| {
                links
                    .links
                    .values()
                    .any(|link| matches!(link, Link::Logs { passed, .. } if !passed.is_empty()))
            };
            let hashes: HashSet<u64> = if runs(&walked.kept) || turn.as_ref().is_some_and(runs) {
                there.iter().map(|key| hashed(key)).collect()
            } else {
                HashSet::new()
            };
            let all_there = |key: &str, link: &Link| {
                let passed = match link {
                    Link::Logs { passed, .. } => passed.iter().all(|log| hashes.contains(log)),
                    Link::Checkpoint { .. } => true,
                };
                passed && there.contains(key)
            };
            walked.kept.retain(all_there);
            walked.settle();
            if let Some(turn) = turn.as_mut() {
                turn.retain(all_there);
            }
        }
        let tenant = self.lease.key.to_string();
        let mut walk = Walk {
            walked: &mut walked,
            tenant: &tenant,
            turn,
            passing: Links::default(),
            asked: false,
            said_full: false,
        };
        let mut chain: Vec<(&Listed, LogPosition)> = files
            .iter()
            .filter(|(file, _)| {
                file.key.ends_with(".log") || crate::blobs::named_as_checkpoint(&file.key)
            })
            .copied()
            .collect();
        chain.sort_unstable_by_key(|(_, at)| *at);
        let mut listing = Listing {
            chain,
            window: FETCHED_FIRST as usize,
        };
        let mut cursor = head;
        // The oldest checkpoint passed: its key and position.
        let mut oldest: Option<(String, LogPosition)> = None;
        // Whether the walk has passed the checkpoint a clean recorded it
        // deleted below: past it, and only there, a checkpoint missing is a
        // clean's work.
        let mut passed = false;
        // The first file of the run of logs the walk is in, and the links
        // it goes by, which are all that is kept once it has ended.
        let mut run: Option<String> = None;
        let mut visited: HashSet<String> = HashSet::new();
        let base = loop {
            let Some(key) = cursor else { break None };
            if !walk.contains(&key) {
                listing
                    .read_ahead(&self.partition, &mut walk, &key, floor)
                    .await;
            }
            if !walk.contains(&key) {
                match read_head(&self.partition, &key).await {
                    Err(StorageError::Missing { .. }) if passed => {
                        tracing::debug!(
                            partition = %self.lease.key,
                            missing = key,
                            "a clean's walk ends where an earlier clean deleted"
                        );
                        break oldest;
                    }
                    read => walk.keep(key.clone(), read?),
                }
            }
            let Some(step) = walk.step(&key) else {
                return Err(StorageError::corrupt(&key, "it was read and not taken in"));
            };
            cursor = match step {
                Step::Logs(to) => {
                    let joined = run.as_ref().is_some_and(|first| walk.absorb(first, &key));
                    if !joined {
                        if walk.keeps(&key) {
                            visited.insert(key.clone());
                        }
                        walk.walked_past(&key);
                        run = Some(key);
                    }
                    to
                }
                Step::Checkpoint(prev, position) => {
                    run = None;
                    if walk.keeps(&key) {
                        visited.insert(key.clone());
                    }
                    walk.walked_past(&key);
                    if position <= floor {
                        break Some((key, position));
                    }
                    passed |= recorded
                        .as_ref()
                        .is_some_and(|recorded| recorded.base.0 == key);
                    oldest = Some((key, position));
                    prev
                }
            };
        };
        self.clean_unfinished.store(false, Ordering::SeqCst);
        walk.walked.room.unqueue(walk.walked.id);
        let Some((base_key, base)) = base else {
            walk.turn = None;
            walk.walked.room.end(walk.walked.id, walk.walked.read, None);
            walk.walked.read = 0;
            return Ok(Unneeded {
                notes,
                ..Unneeded::default()
            });
        };
        // What is below the base is to be deleted, and is read again by a
        // walk that must go there.
        walk.walked.kept.retain(|key, _| visited.contains(key));
        walk.walked.kept.forget_below(base);
        walk.walked.settle();
        if let Some(turn) = walk.turn.as_mut() {
            turn.retain(|key, _| visited.contains(key));
            turn.forget_below(base);
        }
        let merging = self.keeping.lock().expect("keeping lock").clone();
        let orphans = files
            .iter()
            .filter(|(file, at)| {
                *at < base
                    && file.modified < cutoff
                    && !walk.listed_above(&file.key, base)
                    && !merging.contains(&file.key)
            })
            .map(|(file, _)| file.key.clone())
            .take(Self::CLEANED_AT_ONCE)
            .collect::<Vec<_>>();
        Ok(Unneeded {
            orphans,
            notes,
            below: Some(Below {
                base: ManifestRef(base_key),
                position: base,
                recorded,
                passed,
            }),
        })
    }

    /// What is kept of the chain between cleans, as it is reckoned. For
    /// tests.
    #[doc(hidden)]
    pub async fn walked_bytes(&self) -> usize {
        self.walked.lock().await.kept.bytes
    }

    /// Whether this writer has the turn of its room. For tests.
    #[doc(hidden)]
    pub async fn holds_walk_turn(&self) -> bool {
        let walked = self.walked.lock().await;
        walked.room.holds(walked.id)
    }

    /// Keep what a clean reads of the chain within `room`, rather than
    /// the process's. For tests.
    #[doc(hidden)]
    pub async fn keep_walked_in(&self, room: Arc<WalkRoom>) {
        *self.walked.lock().await = Walked::within(room);
    }

    /// Whether something holds the writer now, as whatever commits does
    /// while it does. For tests that watch what is done meanwhile.
    #[doc(hidden)]
    pub fn is_held(&self) -> bool {
        self.held.lock().expect("held lock").is_some()
    }

    /// Whether the writer has been held for longer than everything done
    /// while it was may take, which only something that ignores its bound,
    /// such as a store that never gives a request up, or a step in memory
    /// that hangs, could make it be. Once a commit is made, what it does in
    /// memory has only the time that may take, not what was left of the
    /// time for its upload and its tries to commit, though a wait for the
    /// state's lock or for a thread is still judged against all it was
    /// allowed. A commit waiting a while for a thread to work on is not
    /// stuck: see [`Turn::at_once`].
    pub fn stalled(&self) -> bool {
        self.stuck().is_some()
    }

    /// How the writer is stuck, if it is [`Self::stalled`].
    pub fn stuck(&self) -> Option<Stuck> {
        let held = (*self.held.lock().expect("held lock"))?;
        let stuck = Stuck {
            held: held.since.elapsed(),
            allowed: held.allowed_now(),
            commit_made: held.before_cut.is_some(),
        };
        (stuck.held > stuck.allowed).then_some(stuck)
    }

    /// How long one try to commit may take: a share of the lease, so that
    /// the tries and the waits between them end within it.
    fn commit_within(&self) -> Duration {
        self.lease.ttl / (COMMIT_ATTEMPTS + 1)
    }

    /// How long after the first try to put a head file another may begin.
    fn put_again_within(&self) -> Duration {
        PUT_AGAIN_WITHIN.min(self.lease.ttl / 2)
    }

    /// Put the head file under `key`, again while the store fails it, so
    /// that a store that throttles for some seconds costs a write time and
    /// not the writer (DW-1170). Every try puts the same bytes under the
    /// same key, which no other writer has, so one that landed and reported
    /// an error is only written over by the next. No try begins later than
    /// [`Self::put_again_within`] after the first, and the last one's error
    /// is given back.
    async fn put_head(&self, key: &str, frame: Bytes) -> Result<()> {
        let began = Instant::now();
        let mut step = PUT_AGAIN_FIRST;
        loop {
            let error = match self.partition.blobs.put(key, frame.clone()).await {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            let wait = jittered(step);
            if !worth_another_put(&error) || began.elapsed() + wait > self.put_again_within() {
                return Err(error);
            }
            tracing::warn!(
                partition = %self.lease.key,
                %error,
                "a head file was not put; trying again"
            );
            tokio::time::sleep(wait).await;
            step = (step * 2).min(PUT_AGAIN_MOST);
        }
    }

    /// The most a publish of a head file of `bytes` takes: the tries to put
    /// it, the last one's upload and its copy to local disk, then every try
    /// to commit and the waits between them.
    fn publish_within(&self, bytes: usize) -> Duration {
        let waits = (1..COMMIT_ATTEMPTS)
            .map(|tries| COMMIT_RETRY_DELAY * tries)
            .sum();
        let head = self.transfers.upload_within(bytes) + Disk::shared().answers_within(bytes);
        self.put_again_within() + head + self.commit_within() * COMMIT_ATTEMPTS + waits
    }

    /// Upload the head file under `key` and commit it at `position`, with
    /// the restore it makes if it makes one, and the lineage it is
    /// `adopting` if it takes a backup up. The upload is tried as
    /// [`Self::put_head`] says, each try given up as the store says, and
    /// each try to commit after [`Self::commit_within`];
    /// one given up is as unknown as one whose answer was lost. Once the
    /// commit is made the turn has only what it does in memory left to do,
    /// and is allowed no longer for the upload and the tries to commit
    /// ([`Turn::published`]).
    async fn publish(
        &self,
        turn: &Turn<'_>,
        filed: Filed<'_>,
        restore: Option<Restore>,
        adopting: Option<Lineage>,
    ) -> Result<Committed> {
        let Filed {
            kind,
            key,
            frame,
            position,
        } = filed;
        turn.allow(self.publish_within(frame.len()));
        self.put_head(key, frame).await?;
        // The state this was built on, which nothing has changed since: the
        // writer is held from before it was read until this is applied.
        let (was_at, head) = self.partition.read(State::at);
        let commit = Commit {
            after: Some(Prior {
                position: was_at,
                head: head.map(ManifestRef),
            }),
            log_position: position,
            manifest: Some(ManifestRef(key.to_string())),
            restore,
            adopting,
        };
        let within = self.commit_within();
        let unanswered = || {
            let reason = format!("the coordinator did not answer a commit within {within:?}");
            CoordinatorError::backend(std::io::Error::new(std::io::ErrorKind::TimedOut, reason))
        };
        let mut tries = 1;
        loop {
            let handed = Instant::now();
            let tried =
                tokio::time::timeout(within, self.coordinator.commit(&self.lease, commit.clone()))
                    .await
                    .unwrap_or_else(|_| Err(unanswered()));
            self.timings
                .record(Timed::Commit(kind), &self.lease.key, handed.elapsed());
            match tried {
                Err(error) if error.is_retryable() && tries < COMMIT_ATTEMPTS => {
                    tokio::time::sleep(COMMIT_RETRY_DELAY * tries).await;
                    tries += 1;
                }
                outcome => {
                    let committed = outcome?;
                    turn.published();
                    return Ok(committed);
                }
            }
        }
    }
}

/// One counted as waiting for the building lock, until dropped.
struct Wanting<'a>(&'a AtomicUsize);

impl<'a> Wanting<'a> {
    fn new(wanted: &'a AtomicUsize) -> Self {
        wanted.fetch_add(1, Ordering::SeqCst);
        Self(wanted)
    }
}

impl Drop for Wanting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Whether a put that failed with `error` is worth making again: the store
/// failed it, and not by refusing whoever asked. A failure that cannot be
/// told apart from one that passes is taken for one.
fn worth_another_put(error: &StorageError) -> bool {
    let StorageError::Blob { source, .. } = error else {
        return false;
    };
    !matches!(
        source.downcast_ref::<object_store::Error>(),
        Some(
            object_store::Error::PermissionDenied { .. }
                | object_store::Error::Unauthenticated { .. }
        )
    )
}

/// A wait drawn at random from the upper half of `step`, so that writers
/// refused together do not all come back together.
fn jittered(step: Duration) -> Duration {
    let half = step / 2;
    let drawn = (uuid::Uuid::new_v4().as_u128() % 1_000) as u32;
    half + half * drawn / 1_000
}

/// A head file as it is committed: its kind, and where, and what it holds.
struct Filed<'a> {
    kind: CommitKind,
    key: &'a str,
    frame: Bytes,
    position: LogPosition,
}

/// What a clean deleted of what it set out to.
struct Deleted {
    count: usize,
    /// Whether it stopped, out of time or giving way, with some left.
    cut_short: bool,
    /// Whether it set out to delete as many as one call does, so that there
    /// may be more.
    full: bool,
}

/// What a clean is to delete, and the checkpoint it deletes below with
/// what the coordinator recorded when it began.
#[derive(Default)]
struct Unneeded {
    orphans: Vec<String>,
    /// Notes left under heads since passed ([`Attempts`]).
    notes: Vec<String>,
    below: Option<Below>,
}

/// The checkpoint a clean deletes below, at its position; what the
/// coordinator recorded a clean deleted below when this one began; and
/// whether this one's walk passed that checkpoint.
struct Below {
    base: ManifestRef,
    position: LogPosition,
    recorded: Option<Cleaned>,
    passed: bool,
}

/// The files a checkpoint lists: its segments' and the logs it replays.
fn listed_by(checkpoint: &Manifest) -> impl Iterator<Item = &str> {
    checkpoint
        .segments
        .iter()
        .flat_map(|meta| {
            [
                Some(meta.key.as_str()),
                meta.index.as_deref(),
                meta.vectors.as_deref(),
            ]
        })
        .flatten()
        .chain(checkpoint.replay.iter().map(String::as_str))
}

fn following(position: LogPosition) -> Result<LogPosition> {
    position
        .next()
        .ok_or(StorageError::Exhausted("log positions"))
}

/// A write attempt under way, which closes the writer as it ends unless it
/// succeeded: a failure and a future dropped part way alike.
struct Attempt<'a> {
    closed: &'a AtomicBool,
    panicked: &'a AtomicBool,
    succeeded: bool,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if !self.succeeded {
            // Noted first, so that whoever finds it closed finds why.
            if std::thread::panicking() {
                self.panicked.store(true, Ordering::SeqCst);
            }
            self.closed.store(true, Ordering::SeqCst);
        }
    }
}

/// The writer held, from when it was taken until this is dropped.
struct Turn<'a> {
    _guard: MutexGuard<'a, ()>,
    taken: Instant,
    held: Arc<std::sync::Mutex<Option<Holding>>>,
}

impl Turn<'_> {
    /// Allow the turn `more` for a step it is about to wait on.
    fn allow(&self, more: Duration) {
        if let Some(held) = self.held.lock().expect("held lock").as_mut() {
            held.allowed = held.allowed.saturating_add(more);
        }
    }

    /// Allow the turn `more` for what it is to do in memory, which it has
    /// left to do even once [`Self::published`].
    fn allow_in_memory(&self, more: Duration) {
        if let Some(held) = self.held.lock().expect("held lock").as_mut() {
            held.allowed = held.allowed.saturating_add(more);
            held.in_memory = held.in_memory.saturating_add(more);
        }
    }

    /// The turn's commit has been uploaded and made, and all it has left
    /// is in memory: allow it from now what that may take, and no more of
    /// what the steps behind it were allowed and did not use. A hang from
    /// here on is then noticed that soon. It never allows the turn more,
    /// and a wait from here on is still judged against what it was allowed
    /// until now.
    fn published(&self) {
        if let Some(held) = self.held.lock().expect("held lock").as_mut() {
            let left = held.since.elapsed().saturating_add(held.in_memory);
            held.before_cut = Some(held.allowed);
            held.allowed = held.allowed.min(left);
        }
    }

    /// A handle by which the turn says it waits for the state's lock to
    /// change it, and that it has it, from whichever thread does.
    fn lock_wait(&self) -> LockWait {
        LockWait {
            held: self.held.clone(),
            taken: self.taken,
        }
    }

    /// Run `work`, a step of the commit this turn is for, off the async
    /// threads and ahead of whatever waits its turn there (see
    /// [`at_once`]). Those threads are the runtime's, which reads and a
    /// store on local disk use too, so there may be none free all the
    /// same. The wait for one is not counted against the turn, for up to
    /// as long as one try to commit may take: nothing of the writer's is
    /// stuck meanwhile, and giving its lease up for it would only add an
    /// opening of the tenant to a node already busy. A wait longer than
    /// that is no longer a busy node's: whatever keeps every thread, as
    /// reads stuck on a disk that stopped answering would, keeps this
    /// writer from writing, and the rest of the wait is held against it
    /// like anything else it waits on, so that the lease is given up and
    /// another node takes the tenant. Once the commit is made the wait is
    /// judged against what the turn was allowed before the cut
    /// ([`Self::published`]).
    async fn at_once<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T> {
        let (held, taken) = (self.held.clone(), self.taken);
        if let Some(held) = self.held.lock().expect("held lock").as_mut() {
            held.queued = Some(Instant::now());
        }
        at_once(move || {
            let mut holding = held.lock().expect("held lock");
            if let Some(held) = holding.as_mut().filter(|held| held.since == taken) {
                held.running();
            }
            drop(holding);
            work()
        })
        .await
    }
}

/// The wait of a turn for the state's lock, to change it: see
/// [`Turn::lock_wait`]. Said over as the change begins, under that lock,
/// so that a hang within the change is not taken for a wait.
struct LockWait {
    held: Arc<std::sync::Mutex<Option<Holding>>>,
    taken: Instant,
}

impl LockWait {
    fn begins(&self) {
        let mut holding = self.held.lock().expect("held lock");
        if let Some(held) = holding.as_mut().filter(|held| held.since == self.taken) {
            held.locking = true;
        }
    }

    fn over(&self) {
        let mut holding = self.held.lock().expect("held lock");
        if let Some(held) = holding.as_mut().filter(|held| held.since == self.taken) {
            held.running();
        }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        *self.held.lock().expect("held lock") = None;
    }
}

/// Where the notes of the backlog at `head` lie: see [`Attempts`].
fn notes_under(partition: &PartitionKey, head: Option<&str>) -> String {
    let head = head.and_then(|head| head.rsplit('/').next());
    let prefix = Layout(partition).prefix();
    format!("{prefix}replay/{}/", head.unwrap_or("none"))
}

/// The notes, in the store, of the opens that began to build lots of the
/// backlog at one committed head and have not committed it (DW-1052). A node
/// killed part way leaves its note, and the lots it stored, which nothing
/// deletes until a commit follows them: so that a node killed again and
/// again does not go on adding them, a backlog noted
/// [`ATTEMPTS_WITH_LOTS`] times within [`NOTE_COUNTS_FOR`] is replayed with
/// no lots. A note says how large its lots were, which grows with the node's
/// memory: one with more memory counts no smaller node's death, and builds
/// lots again.
///
/// Only an open whose node died is meant to count; one whose delete of its
/// note fails, or whose process exits before it, counts too. One whose failure
/// is handled deletes its note, though a failure at or after the upload of the
/// manifest may leave the files uploaded, which go only after a later commit:
/// that is less harm than replaying with no bound on memory for a fault of
/// the store or the coordinator that has passed.
///
/// A note says only that its node did not delete it, not why, and so counts
/// for a time: deploys, or crashes of some other cause, switch lots off no
/// longer.
/// A note's age is what lies between the times the store gives it and the
/// note this open writes: both are the store's, and no node's clock is read.
///
/// No request about a note fails an open, or holds one up for longer than
/// [`NOTE_WITHIN`]. They lie under the partition's prefix, so that a purge
/// deletes them; nothing else reads a key of their kind.
struct Attempts {
    blobs: Arc<dyn Blobs>,
    tenant: String,
    prefix: String,
    lot_bytes: usize,
    /// The note this open left.
    noted: Option<String>,
    /// Counts the replays that build no lots.
    lots_off: Arc<AtomicU64>,
}

impl Attempts {
    fn new(
        blobs: Arc<dyn Blobs>,
        partition: &PartitionKey,
        committed: &Committed,
        lot_bytes: usize,
        lots_off: Arc<AtomicU64>,
    ) -> Self {
        // The head names the backlog: whatever commits, a write among them,
        // moves it, and the notes left under it then count no more.
        let head = committed.manifest.as_ref();
        let prefix = notes_under(partition, head.map(|head| head.0.as_str()));
        Self {
            blobs,
            tenant: partition.tenant.to_string(),
            prefix,
            lot_bytes,
            noted: None,
            lots_off,
        }
    }

    /// Whether nodes with as much memory died building lots of this backlog
    /// too often lately for this open to build any. Asked before anything is
    /// replayed, so that it is logged before a node replaying with none can
    /// be killed doing so.
    ///
    /// An open with lots off leaves no note of its own. Where there are
    /// notes enough to ask their age, it writes an empty object to learn the
    /// store's time and deletes it, under a name that is no note's: one left
    /// by a node that died between the two counts for nothing, and renews no
    /// note's day. Where that object cannot be written or found again there
    /// is nothing to tell an age by, and lots are built.
    async fn off(&mut self) -> bool {
        let listed = self.listed().await;
        if listed.iter().filter(|file| self.of_ours(&file.key)).count() < ATTEMPTS_WITH_LOTS {
            return false;
        }
        let probe = format!("{}now-{}", self.prefix, uuid::Uuid::new_v4());
        let put = self.blobs.put(&probe, Bytes::new());
        let listed = match within_a_note("ask the store's time", put).await {
            Some(()) => self.listed().await,
            None => Vec::new(),
        };
        within_a_note("delete a note", self.blobs.delete(&probe)).await;
        let Some(now) = listed.iter().find(|file| file.key == probe) else {
            return false;
        };
        let now = now.modified;
        let died = listed
            .iter()
            .filter(|file| self.of_ours(&file.key))
            // One the store says is later than the probe is as young as any.
            .filter(|file| {
                let age = (now - file.modified).to_std().ok();
                age.is_none_or(|age| age < NOTE_COUNTS_FOR)
            })
            .count();
        if died < ATTEMPTS_WITH_LOTS {
            return false;
        }
        tracing::warn!(
            tenant = self.tenant,
            died,
            "lots are off for this tenant: starts that built them ended early, {died} within \
             a day. Its backlog is replayed with none; if that kills the node, start it with \
             more memory"
        );
        self.lots_off.fetch_add(1, Ordering::SeqCst);
        true
    }

    /// Whether `key` is a note of lots as large as this open's, or larger.
    fn of_ours(&self, key: &str) -> bool {
        let name = key.strip_prefix(&self.prefix);
        let lot = name.and_then(|name| name.split_once('-'));
        lot.is_some_and(|(lot, _)| lot.parse().is_ok_and(|lot: usize| lot >= self.lot_bytes))
    }

    /// Note that this open begins to build lots, if it has not.
    async fn note(&mut self) {
        if self.noted.is_some() {
            return;
        }
        let ours = self.lot_bytes;
        let key = format!("{}{ours:020}-{}", self.prefix, uuid::Uuid::new_v4());
        // Held before it is written: a write given up may land yet.
        self.noted = Some(key.clone());
        let put = self.blobs.put(&key, Bytes::new());
        within_a_note("note an attempt", put).await;
    }

    async fn listed(&self) -> Vec<Listed> {
        let listed = self.blobs.list(&self.prefix);
        let listed = within_a_note("list attempts", listed).await;
        listed.unwrap_or_default()
    }

    /// Delete the note this open left: its failure, or its end with nothing
    /// built, is handled, and does not count. A failure at or after the
    /// upload of the manifest may leave files, which go only after a later
    /// commit.
    async fn forget_own(&mut self) {
        if let Some(key) = &self.noted {
            within_a_note("delete a note", self.blobs.delete(key)).await;
            self.noted = None;
        }
    }

    /// Delete every note of this backlog: it is committed.
    async fn forget_all(&mut self) {
        if self.noted.is_none() {
            return;
        }
        for file in self.listed().await {
            let deleted = within_a_note("delete a note", self.blobs.delete(&file.key)).await;
            if deleted.is_none() {
                return;
            }
        }
        self.noted = None;
    }
}

/// An open dropped part way is handled too, and deletes its note: one dropped
/// before the upload of its manifest deletes its lots with it, and one
/// dropped from then on may leave them until a later commit. One whose node
/// dies does neither.
impl Drop for Attempts {
    fn drop(&mut self) {
        let (Some(key), Ok(runtime)) = (self.noted.take(), Handle::try_current()) else {
            return;
        };
        let blobs = self.blobs.clone();
        runtime.spawn(async move {
            within_a_note("delete a note", blobs.delete(&key)).await;
        });
    }
}

/// What `asked` answered, if it did within [`NOTE_WITHIN`] and did not fail.
async fn within_a_note<T>(what: &str, asked: impl Future<Output = Result<T>>) -> Option<T> {
    match tokio::time::timeout(NOTE_WITHIN, asked).await {
        Ok(Ok(answer)) => Some(answer),
        Ok(Err(error)) => {
            tracing::warn!(%error, "could not {what}");
            None
        }
        Err(_) => {
            tracing::warn!("could not {what} within {NOTE_WITHIN:?}");
            None
        }
    }
}

/// Files uploaded for a commit not yet attempted. Dropped before it is, by
/// a failure or by a caller that stops waiting, they are deleted on a task
/// of its own, which holds up nothing: nothing names them or ever will.
/// Once the commit is attempted they are kept whatever comes of it, for it
/// may have been made.
struct Staged {
    blobs: Arc<dyn Blobs>,
    keys: Vec<String>,
    /// Uploads under way, each on a task of its own: one given up on is
    /// aborted, and its files deleted once it has ended.
    putting: Vec<tokio::task::JoinHandle<Result<()>>>,
    /// A merge's share in what it uploads: see [`UnlessDeleted`].
    carrying: Option<Arc<Uploading>>,
    /// A flush's, which each of its uploads keeps until it ends, awaited or
    /// not.
    flushing: Option<Arc<FlushShare>>,
    /// Whether the phases of making these are recorded as a flush's.
    recorded: bool,
    /// Delete the files a second time, should an upload fail or be aborted,
    /// once a write it had sent can no longer land
    /// ([`Blobs::lands_within`]). Only for files whose names no other
    /// upload will ever take.
    again_if_cut_short: bool,
    /// Whether an upload has failed.
    cut_short: bool,
}

impl Staged {
    /// Keep the files: the commit that names them is about to be tried.
    /// They are the partition's from here, committed or left for cleaning
    /// up should the commit fail, and no longer what a merge holds: its
    /// share in them is let go.
    fn keep(&mut self) {
        self.keys.clear();
        if let Some(carrying) = self.carrying.take() {
            carrying.let_go();
        }
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        // Uploads under way are aborted, whatever else: an upload in parts
        // is then aborted at the store, as its guards are dropped with it,
        // and the bytes it holds are let go, rather than the whole file
        // going up for nothing.
        let putting = std::mem::take(&mut self.putting);
        putting.iter().for_each(tokio::task::JoinHandle::abort);
        // Let go here should nothing be left to delete what went up, or
        // nothing went up.
        let carrying = self.carrying.take();
        let (false, Ok(runtime)) = (self.keys.is_empty(), tokio::runtime::Handle::try_current())
        else {
            drop(carrying.map(UnlessDeleted::new));
            return;
        };
        // What a store keeps of the bytes from now on, whatever comes of
        // the deletes, is watched, and let go of in time.
        if let Some(carrying) = &carrying {
            carrying.clone().watched();
        }
        let carrying = carrying.map(UnlessDeleted::new);
        let (blobs, keys) = (self.blobs.clone(), std::mem::take(&mut self.keys));
        let (again, failed) = (self.again_if_cut_short, self.cut_short);
        // Counted as on its way, as an upload's abort is, so that a
        // process that stops waits for the deletes for as long as it gives
        // them.
        let deleting = crate::blobs::Aborts::process().begun();
        runtime.spawn(async move {
            let counted = deleting;
            // Dropped unrun, as the runtime goes, it lets the share go.
            let carrying = carrying;
            let delete = |keys: Vec<String>| {
                let blobs = blobs.clone();
                async move {
                    for key in keys {
                        if let Err(error) = blobs.delete(&key).await {
                            tracing::warn!(key, %error, "a file never published could not be deleted");
                        }
                    }
                }
            };
            // Once each upload aborted has ended. A file a store was
            // already writing may land after this all the same: a local
            // store writes and renames on a blocking thread that an abort
            // does not stop, and a store may answer the last request of an
            // upload in parts after it was sent. Such a file is referenced
            // by nothing and kept by nothing, and cleaning up deletes it
            // once it is older than the grace.
            let mut cut_short = failed;
            for put in putting {
                cut_short |= !matches!(put.await, Ok(Ok(())));
            }
            delete(keys.clone()).await;
            if let Some(carrying) = carrying {
                carrying.deleted();
            }
            let within = blobs.lands_within();
            if again && cut_short && !within.is_zero() {
                // A process that stops meanwhile does not wait this out:
                // what lands is left to cleaning up.
                drop(counted);
                tokio::time::sleep(within).await;
                delete(keys).await;
            }
        });
    }
}

/// A batch's result, as a later batch of the same request in its group
/// is answered: alike. A refusal or a vector not made is told again as it
/// is, as neither is a failure of the commit; any other failure, which the
/// batch's own result then shares, is told as shared.
fn told_again(first: &mut Result<Receipt>) -> Result<Receipt> {
    let failure = match first {
        Ok(receipt) => return Ok(receipt.clone()),
        Err(failure) => failure,
    };
    let refusal = failure.refusal();
    Err(match (failure, refusal) {
        (
            StorageError::Embedding {
                model,
                reason,
                lasting,
            },
            _,
        ) => StorageError::Embedding {
            model: model.clone(),
            reason: reason.clone(),
            lasting: *lasting,
        },
        (StorageError::Shared(shared), _) => StorageError::Shared(shared.clone()),
        (_, Some(refusal)) => StorageError::Refused(refusal),
        (other, None) => {
            let shared = Arc::new(std::mem::replace(other, StorageError::Closed));
            *other = StorageError::Shared(shared.clone());
            StorageError::Shared(shared)
        }
    })
}

/// The failure of [`Writer::still_current`], for one of the batches it fails.
/// Not [`StorageError::Shared`], which callers are told may have been made.
fn told_unsure(unsure: &StorageError) -> StorageError {
    match unsure {
        StorageError::Coordinator(CoordinatorError::Fenced { key, held, current }) => {
            CoordinatorError::Fenced {
                key: key.clone(),
                held: *held,
                current: *current,
            }
            .into()
        }
        StorageError::Coordinator(CoordinatorError::UnknownPartition(key)) => {
            CoordinatorError::UnknownPartition(key.clone()).into()
        }
        StorageError::Diverged { head } => StorageError::Diverged { head: head.clone() },
        other => CoordinatorError::backend(std::io::Error::other(other.to_string())).into(),
    }
}

/// Writes refused for as long as this lives.
struct Refusing<'a>(&'a Writer);

impl<'a> Refusing<'a> {
    /// Refuse `writer`'s writes from now on, once any commit under way has
    /// been made. A caller that stops waiting for that commit refuses them
    /// no longer.
    async fn writes(writer: &'a Writer) -> Refusing<'a> {
        writer.restoring.store(true, Ordering::SeqCst);
        let refusing = Refusing(writer);
        drop(writer.writing.lock().await);
        refusing
    }
}

impl Drop for Refusing<'_> {
    fn drop(&mut self) {
        self.0.restoring.store(false, Ordering::SeqCst);
    }
}

/// A restore under way: the building lock held, and writes refused, let go
/// together wherever a restore ends.
struct Restoring<'a> {
    _refusing: Refusing<'a>,
    _building: Building<'a>,
}

impl<'a> Restoring<'a> {
    async fn begun(writer: &'a Writer) -> Restoring<'a> {
        let building = writer.building(Holder::Restore).await;
        Restoring {
            _refusing: Refusing::writes(writer).await,
            _building: building,
        }
    }
}

/// A restore from another store made ready by [`Writer::restore_from`]:
/// its copies made, and the state it puts back loaded from them, with
/// writes refused and the building lock held. Committed, or dropped, which
/// deletes the copies.
pub struct RestoreFrom<'a> {
    writer: &'a Writer,
    _restoring: Restoring<'a>,
    staged: Staged,
    /// The state put back, loaded from the copies.
    target: Partition,
    /// Every file the restore put, and the keys the source's files had.
    put: HashSet<String>,
    source: HashSet<String>,
    /// The checkpoint the partition's head rested on when it began, and
    /// the position it was at.
    rested_on: Option<String>,
    current: LogPosition,
    /// The position of the checkpoint it is to commit, its files' too.
    restored: LogPosition,
    restore: Restore,
    adopting: Option<Lineage>,
}

/// A segment a restore copied: each of its files by the key it had and
/// the one it was given, its index file if that was passed over, and the
/// segment the live state holds taken for it, under its copy's key, if
/// one is.
struct Copied {
    files: Vec<(String, String)>,
    unused: Option<String>,
    reused: Option<(String, Loaded)>,
}

/// A segment the live state holds, with the key of its vectors file: one
/// a restore from another store may take for a segment it copies.
#[derive(Clone)]
struct Donor {
    vectors: Option<String>,
    loaded: Loaded,
}

/// Whether `error` is a step on local disk that did not answer in time,
/// as the disk itself says, and nothing else: not a store that did not
/// answer, nor a time-out passed on in another failure.
/// `value`, which format `least` can hold, framed as `kind` and stamped as
/// format `format`. Refused if `format` is older than `least`: a file the
/// release before would read without what it cannot see. Nothing a writer
/// commits is, as its drafts refuse what its format cannot hold; a
/// checkpoint of what a newer format restored might be.
fn stamped<T: Serialize>(kind: Kind, value: &T, least: u16, format: u16) -> Result<Bytes> {
    if least > format {
        return Err(StorageError::Encode(format!(
            "this {kind:?} file needs format {least}, and the cluster writes format {format}"
        )));
    }
    encode_as(kind, format, value)
}

fn disk_timed_out(error: &StorageError) -> bool {
    let StorageError::Blob { source, .. } = error else {
        return false;
    };
    let disk = source.downcast_ref::<std::io::Error>();
    disk.is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut)
}

/// The file under `key` in `blobs`, its parts gathered into one.
async fn collected(blobs: &dyn Blobs, key: &str) -> Result<Bytes> {
    use futures::TryStreamExt;
    let mut parts: Vec<Bytes> = blobs.parts(key).try_collect().await?;
    if parts.len() == 1 {
        return Ok(parts.remove(0));
    }
    let mut whole = bytes::BytesMut::with_capacity(parts.iter().map(Bytes::len).sum());
    for part in parts {
        whole.extend_from_slice(&part);
    }
    Ok(whole.freeze())
}

impl RestoreFrom<'_> {
    /// Commit the restore: the state loaded, with whatever the source's
    /// logs left in memory written as one more segment, as a checkpoint
    /// past where the partition is and where the source was, resting on
    /// the partition's own checkpoint and replaying nothing. Its position.
    ///
    /// The checkpoint is held to DW-680's rule before it is published, and
    /// one that breaks it is refused with nothing committed (see
    /// [`kept_out`]). Taken by value, so that the copies are not deleted
    /// while the commit is tried: from then on they are kept whatever comes
    /// of it, for it may have been made.
    pub async fn commit(self) -> Result<LogPosition> {
        let Self {
            writer,
            _restoring,
            mut staged,
            target,
            mut put,
            source,
            rested_on,
            current,
            restored,
            restore,
            adopting,
        } = self;
        let mut held = target.held();
        let segment = match target.read(State::snapshot) {
            Some(mut snapshot) => {
                target.read(|state| state.copy_rows(&mut snapshot, usize::MAX));
                match writer
                    .uploaded(
                        &mut snapshot,
                        restored,
                        &mut staged,
                        &Stopping::never(),
                        None,
                    )
                    .await?
                {
                    Some(prepared) => {
                        let meta = &prepared.meta;
                        let named = [meta.index.as_ref(), meta.vectors.as_ref()];
                        put.extend(named.into_iter().flatten().cloned());
                        put.insert(meta.key.clone());
                        let (meta, loaded) = writer.loaded(FreedOff::new(prepared), None).await?;
                        held.insert(meta.key.clone(), loaded);
                        Some(meta)
                    }
                    None => None,
                }
            }
            None => None,
        };
        let key = Layout(&writer.lease.key).manifest(restored, &writer.author);
        let manifest = writer
            .partition
            .read(|now| target.read(|target| now.restored_manifest(restored, target, segment)));
        kept_out(&manifest, &put, &source, rested_on.as_deref())?;
        let frame = writer.stamped(Kind::Manifest, &manifest, manifest.least_format())?;
        let state = writer
            .partition
            .counted(|| {
                let (manifest, held) = (account::taken(manifest), account::taken(held));
                Box::pin(target.restore(&key, manifest, held, None))
            })
            .await?;
        let turn = writer.turn().await?;
        // Nothing moves the partition while the building lock is held and
        // writes are refused, and a commit that follows anything else the
        // coordinator refuses: this only says so before the copies are
        // kept, as `put_back` does, and no test can tell it from that.
        if writer.partition.read(State::position) != current {
            return Err(StorageError::Diverged {
                head: writer.partition.read(State::at).1,
            });
        }
        staged.keep();
        let replaced = writer
            .attempt(async {
                let committed = writer
                    .publish(
                        &turn,
                        Filed {
                            kind: CommitKind::Restore,
                            key: &key,
                            frame,
                            position: restored,
                        },
                        Some(restore),
                        adopting,
                    )
                    .await?;
                let state = state.with_epoch(committed.epoch);
                let wait = turn.lock_wait();
                #[cfg(test)]
                let hook = writer.changing_hook.lock().expect("hook lock").clone();
                wait.begins();
                let replaced = writer.partition.changing(|now| {
                    wait.over();
                    #[cfg(test)]
                    if let Some(Hook(run)) = hook {
                        run();
                    }
                    std::mem::replace(now, state)
                });
                writer.lost.store(false, Ordering::SeqCst);
                writer.epoch.fetch_add(1, Ordering::SeqCst);
                writer.lag.put_back(writer.partition.read(State::unflushed));
                Ok(replaced)
            })
            .await?;
        drop(turn);
        blocking(move || drop((replaced, target))).await?;
        Ok(restored)
    }
}

/// The checkpoint a restore from another store loads what it copied
/// through, made of the source's `checkpoint`, read from under `key`: each
/// segment, index and vectors file by the key `fresh` gives it, the index
/// of each segment whose index is among `dropped` none, no checkpoint
/// before it, and the logs to replay as the source has them.
///
/// The map is what says which files were copied, and is held to that: one
/// that gives a file the key it had, or that names a log or a checkpoint,
/// which are never copied, is refused; and so is one that lacks a key for
/// any file the checkpoint names (see [`Manifest::remapped`]), but for the
/// logs to replay, which are read from memory by the keys they had: they
/// cannot be named anew, for each says by key the head it follows.
fn loading(
    key: &str,
    checkpoint: Manifest,
    fresh: &HashMap<String, String>,
    dropped: &HashSet<String>,
) -> Result<Manifest> {
    for (old, new) in fresh {
        if old == new {
            let reason = format!("{old} is given the key it had");
            return Err(StorageError::corrupt(key, reason));
        }
        for named in [old, new] {
            if matches!(named.rsplit('/').nth(1), Some("log" | "manifest")) {
                let reason = format!("{named} is a log or a checkpoint, which is never copied");
                return Err(StorageError::corrupt(key, reason));
            }
        }
    }
    let mut checkpoint = checkpoint;
    checkpoint.prev = None;
    for segment in &mut checkpoint.segments {
        if segment
            .index
            .as_ref()
            .is_some_and(|index| dropped.contains(index))
        {
            segment.index = None;
        }
    }
    let replay = std::mem::take(&mut checkpoint.replay);
    let mut loading = checkpoint.remapped(key, fresh)?;
    loading.replay = replay;
    Ok(loading)
}

/// What a restore from another store loads the state it puts back
/// through: the files of the source's head chain, held in memory under the
/// keys they had, its checkpoint as [`loading`] made it; and the files the
/// restore put, under the keys it gave them, from the partition's store.
/// Nothing else is read, and nothing written: a file of the source's that
/// the partition's store holds still under the key it had is not one of
/// the restore's, and is refused.
#[derive(Debug)]
struct Overlay {
    memory: HashMap<String, Bytes>,
    put: HashSet<String>,
    primary: Arc<dyn Blobs>,
}

impl Overlay {
    /// Refused unless the file under `key` is one the restore put.
    fn put_by_the_restore(&self, key: &str) -> Result<()> {
        match self.put.contains(key) {
            true => Ok(()),
            false => Err(StorageError::corrupt(
                key,
                "a restore from another store reads only the source's head and its own copies",
            )),
        }
    }
}

/// The refusal of a write to what a restore loads through.
fn loads_only(key: &str) -> StorageError {
    StorageError::corrupt(
        key,
        "a restore from another store writes nothing as it loads",
    )
}

#[async_trait::async_trait]
impl Blobs for Overlay {
    async fn put(&self, key: &str, _bytes: Bytes) -> Result<()> {
        Err(loads_only(key))
    }
    async fn put_parts(
        &self,
        key: &str,
        _parts: futures::stream::BoxStream<'_, Result<Bytes>>,
    ) -> Result<()> {
        Err(loads_only(key))
    }
    /// A file the restore put is read through [`Blobs::parts`], of which
    /// a store that keeps copies on local disk keeps none: each is read
    /// once, to be loaded, and copies of them all would take as much disk
    /// as the tenant's files.
    async fn get(&self, key: &str) -> Result<Bytes> {
        if let Some(bytes) = self.memory.get(key) {
            return Ok(bytes.clone());
        }
        self.put_by_the_restore(key)?;
        collected(&*self.primary, key).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
        Err(loads_only(prefix))
    }
    async fn delete(&self, key: &str) -> Result<()> {
        Err(loads_only(key))
    }
    async fn local(&self, key: &str) -> Result<Option<Local>> {
        if self.memory.contains_key(key) {
            return Ok(None);
        }
        self.put_by_the_restore(key)?;
        self.primary.local(key).await
    }
    fn keeps_local(&self) -> bool {
        self.primary.keeps_local()
    }
    fn parts<'a>(&'a self, key: &'a str) -> futures::stream::BoxStream<'a, Result<Bytes>> {
        use futures::StreamExt;
        if let Some(bytes) = self.memory.get(key) {
            return futures::stream::once(std::future::ready(Ok(bytes.clone()))).boxed();
        }
        match self.put_by_the_restore(key) {
            Ok(()) => self.primary.parts(key),
            Err(refused) => futures::stream::once(std::future::ready(Err(refused))).boxed(),
        }
    }
    async fn fetch_local(&self, key: &str) -> Result<Option<Local>> {
        if self.memory.contains_key(key) {
            return Ok(None);
        }
        self.put_by_the_restore(key)?;
        self.primary.fetch_local(key).await
    }
}

/// Whether the checkpoint a restore from another store is to commit, as
/// `manifest`, keeps DW-680's rule (K4).
///
/// It holds when the restore, which put `put`, put no key the `source`'s
/// files had; every segment, index and vectors file the checkpoint names
/// is one the restore put; the checkpoint replays no log; and it rests on
/// `rested_on`, the checkpoint the partition rested on when the restore
/// began, which may be one the source has too.
fn kept_out(
    manifest: &Manifest,
    put: &HashSet<String>,
    source: &HashSet<String>,
    rested_on: Option<&str>,
) -> Result<()> {
    let key = format!("the checkpoint at {:?}", manifest.position);
    let broken = |reason: String| {
        let reason = format!("DW-680 K4: {reason}");
        Err(StorageError::corrupt(&key, reason))
    };
    if let Some(again) = put.iter().find(|key| source.contains(*key)) {
        return broken(format!(
            "the restore put {again}, a key the source's files had"
        ));
    }
    let named = manifest.segments.iter().flat_map(|segment| {
        let files = [segment.index.as_ref(), segment.vectors.as_ref()];
        files.into_iter().flatten().chain([&segment.key])
    });
    if let Some(unput) = named.into_iter().find(|key| !put.contains(*key)) {
        return broken(format!("it names {unput}, which the restore did not put"));
    }
    if !manifest.replay.is_empty() {
        return broken(format!("it replays {:?}", manifest.replay));
    }
    if manifest.prev.as_deref() != rested_on {
        return broken(format!(
            "it rests on {:?}, and the partition rested on {rested_on:?}",
            manifest.prev
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_walk_back_asks_for_twice_as_many_commits_each_time() {
        let (mut from, mut window, mut asks) = (100_001u64, FETCHED_FIRST, 0);
        while from > 1 {
            let (below, next) = next_window(from, window, LogPosition(0));
            assert!(below < from);
            (from, window) = (below + 1, next);
            asks += 1;
            if below == 0 {
                break;
            }
        }
        assert!(asks <= 12, "{asks} asks for a tail of 100,000 commits");
        assert_eq!(
            next_window(1_000, 64, LogPosition(990)),
            (990, 128),
            "never below the state's own position"
        );
    }
    use super::*;
    use crate::blobs::ObjectBlobs;
    use crate::coordinator::{Acquired, MemoryCoordinator};
    use object_store::memory::InMemory;
    use vellev_core::{
        Bm25, Collection, CollectionName, DataType, Distance, EmbeddingProvider, NodeId, ObjectId,
        Property, TenantId,
    };

    fn notes() -> CollectionName {
        CollectionName::new("notes").unwrap()
    }

    fn create() -> Mutation {
        Mutation::CreateCollection(Box::new(Collection {
            name: notes(),
            properties: vec![Property::new("n", DataType::Int)],
            embedding: Embedding {
                provider: EmbeddingProvider::None,
                model: "test".into(),
                dimensions: 2,
                query_prefix: None,
                document_prefix: None,
                properties: vec![],
            },
            distance: Distance::Cosine,
            bm25: Bm25::default(),
            access_rule: None,
            backup: true,
        }))
    }

    fn upsert(n: u8) -> Mutation {
        Mutation::Upsert {
            collection: notes(),
            id: ObjectId(uuid::Uuid::from_u128(u128::from(n))),
            properties: serde_json::Map::from_iter([("n".to_string(), n.into())]),
            vector: Some(vec![f32::from(n), 0.5]),
            only_if_version: None,
        }
    }

    const MERGING: Merging = Merging {
        stale: 0.5,
        fanout: 2,
        rows: 1_000_000,
        clustered_above: state::CLUSTERED_ABOVE,
        flush_rows: 50_000,
        build_at_most: usize::MAX,
        room: usize::MAX,
    };

    /// A spare gives up the place or turn kept for the next merge, begins
    /// no rows pass, and ends with a use; and a merge stopped already is not
    /// spared for.
    #[tokio::test]
    async fn a_spare_keeps_no_place_begins_no_pass_and_is_not_for_a_stopped_merge() {
        let writer = writer().await;
        let kept = || Reservation::new(&writer.merge_builds, 0);
        *lock(&writer.merge_place) = Some(kept());
        writer.spare_merges();
        assert!(lock(&writer.merge_place).is_none(), "spared, a place kept");
        assert!(writer.rows_passing().is_none(), "a pass began");

        *lock(&writer.merge_place) = Some(kept());
        assert_eq!(writer.merge().await.unwrap(), None);
        assert!(lock(&writer.merge_place).is_none(), "refused, a place kept");
        assert_eq!(writer.merges_refused(), 1);
        writer.unspare_merges();
        assert!(writer.rows_passing().is_some(), "spared still");

        let stop = Stop::default();
        stop.stop();
        *lock(&writer.merge_stop) = Some(stop);
        writer.merge_planned_mark.store(true, Ordering::SeqCst);
        let ended = writer.end_merges_unless_held();
        assert_eq!(ended, MergesEnded::Ended { stopped: false });
        assert!(!writer.merges_spared());
    }

    /// The hard line's stop (node memory note, §2.7): only the planned
    /// merge it names, short of loading back and not stopped already; and
    /// a rows pass under way leaves the writer merging, its merge stopped.
    #[tokio::test]
    async fn a_planned_merge_is_stopped_only_as_it_was_found() {
        let writer = writer().await;
        let planned = |order: u64| {
            *lock(&writer.merge_stop) = Some(Stop::default());
            writer.merge_planned_mark.store(true, Ordering::SeqCst);
            writer.merge_planned_order.store(order, Ordering::SeqCst);
            writer.merge_past_loading.store(false, Ordering::SeqCst);
        };
        planned(7);
        assert_eq!(writer.planned_at(), Some(7));
        assert_eq!(writer.stop_planned(6, true), StoppedPlanned::Not);
        writer.merge_past_loading.store(true, Ordering::SeqCst);
        assert_eq!(writer.stop_planned(7, true), StoppedPlanned::Not);
        planned(8);
        let passing = writer.rows_passing().unwrap();
        assert_eq!(writer.stop_planned(8, true), StoppedPlanned::Kept);
        assert_eq!(writer.stop_planned(8, true), StoppedPlanned::Not);
        drop(passing);
        assert!(
            writer.rows_passing().is_some(),
            "closed with a pass under way"
        );
        planned(9);
        assert_eq!(writer.stop_planned(9, true), StoppedPlanned::Closed);
        assert!(writer.rows_passing().is_none(), "not closed");
    }

    /// Blobs that tell of each segment they are given and keep it waiting
    /// until let go.
    #[derive(Debug)]
    struct Gated {
        inner: ObjectBlobs,
        kind: &'static str,
        waiting: tokio::sync::Notify,
        go_on: tokio::sync::Notify,
    }

    impl Gated {
        /// Over a store in memory, keeping files whose keys hold `kind`.
        fn keeping(kind: &'static str) -> Arc<Self> {
            Arc::new(Self {
                inner: ObjectBlobs::new(Arc::new(InMemory::new())),
                kind,
                waiting: tokio::sync::Notify::new(),
                go_on: tokio::sync::Notify::new(),
            })
        }
    }

    #[async_trait::async_trait]
    impl Blobs for Gated {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
            if key.contains(self.kind) {
                self.waiting.notify_one();
                self.go_on.notified().await;
            }
            self.inner.put(key, bytes).await
        }
        async fn get(&self, key: &str) -> Result<Bytes> {
            self.inner.get(key).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<()> {
            self.inner.delete(key).await
        }
    }

    /// M4-G6: what a merge takes with the building lock and the state's
    /// held comes to a walk of the run's segments and a copy of their
    /// marks' words: no row of them is touched, however many there are.
    #[tokio::test]
    async fn a_merge_is_planned_touching_no_row() {
        let (writer, _) = writer_on(Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))).await;
        let merging = Merging {
            fanout: 2,
            ..Merging::default()
        };
        let writer = writer.merging_with(merging);
        writer.commit(vec![create()]).await.unwrap();
        for segment in 0..2 {
            let rows = (0..100).map(|n| upsert(segment * 100 + n));
            writer.commit(rows.collect()).await.unwrap();
            writer.flush().await.unwrap();
        }
        let gone = Mutation::Delete {
            collection: notes(),
            id: ObjectId(uuid::Uuid::from_u128(3)),
            only_if_version: None,
        };
        writer.commit(vec![gone]).await.unwrap();
        let (planned, touched) = state::touching(|| writer.merge_planned());
        assert!(planned.is_some(), "there is a merge to plan");
        assert_eq!(touched, 0, "the plan touched {touched} rows");
    }

    #[tokio::test]
    async fn a_restore_made_ready_for_a_partition_that_then_moved_commits_nothing() {
        let gated = Gated::keeping("/segment/");
        let (writer, coordinator) = writer_on(gated.clone()).await;
        let writer = Arc::new(writer);
        writer.commit(vec![create(), upsert(1)]).await.unwrap();
        let committed = coordinator.committed(&writer.lease.key).await;
        let committed = committed.unwrap().unwrap();

        // While the restore's segment goes up the partition moves, which
        // nothing but a fault in the writer could make it do.
        let restoring = tokio::spawn({
            let (writer, head) = (writer.clone(), committed.manifest.clone());
            async move { writer.restore(head.as_ref(), committed.log_position).await }
        });
        gated.waiting.notified().await;
        let moved = following(committed.log_position).unwrap();
        let state = &writer.partition.state;
        state.unpublished(|state| state.moved_to(moved));
        gated.go_on.notify_one();

        let refused = restoring.await.unwrap().unwrap_err();
        assert!(
            matches!(refused, StorageError::Diverged { .. }),
            "{refused}"
        );
        assert!(!writer.is_closed(), "nothing was tried");
        let after = coordinator.committed(&writer.lease.key).await;
        assert_eq!(after.unwrap().unwrap(), committed);
    }

    /// A writer of a partition of its own, in memory, which merges two
    /// segments as soon as there are two.
    /// Review of #169 (MEDIUM 2): rows applied are noted under the state's
    /// lock, as a checkpoint notes what it takes. A checkpoint asked for
    /// while the note is being made waits for it, so the rows it takes are
    /// timed as due; were the note made after the lock, the checkpoint
    /// would take rows it never knew had fallen due, and their wait would
    /// be lost.
    #[tokio::test(flavor = "multi_thread")]
    async fn rows_applied_are_noted_before_a_checkpoint_can_take_them() {
        let timings = Arc::new(Timings::default());
        timings.keep_events(true);
        let writer = writer()
            .await
            .measured_by(timings.clone())
            .flushing_due_at(3, 0);
        let writer = Arc::new(writer);
        writer.commit(vec![create()]).await.unwrap();
        let paused = Arc::new(std::sync::Barrier::new(2));
        *writer.lag.paused.lock().unwrap() = Some(paused.clone());
        let committing = tokio::spawn({
            let writer = writer.clone();
            async move { writer.commit(vec![upsert(1), upsert(2), upsert(3)]).await }
        });
        let wait = |paused: Arc<std::sync::Barrier>| {
            tokio::task::spawn_blocking(move || {
                paused.wait();
            })
        };
        // The rows are applied, and their note waits to be made.
        wait(paused.clone()).await.unwrap();
        let flushing = tokio::spawn({
            let writer = writer.clone();
            async move { writer.flush().await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        wait(paused).await.unwrap();
        committing.await.unwrap().unwrap();
        flushing.await.unwrap().unwrap();
        let due = timings
            .drain_events()
            .into_iter()
            .filter(|event| event.timed == Timed::FlushDue)
            .count();
        assert_eq!(due, 1, "the rows the checkpoint took not timed as due");
    }

    /// A writer merging as `merging` says, holding six flushes of forty rows,
    /// a segment each.
    async fn six_flushes(merging: Merging) -> Writer {
        let writer = writer().await.merging_with(merging);
        writer.commit(vec![create()]).await.unwrap();
        for flush in 0..6u8 {
            let rows = (0..40).map(|n| upsert(flush * 40 + n));
            writer.commit(rows.collect()).await.unwrap();
            writer.flush().await.unwrap();
        }
        writer
    }

    /// M2-R5: a stale segment whose rewrite is over the cap is left, counted
    /// once however often it is found so.
    #[tokio::test]
    async fn a_stale_segment_over_the_cap_is_left_and_counted_once() {
        let writer = six_flushes(Merging {
            fanout: 100,
            build_at_most: 1,
            ..MERGING
        })
        .await;
        let gone = |n: u8| Mutation::Delete {
            collection: notes(),
            id: ObjectId(uuid::Uuid::from_u128(u128::from(n))),
            only_if_version: None,
        };
        writer.commit((0..30).map(gone).collect()).await.unwrap();
        for _ in 0..3 {
            assert!(writer.merge().await.unwrap().is_none(), "rewritten");
        }
        assert_eq!(writer.merge_builds.over_cap(), 1);
    }

    /// M2-R4: a merge whose gathered reckoning comes far over its plan is
    /// built all the same, and counted.
    #[tokio::test]
    async fn a_merge_that_gathers_far_over_its_plan_is_built_and_counted() {
        let writer = six_flushes(MERGING).await;
        assert!(writer.merge().await.unwrap().is_some(), "no merge was due");
        assert_eq!(writer.merge_builds.over_plan(), 0);
        let writer = six_flushes(MERGING).await;
        writer.merge_builds.reckon_gathered_times(10);
        assert!(
            writer.merge().await.unwrap().is_some(),
            "dropped, not built"
        );
        assert_eq!(writer.merge_builds.over_plan(), 1);
    }

    /// A merge of rows that have all been replaced, with no tombstones to
    /// carry, plans no bytes: the buffer of its empty gathering is not
    /// counted as over that.
    #[tokio::test]
    async fn a_merge_of_rows_all_replaced_is_not_counted_over_its_plan() {
        let writer = writer().await.merging_with(MERGING);
        writer.commit(vec![create()]).await.unwrap();
        writer.commit((0..40).map(upsert).collect()).await.unwrap();
        writer.flush().await.unwrap();
        // Each row written again, changed: all that the segment holds is dead.
        let replaced = (0..40).map(|n| match upsert(n) {
            Mutation::Upsert {
                collection,
                id,
                properties,
                ..
            } => Mutation::Upsert {
                collection,
                id,
                properties,
                vector: Some(vec![f32::from(n), 1.5]),
                only_if_version: None,
            },
            other => other,
        });
        writer.commit(replaced.collect()).await.unwrap();
        assert!(writer.merge().await.unwrap().is_some(), "no merge was due");
        assert_eq!(writer.merge_builds.over_plan(), 0);
        // The merged segment, with no rows, and after it the replacements,
        // which the merge's commit flushed.
        let rows: Vec<u64> = writer
            .partition
            .read(|state| state.segments().map(|segment| segment.rows).collect());
        assert_eq!(rows, [0, 40]);
    }

    /// A commit of rows enough that a segment of them has a clustered index.
    fn indexable(from: u128) -> Vec<Mutation> {
        (from..from + state::SHORTLIST_ABOVE as u128 + 100)
            .map(|n| Mutation::Upsert {
                collection: notes(),
                id: ObjectId(uuid::Uuid::from_u128(n)),
                properties: serde_json::Map::new(),
                vector: Some(vec![(n % 97) as f32 + 1.0, (n % 89) as f32 + 1.0]),
                only_if_version: None,
            })
            .collect()
    }

    /// A writer whose segments of [`indexable`] rows are clustered, with
    /// one commit of them made.
    async fn indexing(builds: &Arc<MergeBuilds>) -> Writer {
        let writer = writer().await.merging_among(builds.clone());
        let writer = writer.merging_with(Merging {
            clustered_above: state::SHORTLIST_ABOVE,
            ..MERGING
        });
        writer.commit(vec![create()]).await.unwrap();
        writer.commit(indexable(0)).await.unwrap();
        writer
    }

    /// Have `writer` run `then` as each segment is about to be encoded.
    fn at_encoding(writer: &Writer, then: impl Fn() + Send + Sync + 'static) {
        *writer.encoding.lock().unwrap() = Some(Hook(Arc::new(then)));
    }

    /// Hold the next encode: told as it is reached, and held until let go.
    fn holding_encode(
        writer: &Writer,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (reached, at_encode) = std::sync::mpsc::channel();
        let (let_go, held) = std::sync::mpsc::channel::<()>();
        let held = std::sync::Mutex::new(held);
        at_encoding(writer, move || {
            let _ = reached.send(());
            let _ = held.lock().unwrap().recv_timeout(FREE_HELD);
        });
        (at_encode, let_go)
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        tokio::time::timeout(ANSWERED, async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect(what);
    }

    /// A segment's clustered index is encoded off the async threads, as it
    /// is flushed and as it is merged: encoding one of 300k rows held a
    /// worker 0.2 to 0.6 s (node memory note, §2.9 item 6).
    #[tokio::test(flavor = "current_thread")]
    async fn a_segments_index_is_encoded_off_the_async_threads() {
        let writer = indexing(&MergeBuilds::new(1)).await;
        let on: Arc<std::sync::Mutex<Vec<_>>> = Arc::default();
        let seen = on.clone();
        at_encoding(&writer, move || {
            seen.lock().unwrap().push(std::thread::current().id());
        });
        writer.flush().await.unwrap();
        writer.commit(indexable(10_000)).await.unwrap();
        writer.flush().await.unwrap();
        writer.merge().await.unwrap().expect("a merge");
        let on = on.lock().unwrap().clone();
        assert_eq!(on.len(), 3, "two flushes and a merge: {on:?}");
        assert!(!on.contains(&std::thread::current().id()), "{on:?}");
    }

    /// A load whose replay panics off the async threads ends as an
    /// error that says it panicked, for a node to count.
    #[tokio::test]
    async fn a_load_whose_replay_panics_says_that_it_panicked() {
        let writer = writer().await;
        writer.commit(vec![create()]).await.unwrap();
        let key = writer.lease.key.clone();
        let committed = writer.coordinator.committed(&key).await.unwrap().unwrap();
        let blobs = writer.partition.blobs.clone();
        let mut partition = Partition::empty(key, blobs, committed.incarnation);
        partition.commits = Some(writer.coordinator.clone());
        *partition.replaying.lock().unwrap() =
            Some(Hook(Arc::new(|| panic!("a replay panics, as a test asks"))));

        let failed = Arc::new(partition).load_in_parts(&committed, 1).await;

        assert!(matches!(
            failed,
            Err(error) if matches!(error.root(), StorageError::Panicked(_))
        ));
    }

    /// Counting it changes nothing else: a flush whose work off the
    /// async threads panics fails, and is made by the next.
    #[tokio::test]
    async fn a_flush_whose_work_panics_fails_and_the_next_makes_it() {
        let writer = indexing(&MergeBuilds::new(1)).await;
        let panicking = AtomicBool::new(true);
        at_encoding(&writer, move || {
            let panics = panicking.swap(false, Ordering::SeqCst);
            assert!(!panics, "an encode panics, as a test asks");
        });

        let failed = writer.flush().await;

        assert!(
            matches!(&failed, Err(error) if matches!(error.root(), StorageError::Panicked(_))),
            "{failed:?}"
        );
        assert!(!writer.is_closed());
        writer.flush().await.unwrap();
        assert_eq!(writer.partition().read(State::unflushed), 0);
    }

    /// A commit whose work panics fails and closes its writer, as
    /// any commit that does not finish does.
    #[tokio::test]
    async fn a_commit_whose_work_panics_fails_and_closes_the_writer() {
        let writer = writer().await;
        *writer.changing_hook.lock().unwrap() =
            Some(Hook(Arc::new(|| panic!("a commit panics, as a test asks"))));

        let failed = writer.commit(vec![create()]).await;

        assert!(
            matches!(&failed, Err(error) if matches!(error.root(), StorageError::Panicked(_))),
            "{failed:?}"
        );
        assert!(writer.is_closed());
        assert!(writer.closed_by_panic());
    }

    /// Have `follower` run `then` as it replays logs.
    fn at_replaying(follower: &Follower, then: impl Fn() + Send + Sync + 'static) {
        *follower.0.replaying.lock().unwrap() = Some(Hook(Arc::new(then)));
    }

    /// A writer with a collection made, and a copy that follows it.
    async fn followed() -> (Writer, Arc<Follower>) {
        let writer = writer().await;
        writer.commit(vec![create()]).await.unwrap();
        let blobs = writer.partition.blobs.clone();
        let key = writer.lease.key.clone();
        let committed = writer.coordinator.committed(&key).await.unwrap().unwrap();
        let follower = Follower::open(key, blobs, &committed).await.unwrap();
        (writer, Arc::new(follower))
    }

    async fn caught_up(writer: &Writer, follower: &Follower) {
        let key = &writer.lease.key;
        let committed = writer.coordinator.committed(key).await.unwrap().unwrap();
        follower.catch_up(&committed).await.unwrap();
    }

    /// A copy catching up replays logs off the async threads, whether it
    /// loads a checkpoint first or only follows the log (M6b, review).
    #[tokio::test(flavor = "current_thread")]
    async fn a_catch_up_replays_off_the_async_threads() {
        let (writer, follower) = followed().await;
        let on: Arc<std::sync::Mutex<Vec<_>>> = Arc::default();
        let seen = on.clone();
        at_replaying(&follower, move || {
            seen.lock().unwrap().push(std::thread::current().id());
        });
        writer.commit(indexable(0)).await.unwrap();
        caught_up(&writer, &follower).await;
        writer.flush().await.unwrap();
        writer.commit(indexable(10_000)).await.unwrap();
        caught_up(&writer, &follower).await;
        let on = on.lock().unwrap().clone();
        assert_eq!(on.len(), 2, "{on:?}");
        assert!(!on.contains(&std::thread::current().id()), "{on:?}");
    }

    /// A catch-up given up as it replays is still the one under way until
    /// its replay ends: no other begins beside it.
    async fn dropped_as_it_replays(from_a_checkpoint: bool) {
        let (writer, follower) = followed().await;
        let writer = Arc::new(writer);
        let (reached, at_replay) = std::sync::mpsc::channel();
        let (let_go, held) = std::sync::mpsc::channel::<()>();
        let held = std::sync::Mutex::new(held);
        at_replaying(&follower, move || {
            let _ = reached.send(());
            let _ = held.lock().unwrap().recv_timeout(FREE_HELD);
        });
        writer.commit(indexable(0)).await.unwrap();
        if from_a_checkpoint {
            writer.flush().await.unwrap();
            writer.commit(indexable(10_000)).await.unwrap();
        }
        let catch_up = || {
            let (writer, follower) = (writer.clone(), follower.clone());
            tokio::spawn(async move { caught_up(&writer, &follower).await })
        };
        let first = catch_up();
        until("the replay reached", || at_replay.try_recv().is_ok()).await;
        first.abort();
        let second = catch_up();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!second.is_finished(), "beside a replay under way");
        assert!(at_replay.try_recv().is_err(), "a second replay begun");
        let_go.send(()).unwrap();
        second.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_catch_up_dropped_as_it_replays_is_waited_for() {
        dropped_as_it_replays(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_catch_up_dropped_as_it_replays_past_a_checkpoint_is_waited_for() {
        dropped_as_it_replays(true).await;
    }

    /// A merge dropped as its segment is encoded holds its turn until the
    /// encode ends: what it built is held until then.
    #[tokio::test]
    async fn a_merge_dropped_as_it_encodes_holds_its_turn_until_the_encode_ends() {
        let builds = MergeBuilds::new(1);
        let writer = Arc::new(indexing(&builds).await);
        writer.flush().await.unwrap();
        writer.commit(indexable(10_000)).await.unwrap();
        writer.flush().await.unwrap();
        let (at_encode, let_go) = holding_encode(&writer);
        let merge = tokio::spawn({
            let writer = writer.clone();
            async move { writer.merge().await }
        });
        until("the encode reached", || at_encode.try_recv().is_ok()).await;
        merge.abort();
        assert!(merge.await.unwrap_err().is_cancelled());
        // Long enough for what the merge sent off to be freed.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(builds.under_way(), 1, "its turn let go while it encodes");
        drop(let_go);
        until("its turn let go", || builds.under_way() == 0).await;
    }

    /// A flush dropped as its segment is encoded is counted until the encode
    /// ends.
    #[tokio::test]
    async fn a_flush_dropped_as_it_encodes_is_counted_until_the_encode_ends() {
        let builds = MergeBuilds::new(1);
        let writer = Arc::new(indexing(&builds).await);
        let (at_encode, let_go) = holding_encode(&writer);
        let flush = tokio::spawn({
            let writer = writer.clone();
            async move { writer.flush().await.map(|_| ()) }
        });
        until("the encode reached", || at_encode.try_recv().is_ok()).await;
        flush.abort();
        assert!(flush.await.unwrap_err().is_cancelled());
        assert!(builds.flush_build_bytes() > 0, "not counted as it encodes");
        drop(let_go);
        until("no longer counted", || builds.flush_build_bytes() == 0).await;
    }

    /// A merge stopped as it waits its turn to encode gives up there, with
    /// nothing encoded.
    #[tokio::test]
    async fn a_merge_stopped_before_its_encode_does_not_encode() {
        let writer = Arc::new(indexing(&MergeBuilds::new(1)).await);
        writer.flush().await.unwrap();
        writer.commit(indexable(10_000)).await.unwrap();
        writer.flush().await.unwrap();
        let weak = Arc::downgrade(&writer);
        *writer.before_encoding.lock().unwrap() = Some(Hook(Arc::new(move || {
            if let Some(writer) = weak.upgrade() {
                writer.stop_merges();
            }
        })));
        let encoded = Arc::new(AtomicBool::new(false));
        let seen = encoded.clone();
        at_encoding(&writer, move || seen.store(true, Ordering::SeqCst));
        assert_eq!(writer.merge().await.unwrap(), None);
        assert!(!encoded.load(Ordering::SeqCst), "encoded though stopped");
    }

    /// How many logs have been read through it.
    #[derive(Debug)]
    struct LogsRead {
        inner: Arc<dyn Blobs>,
        logs: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Blobs for LogsRead {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
            self.inner.put(key, bytes).await
        }
        async fn get(&self, key: &str) -> Result<Bytes> {
            if key.contains("/log/") {
                self.logs.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.get(key).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<()> {
            self.inner.delete(key).await
        }
    }

    /// DW-1214. A first load in parts keeps no log it has applied: each is
    /// read by the walk back, dropped, and read again as it is applied, one
    /// ahead at a time when a part is this small. It holds what a load made
    /// whole holds.
    #[tokio::test]
    async fn a_load_in_parts_reads_each_log_again_as_it_applies_it() {
        const LOGS: usize = 12;
        let blobs = Arc::new(LogsRead {
            inner: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
            logs: Default::default(),
        });
        let (writer, coordinator) = writer_on(blobs.clone()).await;
        writer.commit(vec![create()]).await.unwrap();
        for n in 1..LOGS {
            writer.commit(vec![upsert(n as u8)]).await.unwrap();
        }
        let key = writer.lease.key.clone();
        let committed = coordinator.committed(&key).await.unwrap().unwrap();
        blobs.logs.store(0, Ordering::SeqCst);

        let mut partition = Partition::empty(key, blobs.clone(), committed.incarnation);
        partition.commits = Some(coordinator);
        let at_apply: Arc<std::sync::Mutex<Vec<usize>>> = Arc::default();
        let (seen, read) = (at_apply.clone(), blobs.clone());
        *partition.replaying.lock().unwrap() = Some(Hook(Arc::new(move || {
            seen.lock().unwrap().push(read.logs.load(Ordering::SeqCst));
        })));
        let partition = Arc::new(partition);
        partition.load_in_parts(&committed, 1).await.unwrap();

        assert_eq!(blobs.logs.load(Ordering::SeqCst), 2 * LOGS);
        let at_apply = at_apply.lock().unwrap().clone();
        assert_eq!(at_apply.len(), LOGS, "{at_apply:?}");
        for (run, logs) in at_apply.iter().enumerate() {
            assert!(*logs <= LOGS + run + 1, "{at_apply:?}");
        }
        let whole = writer.partition();
        for figure in [State::unflushed, State::unflushed_bytes] {
            assert_eq!(partition.read(figure), whole.read(figure));
        }
        assert_eq!(partition.read(State::position), committed.log_position);
    }

    /// DW-1214. What a copy's load holds is tracked from before it reads a
    /// log, so that one that fails part way is waited for as a copy is.
    #[tokio::test]
    async fn a_copy_is_tracked_as_freed_from_before_its_load_reads_anything() {
        let gone = Arc::new(tokio::sync::watch::Sender::new(()));
        let blobs = Arc::new(HeldAtALog {
            inner: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
            gone: std::sync::Mutex::new(None),
            holders: Default::default(),
        });
        let (writer, coordinator) = writer_on(blobs.clone()).await;
        writer.commit(vec![create()]).await.unwrap();
        let key = writer.lease.key.clone();
        let committed = coordinator.committed(&key).await.unwrap().unwrap();
        *blobs.gone.lock().unwrap() = Some(Arc::downgrade(&gone));

        for part in [Some(1), None] {
            let (key, blobs_) = (key.clone(), blobs.clone());
            let coordinator = coordinator.clone();
            Follower::open_closing(key, blobs_, coordinator, &committed, part, &gone)
                .await
                .unwrap();
            // The test's own, and the loading copy's.
            assert!(blobs.holders.swap(0, Ordering::SeqCst) > 1, "{part:?}");
        }
    }

    /// Lets the held decodes go, also where the test fails.
    struct LetGo(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for LetGo {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// DW-1214. A load given up while the walk back decodes a log has not let
    /// go of what it is to be freed with until that decode ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_load_given_up_is_not_freed_while_its_walk_decodes() {
        let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let (writer, coordinator) = writer_on(blobs.clone()).await;
        writer.commit(vec![create()]).await.unwrap();
        let key = writer.lease.key.clone();
        let committed = coordinator.committed(&key).await.unwrap().unwrap();

        let gone = Arc::new(tokio::sync::watch::Sender::new(()));
        let freed = gone.subscribe();
        let mut partition = Partition::empty(key, blobs, committed.incarnation);
        partition.commits = Some(coordinator);
        partition.closing_once_freed(gone);
        let begun = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let let_go = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let release = LetGo(let_go.clone());
        let (begins, goes) = (begun.clone(), let_go);
        *partition.decoding.lock().unwrap() = Some(Hook(Arc::new(move || {
            begins.store(true, Ordering::SeqCst);
            let until = std::time::Instant::now() + std::time::Duration::from_secs(30);
            while !goes.load(Ordering::SeqCst) && std::time::Instant::now() < until {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        })));
        let partition = Arc::new(partition);
        let load = tokio::spawn(async move { partition.load_in_parts(&committed, 1).await });
        let pause = || tokio::time::sleep(std::time::Duration::from_millis(10));
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while !begun.load(Ordering::SeqCst) {
                pause().await;
            }
        })
        .await
        .expect("the walk decoded nothing");
        load.abort();
        assert!(load.await.unwrap_err().is_cancelled());
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(freed.has_changed().is_ok(), "freed while the walk decoded");
        drop(release);
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while freed.has_changed().is_ok() {
                pause().await;
            }
        })
        .await
        .expect("never freed");
    }

    /// Says as it is dropped whether the tracker was still held.
    struct Looks(
        tokio::sync::watch::Receiver<()>,
        std::sync::mpsc::Sender<bool>,
    );

    impl Drop for Looks {
        fn drop(&mut self) {
            let _ = self.1.send(self.0.has_changed().is_ok());
        }
    }

    /// DW-1214. What held work made is dropped before the tracker is let go,
    /// also where nobody waits for it any more.
    #[tokio::test]
    async fn what_held_work_made_is_dropped_before_the_tracker() {
        let whole = Arc::new(tokio::sync::watch::Sender::new(()));
        let looks = whole.subscribe();
        let mut gone = whole.subscribe();
        let (begin, begun) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (saw, seen) = std::sync::mpsc::channel();
        let waiting = tokio::spawn(blocking_held(Some(whole), move || {
            let _ = begin.send(());
            let _ = released.recv();
            Looks(looks, saw)
        }));
        begun.await.expect("the work began");
        waiting.abort();
        assert!(waiting.await.is_err_and(|ended| ended.is_cancelled()));
        release.send(()).unwrap();
        let closed = tokio::time::timeout(std::time::Duration::from_secs(30), gone.changed());
        assert!(closed.await.expect("never freed").is_err());
        assert_eq!(seen.try_recv(), Ok(true), "the tracker went first");
    }

    /// Notes who holds `gone` as a log is read.
    #[derive(Debug)]
    struct HeldAtALog {
        inner: Arc<dyn Blobs>,
        gone: std::sync::Mutex<Option<std::sync::Weak<tokio::sync::watch::Sender<()>>>>,
        holders: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Blobs for HeldAtALog {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
            self.inner.put(key, bytes).await
        }
        async fn get(&self, key: &str) -> Result<Bytes> {
            let gone = self.gone.lock().unwrap().clone();
            if let Some(gone) = gone.filter(|_| key.contains("/log/")) {
                self.holders
                    .fetch_max(gone.strong_count(), Ordering::SeqCst);
            }
            self.inner.get(key).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<()> {
            self.inner.delete(key).await
        }
    }

    async fn writer() -> Writer {
        let blobs = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        writer_on(blobs).await.0
    }

    /// As [`writer`], over `blobs`, with its coordinator.
    async fn writer_on(blobs: Arc<dyn Blobs>) -> (Writer, Arc<MemoryCoordinator>) {
        writer_leased(blobs, Duration::from_secs(30)).await
    }

    /// As [`writer_on`], under a lease of `ttl`.
    async fn writer_leased(
        blobs: Arc<dyn Blobs>,
        ttl: Duration,
    ) -> (Writer, Arc<MemoryCoordinator>) {
        let key = PartitionKey {
            tenant: TenantId::new("tenant-a").unwrap(),
            partition: vellev_core::Partition::DEFAULT,
        };
        let coordinator = Arc::new(MemoryCoordinator::default());
        coordinator.register(&key).await.unwrap();
        let holder = NodeId::generate("node");
        let Acquired::Lease { lease, committed } =
            coordinator.acquire(&key, &holder, ttl).await.unwrap()
        else {
            panic!("a fresh partition is free to take");
        };
        let writer = Writer::open(blobs, coordinator.clone(), lease, &committed).await;
        (writer.unwrap().merging_with(MERGING), coordinator)
    }

    /// Blobs that note when each put of a log file was asked for and, once
    /// told to, fail it.
    #[derive(Debug)]
    struct FailingLogs {
        inner: ObjectBlobs,
        failing: AtomicBool,
        asked: std::sync::Mutex<Vec<Instant>>,
    }

    impl FailingLogs {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: ObjectBlobs::new(Arc::new(InMemory::new())),
                failing: AtomicBool::new(false),
                asked: std::sync::Mutex::default(),
            })
        }
    }

    #[async_trait::async_trait]
    impl Blobs for FailingLogs {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
            if key.contains("/log/") {
                self.asked.lock().unwrap().push(Instant::now());
                if self.failing.load(Ordering::SeqCst) {
                    return Err(StorageError::Blob {
                        key: key.to_string(),
                        source: "throttled".into(),
                    });
                }
            }
            self.inner.put(key, bytes).await
        }
        async fn get(&self, key: &str) -> Result<Bytes> {
            self.inner.get(key).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<()> {
            self.inner.delete(key).await
        }
    }

    /// DW-1170: no try to put a log begins later than 15 seconds after the
    /// first, or half the lease if that is shorter, and the tries go on
    /// until near then.
    #[test]
    fn no_put_of_a_log_begins_later_than_half_the_lease_or_fifteen_seconds() {
        paused().block_on(async {
            for (lease, within) in [(60, 15), (10, 5)] {
                let (lease, within) = (Duration::from_secs(lease), Duration::from_secs(within));
                let blobs = FailingLogs::new();
                let (writer, _) = writer_leased(blobs.clone(), lease).await;
                blobs.failing.store(true, Ordering::SeqCst);
                assert!(writer.commit(vec![create()]).await.is_err());

                let asked = blobs.asked.lock().unwrap();
                assert!(asked.len() > 1, "{} tries under {lease:?}", asked.len());
                let last = asked[asked.len() - 1] - asked[0];
                // A timer may fire up to a millisecond late.
                assert!(
                    last <= within + Duration::from_millis(1),
                    "a put began {last:?} after the first, under {lease:?}"
                );
                // The longest wait between two tries is 4 seconds.
                assert!(
                    last >= within - Duration::from_secs(4),
                    "given up {last:?} after the first, under {lease:?}"
                );
            }
        });
    }

    /// DW-1170: a put refused for who asks is not tried again, and one that
    /// failed in a way that cannot be told is.
    #[test]
    fn a_put_refused_for_who_asks_is_not_worth_another_and_an_unknown_failure_is() {
        let failed = |source| StorageError::Blob {
            key: "a.log".into(),
            source,
        };
        let path = || "a.log".to_string();
        let denied = object_store::Error::PermissionDenied {
            path: path(),
            source: "denied".into(),
        };
        let unsigned = object_store::Error::Unauthenticated {
            path: path(),
            source: "unsigned".into(),
        };
        assert!(!worth_another_put(&failed(Box::new(denied))));
        assert!(!worth_another_put(&failed(Box::new(unsigned))));

        let unclassified = object_store::Error::Generic {
            store: "S3",
            source: "slow down".into(),
        };
        assert!(worth_another_put(&failed(Box::new(unclassified))));
        assert!(worth_another_put(&failed("no answer".into())));
    }

    /// DW-1170: a commit dropped while it waits to try its put again makes no
    /// further try and commits nothing, and its writer is closed.
    #[test]
    fn a_commit_dropped_between_two_tries_commits_nothing_and_closes_the_writer() {
        paused().block_on(async {
            let blobs = FailingLogs::new();
            let (writer, coordinator) = writer_on(blobs.clone()).await;
            let before = coordinator.committed(&writer.lease.key).await.unwrap();
            blobs.failing.store(true, Ordering::SeqCst);
            // The first wait is at least a quarter of a second.
            let early = Duration::from_millis(100);
            let dropped = tokio::time::timeout(early, writer.commit(vec![create()])).await;
            assert!(dropped.is_err(), "ended before it was dropped: {dropped:?}");
            assert_eq!(blobs.asked.lock().unwrap().len(), 1);

            blobs.failing.store(false, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert_eq!(blobs.asked.lock().unwrap().len(), 1, "tried once dropped");
            let after = coordinator.committed(&writer.lease.key).await.unwrap();
            assert_eq!(after, before);
            assert!(writer.is_closed());
            let next = writer.commit(vec![create()]).await.unwrap_err();
            assert!(matches!(next.root(), StorageError::Closed), "{next}");
        });
    }

    #[tokio::test]
    async fn a_writer_names_its_checkpoint_files_as_the_layout_does_its_nonce_in_sixteen_digits() {
        let writer = writer().await;
        let layout = Layout(&writer.lease.key);
        let at = LogPosition(7);
        // A nonce whose leading digits are zeros, kept as drawn.
        let nonce = 0xab;
        for marker in ["", "-merged", "-restored"] {
            let names = writer.named_drawing(at, marker, nonce);
            for (kind, name) in [
                ("segment", &names.segment),
                ("index", &names.index),
                ("vectors", &names.vectors),
            ] {
                let laid_out = layout.nonced(kind, at, writer.author(), nonce, marker);
                assert_eq!(*name, laid_out);
                let ending = format!("-00000000000000ab{marker}.{kind}");
                assert!(name.ends_with(&ending), "{name}");
                let named = layout.named_by(name).unwrap();
                assert_eq!(named.nonce, Some(nonce), "{name}");
            }
        }
    }

    /// With the turn held by something else, asking whether the
    /// writer is current is given up within the asking's own limit, and the
    /// writer stays open.
    #[tokio::test(start_paused = true)]
    async fn asking_who_is_current_waits_no_longer_for_a_turn_than_the_asking_may_take() {
        let writer = writer().await;
        let turn = writer.turn().await.unwrap();
        let waits = (1..COMMIT_ATTEMPTS)
            .map(|tries| COMMIT_RETRY_DELAY * tries)
            .sum::<Duration>();
        let limit = writer.commit_within() * COMMIT_ATTEMPTS + waits;

        let began = tokio::time::Instant::now();
        let asked = tokio::time::timeout(limit * 2, writer.confirm_current())
            .await
            .expect("it is given up");
        assert!(
            matches!(&asked, Err(StorageError::Coordinator(error)) if error.is_retryable()),
            "{asked:?}"
        );
        let waited = began.elapsed();
        assert!(waited >= limit, "{waited:?}");
        assert!(waited < limit + Duration::from_secs(1), "{waited:?}");
        assert!(!writer.is_closed());

        drop(turn);
        writer.confirm_current().await.unwrap();
    }

    #[test]
    fn a_commit_waiting_for_a_thread_to_work_on_is_not_taken_for_stuck() {
        // One thread for work off the async ones, and a clock that moves
        // only when told.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let writer = Arc::new(writer().await);
            writer.commit(vec![create()]).await.unwrap();

            // The thread is taken by something else, and an hour passes.
            let (let_go, kept) = std::sync::mpsc::channel::<()>();
            let kept = tokio::task::spawn_blocking(move || {
                let _ = kept.recv();
            });
            let committing = tokio::spawn({
                let writer = writer.clone();
                async move { writer.commit(vec![upsert(1)]).await }
            });
            while !writer.is_held() {
                tokio::task::yield_now().await;
            }
            // Past the five seconds a turn has in memory, and within the
            // quarter of its lease of thirty that a wait for a thread is
            // not held against it.
            tokio::time::advance(Duration::from_secs(10)).await;
            assert!(writer.is_held() && !committing.is_finished());
            assert!(!writer.stalled(), "it waits for a thread, and is not stuck");
            // Past that too: whatever keeps the thread keeps the writer
            // from writing, and it is stuck like any other.
            tokio::time::advance(Duration::from_secs(5)).await;
            assert!(writer.stalled(), "no thread in all that time");

            let_go.send(()).unwrap();
            kept.await.unwrap();
            committing.await.unwrap().unwrap();
            assert!(!writer.is_closed() && !writer.stalled());
        });
    }

    /// Wait until `holds` of the turn `writer` has held, failing after
    /// 30 s of the machine's time: a paused clock does not count them.
    async fn until_held(writer: &Writer, what: &str, holds: impl Fn(&Holding) -> bool) {
        let by = std::time::Instant::now() + Duration::from_secs(30);
        while !writer.held.lock().unwrap().as_ref().is_some_and(&holds) {
            assert!(std::time::Instant::now() < by, "{what}");
            tokio::task::yield_now().await;
        }
    }

    /// Wait until the upload `gated` keeps has begun, failing if the commit
    /// ends without it.
    async fn uploading<T: std::fmt::Debug>(
        gated: &Gated,
        committing: &mut tokio::task::JoinHandle<T>,
    ) {
        tokio::select! {
            () = gated.waiting.notified() => {}
            ended = committing => panic!("ended with nothing uploaded: {ended:?}"),
        }
    }

    /// Wait until a turn of `writer`'s waits for the state, from a thread of
    /// its own, for a change made on the caller's thread; then let the reader
    /// go. Gives the turn as it was then, or `None` if it never did wait.
    fn watched_until_locking(
        writer: &Writer,
        let_go: std::sync::mpsc::Sender<()>,
    ) -> std::thread::JoinHandle<Option<Holding>> {
        let held = writer.held.clone();
        std::thread::spawn(move || {
            let by = std::time::Instant::now() + Duration::from_secs(30);
            let seen = loop {
                let holding = *held.lock().unwrap();
                if holding.is_some_and(|held| held.locking) {
                    break holding;
                }
                if std::time::Instant::now() > by {
                    break None;
                }
                std::thread::sleep(Duration::from_millis(1));
            };
            let _ = let_go.send(());
            seen
        })
    }

    /// The turn waits for the state once its commit is made, judged against
    /// all it was allowed, its upload's time among it.
    fn keeps_all_it_was_allowed(writer: &Writer, held: Holding) {
        let before = held.before_cut.expect("made");
        assert!(
            before >= IN_MEMORY_FLOOR + writer.publish_within(1),
            "{held:?}"
        );
        assert!(held.allowed < before, "{held:?}");
        assert_eq!(held.allowed_now(), before, "{held:?}");
    }

    /// Keep what the turn is allowed as each change after a commit begins,
    /// under the state's lock.
    fn seen_as_changes_begin(writer: &Writer) -> Arc<std::sync::Mutex<Vec<Holding>>> {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (held, kept) = (writer.held.clone(), seen.clone());
        *writer.changing_hook.lock().unwrap() = Some(Hook(Arc::new(move || {
            let held = held.lock().unwrap().expect("held");
            kept.lock().unwrap().push(held);
        })));
        seen
    }

    /// As the change began the wait was over, and what a hang within it has
    /// is the short bound.
    fn has_the_short_bound(seen: &std::sync::Mutex<Vec<Holding>>) {
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1, "{seen:?}");
        let held = seen[0];
        assert!(!held.locking, "{held:?}");
        assert_eq!(held.allowed_now(), held.allowed, "{held:?}");
        assert!(Some(held.allowed) < held.before_cut, "{held:?}");
    }

    /// A reader that keeps `writer`'s state until what is given back is
    /// sent to or dropped.
    fn reading(writer: &Writer) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let (let_go, kept) = std::sync::mpsc::channel::<()>();
        let (begun, has_begun) = std::sync::mpsc::channel::<()>();
        let partition = writer.partition.clone();
        let reader = std::thread::spawn(move || {
            partition.read(|_| {
                begun.send(()).unwrap();
                let _ = kept.recv();
            })
        });
        has_begun.recv().unwrap();
        (let_go, reader)
    }

    /// What a commit of [`create`] on a partition with no rows is allowed in
    /// memory, and what it is allowed in all, its upload of one request and
    /// every try to commit among it.
    fn short_and_whole(writer: &Writer) -> (Duration, Duration) {
        let weight = Batch::from(vec![create()]).weight();
        let short = in_memory_within(0) + group_within(weight);
        (short, short + writer.publish_within(1))
    }

    fn paused() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .max_blocking_threads(1)
            .build()
            .unwrap()
    }

    /// VEL-203: what a commit keeps is let go when it is stopped where it
    /// is, once its work has ended, and when it panics.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_commit_keeps_is_let_go_when_it_is_stopped_or_panics() {
        for panics in [false, true] {
            let (writer, _) = writer_on(Gated::keeping("/none/")).await;
            let writer = Arc::new(writer);
            let (let_go, blocked) = std::sync::mpsc::channel::<()>();
            let blocked = std::sync::Mutex::new(blocked);
            let (hung, has_hung) = std::sync::mpsc::channel::<()>();
            *writer.changing_hook.lock().unwrap() = Some(Hook(Arc::new(move || {
                hung.send(()).unwrap();
                if panics {
                    panic!("a panic in the commit");
                }
                let _ = blocked.lock().unwrap().recv();
            })));
            let kept: Kept = Arc::new(());
            let held = Arc::downgrade(&kept);
            let committer = crate::group::GroupCommitter::spawn(writer, 1, 4);
            let submitting = tokio::spawn({
                let committer = committer.clone();
                async move {
                    let batch = Batch::from(vec![create()]);
                    let made = Default::default();
                    committer
                        .submit_keeping(batch, made, None, Some(kept))
                        .await
                }
            });
            let by = std::time::Instant::now() + Duration::from_secs(30);
            while has_hung.try_recv().is_err() {
                assert!(std::time::Instant::now() < by, "never applied");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            if !panics {
                committer.stop();
            }
            assert!(submitting.await.unwrap().is_err(), "panics: {panics}");
            if !panics {
                // The work under way holds it until it ends.
                assert!(held.upgrade().is_some());
                let_go.send(()).unwrap();
            }
            while held.upgrade().is_some() {
                assert!(std::time::Instant::now() < by, "kept still: {panics}");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }

    /// VEL-203: a caller that goes while it waits for room in the queue
    /// lets go of what it gave with its batch.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_caller_gone_before_its_batch_is_queued_lets_go_of_what_it_gave() {
        let (writer, _) = writer_on(Gated::keeping("/none/")).await;
        let (let_go, blocked) = std::sync::mpsc::channel::<()>();
        let blocked = std::sync::Mutex::new(blocked);
        let (hung, has_hung) = std::sync::mpsc::channel::<()>();
        *writer.changing_hook.lock().unwrap() = Some(Hook(Arc::new(move || {
            let _ = hung.send(());
            let _ = blocked.lock().unwrap().recv();
        })));
        let committer = crate::group::GroupCommitter::spawn(Arc::new(writer), 1, 1);
        let submit = |kept: Option<Kept>| {
            let committer = committer.clone();
            tokio::spawn(async move {
                let batch = Batch::from(vec![create()]);
                let made = Default::default();
                committer.submit_keeping(batch, made, None, kept).await
            })
        };
        // One is committing and held there, and one fills the queue.
        let committing = submit(None);
        let by = std::time::Instant::now() + Duration::from_secs(30);
        while has_hung.try_recv().is_err() {
            assert!(std::time::Instant::now() < by, "never applied");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let queued = submit(None);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let kept: Kept = Arc::new(());
        let held = Arc::downgrade(&kept);
        let sending = submit(Some(kept));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(held.upgrade().is_some());
        sending.abort();
        assert!(sending.await.unwrap_err().is_cancelled());
        assert!(held.upgrade().is_none(), "kept after its caller went");
        for _ in 0..3 {
            let _ = let_go.send(());
        }
        drop(let_go);
        let _ = committing.await.unwrap();
        let _ = queued.await.unwrap();
    }

    /// DW-1173: once a commit is uploaded and made, a hang within its apply
    /// is stuck when what that may take in memory is up, not when the upload
    /// and every try to commit might have been.
    #[test]
    fn a_commit_hung_in_its_apply_is_stuck_after_its_bound_in_memory() {
        paused().block_on(async {
            let (writer, _) = writer_on(Gated::keeping("/none/")).await;
            let writer = Arc::new(writer);
            let (let_go, kept) = std::sync::mpsc::channel::<()>();
            let kept = std::sync::Mutex::new(kept);
            let (hung, has_hung) = std::sync::mpsc::channel::<()>();
            *writer.changing_hook.lock().unwrap() = Some(Hook(Arc::new(move || {
                hung.send(()).unwrap();
                let _ = kept.lock().unwrap().recv();
            })));
            let committing = tokio::spawn({
                let writer = writer.clone();
                async move { writer.commit(vec![create()]).await }
            });
            let by = std::time::Instant::now() + Duration::from_secs(30);
            while has_hung.try_recv().is_err() {
                assert!(std::time::Instant::now() < by, "never applied");
                tokio::task::yield_now().await;
            }

            let (short, _) = short_and_whole(&writer);
            tokio::time::advance(short).await;
            assert!(!writer.stalled(), "not past its bound yet");
            tokio::time::advance(Duration::from_millis(1)).await;
            assert!(writer.stalled(), "allowed for its upload still");
            let stuck = writer.stuck().expect("stalled");
            assert!(stuck.commit_made && stuck.held > stuck.allowed, "{stuck:?}");

            let_go.send(()).unwrap();
            committing.await.unwrap().unwrap();
            assert!(!writer.stalled());
        });
    }

    /// DW-1173: a commit that waits behind a reader to be applied is not
    /// stuck until all it was allowed is up, as before the cut: reads have
    /// no time limit, and a healthy writer waits them out.
    #[test]
    fn a_commit_waiting_behind_a_reader_is_stuck_only_past_all_it_was_allowed() {
        paused().block_on(async {
            let gated = Gated::keeping("/log/");
            let (writer, _) = writer_on(gated.clone()).await;
            let writer = Arc::new(writer);
            let mut committing = tokio::spawn({
                let writer = writer.clone();
                async move { writer.commit(vec![create()]).await }
            });
            uploading(&gated, &mut committing).await;
            let (let_go, reader) = reading(&writer);
            gated.go_on.notify_one();
            until_held(&writer, "never waited for the state", |held| held.locking).await;

            let (short, whole) = short_and_whole(&writer);
            let past_short = short + Duration::from_millis(1);
            tokio::time::advance(past_short).await;
            assert!(!writer.stalled(), "it waits for a reader, and is not stuck");
            tokio::time::advance(whole - past_short).await;
            assert!(!writer.stalled(), "not past what it was allowed yet");
            tokio::time::advance(Duration::from_millis(1)).await;
            assert!(writer.stalled(), "no lock in all that time");

            let_go.send(()).unwrap();
            reader.join().unwrap();
            committing.await.unwrap().unwrap();
            assert!(!writer.stalled());
        });
    }

    /// DW-1173: a commit kept behind a reader for longer than its bound in
    /// memory has that bound afresh as it is let in, and is not taken for
    /// stuck the moment its own work begins.
    #[test]
    fn a_commit_let_in_after_a_long_wait_has_its_bound_in_memory_from_there() {
        paused().block_on(async {
            let gated = Gated::keeping("/log/");
            let (writer, _) = writer_on(gated.clone()).await;
            let writer = Arc::new(writer);
            let stalled = Arc::new(std::sync::Mutex::new(None));
            let (weak, kept) = (Arc::downgrade(&writer), stalled.clone());
            *writer.changing_hook.lock().unwrap() = Some(Hook(Arc::new(move || {
                let writer = weak.upgrade().expect("writer");
                *kept.lock().unwrap() = Some(writer.stalled());
            })));
            let mut committing = tokio::spawn({
                let writer = writer.clone();
                async move { writer.commit(vec![create()]).await }
            });
            uploading(&gated, &mut committing).await;
            let (let_go, reader) = reading(&writer);
            gated.go_on.notify_one();
            until_held(&writer, "never waited for the state", |held| held.locking).await;

            let (short, _) = short_and_whole(&writer);
            tokio::time::advance(short + Duration::from_millis(1)).await;
            let_go.send(()).unwrap();
            reader.join().unwrap();
            committing.await.unwrap().unwrap();
            assert_eq!(*stalled.lock().unwrap(), Some(false), "as it was let in");
        });
    }

    /// DW-1173: nor is one that waits for a thread to be applied on: as
    /// before the cut, all it was allowed and the wait not held against it.
    #[test]
    fn a_commit_waiting_for_a_thread_once_made_is_stuck_only_past_all_it_was_allowed() {
        paused().block_on(async {
            let gated = Gated::keeping("/log/");
            let (writer, _) = writer_on(gated.clone()).await;
            let writer = Arc::new(writer);
            let mut committing = tokio::spawn({
                let writer = writer.clone();
                async move { writer.commit(vec![create()]).await }
            });
            uploading(&gated, &mut committing).await;
            // The one thread, taken before the apply asks for it.
            let (let_go, kept) = std::sync::mpsc::channel::<()>();
            let kept = tokio::task::spawn_blocking(move || {
                let _ = kept.recv();
            });
            gated.go_on.notify_one();
            until_held(&writer, "never queued once made", |held| {
                held.before_cut.is_some() && held.queued.is_some()
            })
            .await;

            let (short, whole) = short_and_whole(&writer);
            let whole = whole + writer.commit_within();
            let past_short = short + writer.commit_within() + Duration::from_millis(1);
            tokio::time::advance(past_short).await;
            assert!(!writer.stalled(), "it waits for a thread, and is not stuck");
            tokio::time::advance(whole - past_short).await;
            assert!(!writer.stalled(), "not past what it was allowed yet");
            tokio::time::advance(Duration::from_millis(1)).await;
            assert!(writer.stalled(), "no thread in all that time");

            let_go.send(()).unwrap();
            kept.await.unwrap();
            committing.await.unwrap().unwrap();
            assert!(!writer.stalled());
        });
    }

    /// DW-1173: a checkpoint waiting behind a reader to be adopted is judged
    /// against all it was allowed, as a commit waiting to be applied is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_checkpoint_waiting_behind_a_reader_keeps_all_it_was_allowed() {
        let writer = Arc::new(writer().await);
        writer.commit(vec![create(), upsert(1)]).await.unwrap();
        let changes = seen_as_changes_begin(&writer);
        let (let_go, reader) = reading(&writer);
        let flushing = tokio::spawn({
            let writer = writer.clone();
            async move { writer.flush().await }
        });
        until_held(&writer, "never waited for the state", |held| held.locking).await;
        let held = writer.held.lock().unwrap().expect("held");
        keeps_all_it_was_allowed(&writer, held);

        let_go.send(()).unwrap();
        reader.join().unwrap();
        flushing.await.unwrap().unwrap();
        has_the_short_bound(&changes);
    }

    /// DW-1173: and so is a restore within the writer's own store.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_in_place_waiting_behind_a_reader_keeps_all_it_was_allowed() {
        let (writer, coordinator) = writer_on(memory()).await;
        writer.commit(vec![create(), upsert(1)]).await.unwrap();
        writer.flush().await.unwrap();
        let kept = coordinator
            .committed(&writer.lease.key)
            .await
            .unwrap()
            .unwrap();
        writer.commit(vec![upsert(2)]).await.unwrap();
        let changes = seen_as_changes_begin(&writer);
        let (let_go, reader) = reading(&writer);
        let watching = watched_until_locking(&writer, let_go);
        writer
            .restore(kept.manifest.as_ref(), kept.log_position)
            .await
            .unwrap();

        let held = watching
            .join()
            .unwrap()
            .expect("never waited for the state");
        reader.join().unwrap();
        keeps_all_it_was_allowed(&writer, held);
        has_the_short_bound(&changes);
    }

    /// DW-1173: a restore from another store waiting behind a reader to be
    /// put in place is not given up sooner than before the cut, and a hang
    /// as it is put in place has the short bound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_waiting_behind_a_reader_keeps_all_it_was_allowed() {
        let (writer, coordinator) = writer_on(memory()).await;
        writer.commit(vec![create(), upsert(1)]).await.unwrap();
        let (source, committed) = own_backup(&writer, &coordinator).await;
        let restore = Restore {
            request: vellev_core::RequestId::generate(),
            asked: [0; 32],
            from: committed.log_position,
            from_at: chrono::Utc::now(),
        };
        let head = committed.manifest.as_ref();
        let ready = writer
            .restore_from(source, head, restore, None, &Always)
            .await
            .unwrap();
        let changes = seen_as_changes_begin(&writer);
        let (let_go, reader) = reading(&writer);
        let watching = watched_until_locking(&writer, let_go);
        ready.commit().await.unwrap();

        let held = watching
            .join()
            .unwrap()
            .expect("never waited for the state");
        reader.join().unwrap();
        keeps_all_it_was_allowed(&writer, held);
        has_the_short_bound(&changes);
    }

    /// A merge reads its vectors from a mapped spill as one reads them from
    /// the heap: its filter and text indexes, and the binary codes that are
    /// never written, as they hold them whoever loads them, are the same.
    /// Its clustered index, written, is held to that by byte in
    /// `merge_spill`.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_gathered_on_disk_indexes_what_one_gathered_in_memory_does() {
        fn rows(from: u32, to: u32) -> Vec<Mutation> {
            let row = |n: u32| Mutation::Upsert {
                collection: notes(),
                id: ObjectId(uuid::Uuid::from_u128(u128::from(n))),
                properties: serde_json::Map::from_iter([("n".to_string(), n.into())]),
                vector: Some(vec![(n as f32).sin(), (n as f32).cos()]),
                only_if_version: None,
            };
            (from..to).map(row).collect()
        }
        async fn merged(blobs: Arc<dyn Blobs>) -> Writer {
            let (writer, _) = writer_on(blobs).await;
            writer.commit(vec![create()]).await.unwrap();
            let past_a_shortlist = state::SHORTLIST_ABOVE as u32 + 1_000;
            for round in 0..2 {
                let from = round * past_a_shortlist;
                writer
                    .commit(rows(from, from + past_a_shortlist))
                    .await
                    .unwrap();
                writer.flush().await.unwrap();
            }
            writer.merge().await.unwrap().expect("the segments merge");
            writer
        }
        let dir = tempfile::tempdir().unwrap();
        let memory: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let cached = crate::blobs::CachedBlobs::new(memory, dir.path());
        let spilled = merged(Arc::new(cached)).await;
        assert!(spilled.last_spilled() > 0, "gathered in memory");
        let held = merged(Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))).await;
        assert_eq!(held.last_spilled(), 0);
        spilled.partition.read(|spilled| {
            held.partition.read(|held| {
                let last = |state: &'_ State| {
                    let held = state.layers().filter(|layer| !layer.rows.is_empty());
                    let layers: Vec<_> = held.collect();
                    assert_eq!(layers.len(), 1, "the merged segment alone");
                    layers[0].indexes.values().next().expect("an index").clone()
                };
                let (spilled, held) = (last(spilled), last(held));
                assert!(spilled.text == held.text, "another text index");
                assert!(spilled.rows == held.rows, "another filter index");
                let codes = |index: &state::LayerIndex| match &index.vectors {
                    Some(state::Vectors::Binary(codes)) => codes.digest(),
                    _ => panic!("no binary codes"),
                };
                assert_eq!(codes(&spilled), codes(&held), "other codes");
            })
        });
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_turn_at_a_large_file_is_kept_until_its_thread_is_done_whoever_stops_waiting() {
        let dir = tempfile::tempdir().unwrap();
        // Threads to spare, so that the load never waits for one.
        let disk = Disk::new(Duration::from_secs(60), 20 * 1024 * 1024, 64)
            .loading_at_once(1)
            .unwrap();
        let store = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let cached = crate::blobs::CachedBlobs::new(store, dir.path()).on(disk.clone());
        let blobs: Arc<dyn Blobs> = Arc::new(cached);
        let (writer, coordinator) = writer_on(blobs.clone()).await;
        writer.commit(vec![create(), upsert(1)]).await.unwrap();
        writer.flush().await.unwrap();
        let key = writer.lease.key.clone();
        let committed = coordinator.committed(&key).await.unwrap().unwrap();
        let vectors = writer
            .partition
            .read(|state| state.segments().next().cloned());
        let copy = dir.path().join(vectors.unwrap().vectors.unwrap());

        // The copy is a pipe nobody writes to: whoever opens it waits.
        std::fs::remove_file(&copy).unwrap();
        let made = std::process::Command::new("mkfifo").arg(&copy).status();
        assert!(made.unwrap().success());
        let opening = tokio::spawn(async move { Partition::load(key, blobs, &committed).await });
        // Until the load has the turn. It starts the thread that reads in the
        // same poll, a thread of the disk's being free and this runtime one
        // thread, so whoever sees the turn taken sees its thread started.
        let asked = std::time::Instant::now();
        while tokio::time::timeout(Duration::ZERO, disk.loading())
            .await
            .is_ok()
        {
            if opening.is_finished() {
                let ended = opening.await.unwrap().err();
                panic!("the load ended without a turn: {ended:?}");
            }
            assert!(
                asked.elapsed() < Duration::from_secs(30),
                "the load takes the turn"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        opening.abort();
        assert!(opening.await.unwrap_err().is_cancelled());

        // Nobody waits for it any more, and its thread reads on: the one
        // turn on the disk is its own still.
        let another = tokio::time::timeout(Duration::from_millis(300), disk.loading());
        assert!(another.await.is_err(), "the turn is kept");
        // Until the thread is done. It may not have come to open the pipe
        // yet, so the pipe is held open until then: dropped at once, a thread
        // that came after would wait for good.
        let pipe = std::fs::File::options().read(true).write(true).open(&copy);
        let pipe = pipe.expect("the pipe opens");
        let freed = tokio::time::timeout(Duration::from_secs(30), disk.loading());
        drop(freed.await.expect("the turn is let go").unwrap());
        drop(pipe);
    }

    #[tokio::test]
    async fn vectors_are_read_in_their_turn_among_the_large_files_of_their_disk() {
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::new(Duration::from_secs(10), 20 * 1024 * 1024, 4)
            .loading_at_once(1)
            .unwrap();
        let store = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let cached = crate::blobs::CachedBlobs::new(store, dir.path()).on(disk.clone());
        let blobs: Arc<dyn Blobs> = Arc::new(cached);
        let (writer, coordinator) = writer_on(blobs.clone()).await;
        writer.commit(vec![create(), upsert(1)]).await.unwrap();
        writer.flush().await.unwrap();
        let key = writer.lease.key.clone();
        let committed = coordinator.committed(&key).await.unwrap().unwrap();

        // The one turn there is on the disk is taken: the vectors of a
        // partition opened meanwhile wait for it, their file being one
        // nobody has summed as it lies now.
        let vectors = writer
            .partition
            .read(|state| state.segments().next().cloned());
        let copy = dir.path().join(vectors.unwrap().vectors.unwrap());
        let touched = std::fs::File::options().write(true).open(&copy).unwrap();
        let earlier = std::time::SystemTime::now() - Duration::from_secs(60);
        touched.set_modified(earlier).unwrap();
        let turn = disk.loading().await.unwrap();
        let (again, committed_again) = ((key.clone(), blobs.clone()), committed.clone());
        let opening = tokio::spawn(async move { Partition::load(key, blobs, &committed).await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!opening.is_finished(), "it waits its turn");
        drop(turn);
        opening.await.unwrap().unwrap();

        // Summed once, it is not summed again while it lies as it did:
        // opened again, it waits for no turn, though none is to be had.
        let _taken = disk.loading().await.unwrap();
        let (key, blobs) = again;
        let opening = Partition::load(key, blobs, &committed_again);
        let opened = tokio::time::timeout(Duration::from_secs(30), opening).await;
        opened.expect("it needs no turn").unwrap();
    }

    #[test]
    fn a_wait_for_a_thread_to_work_on_is_allowed_for_once_the_thread_is_had() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let gated = Gated::keeping("/log/");
            let (writer, _) = writer_on(gated.clone()).await;
            let writer = Arc::new(writer);
            let allowed = |writer: &Writer| {
                let held = writer.held.lock().unwrap();
                held.map(|held| (held.allowed, held.queued.is_some()))
            };

            // Five seconds with the one thread taken by something else,
            // within what a wait for one may be.
            let (let_go, kept) = std::sync::mpsc::channel::<()>();
            let kept = tokio::task::spawn_blocking(move || {
                let _ = kept.recv();
            });
            let committing = tokio::spawn({
                let writer = writer.clone();
                async move { writer.commit(vec![create()]).await }
            });
            while !writer.is_held() {
                tokio::task::yield_now().await;
            }
            let (before, waiting) = allowed(&writer).unwrap();
            assert!(waiting);
            tokio::time::advance(Duration::from_secs(5)).await;
            let_go.send(()).unwrap();
            kept.await.unwrap();

            // The thread is had, and the commit has got as far as storing
            // its log: the five seconds it waited are no longer a wait it
            // is in, but time it was allowed, over what the steps since
            // allowed themselves.
            gated.waiting.notified().await;
            let (after, waiting) = allowed(&writer).unwrap();
            assert!(!waiting);
            let since = writer.publish_within(0);
            assert!(
                after >= before + Duration::from_secs(5) + since,
                "{after:?}"
            );
            assert!(!writer.stalled());
            gated.go_on.notify_one();
            committing.await.unwrap().unwrap();
        });
    }

    #[test]
    fn a_commit_never_waits_behind_work_that_waits_its_turn() {
        // Two threads more than what loads and builds may take between
        // them, and far more of that asked for than may run.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(WORKING_AT_ONCE + 2)
            .build()
            .unwrap();
        runtime.block_on(async {
            let writer = writer().await;
            let (let_go, kept) = std::sync::mpsc::channel::<()>();
            let kept = Arc::new(std::sync::Mutex::new(kept));
            let waiting: Vec<_> = (0..WORKING_AT_ONCE * 2)
                .map(|_| {
                    let kept = kept.clone();
                    tokio::spawn(blocking(move || {
                        let _ = kept.lock().unwrap().recv();
                    }))
                })
                .collect();
            tokio::time::sleep(Duration::from_millis(200)).await;

            let committing = writer.commit(vec![create(), upsert(1)]);
            let committed = tokio::time::timeout(Duration::from_secs(30), committing).await;
            committed.expect("a thread was free for it").unwrap();
            drop(let_go);
            for waited in waiting {
                waited.await.unwrap().unwrap();
            }
        });
    }

    /// The longest a probed free waits to be let go: a free that should be
    /// waited on by nothing, and is, fails its rule rather than hangs it.
    const FREE_HELD: Duration = Duration::from_secs(30);

    /// How long what goes on beside a held free has to be answered.
    const ANSWERED: Duration = Duration::from_secs(10);

    /// How a probed segment stood as it came to `stage`.
    #[derive(Debug)]
    struct Seen {
        stage: state::Probed,
        thread: std::thread::ThreadId,
        /// Whether the state's write lock was held.
        locked: bool,
    }

    /// A writer of two flushed segments, which a merge replaces.
    async fn two_segments() -> Arc<Writer> {
        let writer = Arc::new(writer().await);
        writer.commit(vec![create()]).await.unwrap();
        for n in 0..2 {
            writer.commit(vec![upsert(n)]).await.unwrap();
            writer.flush().await.unwrap();
        }
        writer
    }

    /// Have `writer`'s segments say how they stand at each stage, then do
    /// `then` there.
    fn seeing(
        writer: &Writer,
        then: impl Fn(state::Probed) + Send + Sync + 'static,
    ) -> std::sync::mpsc::Receiver<Seen> {
        seeing_partition(&writer.partition, then)
    }

    /// As [`seeing`], of `partition`'s segments.
    fn seeing_partition(
        partition: &Arc<Partition>,
        then: impl Fn(state::Probed) + Send + Sync + 'static,
    ) -> std::sync::mpsc::Receiver<Seen> {
        let (telling, seen) = telling(partition, then);
        partition
            .state
            .unpublished(|state| state.probe_segments(telling));
        seen
    }

    /// What tells of how `partition` stands at each stage, then does `then`
    /// there, and where it is told.
    #[allow(clippy::type_complexity)]
    fn telling(
        partition: &Arc<Partition>,
        then: impl Fn(state::Probed) + Send + Sync + 'static,
    ) -> (
        Arc<dyn Fn(state::Probed) + Send + Sync>,
        std::sync::mpsc::Receiver<Seen>,
    ) {
        let (tell, seen) = std::sync::mpsc::channel();
        let partition = partition.clone();
        let told = Arc::new(move |stage| {
            let thread = std::thread::current().id();
            let locked = partition.state.being_changed();
            let _ = tell.send(Seen {
                stage,
                thread,
                locked,
            });
            then(stage);
        });
        (told, seen)
    }

    /// Have a free of `writer`'s segments held where it begins: till the
    /// sender given back goes, as it does however a rule ends, and at most
    /// [`FREE_HELD`]. The receiver is told it has begun.
    fn holding_frees(
        writer: &Writer,
    ) -> (
        std::sync::mpsc::Sender<()>,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Receiver<Seen>,
    ) {
        let (let_go, held) = std::sync::mpsc::channel::<()>();
        let (reached, at_free) = std::sync::mpsc::channel();
        let held = std::sync::Mutex::new(held);
        let seen = seeing(writer, move |stage| {
            if stage == state::Probed::Freed {
                let _ = reached.send(());
                let _ = held.lock().unwrap().recv_timeout(FREE_HELD);
            }
        });
        (let_go, at_free, seen)
    }

    /// All that the two segments were seen as, through both being freed.
    fn both_freed(seen: &std::sync::mpsc::Receiver<Seen>) -> Vec<Seen> {
        freed(seen, 2)
    }

    /// All that was seen of `count` segments, through each being freed.
    fn freed(seen: &std::sync::mpsc::Receiver<Seen>, count: usize) -> Vec<Seen> {
        let mut all = Vec::new();
        while all
            .iter()
            .filter(|seen: &&Seen| seen.stage == state::Probed::Freed)
            .count()
            < count
        {
            let what = format!("{count} freed within {ANSWERED:?}, having seen {all:?}");
            all.push(seen.recv_timeout(ANSWERED).expect(&what));
        }
        all
    }

    /// Every turn among the work off the async threads, however long what
    /// else runs holds on to them, within a limit.
    async fn every_turn() -> tokio::sync::OwnedSemaphorePermit {
        let turns = working().acquire_many_owned(WORKING_AT_ONCE as u32);
        let turns = tokio::time::timeout(FREE_HELD, turns).await;
        turns.expect("every turn taken").unwrap()
    }

    /// A flush ends with what it took out of memory freed, however few
    /// rows that is: what comes after it, a test's measure of a merge's
    /// peak among them, finds them gone. Only a merge's free, of whole
    /// segments, is left to run on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_flush_ends_with_what_it_took_out_freed() {
        let writer = Arc::new(writer().await);
        writer.commit(vec![create(), upsert(0)]).await.unwrap();
        let (let_go, held) = std::sync::mpsc::channel::<()>();
        let (reached, at_free) = std::sync::mpsc::channel();
        let held = std::sync::Mutex::new(held);
        let probe = state::Probe::new(Arc::new(move |_| {
            let _ = reached.send(());
            let _ = held.lock().unwrap().recv_timeout(FREE_HELD);
        }));
        *writer.discarded_probe.lock().unwrap() = Some(Arc::new(probe));
        let mut flush = tokio::spawn({
            let writer = writer.clone();
            async move { writer.flush().await.map(|_| ()) }
        });
        at_free.recv_timeout(FREE_HELD).expect("the free began");
        let ended = tokio::time::timeout(Duration::from_secs(1), &mut flush).await;
        assert!(ended.is_err(), "the flush ended before its free");
        drop(let_go);
        let flushed = tokio::time::timeout(ANSWERED, flush).await;
        flushed
            .expect("the flush ended once freed")
            .unwrap()
            .unwrap();
    }

    /// Nor does a flush wait for a turn among the work to free what it took
    /// out: only for the free, with the building lock held.
    #[tokio::test]
    async fn a_flush_frees_without_a_turn_among_the_work() {
        let writer = Arc::new(writer().await);
        writer.commit(vec![create(), upsert(0)]).await.unwrap();
        let gate = Arc::new(MergeGate::default());
        *writer.adopted_gate.lock().unwrap() = Some(gate.clone());
        let flush = tokio::spawn({
            let writer = writer.clone();
            async move { writer.flush().await.map(|_| ()) }
        });
        gate.reached.notified().await;
        let turns = every_turn().await;
        gate.release.notify_one();
        let flushed = tokio::time::timeout(ANSWERED, flush).await;
        flushed
            .expect("the flush ended with no turn free")
            .unwrap()
            .unwrap();
        drop(turns);
    }

    /// The state's write lock is free when a replaced segment is let go,
    /// and when it is freed: the free takes seconds, and every read and
    /// write of the tenant would wait them out (node memory note, §2.9).
    #[tokio::test]
    async fn a_replaced_segment_is_freed_with_the_write_lock_free() {
        let writer = two_segments().await;
        let seen = seeing(&writer, |_| ());
        writer.merge().await.unwrap().expect("a merge");
        let seen = both_freed(&seen);
        assert!(seen.iter().all(|seen| !seen.locked), "{seen:?}");
    }

    /// A read and a write beside a commit are answered while what it
    /// replaced is being freed, however long that takes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replaced_segment_is_freed_while_a_read_beside_the_commit_is_answered() {
        let writer = two_segments().await;
        let (_let_go, at_free, _seen) = holding_frees(&writer);
        let merge = tokio::spawn({
            let writer = writer.clone();
            async move { writer.merge().await }
        });
        at_free.recv_timeout(FREE_HELD).expect("the free began");
        let partition = writer.partition.clone();
        let read = tokio::task::spawn_blocking(move || partition.read(State::rows));
        let rows = tokio::time::timeout(ANSWERED, read).await;
        let rows = rows.expect("a read beside the free answered").unwrap();
        assert_eq!(rows, 2);
        let write = tokio::spawn({
            let writer = writer.clone();
            async move { writer.commit(vec![upsert(2)]).await.map(|_| ()) }
        });
        let written = tokio::time::timeout(ANSWERED, write).await;
        written
            .expect("a write beside the free answered")
            .unwrap()
            .unwrap();
        drop(merge);
    }

    /// A merge ends with what it replaced still being freed, so nothing
    /// that waits for the building lock it holds waits for that free, nor
    /// for a turn among the work off the async threads to run it in: not a
    /// flush, which would keep the writes refused for its backlog waiting
    /// too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replaced_segment_is_freed_with_the_building_lock_free() {
        let writer = two_segments().await;
        let (_let_go, at_free, _seen) = holding_frees(&writer);
        let merge = tokio::spawn({
            let writer = writer.clone();
            async move { writer.merge().await }
        });
        at_free.recv_timeout(FREE_HELD).expect("the free began");
        let merged = tokio::time::timeout(ANSWERED, merge).await;
        let merged = merged.expect("the merge ended with its free held");
        merged.unwrap().unwrap().expect("a merge");
        let write = writer.commit(vec![upsert(2)]);
        tokio::time::timeout(ANSWERED, write)
            .await
            .expect("a write beside the free answered")
            .unwrap();
        let flushed = tokio::time::timeout(ANSWERED, writer.flush()).await;
        flushed.expect("a flush beside the free answered").unwrap();
    }

    /// Nor does a merge's commit wait for a turn among the work off the
    /// async threads, with the building lock held, for what it frees: every
    /// turn may be kept by what is being loaded and built on the node.
    #[tokio::test]
    async fn a_replaced_segment_is_freed_without_a_turn_among_the_work() {
        let writer = two_segments().await;
        let seen = seeing(&writer, |_| ());
        let gate = writer.hold_merges_before_commit();
        let merge = tokio::spawn({
            let writer = writer.clone();
            async move { writer.merge().await }
        });
        gate.reached.notified().await;
        // Only from here: the merge's own build took one of its own.
        let turns = every_turn().await;
        gate.release.notify_one();
        let merged = tokio::time::timeout(ANSWERED, merge).await;
        let merged = merged.expect("the merge ended with no turn free");
        merged.unwrap().unwrap().expect("a merge");
        both_freed(&seen);
        drop(turns);
    }

    /// A replaced segment is freed off the async threads: on one, a read
    /// beside it there would wait for the free, as would all else it runs.
    #[tokio::test(flavor = "current_thread")]
    async fn a_replaced_segment_is_freed_off_the_async_threads() {
        let writer = two_segments().await;
        let seen = seeing(&writer, |_| ());
        writer.merge().await.unwrap().expect("a merge");
        let frees = both_freed(&seen);
        let frees = frees
            .iter()
            .filter(|seen| seen.stage == state::Probed::Freed);
        for free in frees {
            assert_ne!(free.thread, std::thread::current().id(), "{free:?}");
        }
    }

    /// As [`a_replaced_segment_is_freed_off_the_async_threads`], of a merge
    /// dropped once its commit is adopted, as a task aborted is: what it
    /// took out of memory is dropped where it stood, on an async thread.
    #[tokio::test(flavor = "current_thread")]
    async fn a_replaced_segment_is_freed_off_the_async_threads_by_a_merge_dropped() {
        let writer = two_segments().await;
        let seen = seeing(&writer, |_| ());
        let gate = Arc::new(MergeGate::default());
        *writer.adopted_gate.lock().unwrap() = Some(gate.clone());
        let merge = tokio::spawn({
            let writer = writer.clone();
            async move { writer.merge().await }
        });
        gate.reached.notified().await;
        merge.abort();
        assert!(merge.await.unwrap_err().is_cancelled());
        let frees = both_freed(&seen);
        let frees = frees
            .iter()
            .filter(|seen| seen.stage == state::Probed::Freed);
        for free in frees {
            assert_ne!(free.thread, std::thread::current().id(), "{free:?}");
        }
    }

    /// What a merge replaced is counted until it is freed: the memory it
    /// holds is the node's until then, and only what the segments are
    /// counted to take leaves the state's figures at the commit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replaced_segment_is_counted_until_it_is_freed() {
        let writer = two_segments().await;
        let replaced = writer.partition.read(State::segments_held);
        assert!(replaced > 0);
        let (let_go, at_free, _seen) = holding_frees(&writer);
        let merge = tokio::spawn({
            let writer = writer.clone();
            async move { writer.merge().await }
        });
        at_free.recv_timeout(FREE_HELD).expect("the free began");
        assert_eq!(writer.partition.freeing(), replaced);
        // Counted for the node too, which goes on counting it once the
        // writer is gone.
        assert_eq!(writer.timings.freeing(), replaced);
        let figures = writer.partition.figures();
        assert_eq!(figures, writer.partition.read(State::figures));
        drop(let_go);
        tokio::time::timeout(ANSWERED, async {
            while writer.partition.freeing() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("nothing counted once freed");
        drop(merge);
    }

    /// What the flush committed with a merge takes out of the memtable is
    /// counted with what the merge replaced, and goes on with it: nothing
    /// waits for its free, as nothing waits for theirs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_s_flushed_rows_are_counted_and_freed_with_what_it_replaced() {
        let writer = two_segments().await;
        writer.commit(vec![upsert(2)]).await.unwrap();
        let replaced = writer.partition.read(State::segments_held);
        let rows = writer.partition.read(State::unflushed_bytes);
        assert!(rows > 0);
        let (let_go, at_free, _seen) = holding_frees(&writer);
        let merge = tokio::spawn({
            let writer = writer.clone();
            async move { writer.merge().await }
        });
        at_free.recv_timeout(FREE_HELD).expect("the free began");
        assert_eq!(writer.partition.freeing(), replaced + rows);
        let merged = tokio::time::timeout(ANSWERED, merge).await;
        let merged = merged.expect("the merge ended with its free held");
        merged.unwrap().unwrap().expect("a merge");
        assert_eq!(writer.partition.read(State::unflushed), 0);
        drop(let_go);
        tokio::time::timeout(ANSWERED, async {
            while writer.partition.freeing() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("nothing counted once freed");
    }

    /// Have the segment `writer`'s next merge or flush builds say how it
    /// stands.
    fn seeing_built(writer: &Writer) -> std::sync::mpsc::Receiver<Seen> {
        let (telling, seen) = telling(&writer.partition, |_| ());
        let probe = Arc::new(state::Probe::new(telling));
        *writer.built_probe.lock().unwrap() = Some(probe);
        seen
    }

    /// A flush that gives way once it has built frees its segment off the
    /// async threads, as a merge stopped there does.
    #[tokio::test(flavor = "current_thread")]
    async fn a_flush_that_gives_way_once_built_frees_it_off_the_async_threads() {
        let writer = writer().await;
        writer.commit(vec![create(), upsert(0)]).await.unwrap();
        let seen = seeing_built(&writer);
        // Wanted as it takes the building lock, and no more under the turn.
        let asked = AtomicUsize::new(0);
        let given_up = || asked.fetch_add(1, Ordering::SeqCst) > 0;
        let flushed = writer.flush_giving_way(&given_up).await;
        assert!(matches!(flushed, Err(StorageError::Closed)), "{flushed:?}");
        for free in freed(&seen, 1) {
            assert_ne!(free.thread, std::thread::current().id(), "{free:?}");
        }
    }

    /// A merge stopped once it has built frees all it built off the async
    /// threads, whichever stage stops it: as large a thing to free as what
    /// it would have replaced.
    #[tokio::test(flavor = "current_thread")]
    async fn a_merge_stopped_uploading_frees_what_it_built_off_the_async_threads() {
        let writer = two_segments().await;
        let seen = seeing_built(&writer);
        writer.stop_merges_at(Some(MergeStage::Uploading));
        assert_eq!(writer.merge().await.unwrap(), None);
        for free in freed(&seen, 1) {
            assert_ne!(free.thread, std::thread::current().id(), "{free:?}");
        }
    }

    /// A stopped merge's turn is held until what it built is freed: sent off
    /// the async threads, it has outlived the merge, and no further merge
    /// is to gather beside it (merge note, §7.7).
    #[tokio::test(flavor = "current_thread")]
    async fn a_merge_stopped_uploading_holds_its_turn_until_what_it_built_is_freed() {
        let builds = MergeBuilds::new(1);
        builds.probe(true);
        let writer = writer().await.merging_among(builds.clone());
        writer.commit(vec![create()]).await.unwrap();
        for n in 0..2 {
            writer.commit(vec![upsert(n)]).await.unwrap();
            writer.flush().await.unwrap();
        }
        writer.stop_merges_at(Some(MergeStage::Uploading));
        assert_eq!(writer.merge().await.unwrap(), None);
        tokio::time::timeout(ANSWERED, async {
            while builds.under_way() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the build ended");
        let probed = builds.probed().expect("what it built was dropped");
        assert_eq!((probed.under_way, probed.turns_free), (1, 0), "{probed:?}");
    }

    /// As [`a_merge_stopped_uploading_frees_what_it_built_off_the_async_threads`],
    /// stopped before its load back has begun, or as it goes.
    #[tokio::test(flavor = "current_thread")]
    async fn a_merge_stopped_loading_frees_what_it_built_off_the_async_threads() {
        let writer = two_segments().await;
        let seen = seeing_built(&writer);
        writer.stop_merges_at(Some(MergeStage::Loading));
        assert_eq!(writer.merge().await.unwrap(), None);
        for free in freed(&seen, 1) {
            assert_ne!(free.thread, std::thread::current().id(), "{free:?}");
        }
    }

    /// As [`a_merge_stopped_uploading_frees_what_it_built_off_the_async_threads`],
    /// of a merge dropped at its commit, all it built loaded back, as one
    /// planned before a restore is.
    #[tokio::test(flavor = "current_thread")]
    async fn a_merge_dropped_at_its_commit_frees_what_it_built_off_the_async_threads() {
        let writer = two_segments().await;
        let seen = seeing_built(&writer);
        let gate = writer.hold_merges_before_commit();
        let merge = tokio::spawn({
            let writer = writer.clone();
            async move { writer.merge().await }
        });
        gate.reached.notified().await;
        writer.epoch.fetch_add(1, Ordering::SeqCst);
        gate.release.notify_one();
        assert_eq!(merge.await.unwrap().unwrap(), None);
        for free in freed(&seen, 1) {
            assert_ne!(free.thread, std::thread::current().id(), "{free:?}");
        }
    }

    /// A copy that catches up past a checkpoint, a merge's or a flush's,
    /// frees the state it held off its write lock and off the async
    /// threads: every read of it would wait, and a large one takes seconds.
    #[tokio::test(flavor = "current_thread")]
    async fn a_copy_caught_up_past_a_checkpoint_frees_what_it_held_off_the_lock() {
        let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let (writer, coordinator) = writer_on(blobs.clone()).await;
        writer.commit(vec![create(), upsert(0)]).await.unwrap();
        writer.flush().await.unwrap();
        let key = writer.lease.key.clone();
        let committed = coordinator.committed(&key).await.unwrap().unwrap();
        let copy = Follower::open(key.clone(), blobs, &committed)
            .await
            .unwrap();
        let seen = seeing_partition(copy.partition(), |_| ());
        writer.commit(vec![upsert(1)]).await.unwrap();
        writer.flush().await.unwrap();
        let committed = coordinator.committed(&key).await.unwrap().unwrap();
        copy.catch_up(&committed).await.unwrap();
        let frees = freed(&seen, 1);
        for free in &frees {
            assert!(!free.locked, "{frees:?}");
            assert_ne!(free.thread, std::thread::current().id(), "{frees:?}");
        }
    }

    #[tokio::test]
    async fn a_merge_planned_over_segments_since_replaced_makes_no_manifest() {
        let (writer, merging) = (writer().await, MERGING);
        writer.commit(vec![create()]).await.unwrap();
        for n in 0..2 {
            writer.commit(vec![upsert(n)]).await.unwrap();
            writer.flush().await.unwrap();
        }

        let planned = writer.partition.read(|state| state.merge_plan(&merging));
        let planned = planned.expect("two segments to merge");
        // The manifest a merge over that run would commit, of whatever
        // segment stands in for the merged one.
        let manifest = |state: &State| {
            let merged = state.segments().next().unwrap().clone();
            let position = following(state.position()).unwrap();
            let merged = state.merged_manifest(position, &state.taken(), None, &planned, merged);
            merged.unwrap()
        };
        assert!(writer.partition.read(manifest).is_some());
        writer.merge().await.unwrap().expect("a merge");
        assert!(
            writer.partition.read(manifest).is_none(),
            "the run is no longer the segments it was planned over"
        );
    }

    #[tokio::test]
    async fn a_flush_the_state_could_not_adopt_makes_no_manifest() {
        let writer = writer().await;
        writer.commit(vec![create(), upsert(1)]).await.unwrap();
        let position = following(writer.partition.read(State::position)).unwrap();
        let taken = writer.partition.read(State::taken);
        let refused = |snapshot: &Snapshot| {
            let made = |state: &State| state.flushed_manifest(position, snapshot, None);
            writer.partition.read(made).unwrap_err().to_string()
        };
        // A snapshot that took a row, and no segment of it.
        assert!(refused(&taken).contains("does not hold the rows"));

        // The row dies; one written since is not the flush's to drop.
        writer.commit(vec![upsert(1), upsert(2)]).await.unwrap();
        let none_taken = writer.partition.read(State::taken).taking_none();
        assert!(refused(&none_taken).contains("still live"));
        let of_more = none_taken.of(usize::MAX);
        assert!(refused(&of_more).contains("more than there is"));

        // A flush is committed while another was building.
        writer.flush().await.unwrap();
        assert!(refused(&taken).contains("a checkpoint was committed"));
        let now = writer.partition.read(State::taken);
        let manifest = |state: &State| state.flushed_manifest(position, &now, None);
        assert!(writer.partition.read(manifest).is_ok());
    }

    /// Keys of the partition's files, of each kind, at `position`.
    fn file(kind: &str, name: &str) -> String {
        format!("tenant-a/0/{kind}/{name}.{kind}")
    }

    fn segment(name: &str, index: bool, vectors: bool) -> SegmentMeta {
        SegmentMeta {
            key: file("segment", name),
            rows: 3,
            tombstones: 1,
            index: index.then(|| file("index", name)),
            vectors: vectors.then(|| file("vectors", name)),
            probes: vec![],
        }
    }

    /// A checkpoint of two segments, the first with its index, both with
    /// their vectors, with a checkpoint before it and logs to replay.
    fn checkpoint(first: &str) -> Manifest {
        Manifest {
            position: LogPosition(7),
            prev: Some(file("manifest", "before")),
            next_collection_id: 3,
            collections: Vec::new(),
            left_out: Vec::new(),
            segments: vec![segment(first, true, true), segment("second", false, true)],
            replay: vec![file("log", "six"), file("log", "seven")],
            replay_after: LogPosition(5),
            answered: Vec::new(),
        }
    }

    /// Each of `manifest`'s segment, index and vectors files given a key
    /// of its own, ending in "-new".
    fn fresh_for(manifest: &Manifest) -> HashMap<String, String> {
        let named = manifest.segments.iter().flat_map(|segment| {
            [
                Some(&segment.key),
                segment.index.as_ref(),
                segment.vectors.as_ref(),
            ]
            .into_iter()
            .flatten()
        });
        named
            .map(|key| (key.clone(), key.replace('.', "-new.")))
            .collect()
    }

    /// The checkpoint a restore from a source loads through, of each kind
    /// of checkpoint a source may be at: every segment, index and vectors
    /// file by its new key, a dropped index none, nothing before it, and
    /// the logs to replay exactly as the source has them.
    #[test]
    fn a_restore_from_a_source_loads_through_its_checkpoint_named_anew() {
        let restored = Manifest {
            replay: Vec::new(),
            replay_after: LogPosition::default(),
            ..checkpoint("first")
        };
        let cases: [(&str, Manifest, bool); 4] = [
            ("a flush", checkpoint("first"), false),
            ("a merge", checkpoint("first-merged"), false),
            ("a restore", restored, false),
            (
                "a flush, its first index dropped",
                checkpoint("first"),
                true,
            ),
        ];
        for (what, source, drop_index) in cases {
            let mut fresh = fresh_for(&source);
            let mut dropped = HashSet::new();
            let index = source.segments[0].index.clone().unwrap();
            if drop_index {
                fresh.remove(&index);
                dropped.insert(index.clone());
            }
            let key = file("manifest", "source");
            let loading = loading(&key, source.clone(), &fresh, &dropped).unwrap();
            assert_eq!(loading.prev, None, "{what}");
            assert_eq!(loading.replay, source.replay, "{what}");
            assert_eq!(loading.replay_after, source.replay_after, "{what}");
            assert_eq!(loading.position, source.position, "{what}");
            assert_eq!(
                loading.next_collection_id, source.next_collection_id,
                "{what}"
            );
            assert_eq!(loading.segments.len(), source.segments.len(), "{what}");
            for (new, old) in loading.segments.iter().zip(&source.segments) {
                assert_eq!(new.key, fresh[&old.key], "{what}");
                assert_eq!(
                    new.vectors,
                    old.vectors.as_ref().map(|key| fresh[key].clone())
                );
                assert_eq!((new.rows, new.tombstones), (old.rows, old.tombstones));
            }
            let first = &loading.segments[0];
            match drop_index {
                true => assert_eq!(first.index, None, "{what}"),
                false => assert_eq!(first.index.as_ref(), Some(&fresh[&index]), "{what}"),
            }
        }
    }

    /// A change made to the map a restore loads through.
    type Change<'a> = Box<dyn Fn(&mut HashMap<String, String>) + 'a>;

    /// The map a restore from a source loads through is what says which
    /// files it copied: one that lacks a segment, an index or vectors
    /// file, or that gives a file the key it had, or that names a log or
    /// a checkpoint, which are never copied, is refused.
    #[test]
    fn a_restore_from_a_source_refuses_a_map_of_anything_but_its_copies() {
        let source = checkpoint("first");
        let key = file("manifest", "source");
        let none = HashSet::new();
        let first = source.segments[0].clone();
        let cases: [(&str, Change<'_>); 7] = [
            (
                "lacking a segment",
                Box::new(|fresh| drop(fresh.remove(&first.key))),
            ),
            (
                "lacking an index",
                Box::new(|fresh| drop(fresh.remove(first.index.as_ref().unwrap()))),
            ),
            (
                "lacking vectors",
                Box::new(|fresh| drop(fresh.remove(first.vectors.as_ref().unwrap()))),
            ),
            (
                "a segment kept under its key",
                Box::new(|fresh| drop(fresh.insert(first.key.clone(), first.key.clone()))),
            ),
            (
                "a log",
                Box::new(|fresh| {
                    let log = file("log", "six");
                    fresh.insert(log.clone(), file("log", "six-new"));
                }),
            ),
            (
                "a checkpoint",
                Box::new(|fresh| {
                    let before = file("manifest", "before");
                    fresh.insert(before, file("manifest", "before-new"));
                }),
            ),
            (
                "a log kept under its key",
                Box::new(|fresh| {
                    let log = file("log", "six");
                    fresh.insert(log.clone(), log);
                }),
            ),
        ];
        for (what, change) in cases {
            let mut fresh = fresh_for(&source);
            change(&mut fresh);
            let refused = loading(&key, source.clone(), &fresh, &none);
            assert!(
                matches!(refused, Err(StorageError::Corrupt { .. })),
                "{what}: {refused:?}"
            );
        }
    }

    /// DW-680's rule as the commit of a restore from a source holds it to:
    /// it put no key the source's files had; every segment, index and
    /// vectors file the checkpoint names is one it put; the checkpoint
    /// replays nothing; and it rests on the checkpoint the partition did,
    /// which may be one the source has too.
    #[test]
    fn a_restore_from_a_source_commits_nothing_that_breaks_dw_680s_rule() {
        let committed = Manifest {
            prev: Some(file("manifest", "rested-on")),
            replay: Vec::new(),
            replay_after: LogPosition::default(),
            ..checkpoint("first-new")
        };
        let put: HashSet<String> = fresh_for(&committed).into_keys().collect();
        let source: HashSet<String> = [file("segment", "first"), file("manifest", "rested-on")]
            .into_iter()
            .collect();
        let rested_on = Some(file("manifest", "rested-on"));
        let held = |manifest: &Manifest, put: &HashSet<String>, rested: Option<&String>| {
            kept_out(manifest, put, &source, rested.map(String::as_str))
        };
        assert!(held(&committed, &put, rested_on.as_ref()).is_ok());
        let mut unput = put.clone();
        unput.remove(&committed.segments[1].key);
        let mut put_again = put.clone();
        put_again.insert(file("segment", "first"));
        let replaying = Manifest {
            replay: vec![file("log", "six")],
            ..committed.clone()
        };
        let elsewhere = Some(file("manifest", "other"));
        let broken = [
            (
                "a key it did not put",
                held(&committed, &unput, rested_on.as_ref()),
            ),
            (
                "a key the source had",
                held(&committed, &put_again, rested_on.as_ref()),
            ),
            (
                "a log to replay",
                held(&replaying, &put, rested_on.as_ref()),
            ),
            (
                "another checkpoint before",
                held(&committed, &put, elsewhere.as_ref()),
            ),
            ("none before", held(&committed, &put, None)),
        ];
        for (what, broken) in broken {
            assert!(
                matches!(&broken, Err(StorageError::Corrupt { reason, .. }) if reason.contains("DW-680")),
                "{what}: {broken:?}"
            );
        }
    }

    /// A store a restore loads through, over `primary`, holding `memory`
    /// and the files `put`.
    fn overlay(primary: Arc<dyn Blobs>, memory: &[(&str, &str)], put: &[&str]) -> Overlay {
        Overlay {
            memory: memory
                .iter()
                .map(|(key, bytes)| (key.to_string(), Bytes::from(bytes.to_string())))
                .collect(),
            put: put.iter().map(|key| key.to_string()).collect(),
            primary,
        }
    }

    /// What a restore from a source loads through: the source's head chain
    /// from memory, even where the store holds a file under the same key;
    /// the files the restore put from the store; and nothing else, even
    /// what the store holds under a key the source had. Nothing is written.
    #[tokio::test]
    async fn a_restore_from_a_source_loads_only_its_chain_and_its_copies() {
        let primary: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let (chain, copy, old) = (file("log", "a"), file("segment", "b"), file("segment", "c"));
        for key in [&chain, &copy, &old] {
            primary.put(key, Bytes::from("in the store")).await.unwrap();
        }
        let overlay = overlay(primary.clone(), &[(&chain, "in memory")], &[&copy]);

        assert_eq!(overlay.get(&chain).await.unwrap(), "in memory");
        assert_eq!(overlay.get(&copy).await.unwrap(), "in the store");
        use futures::{StreamExt, TryStreamExt};
        let parts: Vec<Bytes> = overlay.parts(&copy).try_collect().await.unwrap();
        assert_eq!(parts.concat(), b"in the store");
        let parts: Vec<Bytes> = overlay.parts(&chain).try_collect().await.unwrap();
        assert_eq!(parts.concat(), b"in memory");
        for key in [old.as_str(), "tenant-a/0/segment/nowhere.segment"] {
            assert!(overlay.get(key).await.is_err(), "{key}");
            let parts: Result<Vec<Bytes>> = overlay.parts(key).try_collect().await;
            assert!(parts.is_err(), "{key}");
            assert!(overlay.local(key).await.is_err(), "{key}");
            assert!(overlay.fetch_local(key).await.is_err(), "{key}");
        }
        assert!(overlay.put(&copy, Bytes::from("x")).await.is_err());
        let parts = futures::stream::iter([Ok(Bytes::from("x"))]).boxed();
        assert!(overlay.put_parts(&copy, parts).await.is_err());
        assert!(overlay.delete(&copy).await.is_err());
        assert!(overlay.list("").await.is_err());
        assert_eq!(primary.get(&copy).await.unwrap(), "in the store");
    }

    /// A file the restore put is read in place from the store's copy on
    /// local disk, fetched there a part at a time, as any vectors are.
    #[tokio::test]
    async fn a_restore_from_a_source_reads_its_copies_through_the_stores_copy_on_local_disk() {
        let dir = tempfile::tempdir().unwrap();
        let inner: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let primary: Arc<dyn Blobs> = Arc::new(crate::blobs::CachedBlobs::new(inner, dir.path()));
        let copy = file("vectors", "b");
        primary.put(&copy, Bytes::from("vectors")).await.unwrap();
        primary.forget_local("tenant-a/0/").await.unwrap();
        let overlay = overlay(primary, &[], &[&copy]);

        assert!(overlay.local(&copy).await.unwrap().is_none());
        let fetched = overlay.fetch_local(&copy).await.unwrap().unwrap();
        assert_eq!(std::fs::read(&fetched.path).unwrap(), b"vectors");
        assert!(overlay.local(&copy).await.unwrap().is_some());
    }

    /// A restore from a source whose checkpoint would name a file it did
    /// not put, or rest on another checkpoint than the partition did, is
    /// refused at its commit, which commits nothing: whatever made it so.
    #[tokio::test]
    async fn a_restore_from_a_source_that_would_break_dw_680s_rule_commits_nothing() {
        let (source, _) = writer_on(Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))).await;
        source.commit(vec![create(), upsert(1)]).await.unwrap();
        source.flush().await.unwrap();
        source.commit(vec![upsert(2)]).await.unwrap();
        let (at, head) = source.partition.read(State::at);
        let restore = || Restore {
            request: vellev_core::RequestId::generate(),
            asked: [0; 32],
            from: at,
            from_at: chrono::Utc::now(),
        };
        struct Held;
        #[async_trait::async_trait]
        impl crate::backups::Held for Held {
            async fn held(&self) -> Result<bool> {
                Ok(true)
            }
            async fn confirmed(&self) -> Result<bool> {
                Ok(true)
            }
            fn still(&self) -> bool {
                true
            }
        }
        let head = head.map(ManifestRef);
        let (writer, coordinator) =
            writer_on(Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))).await;
        writer.commit(vec![create(), upsert(9)]).await.unwrap();
        let before = coordinator.committed(&writer.lease.key).await.unwrap();
        type Tamper = fn(&mut RestoreFrom<'_>);
        let tampered: [(&str, Tamper); 2] = [
            ("names a file it did not put", |ready| ready.put.clear()),
            ("rests elsewhere", |ready| {
                ready.rested_on = Some(file("manifest", "x"))
            }),
        ];
        let stored = || async {
            let listed = writer.partition.blobs.list("").await.unwrap();
            listed
                .into_iter()
                .map(|file| file.key)
                .collect::<HashSet<_>>()
        };
        for (what, tamper) in tampered {
            let had = stored().await;
            let blobs = source.partition.blobs.clone();
            let ready = writer.restore_from(blobs, head.as_ref(), restore(), None, &Held);
            let mut ready = ready.await.unwrap();
            tamper(&mut ready);
            let refused = ready.commit().await;
            assert!(
                matches!(&refused, Err(StorageError::Corrupt { reason, .. }) if reason.contains("DW-680")),
                "{what}: {refused:?}"
            );
            let after = coordinator.committed(&writer.lease.key).await.unwrap();
            assert_eq!(after, before, "{what}");
            assert!(!writer.is_closed(), "{what}: nothing was tried");
            // Refused before they were kept, its copies are deleted.
            let started = std::time::Instant::now();
            while stored().await != had {
                assert!(
                    started.elapsed() < Duration::from_secs(30),
                    "{what}: copies kept"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    /// The right a restore from a source is made under, never lost.
    struct Always;

    #[async_trait::async_trait]
    impl crate::backups::Held for Always {
        async fn held(&self) -> Result<bool> {
            Ok(true)
        }
        async fn confirmed(&self) -> Result<bool> {
            Ok(true)
        }
        fn still(&self) -> bool {
            true
        }
    }

    /// The files `writer`'s partition is loaded from, as committed, copied
    /// into a store of their own by the keys they have: a backup of it.
    async fn own_backup(
        writer: &Writer,
        coordinator: &MemoryCoordinator,
    ) -> (Arc<dyn Blobs>, Committed) {
        own_backup_in(writer, coordinator, memory()).await
    }

    /// As [`own_backup`], into `source`.
    async fn own_backup_in(
        writer: &Writer,
        coordinator: &MemoryCoordinator,
        source: Arc<dyn Blobs>,
    ) -> (Arc<dyn Blobs>, Committed) {
        let committed = coordinator
            .committed(&writer.lease.key)
            .await
            .unwrap()
            .unwrap();
        let blobs = writer.partition.blobs.clone();
        let files = Partition::files(writer.lease.key.clone(), blobs.clone(), &committed);
        for key in files.await.unwrap() {
            source
                .put(&key, blobs.get(&key).await.unwrap())
                .await
                .unwrap();
        }
        (source, committed)
    }

    /// Restore `writer`'s partition from `source` at `committed`.
    async fn restored_from(
        writer: &Writer,
        source: Arc<dyn Blobs>,
        committed: &Committed,
    ) -> Result<LogPosition> {
        let restore = Restore {
            request: vellev_core::RequestId::generate(),
            asked: [0; 32],
            from: committed.log_position,
            from_at: chrono::Utc::now(),
        };
        let head = committed.manifest.as_ref();
        let ready = writer
            .restore_from(source, head, restore, None, &Always)
            .await?;
        ready.commit().await
    }

    /// The files of the segments the partition holds.
    fn segment_files(partition: &Partition) -> Vec<Arc<SegmentFile>> {
        partition.read(|state| {
            let held = state.loaded_segments();
            held.map(|(_, loaded)| loaded.file).collect()
        })
    }

    /// Whether `file` itself, not one equal to it, is among `files`.
    fn among(files: &[Arc<SegmentFile>], file: &Arc<SegmentFile>) -> bool {
        files.iter().any(|other| Arc::ptr_eq(other, file))
    }

    /// A writer with two segments flushed, each with its vectors, and a
    /// row written after them.
    async fn flushed_twice(blobs: Arc<dyn Blobs>) -> (Writer, Arc<MemoryCoordinator>) {
        let (writer, coordinator) = writer_on(blobs).await;
        writer.commit(vec![create(), upsert(1)]).await.unwrap();
        writer.flush().await.unwrap();
        writer.commit(vec![upsert(2)]).await.unwrap();
        writer.flush().await.unwrap();
        writer.commit(vec![upsert(3)]).await.unwrap();
        (writer, coordinator)
    }

    fn ns(partition: &Partition) -> Vec<bool> {
        let id = |n: u8| ObjectId(uuid::Uuid::from_u128(u128::from(n)));
        partition.read(|state| {
            (1..=3)
                .map(|n| state.get(&notes(), id(n)).is_some())
                .collect()
        })
    }

    /// A tenant put back from its own backup taken a moment ago takes each
    /// segment the live state holds as it is, decoded once already: its
    /// copy is streamed back and seen to be whole and to be what the
    /// backup sent.
    #[tokio::test]
    async fn a_restore_from_its_own_backup_takes_the_segments_it_holds_as_they_are() {
        let (writer, coordinator) = flushed_twice(memory()).await;
        let (source, committed) = own_backup(&writer, &coordinator).await;
        let before = segment_files(&writer.partition);
        assert_eq!(before.len(), 2);

        restored_from(&writer, source, &committed).await.unwrap();

        let after = segment_files(&writer.partition);
        for held in &before {
            assert!(among(&after, held), "a segment was decoded again");
        }
        assert_eq!(ns(&writer.partition), [true, true, true]);
    }

    /// A store whose `parts` of a file of `kind` fail, the first time each
    /// such file is asked for, or always.
    #[derive(Debug)]
    struct Unstreamed {
        inner: Arc<dyn Blobs>,
        kind: &'static str,
        once: bool,
        failed: std::sync::Mutex<HashSet<String>>,
    }

    #[async_trait::async_trait]
    impl Blobs for Unstreamed {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
            self.inner.put(key, bytes).await
        }
        async fn put_parts(
            &self,
            key: &str,
            parts: futures::stream::BoxStream<'_, Result<Bytes>>,
        ) -> Result<()> {
            self.inner.put_parts(key, parts).await
        }
        async fn get(&self, key: &str) -> Result<Bytes> {
            self.inner.get(key).await
        }
        fn parts<'a>(&'a self, key: &'a str) -> futures::stream::BoxStream<'a, Result<Bytes>> {
            use futures::StreamExt;
            let first = self.failed.lock().unwrap().insert(key.to_string());
            if key.contains(self.kind) && (first || !self.once) {
                let lost = StorageError::Missing {
                    key: key.to_string(),
                };
                return futures::stream::once(async { Err(lost) }).boxed();
            }
            self.inner.parts(key)
        }
        async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<()> {
            self.inner.delete(key).await
        }
    }

    fn memory() -> Arc<dyn Blobs> {
        Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))
    }

    /// A copy that cannot be streamed back is not taken for the segment the
    /// live state holds: the segment is decoded from it, read as any file.
    #[tokio::test]
    async fn a_copy_that_cannot_be_streamed_back_is_decoded_and_not_taken_as_held() {
        let inner = memory();
        let (writer, coordinator) = flushed_twice(inner.clone()).await;
        let (source, committed) = own_backup(&writer, &coordinator).await;
        // The writer's store, its restores' copies of segments failing to
        // stream the first time each is asked for.
        let unstreamed = Arc::new(Unstreamed {
            inner,
            kind: "-restored.segment",
            once: true,
            failed: Default::default(),
        });
        let (lease, at) = (writer.lease.clone(), committed.clone());
        drop(writer);
        let writer = Writer::open(unstreamed, coordinator.clone(), lease, &at)
            .await
            .unwrap();
        let before = segment_files(&writer.partition);
        assert_eq!(before.len(), 2);

        restored_from(&writer, source, &committed).await.unwrap();

        let after = segment_files(&writer.partition);
        for held in &before {
            assert!(!among(&after, held), "a segment was taken unproved");
        }
        assert_eq!(ns(&writer.partition), [true, true, true]);
    }

    /// A store whose copies a restore puts of segments come out whole
    /// frames, of no rows: not what was sent.
    #[derive(Debug)]
    struct Rewriting(Arc<dyn Blobs>);

    #[async_trait::async_trait]
    impl Blobs for Rewriting {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
            self.0.put(key, bytes).await
        }
        async fn put_parts(
            &self,
            key: &str,
            parts: futures::stream::BoxStream<'_, Result<Bytes>>,
        ) -> Result<()> {
            use futures::TryStreamExt;
            if !key.ends_with("-restored.segment") {
                return self.0.put_parts(key, parts).await;
            }
            let _sent: Vec<Bytes> = parts.try_collect().await?;
            let empty = SegmentFile {
                position: LogPosition(1),
                rows: vec![],
                tombstones: vec![],
            };
            self.0
                .put(key, encode(Kind::Segment, &empty).unwrap())
                .await
        }
        async fn get(&self, key: &str) -> Result<Bytes> {
            self.0.get(key).await
        }
        fn parts<'a>(&'a self, key: &'a str) -> futures::stream::BoxStream<'a, Result<Bytes>> {
            self.0.parts(key)
        }
        async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
            self.0.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<()> {
            self.0.delete(key).await
        }
    }

    /// A copy that comes out a whole frame, but not the one the source
    /// sent, is not taken for the segment the live state holds: it is
    /// decoded, is not the segment the checkpoint lists, and nothing is
    /// committed.
    #[tokio::test]
    async fn a_copy_whole_but_not_what_was_sent_is_not_taken_as_the_segment_held() {
        let inner = memory();
        let (writer, coordinator) = flushed_twice(inner.clone()).await;
        let (source, committed) = own_backup(&writer, &coordinator).await;
        let (lease, at) = (writer.lease.clone(), committed.clone());
        drop(writer);
        let rewriting = Arc::new(Rewriting(inner));
        let writer = Writer::open(rewriting, coordinator.clone(), lease, &at)
            .await
            .unwrap();

        let refused = restored_from(&writer, source, &committed).await;

        assert!(refused.is_err(), "{refused:?}");
        let now = coordinator
            .committed(&writer.lease.key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(now, committed);
    }

    /// A backup whose file is damaged, copied whole, makes a copy that
    /// streams back just as the backup sent it; it is not taken for the
    /// segment the live state holds, whose good copy would hide it. It is
    /// decoded, which fails, and nothing is committed.
    #[tokio::test]
    async fn a_copy_of_a_damaged_backup_file_is_not_taken_as_the_segment_held() {
        let (writer, coordinator) = flushed_twice(memory()).await;
        let (source, committed) = own_backup(&writer, &coordinator).await;
        let listed = source.list("").await.unwrap();
        let segment = listed
            .iter()
            .find(|file| file.key.contains("/segment/"))
            .unwrap();
        let mut frame = source.get(&segment.key).await.unwrap().to_vec();
        let last = frame.len() - 1;
        frame[last] ^= 1;
        source.put(&segment.key, Bytes::from(frame)).await.unwrap();

        let refused = restored_from(&writer, source, &committed).await;

        assert!(refused.is_err(), "{refused:?}");
        let now = coordinator
            .committed(&writer.lease.key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(now, committed);
    }

    /// A store that links nothing, over another.
    #[derive(Debug)]
    struct NoLink(Arc<dyn Blobs>);

    #[async_trait::async_trait]
    impl Blobs for NoLink {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
            self.0.put(key, bytes).await
        }
        async fn put_parts(
            &self,
            key: &str,
            parts: futures::stream::BoxStream<'_, Result<Bytes>>,
        ) -> Result<()> {
            self.0.put_parts(key, parts).await
        }
        async fn get(&self, key: &str) -> Result<Bytes> {
            self.0.get(key).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
            self.0.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<()> {
            self.0.delete(key).await
        }
        async fn local(&self, key: &str) -> Result<Option<Local>> {
            self.0.local(key).await
        }
        async fn fetch_local(&self, key: &str) -> Result<Option<Local>> {
            self.0.fetch_local(key).await
        }
        fn parts<'a>(&'a self, key: &'a str) -> futures::stream::BoxStream<'a, Result<Bytes>> {
            self.0.parts(key)
        }
        async fn forget_local(&self, prefix: &str) -> Result<()> {
            self.0.forget_local(prefix).await
        }
        async fn link_local(&self, _from: &str, _to: &str) -> Result<Linked> {
            Ok(Linked::Unlinked)
        }
    }

    /// A store over another whose first fetched copy is taken away before
    /// it is read, as a cache with a size limit may take it (DW-986), and
    /// that finds no copy otherwise.
    #[derive(Debug)]
    struct TakesTheFirstFetch {
        inner: Arc<dyn Blobs>,
        armed: std::sync::atomic::AtomicBool,
        fetches: std::sync::atomic::AtomicUsize,
        /// How many fetched copies it takes away.
        takes: usize,
    }

    #[async_trait::async_trait]
    impl Blobs for TakesTheFirstFetch {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
            self.inner.put(key, bytes).await
        }
        async fn put_parts(
            &self,
            key: &str,
            parts: futures::stream::BoxStream<'_, Result<Bytes>>,
        ) -> Result<()> {
            self.inner.put_parts(key, parts).await
        }
        async fn get(&self, key: &str) -> Result<Bytes> {
            self.inner.get(key).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<()> {
            self.inner.delete(key).await
        }
        async fn local(&self, key: &str) -> Result<Option<Local>> {
            match self.armed.load(std::sync::atomic::Ordering::SeqCst) {
                true => Ok(None),
                false => self.inner.local(key).await,
            }
        }
        async fn fetch_local(&self, key: &str) -> Result<Option<Local>> {
            let fetched = self.inner.fetch_local(key).await?;
            let armed = self.armed.load(std::sync::atomic::Ordering::SeqCst);
            if armed
                && self
                    .fetches
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    < self.takes
            {
                if let Some(local) = &fetched {
                    std::fs::remove_file(&local.path).unwrap();
                }
            }
            Ok(fetched)
        }
        fn parts<'a>(&'a self, key: &'a str) -> futures::stream::BoxStream<'a, Result<Bytes>> {
            self.inner.parts(key)
        }
        async fn forget_local(&self, prefix: &str) -> Result<()> {
            self.inner.forget_local(prefix).await
        }
        async fn link_local(&self, _from: &str, _to: &str) -> Result<Linked> {
            Ok(Linked::Unlinked)
        }
    }

    /// A vectors file fetched and taken away from the cache before it is
    /// mapped is fetched again, not failed as no vectors file.
    #[tokio::test]
    async fn a_copy_fetched_and_taken_away_before_it_is_read_is_fetched_again() {
        use std::sync::atomic::Ordering;
        let dir = tempfile::tempdir().unwrap();
        let cached: Arc<dyn Blobs> = Arc::new(crate::blobs::CachedBlobs::new(memory(), dir.path()));
        let taking = Arc::new(TakesTheFirstFetch {
            inner: cached,
            armed: Default::default(),
            fetches: Default::default(),
            takes: 1,
        });
        let (writer, _) = flushed_twice(taking.clone()).await;
        let key = vectors_named(&writer.partition).pop().unwrap();
        taking.armed.store(true, Ordering::SeqCst);
        let column = writer.partition.column(&key, None).await;
        assert!(column.is_ok(), "{column:?}");
        assert_eq!(taking.fetches.load(Ordering::SeqCst), 2);
        assert_eq!(CacheCounts::process().vectors_held(), 0);
    }

    /// A copy taken away every time it is fetched is read from the store
    /// into memory instead, and the read does not fail as a damaged file.
    #[tokio::test]
    async fn a_copy_taken_away_each_time_it_is_fetched_is_read_into_memory() {
        use std::sync::atomic::Ordering;
        let dir = tempfile::tempdir().unwrap();
        let cached: Arc<dyn Blobs> = Arc::new(crate::blobs::CachedBlobs::new(memory(), dir.path()));
        let taking = Arc::new(TakesTheFirstFetch {
            inner: cached,
            armed: Default::default(),
            fetches: Default::default(),
            takes: usize::MAX,
        });
        let (writer, _) = flushed_twice(taking.clone()).await;
        let key = vectors_named(&writer.partition).pop().unwrap();
        taking.armed.store(true, Ordering::SeqCst);
        let column = writer.partition.column(&key, None).await;
        assert!(column.is_ok(), "{column:?}");
        assert_eq!(taking.fetches.load(Ordering::SeqCst), 3);
        // DW-1174: held in memory, and counted.
        assert_eq!(CacheCounts::process().vectors_held(), 1);
    }

    /// DW-1174: vectors a store that keeps no copies reads into memory had
    /// no copy to vanish.
    #[tokio::test]
    async fn vectors_of_a_store_that_keeps_no_copies_are_not_counted_as_held() {
        let (writer, _) = flushed_twice(memory()).await;
        let key = vectors_named(&writer.partition).pop().unwrap();
        writer.partition.column(&key, None).await.unwrap();
        assert_eq!(CacheCounts::process().vectors_held(), 0);
    }

    /// DW-1174: so is a segment just built, whose vectors stay in memory as
    /// built where every copy fetched is taken away.
    #[tokio::test]
    async fn a_segment_built_whose_every_copy_is_taken_away_is_counted_as_held() {
        use std::sync::atomic::Ordering;
        let dir = tempfile::tempdir().unwrap();
        let cached: Arc<dyn Blobs> = Arc::new(crate::blobs::CachedBlobs::new(memory(), dir.path()));
        let taking = Arc::new(TakesTheFirstFetch {
            inner: cached,
            armed: true.into(),
            fetches: Default::default(),
            takes: usize::MAX,
        });
        let (writer, _) = writer_on(taking.clone()).await;
        writer.commit(vec![create(), upsert(1)]).await.unwrap();
        writer.flush().await.unwrap();
        assert_eq!(taking.fetches.load(Ordering::SeqCst), 3);
        assert_eq!(CacheCounts::process().vectors_held(), 1);
    }

    /// The vectors files the partition's segments name.
    fn vectors_named(partition: &Partition) -> Vec<String> {
        partition.read(|state| {
            let held = state.loaded_with_vectors();
            held.filter_map(|(_, vectors, _)| vectors.map(str::to_string))
                .collect()
        })
    }

    /// From the review of #73. A segment whose vectors the store does not
    /// link to the new key is not taken as held, though its copies are
    /// proved: it is decoded, and its vectors read anew under the new key,
    /// which then has a copy of its own on local disk.
    #[tokio::test]
    async fn a_restore_whose_vectors_are_not_linked_decodes_and_reads_them_anew() {
        let dir = tempfile::tempdir().unwrap();
        let cached: Arc<dyn Blobs> = Arc::new(crate::blobs::CachedBlobs::new(memory(), dir.path()));
        let blobs: Arc<dyn Blobs> = Arc::new(NoLink(cached));
        let (writer, coordinator) = flushed_twice(blobs.clone()).await;
        let (source, committed) = own_backup(&writer, &coordinator).await;
        let before = segment_files(&writer.partition);
        assert_eq!(before.len(), 2);
        let vectors_before = vectors_named(&writer.partition);
        assert!(!vectors_before.is_empty(), "the segments have vectors");

        restored_from(&writer, source, &committed).await.unwrap();

        let after = segment_files(&writer.partition);
        for held in &before {
            assert!(
                !among(&after, held),
                "a segment was taken though its vectors were not linked"
            );
        }
        assert_eq!(ns(&writer.partition), [true, true, true]);
        let vectors_after = vectors_named(&writer.partition);
        let new = vectors_after
            .iter()
            .filter(|key| !vectors_before.contains(key));
        for key in new {
            let local = blobs.local(key).await.unwrap();
            assert!(local.is_some(), "{key} has no copy of its own");
        }
    }

    /// A backup that gives each file in many small parts: what the source
    /// sent is summed over all of them, and so each segment the live state
    /// holds is still taken as it is.
    #[tokio::test]
    async fn a_restore_from_its_own_backup_sums_every_part_the_source_sends() {
        let (writer, coordinator) = flushed_twice(memory()).await;
        let small = Transfers {
            part_bytes: 16,
            ..Transfers::default()
        };
        let parted = ObjectBlobs::new(Arc::new(InMemory::new())).transferring(small);
        let (source, committed) = own_backup_in(&writer, &coordinator, Arc::new(parted)).await;
        let segments = source.list("").await.unwrap();
        let segment = segments.iter().find(|file| file.key.contains("/segment/"));
        let parts = source.parts(&segment.unwrap().key);
        use futures::StreamExt;
        assert!(parts.count().await > 2, "the backup sends a file in parts");
        let before = segment_files(&writer.partition);
        assert_eq!(before.len(), 2);

        restored_from(&writer, source, &committed).await.unwrap();

        let after = segment_files(&writer.partition);
        for held in &before {
            assert!(among(&after, held), "a segment was decoded again");
        }
        assert_eq!(ns(&writer.partition), [true, true, true]);
    }

    /// A backup whose checkpoint names a segment the live state holds,
    /// with its vectors under another key than the live state's: the
    /// segment is not taken as held, though both files come out what the
    /// backup sent. It is decoded from the copies.
    #[tokio::test]
    async fn a_segment_held_with_vectors_under_another_key_is_not_taken_as_held() {
        let (writer, coordinator) = flushed_twice(memory()).await;
        let (source, committed) = own_backup(&writer, &coordinator).await;
        let listed = source.list("").await.unwrap();
        let checkpoint = listed
            .iter()
            .find(|file| file.key.contains("/manifest/"))
            .unwrap();
        let frame = source.get(&checkpoint.key).await.unwrap();
        let mut manifest: Manifest = decode(&checkpoint.key, Kind::Manifest, &frame).unwrap();
        let first = &mut manifest.segments[0];
        let vectors = first.vectors.clone().unwrap();
        let elsewhere = vectors.replace(".vectors", "-elsewhere.vectors");
        let bytes = source.get(&vectors).await.unwrap();
        source.put(&elsewhere, bytes).await.unwrap();
        first.vectors = Some(elsewhere);
        let held = first.key.clone();
        let frame = encode(Kind::Manifest, &manifest).unwrap();
        source.put(&checkpoint.key, frame).await.unwrap();
        let before = writer.partition.read(|state| {
            let held_now = state.loaded_segments();
            let mut held_now = held_now.filter(|(key, _)| *key == held);
            held_now.next().unwrap().1.file
        });

        restored_from(&writer, source, &committed).await.unwrap();

        let after = segment_files(&writer.partition);
        assert!(
            !among(&after, &before),
            "a segment was taken though its vectors' key is not the live state's"
        );
        assert_eq!(ns(&writer.partition), [true, true, true]);
    }

    /// A lot waits for the rows it built to be freed, so that the next does
    /// not grow beside them: with the free held, the open goes no further.
    #[tokio::test]
    async fn the_next_lot_of_an_open_waits_for_the_last_ones_rows_to_be_freed() {
        let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let (writer, coordinator) = writer_on(blobs.clone()).await;
        writer.commit(vec![create()]).await.unwrap();
        for n in 0..100 {
            writer.commit(vec![upsert(n)]).await.unwrap();
        }
        let rows = writer.partition().read(State::unflushed);
        let bytes = writer.partition().read(State::unflushed_bytes);
        // The same holder takes the lease again, which fences the first.
        let (key, holder) = (&writer.lease.key, &writer.lease.holder);
        let Acquired::Lease { lease, committed } = coordinator
            .acquire(key, holder, writer.lease.ttl)
            .await
            .unwrap()
        else {
            panic!("its own holder may take it again");
        };
        let hold = Arc::new(FreesHeld::default());
        let held = hold.clone();
        let opening = tokio::spawn(async move {
            Writer::open_in_lots(blobs, coordinator, lease, &committed, bytes / 6, |writer| {
                let state = &writer.partition.state;
                *state.lot_frees_held.lock().unwrap() = Some(held);
                writer
            })
            .await
        });
        let first_free = async {
            while hold.reached() == 0 && !opening.is_finished() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(120), first_free)
            .await
            .expect("the open neither freed a lot nor ended in 120 s");

        tokio::time::sleep(Duration::from_millis(500)).await;

        assert_eq!(hold.reached(), 1, "another lot was built meanwhile");
        assert!(!opening.is_finished(), "the open did not wait");
        hold.let_go();
        let opened = opening.await.unwrap().unwrap();
        assert_eq!(opened.partition().read(State::rows), 100);
        assert!(opened.partition().read(State::unflushed) < rows);
    }
}
