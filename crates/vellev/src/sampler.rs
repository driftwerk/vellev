//! Recall sampling: a share of the vector searches the node answers are
//! run again, exactly, in the background, and the nearest ten each found
//! compared. What a search shortlists it may get wrong; this is how that
//! is seen on real queries, per tenant and collection, rather than only on
//! a benchmark's.
//!
//! Nothing here is on a reader's way beyond one draw, and for the few
//! searches drawn a copy of the query: the exact run is one thread, which
//! looks at a few rows at a time, lets go of the partition's lock between
//! them, and sleeps in proportion to the time it worked, so that readers
//! and writers wait for at most one step.
//!
//! The partition moves while a scan is under way, and a scan of rows that
//! moved says nothing true. So a sample carries what the search saw (the
//! partition's incarnation, its position and its layer generation) and is
//! dropped as `moved` if any of them differs at any step. This is
//! conservative: any write moves the position, so recall is measured over
//! quiet windows, and `samples_total{outcome}` shows how many were lost to
//! that. A tenant written continuously mostly yields `moved`; the metrics
//! say so rather than report a recall of nothing.
//!
//! The query vector is held in memory only: never logged, never written.

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric};
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::metrics::histogram::Histogram;
use vellev_core::{CollectionName, ObjectId, TenantId};
use vellev_storage::coordinator::LogPosition;
use vellev_storage::{ExactScan, Filter, Observer};

/// How many of a search's nearest are compared.
pub const COMPARED: usize = 10;
/// The most samples queued at once, and the most one tenant has queued.
const QUEUED_AT_MOST: usize = 64;
const QUEUED_PER_TENANT: usize = 4;
/// The most bytes of queries queued at once.
const QUEUED_BYTES: usize = 16 * 1024 * 1024;
/// How long a sample may wait in the queue before it is dropped as stale,
/// and how long a scan may take.
const WAITS_AT_MOST: Duration = Duration::from_secs(5);
const SCANS_AT_MOST: Duration = Duration::from_secs(5 * 60);
/// The bytes of vectors one step of a scan looks at.
pub const STEP_BYTES: usize = 256 * 1024;
/// A scan sleeps this many times as long as it worked, between steps: a
/// tenth of one thread's time.
const SLEEPS_FOR: u32 = 9;
const SLEEPS_AT_MOST: Duration = Duration::from_millis(50);
/// How many compared samples a pair keeps, how long they count (the
/// alert's own window: a pair that gets 36 samples an hour has 216 in it), how many
/// it takes for a recall to be reported, how many pairs are kept and how
/// many reported, and how long an idle pair is remembered.
const KEPT: usize = 1_000;
const COUNTS_FOR: Duration = Duration::from_secs(6 * 60 * 60);
const REPORTED_FROM: usize = 20;
const PAIRS_KEPT: usize = 200;
const PAIRS_REPORTED: usize = 100;
const PAIR_FORGOTTEN_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

/// `lock`, whose holder's panic is no reason for every later search to
/// panic: what these mutexes guard is counts and queues, left whole at any
/// point a panic could come.
fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What came of a sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// Found by an exact run and compared.
    Compared,
    /// The search scored every row it could have, so its answer is the
    /// exact one: recall 1 by construction, not run again.
    Exact,
    /// The partition changed while the scan was under way.
    Moved,
    /// Waited in the queue, or took, too long.
    Stale,
    /// The partition was let go before the scan was done.
    Gone,
    /// More vectors to scan than the node will scan for a sample.
    TooLarge,
    /// The search was not at the default oversample, so its recall is the
    /// caller's choice and says nothing of the node's.
    Custom,
    /// The queue was full, or the sample's tenant had its share of it.
    Dropped,
    /// The scan could not be made, or the worker failed.
    Error,
    /// Nothing to compare: the collection had no row the filter allowed.
    Empty,
}

impl Outcome {
    pub const ALL: [Outcome; 10] = [
        Outcome::Compared,
        Outcome::Exact,
        Outcome::Moved,
        Outcome::Stale,
        Outcome::Gone,
        Outcome::TooLarge,
        Outcome::Custom,
        Outcome::Dropped,
        Outcome::Error,
        Outcome::Empty,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Outcome::Compared => "compared",
            Outcome::Exact => "exact",
            Outcome::Moved => "moved",
            Outcome::Stale => "stale",
            Outcome::Gone => "gone",
            Outcome::TooLarge => "too_large",
            Outcome::Custom => "custom",
            Outcome::Dropped => "dropped",
            Outcome::Error => "error",
            Outcome::Empty => "empty",
        }
    }

    fn at(self) -> usize {
        Self::ALL.iter().position(|o| *o == self).expect("listed")
    }
}

/// The share of `returned`'s first `k` that is among `exact`'s first `k`,
/// of the `k` that `exact` has: a row of `returned` that is not among the
/// exact ones still agrees if it is as near as the exact `k`th, for rows at
/// one distance are as much the nearest as each other.
///
/// `None` where `exact` is empty.
pub fn recall(returned: &[(ObjectId, f32)], exact: &[(ObjectId, f32)]) -> Option<f64> {
    let wanted = &exact[..exact.len().min(COMPARED)];
    let farthest = wanted.last()?.1;
    let agreed = returned
        .iter()
        .take(wanted.len())
        .filter(|(id, distance)| {
            wanted.iter().any(|(wanted, _)| wanted == id) || distance.total_cmp(&farthest).is_eq()
        })
        .count();
    Some(agreed as f64 / wanted.len() as f64)
}

thread_local! {
    static DRAW: Cell<u64> = const { Cell::new(0) };
}

/// A number drawn from a generator of this thread's, seeded from the
/// operating system's entropy and so not from anything a caller sends.
fn drawn() -> u64 {
    DRAW.with(|state| {
        let mut x = state.get();
        if x == 0 {
            x = std::collections::hash_map::RandomState::new()
                .build_hasher()
                .finish()
                | 1;
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        state.set(x);
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    })
}

/// A sample: a search to run again.
pub struct Sample {
    pub tenant: TenantId,
    pub collection: CollectionName,
    pub vector: Vec<f32>,
    pub filter: Option<Filter>,
    /// About how many bytes the filter takes.
    pub filter_bytes: usize,
    pub limit: usize,
    /// What the search returned, nearest first, with distances.
    pub returned: Vec<(ObjectId, f32)>,
    pub observer: Observer,
    pub position: LogPosition,
    pub generation: u64,
    pub queued: Instant,
}

/// A sample's query is held in memory only, never printed: what is shown
/// of one is whose it is.
impl std::fmt::Debug for Sample {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sample")
            .field("tenant", &self.tenant)
            .field("collection", &self.collection)
            .finish_non_exhaustive()
    }
}

impl Sample {
    /// Whether the partition is as the search saw it: at the position it
    /// was at, and with the layers it had. A merge leaves the position
    /// where it was, and a flush adopted at the same position may too; a
    /// write moves the position and leaves the layers. Either is a state a
    /// scan of rows in steps cannot go on across.
    fn unmoved(&self, position: LogPosition, generation: u64) -> bool {
        self.position == position && self.generation == generation
    }

    fn bytes(&self) -> usize {
        self.vector.len() * 4 + self.returned.len() * 20 + self.filter_bytes + 256
    }
}

/// Samples waiting, kept so that no tenant crowds out the others.
#[derive(Debug, Default)]
struct Queue {
    by_tenant: HashMap<TenantId, Vec<Sample>>,
    queued: usize,
    bytes: usize,
}

impl Queue {
    /// Queue `sample`. Where there is no room, those dropped are returned:
    /// one of the tenant's own if it has its share, else one of the
    /// tenant's with the most queued when that is more than this tenant
    /// would have with the new sample, else the new sample itself.
    fn push(&mut self, sample: Sample) -> Vec<Sample> {
        let mine = self.by_tenant.get(&sample.tenant).map_or(0, Vec::len);
        let mut dropped = Vec::new();
        if mine >= QUEUED_PER_TENANT {
            let slots = self.by_tenant.get_mut(&sample.tenant).expect("has some");
            let out = slots.swap_remove(drawn() as usize % slots.len());
            self.queued -= 1;
            self.bytes -= out.bytes();
            dropped.push(out);
        } else if self.queued >= QUEUED_AT_MOST || self.bytes + sample.bytes() > QUEUED_BYTES {
            let fullest = self
                .by_tenant
                .iter()
                .max_by_key(|(_, slots)| slots.len())
                .map(|(tenant, slots)| (tenant.clone(), slots.len()));
            match fullest {
                Some((tenant, len)) if len > mine + 1 => {
                    let slots = self.by_tenant.get_mut(&tenant).expect("found");
                    let out = slots.swap_remove(drawn() as usize % slots.len());
                    self.queued -= 1;
                    self.bytes -= out.bytes();
                    dropped.push(out);
                }
                _ => return vec![sample],
            }
        }
        if self.bytes + sample.bytes() > QUEUED_BYTES {
            dropped.push(sample);
            return dropped;
        }
        self.queued += 1;
        self.bytes += sample.bytes();
        self.by_tenant
            .entry(sample.tenant.clone())
            .or_default()
            .push(sample);
        dropped
    }

    /// When the sample that has waited longest was queued.
    fn oldest(&self) -> Option<Instant> {
        self.by_tenant
            .values()
            .flat_map(|slots| slots.iter().map(|sample| sample.queued))
            .min()
    }

    /// The sample that has waited longest.
    fn pop(&mut self) -> Option<Sample> {
        let tenant = self
            .by_tenant
            .iter()
            .filter_map(|(tenant, slots)| {
                slots
                    .iter()
                    .map(|sample| sample.queued)
                    .min()
                    .map(|queued| (queued, tenant))
            })
            .min_by_key(|(queued, _)| *queued)?
            .1
            .clone();
        let slots = self.by_tenant.get_mut(&tenant)?;
        let at = (0..slots.len()).min_by_key(|at| slots[*at].queued)?;
        let sample = slots.remove(at);
        if slots.is_empty() {
            self.by_tenant.remove(&tenant);
        }
        self.queued -= 1;
        self.bytes -= sample.bytes();
        Some(sample)
    }
}

/// What is known of one tenant's collection.
#[derive(Debug)]
struct Pair {
    outcomes: [u64; Outcome::ALL.len()],
    /// The recall of the last compared samples, and when each was taken.
    ratios: VecDeque<(Instant, f64)>,
    last_compared: Option<Instant>,
    active: Instant,
}

impl Pair {
    fn new(now: Instant) -> Self {
        Self {
            outcomes: [0; Outcome::ALL.len()],
            ratios: VecDeque::new(),
            last_compared: None,
            active: now,
        }
    }

    /// The mean recall of the samples compared within the last hour, if
    /// there are enough.
    fn mean(&self, now: Instant) -> Option<f64> {
        let recent: Vec<f64> = self
            .ratios
            .iter()
            .filter(|(at, _)| now.duration_since(*at) <= COUNTS_FOR)
            .map(|(_, ratio)| *ratio)
            .collect();
        (recent.len() >= REPORTED_FROM).then(|| recent.iter().sum::<f64>() / recent.len() as f64)
    }
}

#[derive(Debug, Default)]
struct Pairs {
    by_pair: HashMap<(TenantId, CollectionName), Pair>,
    /// Pairs not kept for want of room, since the node began.
    not_tracked: u64,
}

impl Pairs {
    fn note(
        &mut self,
        tenant: &TenantId,
        collection: &CollectionName,
        outcome: Outcome,
        ratio: Option<f64>,
        now: Instant,
    ) {
        let key = (tenant.clone(), collection.clone());
        if !self.by_pair.contains_key(&key) {
            self.by_pair
                .retain(|_, pair| now.duration_since(pair.active) <= PAIR_FORGOTTEN_AFTER);
            if self.by_pair.len() >= PAIRS_KEPT {
                // Make room only by dropping the pair idle longest.
                let idlest = self
                    .by_pair
                    .iter()
                    .min_by_key(|(_, pair)| pair.active)
                    .map(|(key, _)| key.clone());
                match idlest {
                    Some(idlest) => {
                        self.by_pair.remove(&idlest);
                        self.not_tracked += 1;
                    }
                    None => return,
                }
            }
        }
        let pair = self.by_pair.entry(key).or_insert_with(|| Pair::new(now));
        pair.active = now;
        pair.outcomes[outcome.at()] += 1;
        if let Some(ratio) = ratio {
            pair.last_compared = Some(now);
            pair.ratios.push_back((now, ratio));
            while pair.ratios.len() > KEPT {
                pair.ratios.pop_front();
            }
        }
    }
}

/// What a search drawn for sampling hands the sampler, taken in the
/// search's own look at the partition and owned, so that it is passed out of
/// the read and queued after the partition's lock is let go: the vector and
/// the filter are the search's own, moved and not copied.
pub struct Drawn {
    pub vector: Vec<f32>,
    /// The filter the search ran with, after the viewer's own was added.
    pub filter: Option<Filter>,
    pub limit: usize,
    /// Whether the search was made at the default oversample.
    pub default_oversample: bool,
    /// Whether any layer shortlisted: see [`vellev_storage::Work`].
    pub shortlisted: bool,
    pub returned: Vec<(ObjectId, f32)>,
    pub observer: Observer,
    pub position: LogPosition,
    pub generation: u64,
}

#[derive(Debug)]
struct Inner {
    /// The share of searches sampled, as a share of `u64::MAX`.
    threshold: u64,
    /// The most bytes of vectors a scan looks at.
    most_bytes: u64,
    queue: Mutex<Queue>,
    waiting: Condvar,
    pairs: Mutex<Pairs>,
    counts: [AtomicU64; Outcome::ALL.len()],
    ratios: Histogram,
    /// How many [`Hold`]s are held: while any is, the scan thread takes
    /// nothing from the queue.
    held: AtomicU64,
    /// How long a sample may wait for its scan.
    waits: Duration,
    /// Set by a test: the next scan panics.
    fail_next: AtomicBool,
    worker_up: AtomicBool,
    panics: AtomicU64,
    /// When the worker last finished a sample.
    last_sample: Mutex<Option<Instant>>,
}

/// Samples searches and compares them with the exact answer.
#[derive(Debug, Clone)]
pub struct Sampler(Arc<Inner>);

/// Written as the node's metrics are: see [`Sampler::encode`].
const SAMPLES_HELP: &str = "Searches drawn for recall sampling, by what came of them: compared (scanned exactly and compared), exact (the search had scored every row, so recall is 1), moved (the partition changed while scanned: a write, flush or merge), stale, gone, too_large, custom (not at the default oversample), dropped (the queue was full), error, empty";

/// See [`Sampler::hold`].
#[doc(hidden)]
#[derive(Debug)]
pub struct Hold(Arc<Inner>);

impl Drop for Hold {
    fn drop(&mut self) {
        self.0.held.fetch_sub(1, Ordering::SeqCst);
        self.0.waiting.notify_all();
    }
}

/// How a step of a scan went.
enum Step {
    More,
    Done,
    Moved,
    TooLarge,
    Error,
}

impl Sampler {
    /// A sampler that samples `share` (0 to 1) of the searches offered to
    /// [`Self::draws`], scanning at most `most_bytes` of vectors for one.
    /// Starts the one thread that scans, unless `share` is 0.
    pub fn new(share: f64, most_bytes: u64) -> Self {
        Self::waiting(share, most_bytes, WAITS_AT_MOST)
    }

    /// As [`Self::new`], with a sample dropped as stale after `waits` in
    /// the queue rather than five seconds: for a test that would not wait.
    #[doc(hidden)]
    pub fn waiting(share: f64, most_bytes: u64, waits: Duration) -> Self {
        let share = share.clamp(0.0, 1.0);
        let threshold = if share >= 1.0 {
            u64::MAX
        } else {
            (share * u64::MAX as f64) as u64
        };
        let inner = Arc::new(Inner {
            threshold,
            most_bytes,
            queue: Mutex::default(),
            waiting: Condvar::new(),
            pairs: Mutex::default(),
            counts: Default::default(),
            ratios: Histogram::new([0.5, 0.8, 0.9, 0.95, 0.97, 0.98, 0.99, 1.0]),
            held: AtomicU64::new(0),
            waits,
            fail_next: AtomicBool::new(false),
            worker_up: AtomicBool::new(false),
            panics: AtomicU64::new(0),
            last_sample: Mutex::new(None),
        });
        if threshold > 0 {
            let weak = Arc::downgrade(&inner);
            // Up before the thread is: a node that reports the worker down
            // for the moment it takes to start would alert.
            inner.worker_up.store(true, Ordering::Relaxed);
            std::thread::Builder::new()
                .name("recall-sampler".into())
                .spawn(move || work(weak))
                .expect("a thread for the recall sampler");
        }
        Self(inner)
    }

    /// Whether any search is sampled.
    pub fn is_on(&self) -> bool {
        self.0.threshold > 0
    }

    /// The share of searches sampled.
    pub fn share(&self) -> f64 {
        self.0.threshold as f64 / u64::MAX as f64
    }

    /// Whether this search is drawn to be sampled: a draw from a generator
    /// that nothing a caller sends enters into. It costs a few
    /// instructions, and is all a search not drawn pays.
    #[inline]
    pub fn draws(&self) -> bool {
        self.0.threshold != 0 && drawn() <= self.0.threshold
    }

    /// Take a search drawn by [`Self::draws`]: count it if it needs no
    /// scan, else queue it. Never waits for a scan; called with no lock of
    /// the partition held.
    pub fn take(&self, tenant: &TenantId, collection: &CollectionName, drawn: Drawn) {
        let Drawn {
            vector,
            filter,
            limit,
            default_oversample,
            shortlisted,
            returned,
            observer,
            position,
            generation,
        } = drawn;
        if !default_oversample || limit > 100 {
            return self.noted(tenant, collection, Outcome::Custom, None);
        }
        if !shortlisted {
            return self.noted(tenant, collection, Outcome::Exact, None);
        }
        let sample = Sample {
            tenant: tenant.clone(),
            collection: collection.clone(),
            vector,
            filter_bytes: filter.as_ref().map_or(0, |filter| {
                serde_json::to_vec(filter).map_or(0, |bytes| bytes.len())
            }),
            filter,
            limit,
            returned,
            observer,
            position,
            generation,
            queued: Instant::now(),
        };
        let dropped = locked(&self.0.queue).push(sample);
        for dropped in dropped {
            self.noted(&dropped.tenant, &dropped.collection, Outcome::Dropped, None);
        }
        self.0.waiting.notify_one();
    }

    fn noted(
        &self,
        tenant: &TenantId,
        collection: &CollectionName,
        outcome: Outcome,
        ratio: Option<f64>,
    ) {
        self.0.counts[outcome.at()].fetch_add(1, Ordering::Relaxed);
        // Only a scan's recall is a distribution of recall: a search that
        // scored every row is a recall of 1 that says nothing of the index.
        if let (Outcome::Compared, Some(ratio)) = (outcome, ratio) {
            self.0.ratios.observe(ratio);
        }
        locked(&self.0.pairs).note(
            tenant,
            collection,
            outcome,
            // Only a compared sample enters a pair's ratios; one that was
            // exact by construction is a recall of 1 that says nothing of
            // the index.
            ratio.filter(|_| outcome == Outcome::Compared),
            Instant::now(),
        );
    }

    /// How many samples have had `outcome`, since the node began.
    pub fn count(&self, outcome: Outcome) -> u64 {
        self.0.counts[outcome.at()].load(Ordering::Relaxed)
    }

    /// The mean recall of the samples compared within the last six hours for
    /// `tenant`'s `collection`, if there are enough.
    pub fn recall(&self, tenant: &TenantId, collection: &CollectionName) -> Option<f64> {
        let pairs = locked(&self.0.pairs);
        pairs
            .by_pair
            .get(&(tenant.clone(), collection.clone()))?
            .mean(Instant::now())
    }

    /// Stop the scan thread taking samples until the [`Hold`] is dropped:
    /// for a test that moves the partition between a search and its scan.
    #[doc(hidden)]
    pub fn hold(&self) -> Hold {
        self.0.held.fetch_add(1, Ordering::SeqCst);
        Hold(self.0.clone())
    }

    /// Make the next scan panic: for a test of the thread's keeping on.
    #[doc(hidden)]
    pub fn fail_next_scan(&self) {
        self.0.fail_next.store(true, Ordering::SeqCst);
    }

    /// How many samples are waiting.
    pub fn queued(&self) -> usize {
        locked(&self.0.queue).queued
    }

    /// The scan thread's panics, caught.
    pub fn panics(&self) -> u64 {
        self.0.panics.load(Ordering::Relaxed)
    }
}

/// The scan thread: take the sample that has waited longest, scan it,
/// compare. A panic, in a sample's scan or in anything the thread does, is
/// caught and counted, and the thread goes on. It ends when the sampler is
/// let go.
fn work(inner: Weak<Inner>) {
    loop {
        let Some(this) = inner.upgrade() else { break };
        let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| serve(&inner)));
        match ended {
            Ok(()) => {
                this.worker_up.store(false, Ordering::Relaxed);
                break;
            }
            Err(_) => {
                this.panics.fetch_add(1, Ordering::Relaxed);
                this.counts[Outcome::Error.at()].fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Take samples and scan them until the sampler is let go.
fn serve(inner: &Weak<Inner>) {
    loop {
        let Some(this) = inner.upgrade() else { break };
        let sample = {
            let mut queue = locked(&this.queue);
            loop {
                // Held is looked at after every wake: a sample queued as a
                // hold is taken must wait for it.
                if this.held.load(Ordering::SeqCst) == 0 {
                    if let Some(sample) = queue.pop() {
                        break Some(sample);
                    }
                }
                let (woken, timeout) = this
                    .waiting
                    .wait_timeout(queue, Duration::from_secs(1))
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                queue = woken;
                if timeout.timed_out() {
                    break None;
                }
            }
        };
        let Some(sample) = sample else { continue };
        let sampler = Sampler(this.clone());
        let (outcome, ratio) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| this.run(&sample)))
                .unwrap_or_else(|_| {
                    this.panics.fetch_add(1, Ordering::Relaxed);
                    (Outcome::Error, None)
                });
        sampler.noted(&sample.tenant, &sample.collection, outcome, ratio);
        *locked(&this.last_sample) = Some(Instant::now());
    }
}

impl Inner {
    /// Scan for `sample` in steps, letting go of the partition between them.
    fn run(&self, sample: &Sample) -> (Outcome, Option<f64>) {
        if self.fail_next.swap(false, Ordering::SeqCst) {
            panic!("a scan made to fail, by a test");
        }
        if sample.queued.elapsed() > self.waits {
            return (Outcome::Stale, None);
        }
        let began = Instant::now();
        let wanted = sample.limit.min(COMPARED);
        let row_bytes = (sample.vector.len() * 4).max(1) as u64;
        let mut scan: Option<ExactScan> = None;
        loop {
            if began.elapsed() > SCANS_AT_MOST {
                return (Outcome::Stale, None);
            }
            let step_began = Instant::now();
            let step = sample.observer.observe(|state, generation| {
                // Anything that is not what the search saw: its answer is
                // no longer the answer to this scan.
                if !sample.unmoved(state.position(), generation) {
                    return Step::Moved;
                }
                let scan = match &mut scan {
                    Some(scan) => scan,
                    None => match state.exact_scan(
                        &sample.collection,
                        &sample.vector,
                        wanted,
                        sample.filter.as_ref(),
                    ) {
                        // Known before a row is looked at: a collection too
                        // large is not scanned at all.
                        Ok(begun) if begun.candidates() * row_bytes > self.most_bytes => {
                            return Step::TooLarge;
                        }
                        Ok(begun) => scan.insert(begun),
                        Err(_) => return Step::Error,
                    },
                };
                if state.exact_step(scan, STEP_BYTES) {
                    Step::Done
                } else {
                    Step::More
                }
            });
            // Rest in proportion to the work, after every step but the
            // last of nothing: a scan, and the scans in a row, take about a
            // tenth of a thread.
            let rest = (step_began.elapsed() * SLEEPS_FOR).min(SLEEPS_AT_MOST);
            match step {
                None => return (Outcome::Gone, None),
                Some(Step::Moved) => return (Outcome::Moved, None),
                Some(Step::TooLarge) => return (Outcome::TooLarge, None),
                Some(Step::Error) => return (Outcome::Error, None),
                Some(Step::Done) => {
                    std::thread::sleep(rest);
                    let exact = scan.as_ref().map(ExactScan::nearest).unwrap_or_default();
                    return match recall(&sample.returned, &exact) {
                        Some(ratio) => (Outcome::Compared, Some(ratio)),
                        None => (Outcome::Empty, None),
                    };
                }
                Some(Step::More) => std::thread::sleep(rest),
            }
        }
    }
}

/// What a scrape copies of a pair, so that it writes with no lock held.
struct Copied {
    tenant: TenantId,
    collection: CollectionName,
    outcomes: [u64; Outcome::ALL.len()],
    mean: Option<f64>,
    last_compared: Option<Duration>,
}

type Written = Result<(), std::fmt::Error>;

impl Sampler {
    /// Write the sampler's metrics: what came of the searches drawn, the
    /// distribution of recall, whether the scan thread is up and when it
    /// last finished a sample, and, per tenant and collection, the mean
    /// recall of the last hour for the worst few with enough samples, and
    /// for each pair kept how its samples came out and how long ago one
    /// was last compared, so that a tenant with samples taken and none
    /// compared can be told from one that is well.
    pub fn encode(&self, encoder: &mut DescriptorEncoder<'_>) -> Written {
        let inner = &self.0;
        let gauge = ConstGauge::new(self.share());
        gauge.encode(encoder.encode_descriptor(
            "recall_sample_share",
            "The share of vector searches drawn for recall sampling (VELLEV_RECALL_SAMPLE)",
            None,
            gauge.metric_type(),
        )?)?;
        let counter = ConstCounter::new(0u64);
        let mut family = encoder.encode_descriptor(
            "recall_samples",
            SAMPLES_HELP,
            None,
            counter.metric_type(),
        )?;
        for outcome in Outcome::ALL {
            ConstCounter::new(self.count(outcome))
                .encode(family.encode_family(&[("outcome", outcome.name())])?)?;
        }
        inner.ratios.encode(encoder.encode_descriptor(
            "recall_ratio",
            "The share of a sampled search's nearest rows (ten at most) that the exact scan agrees are the nearest; ties at the last place agree. Only scanned samples are here: a search that scored every row is counted as exact, not averaged in",
            None,
            inner.ratios.metric_type(),
        )?)?;
        let up = ConstGauge::new(i64::from(inner.worker_up.load(Ordering::Relaxed)));
        up.encode(encoder.encode_descriptor(
            "recall_worker_up",
            "Whether the thread that scans samples is running (1) or has ended (0)",
            None,
            up.metric_type(),
        )?)?;
        let panics = ConstCounter::new(self.panics());
        panics.encode(encoder.encode_descriptor(
            "recall_worker_panics",
            "Samples whose scan panicked: caught, and the thread goes on",
            None,
            panics.metric_type(),
        )?)?;
        if let Some(at) = *locked(&inner.last_sample) {
            let age = ConstGauge::new(at.elapsed().as_secs_f64());
            age.encode(encoder.encode_descriptor(
                "recall_last_sample_age_seconds",
                "How long ago the scan thread last finished a sample, of any outcome",
                None,
                age.metric_type(),
            )?)?;
        }
        let queued = ConstGauge::new(self.queued() as i64);
        queued.encode(encoder.encode_descriptor(
            "recall_samples_queued",
            "Samples waiting for the scan thread",
            None,
            queued.metric_type(),
        )?)?;
        if let Some(oldest) = locked(&inner.queue).oldest() {
            let age = ConstGauge::new(oldest.elapsed().as_secs_f64());
            age.encode(encoder.encode_descriptor(
                "recall_oldest_queued_age_seconds",
                "How long the sample that has waited longest has waited: a scan thread that has stopped taking samples shows here, as the one thing in the queue that is old",
                None,
                age.metric_type(),
            )?)?;
        }
        // What the pairs come to is copied out, and the lock let go, before
        // anything is written: a scrape never holds a search up.
        let now = Instant::now();
        let (mut kept, not_tracked) = {
            let pairs = locked(&inner.pairs);
            let kept: Vec<Copied> = pairs
                .by_pair
                .iter()
                .map(|((tenant, collection), pair)| Copied {
                    tenant: tenant.clone(),
                    collection: collection.clone(),
                    outcomes: pair.outcomes,
                    mean: pair.mean(now),
                    last_compared: pair.last_compared.map(|at| now.duration_since(at)),
                })
                .collect();
            (kept, pairs.not_tracked)
        };
        kept.sort_by(|a, b| (&a.tenant, &a.collection).cmp(&(&b.tenant, &b.collection)));
        let mut reported: Vec<(&TenantId, &CollectionName, f64)> = kept
            .iter()
            .filter_map(|c| Some((&c.tenant, &c.collection, c.mean?)))
            .collect();
        reported.sort_by(|a, b| {
            a.2.total_cmp(&b.2)
                .then_with(|| (a.0, a.1).cmp(&(b.0, b.1)))
        });
        reported.truncate(PAIRS_REPORTED);
        let gauge = ConstGauge::new(0.0f64);
        let mut family = encoder.encode_descriptor(
            "recall",
            "The mean recall of the sampled searches of a tenant's collection compared in the last six hours, for the worst 100 with at least 20 samples",
            None,
            gauge.metric_type(),
        )?;
        for (tenant, collection, mean) in reported {
            ConstGauge::new(mean).encode(family.encode_family(&[
                ("tenant", tenant.as_str()),
                ("collection", collection.as_str()),
            ])?)?;
        }
        let counter = ConstCounter::new(0u64);
        let mut family = encoder.encode_descriptor(
            "recall_pair_samples",
            "Samples of a tenant's collection by what came of them, for the 200 most lately sampled",
            None,
            counter.metric_type(),
        )?;
        for copied in &kept {
            for outcome in Outcome::ALL {
                ConstCounter::new(copied.outcomes[outcome.at()]).encode(family.encode_family(
                    &[
                        ("tenant", copied.tenant.as_str()),
                        ("collection", copied.collection.as_str()),
                        ("outcome", outcome.name()),
                    ],
                )?)?;
            }
        }
        let gauge = ConstGauge::new(0.0f64);
        let mut family = encoder.encode_descriptor(
            "recall_last_compared_age_seconds",
            "How long ago a sample of a tenant's collection was last compared, for those compared since the node began: a tenant sampled and not compared for a day is blind, not well (see recall_pair_samples for why)",
            None,
            gauge.metric_type(),
        )?;
        for copied in &kept {
            if let Some(age) = copied.last_compared {
                ConstGauge::new(age.as_secs_f64()).encode(family.encode_family(&[
                    ("tenant", copied.tenant.as_str()),
                    ("collection", copied.collection.as_str()),
                ])?)?;
            }
        }
        let not_tracked = ConstCounter::new(not_tracked);
        not_tracked.encode(encoder.encode_descriptor(
            "recall_pairs_not_tracked",
            "Tenants' collections dropped from the sampler's memory to make room for others, since the node began",
            None,
            not_tracked.metric_type(),
        )?)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u128) -> ObjectId {
        ObjectId(uuid::Uuid::from_u128(n))
    }

    fn rows(ids: &[(u128, f32)]) -> Vec<(ObjectId, f32)> {
        ids.iter().map(|(n, d)| (id(*n), *d)).collect()
    }

    fn tenant(name: &str) -> TenantId {
        TenantId::new(name).unwrap()
    }

    fn collection() -> CollectionName {
        CollectionName::new("notes").unwrap()
    }

    #[test]
    fn recall_is_the_share_of_the_exact_nearest_that_were_returned() {
        let exact = rows(&[(1, 0.1), (2, 0.2), (3, 0.3), (4, 0.4)]);
        assert_eq!(recall(&exact, &exact), Some(1.0));
        let missing_one = rows(&[(1, 0.1), (2, 0.2), (3, 0.3), (9, 0.45)]);
        assert_eq!(recall(&missing_one, &exact), Some(0.75));
        assert_eq!(recall(&[], &exact), Some(0.0), "nothing returned");
        assert_eq!(recall(&exact, &[]), None, "nothing to compare with");
        // Order is not recall: the same rows returned in another order
        // are the same rows.
        let shuffled = rows(&[(4, 0.4), (3, 0.3), (2, 0.2), (1, 0.1)]);
        assert_eq!(recall(&shuffled, &exact), Some(1.0));
    }

    #[test]
    fn a_row_as_near_as_the_last_exact_one_agrees_and_a_nearer_than_it_cannot_be_missing() {
        // Three rows at one distance, of which the exact scan, by object
        // id, takes the lowest two: the third is as much the nearest.
        let exact = rows(&[(1, 0.1), (2, 0.5), (3, 0.5)]);
        let returned = rows(&[(1, 0.1), (2, 0.5), (7, 0.5)]);
        assert_eq!(
            recall(&returned, &exact),
            Some(1.0),
            "a tie at the last place"
        );
        let farther = rows(&[(1, 0.1), (2, 0.5), (7, 0.5001)]);
        assert!(
            recall(&farther, &exact).unwrap() < 1.0,
            "nearer is not the same"
        );
        // Ties short of the last place do not excuse a miss.
        let exact = rows(&[(1, 0.1), (2, 0.1), (3, 0.9)]);
        let returned = rows(&[(1, 0.1), (8, 0.7), (3, 0.9)]);
        assert!((recall(&returned, &exact).unwrap() - 2.0 / 3.0).abs() < 1e-9);
    }

    #[test]
    fn only_the_first_ten_are_compared() {
        let exact: Vec<(ObjectId, f32)> = (0..10).map(|n| (id(n), n as f32)).collect();
        let mut returned = exact.clone();
        returned.extend((10..100).map(|n| (id(n), n as f32)));
        assert_eq!(recall(&returned, &exact), Some(1.0));
        let mut longer = exact.clone();
        longer.extend((10..20).map(|n| (id(n), n as f32)));
        assert_eq!(recall(&returned, &longer), Some(1.0), "ten of twenty");
    }

    #[test]
    fn the_draw_is_none_at_a_share_of_0_all_at_1_and_about_the_share_between() {
        let off = Sampler::new(0.0, 1 << 30);
        assert!(!off.is_on());
        assert!((0..10_000).all(|_| !off.draws()), "nothing at 0");
        let all = Sampler::new(1.0, 1 << 30);
        assert!((0..10_000).all(|_| all.draws()), "everything at 1");
        let some = Sampler::new(0.1, 1 << 30);
        let drawn = (0..100_000).filter(|_| some.draws()).count();
        assert!(
            (8_000..12_000).contains(&drawn),
            "{drawn} of 100,000 at 0.1"
        );
        assert!((some.share() - 0.1).abs() < 1e-9);
    }

    fn sample(tenant: &TenantId, queued: Instant) -> Sample {
        let observer = Observer::gone(vellev_storage::coordinator::Incarnation(1));
        Sample {
            tenant: tenant.clone(),
            collection: collection(),
            vector: vec![0.0; 8],
            filter: None,
            filter_bytes: 0,
            limit: 10,
            returned: vec![],
            observer,
            position: LogPosition(1),
            generation: 0,
            queued,
        }
    }

    /// A merge changes the layers and not the position; a write changes the
    /// position and not the layers; and a scan across either is of no
    /// state that was.
    #[test]
    fn a_sample_is_unmoved_only_while_both_the_position_and_the_layers_are_as_seen() {
        let sample = sample(&tenant("acme"), Instant::now());
        assert!(sample.unmoved(LogPosition(1), 0));
        assert!(!sample.unmoved(LogPosition(1), 1), "a merge");
        assert!(!sample.unmoved(LogPosition(2), 0), "a write");
        assert!(!sample.unmoved(LogPosition(2), 1));
    }

    #[test]
    fn a_tenant_has_a_few_places_and_a_new_sample_takes_one_of_its_own() {
        let mut queue = Queue::default();
        let busy = tenant("busy");
        let now = Instant::now();
        for _ in 0..QUEUED_PER_TENANT {
            assert!(queue.push(sample(&busy, now)).is_empty());
        }
        let dropped = queue.push(sample(&busy, now));
        assert_eq!(dropped.len(), 1, "one of its own goes");
        let dropped = dropped.into_iter().next().unwrap();
        assert_eq!(dropped.tenant, busy);
        assert_eq!(queue.queued, QUEUED_PER_TENANT);
    }

    /// R9: a tenant that fills the queue cannot keep another's sample out.
    #[test]
    fn a_noisy_tenant_cannot_fill_the_queue_against_another() {
        let mut queue = Queue::default();
        let now = Instant::now();
        // Sixteen tenants with four each fill the queue.
        for n in 0..(QUEUED_AT_MOST / QUEUED_PER_TENANT) {
            let tenant = tenant(&format!("noisy-{n}"));
            for _ in 0..QUEUED_PER_TENANT {
                assert!(queue.push(sample(&tenant, now)).is_empty());
            }
        }
        assert_eq!(queue.queued, QUEUED_AT_MOST);
        let quiet = tenant("quiet");
        let dropped = queue.push(sample(&quiet, now));
        assert_eq!(dropped.len(), 1, "one of the fullest goes");
        let dropped = dropped.into_iter().next().unwrap();
        assert_ne!(dropped.tenant, quiet);
        assert_eq!(queue.queued, QUEUED_AT_MOST);
        assert!(
            queue.by_tenant.contains_key(&quiet),
            "the quiet one's is in"
        );
        // A second of the quiet one's is let in too, while others have
        // more, and a fifth is not.
        assert!(queue
            .push(sample(&quiet, now))
            .iter()
            .all(|dropped| dropped.tenant != quiet));
        assert_eq!(queue.by_tenant[&quiet].len(), 2);
    }

    #[test]
    fn the_sample_that_waited_longest_is_scanned_first_whoever_it_is_of() {
        let mut queue = Queue::default();
        let start = Instant::now();
        let (a, b) = (tenant("a"), tenant("b"));
        queue.push(sample(&a, start + Duration::from_millis(30)));
        queue.push(sample(&b, start + Duration::from_millis(10)));
        queue.push(sample(&a, start + Duration::from_millis(20)));
        let order: Vec<(TenantId, Duration)> = std::iter::from_fn(|| queue.pop())
            .map(|sample| (sample.tenant, sample.queued - start))
            .collect();
        assert_eq!(
            order,
            [
                (b, Duration::from_millis(10)),
                (a.clone(), Duration::from_millis(20)),
                (a, Duration::from_millis(30)),
            ]
        );
        assert_eq!((queue.queued, queue.bytes), (0, 0));
    }

    #[test]
    fn a_pair_reports_a_recall_only_from_enough_recent_samples() {
        let mut pairs = Pairs::default();
        let (acme, notes) = (tenant("acme"), collection());
        let now = Instant::now();
        for _ in 0..(REPORTED_FROM - 1) {
            pairs.note(&acme, &notes, Outcome::Compared, Some(0.9), now);
        }
        let pair = &pairs.by_pair[&(acme.clone(), notes.clone())];
        assert_eq!(pair.mean(now), None, "too few");
        pairs.note(&acme, &notes, Outcome::Compared, Some(1.0), now);
        let pair = &pairs.by_pair[&(acme.clone(), notes.clone())];
        let mean = pair.mean(now).unwrap();
        assert!((mean - (0.9 * 19.0 + 1.0) / 20.0).abs() < 1e-9, "{mean}");
        // An hour on, they no longer count.
        assert_eq!(pair.mean(now + COUNTS_FOR + Duration::from_secs(1)), None);
        // Samples that were not compared are counted by outcome and move
        // nothing in the recall.
        pairs.note(&acme, &notes, Outcome::Moved, None, now);
        let pair = &pairs.by_pair[&(acme, notes)];
        assert_eq!(pair.outcomes[Outcome::Moved.at()], 1);
        assert_eq!(pair.outcomes[Outcome::Compared.at()], 20);
        assert!((pair.mean(now).unwrap() - mean).abs() < 1e-12);
    }

    #[test]
    fn a_pair_keeps_the_last_thousand_and_the_pairs_kept_are_bounded() {
        let mut pairs = Pairs::default();
        let (acme, notes) = (tenant("acme"), collection());
        let now = Instant::now();
        for n in 0..(KEPT + 50) {
            pairs.note(
                &acme,
                &notes,
                Outcome::Compared,
                Some(n as f64 / 2_000.0),
                now,
            );
        }
        assert_eq!(pairs.by_pair[&(acme, notes.clone())].ratios.len(), KEPT);
        for n in 0..(PAIRS_KEPT + 30) {
            pairs.note(&tenant(&format!("t{n}")), &notes, Outcome::Moved, None, now);
        }
        assert!(pairs.by_pair.len() <= PAIRS_KEPT, "{}", pairs.by_pair.len());
        assert!(pairs.not_tracked >= 30, "what was let go is counted");
    }

    fn searched(default_oversample: bool, shortlisted: bool) -> Drawn {
        Drawn {
            vector: vec![1.0, 0.0],
            filter: None,
            limit: 10,
            default_oversample,
            shortlisted,
            returned: rows(&[(1, 0.1)]),
            observer: Observer::gone(vellev_storage::coordinator::Incarnation(1)),
            position: LogPosition(1),
            generation: 0,
        }
    }

    /// A search that scored every row, and one the caller chose the
    /// oversample of, are counted as what they are and queue nothing; and
    /// neither says anything of the index, so neither enters a tenant's
    /// recall, though an exact search is a recall of 1 in the distribution.
    #[test]
    fn a_search_that_needs_no_scan_is_counted_and_never_queued_nor_averaged() {
        let sampler = Sampler::new(1.0, 1 << 30);
        let (acme, notes) = (tenant("acme"), collection());
        for _ in 0..30 {
            sampler.take(&acme, &notes, searched(true, false));
            sampler.take(&acme, &notes, searched(false, true));
        }
        assert_eq!(sampler.count(Outcome::Exact), 30);
        assert_eq!(sampler.count(Outcome::Custom), 30);
        assert_eq!(sampler.queued(), 0);
        assert_eq!(
            sampler.recall(&acme, &notes),
            None,
            "30 exact are not 30 compared"
        );
        let mut long = searched(true, true);
        long.limit = 101;
        sampler.take(&acme, &notes, long);
        assert_eq!(sampler.count(Outcome::Custom), 31, "limit above 100");
    }

    /// A sample whose partition is gone is `gone`, and the thread that
    /// found it goes on to the next; a scan that panics is caught, counted,
    /// and the thread still runs (R10, R13).
    #[test]
    fn a_sample_of_a_partition_let_go_is_gone_and_a_scan_that_panics_does_not_end_the_thread() {
        let sampler = Sampler::new(1.0, 1 << 30);
        let (acme, notes) = (tenant("acme"), collection());
        sampler.take(&acme, &notes, searched(true, true));
        wait_for(|| sampler.count(Outcome::Gone) == 1);
        sampler.fail_next_scan();
        sampler.take(&acme, &notes, searched(true, true));
        wait_for(|| sampler.panics() == 1);
        assert_eq!(sampler.count(Outcome::Error), 1);
        sampler.take(&acme, &notes, searched(true, true));
        wait_for(|| sampler.count(Outcome::Gone) == 2);
        assert!(written(&sampler).contains("recall_worker_up 1"));
    }

    fn wait_for(mut done: impl FnMut() -> bool) {
        let by = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < by, "waited for nothing");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn a_sample_that_waits_longer_than_it_may_is_stale() {
        let sampler = Sampler::waiting(1.0, 1 << 30, Duration::from_millis(30));
        let hold = sampler.hold();
        let (acme, notes) = (tenant("acme"), collection());
        sampler.take(&acme, &notes, searched(true, true));
        std::thread::sleep(Duration::from_millis(80));
        assert!(written(&sampler).contains("recall_oldest_queued_age_seconds"));
        drop(hold);
        wait_for(|| sampler.count(Outcome::Stale) == 1);
        assert!(
            !written(&sampler).contains("recall_oldest_queued_age_seconds"),
            "empty"
        );
    }

    /// The alert reads a recall over six hours of compared samples: a pair
    /// sampled at 36 an hour has hundreds, and one with three in four of
    /// them lost to writes still has far more than the twenty it needs.
    #[test]
    fn a_pair_at_36_samples_an_hour_reports_a_recall_even_when_most_are_lost() {
        let mut pairs = Pairs::default();
        let (acme, notes) = (tenant("acme"), collection());
        let start = Instant::now();
        // Six hours, 36 an hour, a quarter compared (at 0.95), the rest moved.
        let step = Duration::from_secs(100);
        for n in 0..(6 * 36) {
            let at = start + step * n;
            if n % 4 == 0 {
                pairs.note(&acme, &notes, Outcome::Compared, Some(0.95), at);
            } else {
                pairs.note(&acme, &notes, Outcome::Moved, None, at);
            }
        }
        let pair = &pairs.by_pair[&(acme, notes)];
        let mean = pair
            .mean(start + step * (6 * 36))
            .expect("54 compared samples");
        assert!((mean - 0.95).abs() < 1e-9, "{mean}");
    }

    fn written(sampler: &Sampler) -> String {
        let mut text = String::new();
        let mut registry = prometheus_client::registry::Registry::default();
        registry.register_collector(Box::new(Gathered(sampler.clone())));
        prometheus_client::encoding::text::encode(&mut text, &registry).unwrap();
        text
    }

    #[derive(Debug)]
    struct Gathered(Sampler);

    impl prometheus_client::collector::Collector for Gathered {
        fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
            self.0.encode(&mut encoder)
        }
    }

    #[test]
    fn every_outcome_has_a_series_from_the_start_and_the_worker_is_reported() {
        let sampler = Sampler::new(0.5, 1 << 30);
        let text = written(&sampler);
        for outcome in Outcome::ALL {
            assert!(
                text.contains(&format!(
                    "recall_samples_total{{outcome=\"{}\"}} 0",
                    outcome.name()
                )),
                "{}\n{text}",
                outcome.name()
            );
        }
        assert!(text.contains("recall_worker_up 1"), "{text}");
        assert!(text.contains("recall_sample_share 0.5"), "{text}");
        assert!(text.contains("recall_ratio_bucket"), "{text}");
        assert!(!text.contains("tenant="), "no pair yet: {text}");
    }
}
