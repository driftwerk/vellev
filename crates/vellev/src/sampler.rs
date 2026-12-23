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
/// How many compared samples a pair keeps, how long they count, how many
/// it takes for a recall to be reported, how many pairs are kept and how
/// many reported, and how long an idle pair is remembered.
const KEPT: usize = 1_000;
const COUNTS_FOR: Duration = Duration::from_secs(60 * 60);
const REPORTED_FROM: usize = 20;
const PAIRS_KEPT: usize = 200;
const PAIRS_REPORTED: usize = 100;
const PAIR_FORGOTTEN_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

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
#[derive(Debug)]
pub struct Sample {
    pub tenant: TenantId,
    pub collection: CollectionName,
    pub vector: Vec<f32>,
    pub filter: Option<Filter>,
    pub limit: usize,
    /// What the search returned, nearest first, with distances.
    pub returned: Vec<(ObjectId, f32)>,
    pub observer: Observer,
    pub position: LogPosition,
    pub generation: u64,
    pub queued: Instant,
}

impl Sample {
    fn bytes(&self) -> usize {
        self.vector.len() * 4 + self.returned.len() * 20 + 256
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
    /// Queue `sample`. Where there is no room the sample dropped is
    /// returned: its own, or one of the tenant's that has the most queued,
    /// whichever is the more a share of the queue than the new one's
    /// tenant's.
    fn push(&mut self, sample: Sample) -> Option<Sample> {
        let mine = self.by_tenant.get(&sample.tenant).map_or(0, Vec::len);
        let mut dropped = None;
        if mine >= QUEUED_PER_TENANT {
            let slots = self.by_tenant.get_mut(&sample.tenant).expect("has some");
            let out = slots.swap_remove(drawn() as usize % slots.len());
            self.queued -= 1;
            self.bytes -= out.bytes();
            dropped = Some(out);
        } else if self.queued >= QUEUED_AT_MOST || self.bytes + sample.bytes() > QUEUED_BYTES {
            // Take from whoever has most, if that is more than this one's
            // tenant would have with the new sample; else refuse the new.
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
                    dropped = Some(out);
                }
                _ => return Some(sample),
            }
        }
        if self.bytes + sample.bytes() > QUEUED_BYTES {
            return Some(sample);
        }
        self.queued += 1;
        self.bytes += sample.bytes();
        self.by_tenant
            .entry(sample.tenant.clone())
            .or_default()
            .push(sample);
        dropped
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

/// What a search tells the sampler to decide whether to sample it.
pub struct Searched<'a> {
    pub tenant: &'a TenantId,
    pub collection: &'a CollectionName,
    pub vector: &'a [f32],
    /// The filter the search ran with, after the viewer's own was added.
    pub filter: Option<&'a Filter>,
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
    /// scan, else queue it. Never waits.
    pub fn take(&self, searched: Searched<'_>) {
        let Searched {
            tenant,
            collection,
            vector,
            filter,
            limit,
            default_oversample,
            shortlisted,
            returned,
            observer,
            position,
            generation,
        } = searched;
        if !default_oversample || limit > 100 {
            return self.noted(tenant, collection, Outcome::Custom, None);
        }
        if !shortlisted {
            return self.noted(tenant, collection, Outcome::Exact, Some(1.0));
        }
        let sample = Sample {
            tenant: tenant.clone(),
            collection: collection.clone(),
            vector: vector.to_vec(),
            filter: filter.cloned(),
            limit,
            returned,
            observer,
            position,
            generation,
            queued: Instant::now(),
        };
        let dropped = self.0.queue.lock().expect("queue lock").push(sample);
        if let Some(dropped) = dropped {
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
        if let Some(ratio) = ratio {
            self.0.ratios.observe(ratio);
        }
        self.0.pairs.lock().expect("pairs lock").note(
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

    /// The mean recall of the samples compared within the last hour for
    /// `tenant`'s `collection`, if there are enough.
    pub fn recall(&self, tenant: &TenantId, collection: &CollectionName) -> Option<f64> {
        let pairs = self.0.pairs.lock().expect("pairs lock");
        pairs
            .by_pair
            .get(&(tenant.clone(), collection.clone()))?
            .mean(Instant::now())
    }

    /// How many samples are waiting.
    pub fn queued(&self) -> usize {
        self.0.queue.lock().expect("queue lock").queued
    }

    /// The scan thread's panics, caught.
    pub fn panics(&self) -> u64 {
        self.0.panics.load(Ordering::Relaxed)
    }
}

/// The scan thread: take the sample that has waited longest, scan it,
/// compare. A panic in one sample is caught and counted, and the thread
/// goes on. It ends when the sampler is let go.
fn work(inner: Weak<Inner>) {
    loop {
        let Some(this) = inner.upgrade() else { break };
        let sample = {
            let mut queue = this.queue.lock().expect("queue lock");
            match queue.pop() {
                Some(sample) => Some(sample),
                None => {
                    let (mut queue, _) = this
                        .waiting
                        .wait_timeout(queue, Duration::from_secs(1))
                        .expect("queue lock");
                    queue.pop()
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
        *this.last_sample.lock().expect("last lock") = Some(Instant::now());
    }
    if let Some(this) = inner.upgrade() {
        this.worker_up.store(false, Ordering::Relaxed);
    }
}

impl Inner {
    /// Scan for `sample` in steps, letting go of the partition between them.
    fn run(&self, sample: &Sample) -> (Outcome, Option<f64>) {
        if sample.queued.elapsed() > WAITS_AT_MOST {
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
                if state.position() != sample.position || generation != sample.generation {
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
                        Ok(begun) => scan.insert(begun),
                        Err(_) => return Step::Error,
                    },
                };
                let done = state.exact_step(scan, STEP_BYTES);
                if scan.examined() * row_bytes > self.most_bytes {
                    Step::TooLarge
                } else if done {
                    Step::Done
                } else {
                    Step::More
                }
            });
            match step {
                None => return (Outcome::Gone, None),
                Some(Step::Moved) => return (Outcome::Moved, None),
                Some(Step::TooLarge) => return (Outcome::TooLarge, None),
                Some(Step::Error) => return (Outcome::Error, None),
                Some(Step::Done) => {
                    let exact = scan.as_ref().map(ExactScan::nearest).unwrap_or_default();
                    return match recall(&sample.returned, &exact) {
                        Some(ratio) => (Outcome::Compared, Some(ratio)),
                        None => (Outcome::Empty, None),
                    };
                }
                Some(Step::More) => {
                    let rest = (step_began.elapsed() * SLEEPS_FOR).min(SLEEPS_AT_MOST);
                    std::thread::sleep(rest);
                }
            }
        }
    }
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
            "The share of a sampled search's nearest rows (ten at most) that the exact scan agrees are the nearest; ties at the last place agree. Searches that scored every row are not here",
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
        if let Some(at) = *inner.last_sample.lock().expect("last lock") {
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
        let now = Instant::now();
        let pairs = inner.pairs.lock().expect("pairs lock");
        let mut reported: Vec<(&(TenantId, CollectionName), f64)> = pairs
            .by_pair
            .iter()
            .filter_map(|(key, pair)| Some((key, pair.mean(now)?)))
            .collect();
        reported.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)));
        reported.truncate(PAIRS_REPORTED);
        let gauge = ConstGauge::new(0.0f64);
        let mut family = encoder.encode_descriptor(
            "recall",
            "The mean recall of the sampled searches of a tenant's collection compared in the last hour, for the worst few with at least 20 samples",
            None,
            gauge.metric_type(),
        )?;
        for ((tenant, collection), mean) in reported {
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
        let mut kept: Vec<_> = pairs.by_pair.iter().collect();
        kept.sort_by(|a, b| a.0.cmp(b.0));
        for ((tenant, collection), pair) in &kept {
            for outcome in Outcome::ALL {
                ConstCounter::new(pair.outcomes[outcome.at()]).encode(family.encode_family(
                    &[
                        ("tenant", tenant.as_str()),
                        ("collection", collection.as_str()),
                        ("outcome", outcome.name()),
                    ],
                )?)?;
            }
        }
        let gauge = ConstGauge::new(0.0f64);
        let mut family = encoder.encode_descriptor(
            "recall_last_compared_age_seconds",
            "How long ago a sample of a tenant's collection was last compared: a tenant sampled and not compared for a day is blind, not well (see recall_pair_samples for why)",
            None,
            gauge.metric_type(),
        )?;
        for ((tenant, collection), pair) in &kept {
            if let Some(at) = pair.last_compared {
                ConstGauge::new(now.duration_since(at).as_secs_f64()).encode(
                    family.encode_family(&[
                        ("tenant", tenant.as_str()),
                        ("collection", collection.as_str()),
                    ])?,
                )?;
            }
        }
        let not_tracked = ConstCounter::new(pairs.not_tracked);
        not_tracked.encode(encoder.encode_descriptor(
            "recall_pairs_not_tracked",
            "Tenants' collections dropped from the sampler's memory to make room for others, since the node began",
            None,
            not_tracked.metric_type(),
        )?)?;
        Ok(())
    }
}
