//! How long calls to an embedding model take, by who runs the model and by
//! what the vector is wanted for: timed where the model is called, so that a
//! text answered from a vector kept, or from one another call is having
//! made, or a blank one, which ask the model nothing, are not counted. A
//! node's embedders share one [`EmbedTimings`], which the node reads for
//! its metrics.
//!
//! Each is a histogram of seconds, from a millisecond to about 35 minutes
//! in buckets twice as wide each time, as the node's other timings are
//! (`vellev_storage::timings::BOUNDS`, which a test of the node holds this
//! to).

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use vellev_core::EmbeddingProvider;

use crate::Purpose;

/// Who runs the model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderKind {
    /// In the node's own process.
    Local,
    /// Served over HTTP, wherever the collection says.
    Http,
    /// Amazon Bedrock.
    Bedrock,
}

impl ProviderKind {
    pub const ALL: [ProviderKind; 3] = [
        ProviderKind::Local,
        ProviderKind::Http,
        ProviderKind::Bedrock,
    ];

    pub fn name(self) -> &'static str {
        match self {
            ProviderKind::Local => "local",
            ProviderKind::Http => "http",
            ProviderKind::Bedrock => "bedrock",
        }
    }

    /// Who runs the model of a collection that embeds as `provider` says;
    /// none for one whose clients supply every vector.
    pub fn of(provider: &EmbeddingProvider) -> Option<Self> {
        match provider {
            EmbeddingProvider::Local => Some(ProviderKind::Local),
            EmbeddingProvider::Http { .. } => Some(ProviderKind::Http),
            EmbeddingProvider::Bedrock { .. } => Some(ProviderKind::Bedrock),
            EmbeddingProvider::None => None,
        }
    }
}

/// What a vector is wanted for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmbedPath {
    /// A query to search with.
    Search,
    /// Documents to store.
    Write,
}

impl EmbedPath {
    pub const ALL: [EmbedPath; 2] = [EmbedPath::Search, EmbedPath::Write];

    pub fn name(self) -> &'static str {
        match self {
            EmbedPath::Search => "search",
            EmbedPath::Write => "write",
        }
    }

    pub(crate) fn of(purpose: Purpose) -> Self {
        match purpose {
            Purpose::Query => EmbedPath::Search,
            Purpose::Document => EmbedPath::Write,
        }
    }
}

/// The bucket bounds, in seconds: as the node's other timings have them.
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

/// What one histogram of seconds holds: how many, their sum, and how many
/// were at most each bound.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Seconds {
    pub count: u64,
    pub sum: f64,
    pub buckets: [(f64, u64); BOUNDS.len()],
}

#[derive(Debug, Default)]
struct Histogram {
    /// How many fell in each bucket, the last past every bound. The count
    /// is their sum, worked out as they are read.
    buckets: [AtomicU64; BOUNDS.len() + 1],
    micros: AtomicU64,
}

impl Histogram {
    fn observe(&self, took: Duration) {
        let seconds = took.as_secs_f64();
        let bucket = BOUNDS
            .iter()
            .position(|bound| seconds <= *bound)
            .unwrap_or(BOUNDS.len());
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        let micros = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        self.micros.fetch_add(micros, Ordering::Relaxed);
    }

    fn read(&self) -> Seconds {
        let each: [u64; BOUNDS.len() + 1] =
            std::array::from_fn(|bucket| self.buckets[bucket].load(Ordering::Relaxed));
        let mut cumulative = 0;
        let mut buckets = [(0.0, 0); BOUNDS.len()];
        for (at, bound) in BOUNDS.iter().enumerate() {
            cumulative += each[at];
            buckets[at] = (*bound, cumulative);
        }
        Seconds {
            count: cumulative + each[BOUNDS.len()],
            sum: self.micros.load(Ordering::Relaxed) as f64 / 1e6,
            buckets,
        }
    }
}

/// How long each call to a model took, by who runs it and what it was for.
#[derive(Debug, Default)]
pub struct EmbedTimings {
    histograms: [[Histogram; EmbedPath::ALL.len()]; ProviderKind::ALL.len()],
}

impl EmbedTimings {
    pub(crate) fn record(&self, provider: ProviderKind, path: EmbedPath, took: Duration) {
        self.histograms[provider as usize][path as usize].observe(took);
    }

    pub fn seconds(&self, provider: ProviderKind, path: EmbedPath) -> Seconds {
        self.histograms[provider as usize][path as usize].read()
    }
}
