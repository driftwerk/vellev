//! Nearest-vector search over clusters of one-bit codes.
//!
//! The vectors are grouped around centroids found by k-means. A query is
//! compared with every centroid, but with the rows of only the nearest
//! clusters. Each row is kept as a one-bit code of its vector's direction
//! from its centroid, after RaBitQ: the vectors are rotated at random first,
//! which spreads every direction over all the bits evenly, and a factor kept
//! with each code makes the inner product the code estimates unbiased. The
//! query is itself quantized to a few bits for the scan, so that comparing
//! it with a code costs a few AND and popcount instructions per word.
//!
//! How many clusters a query scans is settled when the index is built: the
//! fewest that hold the true nearest ten of sample queries often enough.
//! A query scans further for as long as its shortlist is not full, and one
//! allowed few rows visits just those rows.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::fmt;

use rayon::prelude::*;
use roaring::RoaringBitmap;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};
use serde_bytes::ByteBuf;
use vellev_core::Distance;

use crate::curve::{Curve, Source};
use crate::fastscan::{chosen, Blocks, Tables, BLOCK};
use crate::pool::{CallersPool, Passes};
use crate::rotation::{Random, Rotation};
use crate::stop::{Stage, Stop, Stopped};
use crate::vector::{
    allowed, as_far_from_every_vector, dot, in_row_order, measurable, nearest, normalised,
    or_farthest, short_enough, squared_l2, Scorer, Skipped, Ties, VectorIndex,
};

/// How many bits the query is quantized to for the scan.
const QUERY_BITS: u32 = 4;
/// How many of its own rows an index is tuned on when built: each asks
/// for its nearest [`TUNING_NEIGHBOURS`], and the clusters they lie in make
/// the index's curve of its rows (recall note, R6.3 and R7).
const TUNING_QUERIES: usize = 400;
/// How many rows a block of the one pass tuning makes over the rows holds:
/// small in tests, so that their rows span many blocks and the blocks'
/// shortlists are merged.
const TUNING_BLOCK: usize = if cfg!(test) { 64 } else { 4096 };
const TUNING_NEIGHBOURS: usize = 10;
const ITERATIONS: usize = 8;
const MOST_CLUSTERS: usize = 4096;
/// How many vectors per cluster k-means is trained on, at most.
const TRAINING_PER_CLUSTER: usize = 64;

/// How a scan of clusters goes: how many clusters it probes at least, and
/// into how many runs it may be split on the read pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Probing {
    /// The clusters it scans at least: as a segment's probe curve says, or
    /// as the index was built to ([`ClusteredIndex::probes`]).
    pub probes: usize,
    /// The runs it may be split into; 1 scans on the calling thread.
    pub parts: usize,
}

/// How far apart, at most, an index's rows may lie for a table to find
/// their places: the table is SPREAD entries a row at most, 16 bytes.
const SPREAD: u64 = 4;

/// In a table of places, a row the index does not hold.
const NOWHERE: u32 = u32::MAX;

/// Where a row's place among an index's rows is found.
#[derive(Debug, Clone)]
enum Places {
    /// A table from the first row to the last, of each row's place or
    /// NOWHERE: one lookup, where a search of the rows takes a score of
    /// cache misses a row. Kept when the rows span at most SPREAD times
    /// their count, as a segment's rows of one collection mostly do, so
    /// that it costs memory by the rows held, not by the highest.
    Table { first: u32, places: Vec<u32> },
    /// A search of the rows, for rows spread wider.
    Search,
}

impl Places {
    /// The places of `rows`, ascending and each once.
    fn of(rows: &[u32]) -> Self {
        let (Some(&first), Some(&last)) = (rows.first(), rows.last()) else {
            return Self::Search;
        };
        let span = u64::from(last.saturating_sub(first)) + 1;
        if span > SPREAD * rows.len() as u64 {
            return Self::Search;
        }
        let mut places = vec![NOWHERE; span as usize];
        for (place, row) in rows.iter().enumerate() {
            // Rows out of order would be found wrongly by a search too;
            // here they are not put in the table.
            match row
                .checked_sub(first)
                .and_then(|at| places.get_mut(at as usize))
            {
                Some(slot) => *slot = place as u32,
                None => return Self::Search,
            }
        }
        Self::Table { first, places }
    }

    /// About how many bytes the table takes in memory.
    fn resident(&self) -> usize {
        match self {
            Self::Table { places, .. } => places.capacity() * std::mem::size_of::<u32>(),
            Self::Search => 0,
        }
    }
}

/// In what an index is not one of the vectors it is asked to stand for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Unfit {
    #[error("it measures by another metric")]
    Metric,
    #[error("it is of vectors of other dimensions")]
    Dimensions,
    #[error("it is of other rows")]
    Rows,
}

/// Vectors clustered around centroids, each kept as a one-bit code.
#[derive(Clone, Deserialize)]
#[serde(try_from = "Wire")]
pub struct ClusteredIndex {
    metric: Distance,
    dimensions: usize,
    rotation: Rotation,
    /// The centroids in the rotated space, [`Rotation::width`] values each.
    centroids: Vec<f32>,
    clusters: Vec<Cluster>,
    /// Every indexed row in ascending order, and for each its cluster and
    /// its place in it; both follow from the clusters.
    rows: Vec<u32>,
    at: Vec<(u32, u32)>,
    /// Where a row's place in `rows` is found; follows from `rows`.
    places: Places,
    /// The rows with no estimate, in ascending order; they follow from the
    /// clusters too.
    unmeasured: Vec<u32>,
    /// How many clusters a query scans.
    probes: usize,
    /// The curve of the rows the index was tuned on when built: kept with
    /// the segment by the storage layer, and not in the index's file.
    curve: Option<Curve>,
}

impl fmt::Debug for ClusteredIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusteredIndex")
            .field("metric", &self.metric)
            .field("dimensions", &self.dimensions)
            .field("rows", &self.rows.len())
            .field("clusters", &self.clusters.len())
            .field("probes", &self.probes)
            .finish()
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "ClusterWire")]
struct Cluster {
    rows: Vec<u32>,
    /// The rows' codes, laid out in blocks for the scan.
    blocks: Blocks,
    factors: Vec<Factor>,
}

/// What a code needs besides its bits to stand for a vector `o` in a cluster
/// with centroid `c`: `o`'s distance from `c`, how well the code's unit
/// vector aligns with the direction from `c` to `o`, and that direction's
/// inner product with `c`.
#[derive(Debug, Clone, Copy)]
struct Factor {
    norm: f32,
    align: f32,
    along: f32,
}

impl Factor {
    /// What a row too long to measure is kept with: a distance from its
    /// centroid that is not finite.
    const UNMEASURED: Self = Self {
        norm: f32::INFINITY,
        align: 1.0,
        along: 0.0,
    };

    /// The squared length of the vector `o = c + r` this factor stands for
    /// in a cluster whose centroid `c` has the squared length `centroid`:
    /// `|c|² + 2 |r| (r̂ · c) + |r|²`, in `f64`, where no term overflows. It
    /// is not finite for a row kept as [`Factor::UNMEASURED`].
    fn squared(&self, centroid: f64) -> f64 {
        let norm = f64::from(self.norm);
        centroid + 2.0 * norm * f64::from(self.along) + norm * norm
    }
}

/// The rows of `clusters`, whose centroids are `centroids`, `width` values
/// each, that are too long to measure, in ascending order. Each row's
/// squared length is worked out again from what is stored with it rather
/// than read from a mark: an index built before rows too long to measure
/// were set apart kept them as any other, often at a finite distance from
/// a centroid of their own, and only their length tells them apart.
fn unmeasured(clusters: &[Cluster], centroids: &[f32], width: usize) -> Vec<u32> {
    let mut rows: Vec<u32> = clusters
        .iter()
        .zip(centroids.chunks_exact(width))
        .flat_map(|(members, centroid)| {
            let centroid: f64 = centroid.iter().map(|v| f64::from(*v).powi(2)).sum();
            members
                .rows
                .iter()
                .zip(&members.factors)
                .filter(move |(_, factor)| !short_enough(factor.squared(centroid)))
                .map(|(row, _)| *row)
        })
        .collect();
    rows.sort_unstable();
    rows
}

/// The index on the wire: what cannot be rebuilt from the rest.
#[derive(Serialize, Deserialize)]
struct Wire {
    metric: Distance,
    dimensions: usize,
    rotation: Rotation,
    centroids: Vec<f32>,
    clusters: Vec<Cluster>,
    probes: usize,
}

impl Wire {
    /// What is wrong with the index as read, if its parts do not fit one
    /// another: a file that is corrupt, which would otherwise be found out
    /// by a panic at some later query.
    fn fault(&self) -> Option<String> {
        let width = self.rotation.width;
        if self.dimensions > width {
            return Some(format!(
                "{} dimensions in a rotation {width} wide",
                self.dimensions
            ));
        }
        if self.clusters.is_empty() {
            return Some("no clusters".to_string());
        }
        if !(1..=self.clusters.len()).contains(&self.probes) {
            return Some(format!(
                "{} clusters to scan of {}",
                self.probes,
                self.clusters.len()
            ));
        }
        if self.centroids.len() != self.clusters.len() * width {
            return Some(format!(
                "{} centroid values for {} clusters {width} wide",
                self.centroids.len(),
                self.clusters.len()
            ));
        }
        self.clusters
            .iter()
            .position(|cluster| !cluster.rows.is_empty() && cluster.blocks.words() != width / 64)
            .map(|cluster| format!("cluster {cluster}'s codes are not {width} bits a row"))
    }
}

impl TryFrom<Wire> for ClusteredIndex {
    type Error = String;

    fn try_from(wire: Wire) -> Result<Self, Self::Error> {
        if let Some(fault) = wire.fault() {
            return Err(fault);
        }
        let mut rows: Vec<(u32, (u32, u32))> = wire
            .clusters
            .iter()
            .enumerate()
            .flat_map(|(cluster, members)| {
                members
                    .rows
                    .iter()
                    .enumerate()
                    .map(move |(index, row)| (*row, (cluster as u32, index as u32)))
            })
            .collect();
        rows.sort_unstable();
        if rows.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err("a row in two clusters".to_string());
        }
        let (rows, at): (Vec<u32>, Vec<(u32, u32)>) = rows.into_iter().unzip();
        Ok(Self {
            metric: wire.metric,
            dimensions: wire.dimensions,
            unmeasured: unmeasured(&wire.clusters, &wire.centroids, wire.rotation.width),
            rotation: wire.rotation,
            centroids: wire.centroids,
            clusters: wire.clusters,
            places: Places::of(&rows),
            rows,
            at,
            probes: wire.probes,
            curve: None,
        })
    }
}

impl Serialize for ClusteredIndex {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Borrowed<'a> {
            metric: Distance,
            dimensions: usize,
            rotation: &'a Rotation,
            centroids: &'a [f32],
            clusters: &'a [Cluster],
            probes: usize,
        }
        Borrowed {
            metric: self.metric,
            dimensions: self.dimensions,
            rotation: &self.rotation,
            centroids: &self.centroids,
            clusters: &self.clusters,
            probes: self.probes,
        }
        .serialize(serializer)
    }
}

/// A cluster on the wire: each column as little-endian bytes.
#[derive(Serialize, Deserialize)]
struct ClusterWire {
    #[serde(with = "le")]
    rows: Vec<u32>,
    #[serde(with = "le")]
    codes: Vec<u64>,
    #[serde(with = "le")]
    norms: Vec<f32>,
    #[serde(with = "le")]
    aligns: Vec<f32>,
    #[serde(with = "le")]
    alongs: Vec<f32>,
}

/// A cluster as [`ClusterWire`] reads it, each column made into its bytes
/// from where it is held and dropped before the next, so that no more than
/// one column is held beside what is written.
impl Serialize for Cluster {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let factors =
            |of: fn(&Factor) -> f32| ByteBuf::from(le::bytes(self.factors.iter().map(of)));
        let mut wire = serializer.serialize_struct("ClusterWire", 5)?;
        wire.serialize_field("rows", &ByteBuf::from(le::bytes(self.rows.iter().copied())))?;
        wire.serialize_field("codes", &ByteBuf::from(self.blocks.code_bytes()))?;
        wire.serialize_field("norms", &factors(|f| f.norm))?;
        wire.serialize_field("aligns", &factors(|f| f.align))?;
        wire.serialize_field("alongs", &factors(|f| f.along))?;
        wire.end()
    }
}

/// A cluster is read back only if each of its rows has all its factors.
impl TryFrom<ClusterWire> for Cluster {
    type Error = String;

    fn try_from(wire: ClusterWire) -> Result<Self, Self::Error> {
        let rows = wire.rows.len();
        if [wire.norms.len(), wire.aligns.len(), wire.alongs.len()] != [rows; 3] {
            return Err(format!("a cluster of {rows} rows without factors for each"));
        }
        let words = wire.codes.len().checked_div(rows).unwrap_or(0);
        if words * rows != wire.codes.len() {
            return Err(format!(
                "a cluster of {rows} rows with {} code words, not whole codes",
                wire.codes.len()
            ));
        }
        let factors = wire
            .norms
            .into_iter()
            .zip(wire.aligns)
            .zip(wire.alongs)
            .map(|((norm, align), along)| Factor { norm, align, along })
            .collect();
        Ok(Self {
            blocks: Blocks::new(&wire.codes, words),
            rows: wire.rows,
            factors,
        })
    }
}

/// A query made ready for one cluster: its difference from the centroid,
/// quantized to [`QUERY_BITS`] bit planes, with what the estimate needs.
struct Probe {
    /// The levels bit by bit, a plane a bit, as a code was first counted
    /// against them: what the tests hold the tables to.
    #[cfg(test)]
    planes: Vec<u64>,
    #[cfg(test)]
    words: usize,
    lower: f32,
    delta: f32,
    sum: f32,
    norm_squared: f32,
    centroid_dot: f32,
    scale: f32,
}

/// A residual's level from its distance above the lowest in steps, `x`:
/// `x.round().clamp(0.0, 15.0)` as an integer, without a call to round
/// where the machine has no instruction for it. `x` is never below zero,
/// as the lowest is subtracted; for such an `x` rounding half away from
/// zero is its whole part, plus one if what is left is a half or more,
/// and both are exact in `f32`. Not a number gives 0 and infinity 15, as
/// before.
#[inline(always)]
fn level_of(x: f32) -> u8 {
    let whole = x as u32;
    let up = u32::from(x - whole as f32 >= 0.5);
    whole.saturating_add(up).min((1 << QUERY_BITS) - 1) as u8
}

/// Readying a query for a cluster: its difference from the centroid, the
/// lowest and the step between levels, and each dimension's level, in
/// each way this machine can run it, every way giving the portable way's
/// result to the last bit.
mod readying {
    use super::{level_of, Readying, QUERY_BITS};

    /// Fill `space` with the residual of `query` from `centroid` and its
    /// levels; give the lowest residual and the step between levels.
    pub(super) type Ready = fn(&[f32], &[f32], &mut Readying) -> (f32, f32);

    /// The portable way, which every other is held to.
    pub(super) fn portably(query: &[f32], centroid: &[f32], space: &mut Readying) -> (f32, f32) {
        space.residual.clear();
        space
            .residual
            .extend(query.iter().zip(centroid).map(|(q, c)| q - c));
        let residual = &space.residual;
        let (mut lower, mut upper) = (f32::INFINITY, f32::NEG_INFINITY);
        for value in residual {
            lower = lower.min(*value);
            upper = upper.max(*value);
        }
        levelled(space, lower, upper)
    }

    /// The step between levels from `lower` and `upper`, and the levels.
    fn levelled(space: &mut Readying, lower: f32, upper: f32) -> (f32, f32) {
        let levels = ((1u32 << QUERY_BITS) - 1) as f32;
        let delta = (upper - lower) / levels;
        debug_assert_eq!(
            space.residual.len() % 64,
            0,
            "a rotation's width is whole words"
        );
        space.levels.clear();
        space.levels.resize(space.residual.len(), 0);
        if delta > 0.0 {
            for (level, value) in space.levels.iter_mut().zip(&space.residual) {
                *level = level_of((value - lower) / delta);
            }
        }
        (lower, delta)
    }

    /// Every way this machine can run, by name, the portable first.
    pub(super) fn ways_here() -> Vec<(&'static str, Ready)> {
        #[allow(unused_mut)]
        let mut ways: Vec<(&'static str, Ready)> = vec![("portable", portably)];
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("avx2") {
            // SAFETY: handed out only where the CPU has just said it has
            // AVX2, which is all it asks.
            ways.push(("avx2", |query, centroid, space| unsafe {
                avx2::ready(query, centroid, space)
            }));
        }
        ways
    }

    /// The way chosen for this machine: the widest. Decided once a
    /// process.
    pub(super) fn chosen() -> Ready {
        static CHOSEN: std::sync::OnceLock<Ready> = std::sync::OnceLock::new();
        *CHOSEN.get_or_init(|| {
            ways_here()
                .last()
                .expect("the portable way is always here")
                .1
        })
    }

    /// In AVX2: the residual and its bounds eight dimensions at a time,
    /// and the levels so too. The bounds are taken this way only where
    /// they are the portable way's beyond doubt: with no residual not a
    /// number, and neither bound a zero, whose sign the two ways might
    /// tell apart; else the portable way is used whole.
    #[cfg(target_arch = "x86_64")]
    mod avx2 {
        use std::arch::x86_64::*;

        use super::{portably, Readying, QUERY_BITS};

        #[target_feature(enable = "avx2")]
        pub(super) fn ready(query: &[f32], centroid: &[f32], space: &mut Readying) -> (f32, f32) {
            let width = query.len().min(centroid.len());
            if !width.is_multiple_of(8) {
                return portably(query, centroid, space);
            }
            space.residual.clear();
            space.residual.resize(width, 0.0);
            let (mut low, mut high) = (
                _mm256_set1_ps(f32::INFINITY),
                _mm256_set1_ps(f32::NEG_INFINITY),
            );
            let mut odd = _mm256_setzero_ps();
            let out = space.residual.as_mut_ptr();
            for at in (0..width).step_by(8) {
                // SAFETY: `at + 8 <= width`, which no slice here is
                // shorter than; nothing asks alignment.
                let residual = unsafe {
                    let residual = _mm256_sub_ps(
                        _mm256_loadu_ps(query.as_ptr().add(at)),
                        _mm256_loadu_ps(centroid.as_ptr().add(at)),
                    );
                    _mm256_storeu_ps(out.add(at), residual);
                    residual
                };
                low = _mm256_min_ps(low, residual);
                high = _mm256_max_ps(high, residual);
                odd = _mm256_or_ps(odd, _mm256_cmp_ps::<_CMP_UNORD_Q>(residual, residual));
            }
            let (mut lows, mut highs) = ([0.0f32; 8], [0.0f32; 8]);
            // SAFETY: each holds eight values.
            unsafe {
                _mm256_storeu_ps(lows.as_mut_ptr(), low);
                _mm256_storeu_ps(highs.as_mut_ptr(), high);
            }
            let lower = lows.iter().fold(f32::INFINITY, |a, b| a.min(*b));
            let upper = highs.iter().fold(f32::NEG_INFINITY, |a, b| a.max(*b));
            if _mm256_movemask_ps(odd) != 0 || lower == 0.0 || upper == 0.0 {
                return portably(query, centroid, space);
            }
            let levels = ((1u32 << QUERY_BITS) - 1) as f32;
            let delta = (upper - lower) / levels;
            space.levels.clear();
            space.levels.resize(width, 0);
            if delta > 0.0 {
                let (lowest, step) = (_mm256_set1_ps(lower), _mm256_set1_ps(delta));
                let (half, most) = (_mm256_set1_ps(0.5), _mm256_set1_epi32(levels as i32));
                let one = _mm256_set1_epi32(1);
                let mut got = [0i32; 8];
                for at in (0..width).step_by(8) {
                    // SAFETY: `at + 8 <= width`, the residual's length.
                    let value = unsafe { _mm256_loadu_ps(space.residual.as_ptr().add(at)) };
                    // As `level_of`: the whole part, plus one for a half or
                    // more, at most the top level. `x` is never below zero.
                    // It can pass the top level: with a subnormal step,
                    // rounded, up to about 22, which the clamp below takes
                    // back to 15, as `level_of`'s does. An infinite residual
                    // makes `x` not a number, which converts to `i32::MIN`,
                    // is clamped and cast to 0, as `level_of` gives 0. The
                    // conversion truncates whatever the rounding mode
                    // (MXCSR) is set to, as `as u32` does, so no setting of
                    // it can change a level.
                    let x = _mm256_div_ps(_mm256_sub_ps(value, lowest), step);
                    let whole = _mm256_cvttps_epi32(x);
                    let up = _mm256_cmp_ps::<_CMP_GE_OQ>(
                        _mm256_sub_ps(x, _mm256_cvtepi32_ps(whole)),
                        half,
                    );
                    let level = _mm256_min_epi32(
                        _mm256_add_epi32(whole, _mm256_and_si256(_mm256_castps_si256(up), one)),
                        most,
                    );
                    // SAFETY: `got` holds eight values.
                    unsafe { _mm256_storeu_si256(got.as_mut_ptr().cast(), level) };
                    for (into, level) in space.levels[at..at + 8].iter_mut().zip(got) {
                        *into = level as u8;
                    }
                }
            }
            (lower, delta)
        }
    }
}

/// The levels bit by bit, a plane a bit, `words` words a plane: as a code
/// was first counted against the query.
#[cfg(test)]
fn planes_of(levels: &[u8], words: usize) -> Vec<u64> {
    let mut planes = vec![0u64; words * QUERY_BITS as usize];
    for (word, chunk) in levels.as_chunks::<64>().0.iter().enumerate() {
        let mut bits = [0u64; QUERY_BITS as usize];
        for (at, level) in chunk.iter().enumerate() {
            let level = u64::from(*level);
            for (bit, plane) in bits.iter_mut().enumerate() {
                *plane |= (level >> bit & 1) << at;
            }
        }
        for (bit, plane) in bits.into_iter().enumerate() {
            planes[bit * words + word] = plane;
        }
    }
    planes
}

/// What readying the query for one cluster after another reuses.
#[derive(Default)]
struct Readying {
    residual: Vec<f32>,
    levels: Vec<u8>,
}

impl Probe {
    #[cfg(test)]
    fn new(query: &[f32], centroid: &[f32]) -> Self {
        Self::readied(query, centroid, &mut Readying::default())
    }

    /// The query readied for the cluster whose centroid is `centroid`: each
    /// dimension's level into `space.levels`, where a scan of blocks makes
    /// its tables from them.
    fn readied(query: &[f32], centroid: &[f32], space: &mut Readying) -> Self {
        let (lower, delta) = (readying::chosen())(query, centroid, space);
        let residual = &space.residual;
        #[cfg(test)]
        let (planes, words) = (
            planes_of(&space.levels, residual.len() / 64),
            residual.len() / 64,
        );
        Self {
            #[cfg(test)]
            planes,
            #[cfg(test)]
            words,
            lower,
            delta,
            sum: residual.iter().sum(),
            norm_squared: dot(residual, residual),
            centroid_dot: dot(query, centroid),
            scale: 1.0 / (residual.len() as f32).sqrt(),
        }
    }

    /// The inner product of the direction a code stands for with the
    /// query's difference from the centroid.
    #[cfg(test)]
    fn inner(&self, code: &[u64], factor: &Factor) -> f32 {
        let (ones, weighted) = counted_in_one_pass(code, &self.planes, self.words);
        self.inner_of(ones, weighted, factor)
    }

    /// As [`Self::inner`], from a code's counts: its set bits, and the sum
    /// of the query's levels over them.
    #[inline(always)]
    fn inner_of(&self, ones: u32, weighted: u32, factor: &Factor) -> f32 {
        let set = self.lower * ones as f32 + self.delta * weighted as f32;
        (2.0 * set - self.sum) * self.scale / factor.align
    }

    #[cfg(test)]
    fn distance(&self, metric: Distance, code: &[u64], factor: &Factor) -> f32 {
        let (ones, weighted) = counted_in_one_pass(code, &self.planes, self.words);
        self.distance_of(metric, ones, weighted, factor)
    }

    /// As [`Self::distance`], from a code's counts.
    #[inline(always)]
    fn distance_of(&self, metric: Distance, ones: u32, weighted: u32, factor: &Factor) -> f32 {
        let inner = self.inner_of(ones, weighted, factor);
        match metric {
            Distance::L2 => {
                factor.norm * factor.norm + self.norm_squared - 2.0 * factor.norm * inner
            }
            Distance::Dot | Distance::Cosine => {
                -(self.centroid_dot + factor.norm * (inner + factor.along))
            }
        }
    }
}

const _: () = assert!(QUERY_BITS == 4, "the scan counts four planes");

/// Every count of a code in one pass over its words: its set bits, and
/// its bits set in each of the query's planes weighted by the plane's
/// place, `(ones, weighted)`. How codes were counted before they were laid
/// out in blocks, and what the tests hold the tables to; the scan itself
/// no longer counts this way, so the popcount dispatch step E chose it by
/// is gone.
#[inline(always)]
#[cfg(test)]
fn counted_in_one_pass(code: &[u64], planes: &[u64], words: usize) -> (u32, u32) {
    let code = &code[..words];
    let (p0, rest) = planes.split_at(words);
    let (p1, rest) = rest.split_at(words);
    let (p2, p3) = rest.split_at(words);
    let p3 = &p3[..words];
    let (mut ones, mut w0, mut w1, mut w2, mut w3) = (0u32, 0u32, 0u32, 0u32, 0u32);
    for i in 0..words {
        let c = code[i];
        ones += c.count_ones();
        w0 += (c & p0[i]).count_ones();
        w1 += (c & p1[i]).count_ones();
        w2 += (c & p2[i]).count_ones();
        w3 += (c & p3[i]).count_ones();
    }
    (ones, w0 + (w1 << 1) + (w2 << 2) + (w3 << 3))
}

#[derive(PartialEq)]
struct Candidate {
    distance: f32,
    row: u32,
}

impl Eq for Candidate {}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.distance
            .total_cmp(&other.distance)
            .then(self.row.cmp(&other.row))
    }
}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// The `count` nearest candidates offered, farthest on top, and those
/// offered as far as the farthest of them that did not fit: which of the
/// candidates at that distance are kept is for `ties` to say.
struct Nearest<'a> {
    count: usize,
    heap: BinaryHeap<Candidate>,
    /// Never more than twice `count`: past that, only the first `count` by
    /// `ties` can be kept, and the rest are let go.
    tied: Vec<u32>,
    ties: Ties<'a>,
}

impl<'a> Nearest<'a> {
    fn new(count: usize, ties: Ties<'a>) -> Self {
        Self {
            count,
            heap: BinaryHeap::with_capacity(count + 1),
            tied: Vec::new(),
            ties,
        }
    }

    fn tie(&mut self, row: u32) {
        self.tied.push(row);
        if self.tied.len() > 2 * self.count {
            self.tied
                .select_nth_unstable_by(self.count, |a, b| (self.ties)(*a, *b));
            self.tied.truncate(self.count);
        }
    }

    fn offer(&mut self, distance: f32, row: u32) {
        let distance = or_farthest(distance);
        if self.heap.len() < self.count {
            self.heap.push(Candidate { distance, row });
            return;
        }
        // Most rows of a long scan are farther than the farthest kept:
        // turned away on a look, without taking the heap's top to change.
        if self
            .heap
            .peek()
            .is_some_and(|worst| distance.total_cmp(&worst.distance).is_gt())
        {
            return;
        }
        let Some(mut worst) = self.heap.peek_mut() else {
            return;
        };
        match distance.total_cmp(&worst.distance) {
            Ordering::Greater => {}
            Ordering::Equal => {
                drop(worst);
                self.tie(row);
            }
            Ordering::Less => {
                let out = std::mem::replace(&mut *worst, Candidate { distance, row });
                drop(worst);
                match self.heap.peek().map(|worst| worst.distance) {
                    Some(worst) if worst.total_cmp(&out.distance).is_eq() => self.tie(out.row),
                    _ => self.tied.clear(),
                }
            }
        }
    }

    fn is_full(&self) -> bool {
        self.heap.len() >= self.count
    }

    /// Whether [`Self::offer`] would turn `distance` away at a look: the
    /// shortlist full and `distance` farther than the farthest kept. A long
    /// scan asks this of most rows, inline, before offering any.
    #[inline(always)]
    fn turns_away(&self, distance: f32) -> bool {
        let distance = or_farthest(distance);
        self.heap.len() >= self.count
            && self
                .heap
                .peek()
                .is_some_and(|worst| distance.total_cmp(&worst.distance).is_gt())
    }

    /// The nearest `count`, those as far as the farthest of them taken in
    /// `ties` order.
    fn estimates(self) -> Vec<(f32, u32)> {
        let Self {
            count,
            heap,
            tied,
            ties,
        } = self;
        let farthest = heap.peek().map(|worst| worst.distance);
        let mut estimates: Vec<(f32, u32)> = heap
            .into_iter()
            .map(|candidate| (candidate.distance, candidate.row))
            .collect();
        estimates.extend(
            farthest
                .into_iter()
                .flat_map(|distance| tied.iter().map(move |row| (distance, *row))),
        );
        nearest(&mut estimates, count, |a, b| ties(*a, *b));
        estimates
    }
}

/// Where a curve is worked out: on the tuning pool, in turn, for a build
/// that may be stopped, or on the passes' pool for a rows pass.
#[derive(Clone, Copy)]
enum Tuned<'a> {
    Building(&'a Stop),
    Passing,
}

fn clusters_for(count: usize) -> usize {
    ((count as f64).sqrt() as usize).clamp(1, MOST_CLUSTERS.min(count))
}

/// Which of `centroids` (laid out `width` values each) is nearest `vector`
/// by Euclidean distance.
fn nearest_centroid(centroids: &[f32], width: usize, vector: &[f32]) -> usize {
    centroids
        .chunks_exact(width)
        .map(|centroid| squared_l2(centroid, vector))
        .enumerate()
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .map_or(0, |(index, _)| index)
}

/// Lloyd's k-means over `training`, seeded with `k` of them spread evenly
/// through the sample, which is in row order.
/// Asks `stop` at each iteration, and as each row of the sample is
/// assigned: one iteration at a million rows is seconds on a small box.
fn kmeans(
    training: &[Vec<f32>],
    k: usize,
    width: usize,
    random: &mut Random,
    stop: &Stop,
    on: impl Passes,
) -> Result<Vec<f32>, Stopped> {
    let mut centroids: Vec<f32> = training
        .iter()
        .step_by(training.len() / k)
        .take(k)
        .flat_map(|vector| vector.iter().copied())
        .collect();
    let mut assigned = vec![usize::MAX; training.len()];
    for _ in 0..ITERATIONS {
        stop.check(Stage::Clustering)?;
        let next: Vec<usize> = on.pass("clustering", || {
            training
                .par_iter()
                .map(|vector| match stop.check(Stage::Clustering) {
                    Ok(()) => nearest_centroid(&centroids, width, vector),
                    Err(Stopped) => 0,
                })
                .collect()
        });
        stop.passed()?;
        if next == assigned {
            break;
        }
        assigned = next;
        let mut sums = vec![0.0f32; k * width];
        let mut counts = vec![0usize; k];
        for (vector, cluster) in training.iter().zip(&assigned) {
            counts[*cluster] += 1;
            sums[cluster * width..][..width]
                .iter_mut()
                .zip(vector)
                .for_each(|(sum, value)| *sum += value);
        }
        for (cluster, count) in counts.iter().enumerate() {
            let centroid = &mut centroids[cluster * width..][..width];
            match count {
                0 => centroid.copy_from_slice(&training[random.below(training.len())]),
                _ => centroid
                    .iter_mut()
                    .zip(&sums[cluster * width..][..width])
                    .for_each(|(c, sum)| *c = sum / *count as f32),
            }
        }
    }
    Ok(centroids)
}

impl ClusteredIndex {
    /// Index `vectors`, which must be in ascending row order and all of one
    /// length, for search under `metric`. Returns `None` when there is
    /// nothing to index. Building clusters the vectors, codes each, and
    /// settles how many clusters a query scans; it takes a while for many
    /// vectors and is meant for a background thread.
    pub fn build(metric: Distance, vectors: &[(u32, &[f32])]) -> Option<Self> {
        match Self::build_stopping(metric, vectors, &Stop::new()) {
            Ok(index) => index,
            Err(Stopped) => unreachable!("a build without a stop is never stopped"),
        }
    }

    /// As [`Self::build`], giving up with [`Stopped`] once `stop` is
    /// stopped: asked as each row is sampled, clustered and coded, at each
    /// clustering iteration, while the build waits its turn to tune, and at
    /// each block of rows tuning goes through.
    pub fn build_stopping(
        metric: Distance,
        vectors: &[(u32, &[f32])],
        stop: &Stop,
    ) -> Result<Option<Self>, Stopped> {
        Self::build_stopping_on(metric, vectors, stop, CallersPool)
    }

    /// As [`Self::build_stopping`], each parallel pass where `on` says:
    /// sampling, each iteration of clustering, and coding. The rest, the
    /// serial work between them and the turn to tune, stays on the calling
    /// thread, which must be on no pool that builds: see [`crate::pool::tune`].
    pub fn build_stopping_on(
        metric: Distance,
        vectors: &[(u32, &[f32])],
        stop: &Stop,
        on: impl Passes,
    ) -> Result<Option<Self>, Stopped> {
        let Some(dimensions) = vectors.first().map(|(_, vector)| vector.len()) else {
            return Ok(None);
        };
        debug_assert!(vectors.windows(2).all(|pair| pair[0].0 < pair[1].0));
        debug_assert!(vectors.iter().all(|(_, vector)| vector.len() == dimensions));
        // Clusters, and how many a query scans, are drawn from the rows that
        // can be measured alone; any other, stored before lengths were
        // limited, would drag them far away. The rows that can are all the
        // index is shaped by, so it comes out the same with or without the
        // others.
        let measured: Vec<(u32, &[f32])> = vectors
            .iter()
            .copied()
            .filter(|(_, vector)| measurable(metric, vector))
            .collect();
        let mut random = Random(measured.len() as u64 ^ ((dimensions as u64) << 32));
        let rotation = Rotation::new(dimensions, random.next());
        let width = rotation.width;
        let rotated = |vector: &[f32]| rotation.apply(&normalised(metric, vector));

        let k = clusters_for(measured.len().max(1));
        let sample = random.sample(measured.len(), k * TRAINING_PER_CLUSTER);
        let training: Vec<Vec<f32>> = on.pass("sampling", || {
            sample
                .into_par_iter()
                .map(|at| match stop.check(Stage::Sampling) {
                    Ok(()) => rotated(measured[at].1),
                    Err(Stopped) => Vec::new(),
                })
                .collect()
        });
        stop.passed()?;
        let centroids = match training.is_empty() {
            true => vec![0.0; k * width],
            false => kmeans(&training, k, width, &mut random, stop, on)?,
        };

        let scale = 1.0 / (width as f32).sqrt();
        let coded: Vec<(usize, Vec<u64>, Factor)> = on.pass("coding", || {
            vectors
                .par_iter()
                .map(|(_, vector)| {
                    // Given up: nothing is made of the rows left, and the build
                    // gives up once the pass is through them.
                    if stop.check(Stage::Coding).is_err() {
                        return (0, Vec::new(), Factor::UNMEASURED);
                    }
                    // Defence in depth: its length, worked out again from its
                    // factors, would set such a row apart even if it were coded.
                    if !measurable(metric, vector) {
                        return (0, vec![0; width / 64], Factor::UNMEASURED);
                    }
                    let rotated = rotated(vector);
                    let cluster = nearest_centroid(&centroids, width, &rotated);
                    let centroid = &centroids[cluster * width..][..width];
                    let residual: Vec<f32> =
                        rotated.iter().zip(centroid).map(|(v, c)| v - c).collect();
                    let norm = dot(&residual, &residual).sqrt();
                    let code: Vec<u64> = residual
                        .as_chunks::<64>()
                        .0
                        .iter()
                        .map(|values| {
                            values.iter().enumerate().fold(0u64, |word, (bit, value)| {
                                word | (u64::from(*value > 0.0) << bit)
                            })
                        })
                        .collect();
                    let factor = match norm > 0.0 {
                        true => Factor {
                            norm,
                            align: residual.iter().map(|value| value.abs()).sum::<f32>() * scale
                                / norm,
                            along: dot(&residual, centroid) / norm,
                        },
                        false => Factor {
                            norm: 0.0,
                            align: 1.0,
                            along: 0.0,
                        },
                    };
                    (cluster, code, factor)
                })
                .collect()
        });
        stop.passed()?;

        let mut members: Vec<(Vec<u32>, Vec<u64>, Vec<Factor>)> =
            (0..k).map(|_| Default::default()).collect();
        let mut at = Vec::with_capacity(vectors.len());
        for ((row, _), (cluster, code, factor)) in vectors.iter().zip(coded) {
            let (rows, codes, factors) = &mut members[cluster];
            at.push((cluster as u32, rows.len() as u32));
            rows.push(*row);
            codes.extend(code);
            factors.push(factor);
        }
        let clusters: Vec<Cluster> = members
            .into_iter()
            .map(|(rows, codes, factors)| Cluster {
                rows,
                blocks: Blocks::new(&codes, width / 64),
                factors,
            })
            .collect();
        let rows: Vec<u32> = vectors.iter().map(|(row, _)| *row).collect();
        let mut index = Self {
            metric,
            dimensions,
            unmeasured: unmeasured(&clusters, &centroids, width),
            rotation,
            centroids,
            clusters,
            places: Places::of(&rows),
            rows,
            at,
            probes: 1,
            curve: None,
        };
        index.curve = index.curve_of_measured(&measured, Tuned::Building(stop))?;
        // Every cluster a sample's nearest rows lay in, as the curve says;
        // also what a node that knows nothing of curves scans.
        index.probes = index.curve.as_ref().map_or(1, Curve::probes);
        Ok(Some(index))
    }

    /// How many clusters a query scans.
    pub fn probes(&self) -> usize {
        self.probes
    }

    /// Whether this is an index of just these vectors' rows, of their
    /// dimensions, measured by `metric`, or else in what it is not: what
    /// one read back from a file must be before it is trusted with them.
    /// An index of other rows would name rows that are not there, and one
    /// of other dimensions or another metric would answer nothing, or
    /// wrongly.
    pub fn fit(&self, metric: Distance, vectors: &[(u32, &[f32])]) -> Result<(), Unfit> {
        let dimensions = vectors.first().map(|(_, vector)| vector.len());
        if self.metric != metric {
            Err(Unfit::Metric)
        } else if dimensions.is_some_and(|dimensions| dimensions != self.dimensions) {
            Err(Unfit::Dimensions)
        } else if !self.rows.iter().eq(vectors.iter().map(|(row, _)| row)) {
            Err(Unfit::Rows)
        } else {
            Ok(())
        }
    }

    /// How many clusters the rows are grouped in.
    pub fn clusters(&self) -> usize {
        self.clusters.len()
    }

    /// The curve of the rows the index was tuned on when it was built:
    /// none for an index read back from a file, whose curve the segment
    /// keeps.
    pub fn rows_curve(&self) -> Option<Curve> {
        self.curve.clone()
    }

    /// The curve of the rows of `vectors`, as the build of an index of
    /// them makes it: for an index read back from its file, whose curve is
    /// not in it, from the vectors it indexes, in ascending row order. The
    /// same rows give the same curve, whenever it is made.
    pub fn curve_of_rows(&self, vectors: &[(u32, &[f32])]) -> Option<Curve> {
        let measured: Vec<(u32, &[f32])> = vectors
            .iter()
            .copied()
            .filter(|(_, vector)| measurable(self.metric, vector))
            .collect();
        match self.curve_of_measured(&measured, Tuned::Passing) {
            Ok(curve) => curve,
            Err(Stopped) => unreachable!("a rows pass has no stop"),
        }
    }

    /// As [`Self::curve_of_rows`], of rows already found measurable: its
    /// samples drawn by a generator of their own, seeded by how many rows
    /// there are and their dimensions alone, and worked out on the tuning
    /// pool, in turn, for a build, or the passes' pool for a rows pass.
    fn curve_of_measured(
        &self,
        measured: &[(u32, &[f32])],
        tuned: Tuned<'_>,
    ) -> Result<Option<Curve>, Stopped> {
        let mut random = Random(
            (measured.len() as u64 ^ ((self.dimensions as u64) << 32)) ^ 0x7465_6e65_645f_7631,
        );
        let samples = random.sample(measured.len(), TUNING_QUERIES);
        let ranks = match tuned {
            Tuned::Building(stop) => {
                crate::pool::tune(stop, || self.ranks_on_this_pool(measured, &samples, stop))??
            }
            Tuned::Passing => crate::pool::passes()
                .install(|| self.ranks_on_this_pool(measured, &samples, &Stop::new()))?,
        };
        Ok(Curve::of(
            Source::Rows,
            samples.len() as u32,
            self.clusters.len() as u32,
            ranks,
        ))
    }

    /// Each of `samples`' nearest [`TUNING_NEIGHBOURS`] of `vectors`, the
    /// sample itself left out, ties in row order: in one pass over the
    /// rows for all samples at once, block by block on the rayon pool, so
    /// that the rows are read once however many samples there are.
    /// `stop` is asked at each block.
    fn nearest_of_samples(
        &self,
        vectors: &[(u32, &[f32])],
        samples: &[usize],
        stop: &Stop,
    ) -> Result<Vec<Vec<u32>>, Stopped> {
        let asked: Vec<(u32, Scorer<'_>)> = samples
            .iter()
            .map(|at| (vectors[*at].0, Scorer::new(self.metric, vectors[*at].1)))
            .collect();
        let shortlists = |block: &[(u32, &[f32])]| -> Vec<Vec<(f32, u32)>> {
            let mut nearest: Vec<Nearest<'_>> = asked
                .iter()
                .map(|_| Nearest::new(TUNING_NEIGHBOURS, &in_row_order))
                .collect();
            for (row, vector) in block {
                for ((sample, scorer), nearest) in asked.iter().zip(&mut nearest) {
                    if row != sample {
                        let distance = scorer.distance(vector);
                        if !nearest.turns_away(distance) {
                            nearest.offer(distance, *row);
                        }
                    }
                }
            }
            nearest.into_iter().map(Nearest::estimates).collect()
        };
        let merged = vectors
            .par_chunks(TUNING_BLOCK)
            .map(|block| {
                stop.check(Stage::Tuning)?;
                Ok(shortlists(block))
            })
            .try_reduce(
                || vec![Vec::new(); asked.len()],
                |a, b| {
                    Ok(a.into_iter()
                        .zip(b)
                        .map(|(a, b)| {
                            let mut nearest = Nearest::new(TUNING_NEIGHBOURS, &in_row_order);
                            for (distance, row) in a.into_iter().chain(b) {
                                nearest.offer(distance, row);
                            }
                            nearest.estimates()
                        })
                        .collect())
                },
            )?;
        Ok(merged
            .into_iter()
            .map(|mut found| {
                found.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
                found.truncate(TUNING_NEIGHBOURS);
                found.into_iter().map(|(_, row)| row).collect()
            })
            .collect())
    }

    /// The rank, in each sample's order of clusters, of the cluster each of
    /// its nearest rows lies in: worked out on `pool`, the tuning pool or
    /// the passes', each one thread of its own ([`crate::pool`]).
    #[cfg(test)]
    fn sample_ranks(
        &self,
        vectors: &[(u32, &[f32])],
        samples: &[usize],
        pool: &rayon::ThreadPool,
    ) -> Vec<u32> {
        match pool.install(|| self.ranks_on_this_pool(vectors, samples, &Stop::new())) {
            Ok(ranks) => ranks,
            Err(Stopped) => unreachable!("never stopped"),
        }
    }

    /// As [`Self::sample_ranks`], on whatever pool the caller is on,
    /// asking `stop` at each block of rows and each sample.
    fn ranks_on_this_pool(
        &self,
        vectors: &[(u32, &[f32])],
        samples: &[usize],
        stop: &Stop,
    ) -> Result<Vec<u32>, Stopped> {
        let nearest = self.nearest_of_samples(vectors, samples, stop)?;
        let ranks = samples
            .par_iter()
            .zip(nearest)
            .flat_map_iter(|(at, rows)| {
                if stop.check(Stage::Ranking).is_err() {
                    return Vec::new();
                }
                let mut rank = vec![0u32; self.clusters.len()];
                for (place, (_, cluster)) in self
                    .order(&self.prepared(vectors[*at].1))
                    .into_iter()
                    .enumerate()
                {
                    rank[cluster] = place as u32;
                }
                rows.into_iter()
                    .filter_map(|row| self.position(row))
                    .map(|position| rank[self.at[position].0 as usize])
                    .collect::<Vec<_>>()
            })
            .collect();
        stop.passed()?;
        Ok(ranks)
    }

    fn prepared(&self, query: &[f32]) -> Vec<f32> {
        self.rotation.apply(&normalised(self.metric, query))
    }

    /// The clusters nearest the prepared query, nearest first.
    fn order(&self, query: &[f32]) -> Vec<(f32, usize)> {
        let mut order: Vec<(f32, usize)> = self
            .centroids
            .chunks_exact(self.rotation.width)
            .enumerate()
            .map(|(cluster, centroid)| {
                // As rows were assigned to clusters: by how far the
                // centroid is, not by how aligned, so that a cluster whose
                // members lie in several directions, and so whose centroid
                // is short, is not passed over. Only for dot products,
                // where length is the point, is alignment the measure.
                let distance = match self.metric {
                    Distance::L2 | Distance::Cosine => squared_l2(query, centroid),
                    Distance::Dot => -dot(query, centroid),
                };
                (distance, cluster)
            })
            .collect();
        order.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        order
    }

    fn position(&self, row: u32) -> Option<usize> {
        match &self.places {
            Places::Table { first, places } => {
                let place = *places.get(row.checked_sub(*first)? as usize)?;
                (place != NOWHERE).then_some(place as usize)
            }
            Places::Search => self.rows.binary_search(&row).ok(),
        }
    }

    /// About how many bytes the index takes in memory: its codes and
    /// their counts, the factors, the rows and their places, the centroids
    /// and the rows it has no estimate for.
    pub fn resident(&self) -> usize {
        use std::mem::size_of;
        let clusters: usize = self
            .clusters
            .iter()
            .map(|cluster| {
                cluster.rows.capacity() * size_of::<u32>()
                    + cluster.blocks.resident()
                    + cluster.factors.capacity() * size_of::<Factor>()
            })
            .sum();
        clusters
            + self.rows.capacity() * size_of::<u32>()
            + self.at.capacity() * size_of::<(u32, u32)>()
            + self.places.resident()
            + self.centroids.capacity() * size_of::<f32>()
            + self.unmeasured.capacity() * size_of::<u32>()
    }

    fn centroid(&self, cluster: usize) -> &[f32] {
        &self.centroids[cluster * self.rotation.width..][..self.rotation.width]
    }
}

impl VectorIndex for ClusteredIndex {
    fn len(&self) -> usize {
        self.rows.len()
    }

    fn unmeasured(&self, only: Option<&RoaringBitmap>, skipped: &[bool]) -> Vec<u32> {
        self.unmeasured_skipping(only, Skipped::Bytes(skipped))
    }

    /// Each estimate is a distance under the index's metric, comparable
    /// with the estimates of other clustered indexes of vectors measured
    /// the same way.
    fn estimates(
        &self,
        query: &[f32],
        count: usize,
        only: Option<&RoaringBitmap>,
        skipped: &[bool],
        ties: Ties<'_>,
    ) -> Vec<(f32, u32)> {
        let probing = Probing {
            probes: self.probes,
            parts: 1,
        };
        self.estimates_split(query, count, only, skipped, ties, probing)
    }
}

impl ClusteredIndex {
    /// As [`VectorIndex::estimates`], scanning at least `probes` clusters
    /// rather than the count the index was built with (a segment's probe
    /// curve says how many: see [`crate::curve`]), the scan split into up
    /// to `parts` runs on the rayon pool: the same nearest `count`,
    /// whatever `parts` is, as [`Self::scanned`] says.
    pub fn estimates_split(
        &self,
        query: &[f32],
        count: usize,
        only: Option<&RoaringBitmap>,
        skipped: &[bool],
        ties: Ties<'_>,
        probing: Probing,
    ) -> Vec<(f32, u32)> {
        self.estimates_marked(query, count, only, Skipped::Bytes(skipped), ties, probing)
    }

    /// As [`VectorIndex::unmeasured`], the rows skipped given as either kind
    /// of [`Skipped`].
    pub fn unmeasured_skipping(
        &self,
        only: Option<&RoaringBitmap>,
        skipped: Skipped<'_>,
    ) -> Vec<u32> {
        allowed(&self.unmeasured, only, skipped)
    }

    /// As [`Self::estimates_split`], the rows skipped given as either kind
    /// of [`Skipped`]: a scan of the clusters reads bits a word at a time,
    /// where a byte a row read at random across the rows costs it dearly
    /// (x86 profile).
    pub fn estimates_marked(
        &self,
        query: &[f32],
        count: usize,
        only: Option<&RoaringBitmap>,
        skipped: Skipped<'_>,
        ties: Ties<'_>,
        probing: Probing,
    ) -> Vec<(f32, u32)> {
        let Probing { probes, parts } = probing;
        if count == 0 || query.len() != self.dimensions {
            return Vec::new();
        }
        // A row with no estimate is never offered: the caller scores it.
        let kept = |row: u32| !skipped.holds(row) && self.unmeasured.binary_search(&row).is_err();
        let mut nearest = Nearest::new(count, ties);
        // A query as far from every row is estimated alike for each, in
        // whatever cluster, and the caller's order decides.
        if as_far_from_every_vector(self.metric, query) {
            let mut offer = |row: u32| nearest.offer(0.0, row);
            match only {
                Some(only) => only
                    .iter()
                    .filter(|row| kept(*row) && self.position(*row).is_some())
                    .for_each(&mut offer),
                None => self
                    .rows
                    .iter()
                    .copied()
                    .filter(|row| kept(*row))
                    .for_each(&mut offer),
            }
            return nearest.estimates();
        }
        let query = self.prepared(query);
        let probes = probes.clamp(1, self.clusters.len());
        let per_probe = self.rows.len().div_ceil(self.clusters.len()) * probes;
        match only {
            // Fewer rows allowed than a scan would visit: visit just those.
            Some(only) if (only.len() as usize) <= per_probe => {
                self.visited(&query, count, only, skipped, ties)
            }
            _ => self.scanned(
                &query,
                count,
                only,
                skipped,
                ties,
                Probing { probes, parts },
            ),
        }
    }

    /// Whether `row` may be offered: not skipped, and with an estimate.
    fn kept(&self, row: u32, skipped: Skipped<'_>) -> bool {
        !skipped.holds(row) && self.unmeasured.binary_search(&row).is_err()
    }

    /// The `count` nearest of the rows `only` allows, estimated a cluster
    /// at a time: each cluster met readied once, and each block holding
    /// an allowed row weighed whole, as a scan weighs it, reading its
    /// bytes in order rather than each row's across the block. `query` is
    /// prepared. The rows are offered by cluster rather than in row order,
    /// so the nearest `count` are the same and only offers' order differs.
    fn visited(
        &self,
        query: &[f32],
        count: usize,
        only: &RoaringBitmap,
        skipped: Skipped<'_>,
        ties: Ties<'_>,
    ) -> Vec<(f32, u32)> {
        let mut nearest = Nearest::new(count, ties);
        // The allowed rows' places, sorted by cluster by counting, each
        // cluster's kept in the order they were met.
        let mut met: Vec<(u32, u32, u32)> = Vec::new();
        let mut starts = vec![0usize; self.clusters.len() + 1];
        for row in only.iter().filter(|row| self.kept(*row, skipped)) {
            let Some(position) = self.position(row) else {
                continue;
            };
            let (cluster, index) = self.at[position];
            starts[cluster as usize + 1] += 1;
            met.push((cluster, index, row));
        }
        for cluster in 0..self.clusters.len() {
            starts[cluster + 1] += starts[cluster];
        }
        let mut sorted = vec![(0u32, 0u32); met.len()];
        let mut next = starts.clone();
        for (cluster, index, row) in met {
            sorted[next[cluster as usize]] = (index, row);
            next[cluster as usize] += 1;
        }
        let weigh = chosen().1;
        let mut weighed = [0u32; BLOCK];
        let mut space = Readying::default();
        let mut tables = Tables::default();
        for cluster in 0..self.clusters.len() {
            let rows = &sorted[starts[cluster]..starts[cluster + 1]];
            if rows.is_empty() {
                continue;
            }
            let probe = Probe::readied(query, self.centroid(cluster), &mut space);
            tables.fill(&space.levels);
            let members = &self.clusters[cluster];
            let mut weighed_block = usize::MAX;
            for (index, row) in rows {
                let index = *index as usize;
                if index / BLOCK != weighed_block {
                    weighed_block = index / BLOCK;
                    weigh(members.blocks.block(weighed_block), &tables, &mut weighed);
                }
                let distance = probe.distance_of(
                    self.metric,
                    members.blocks.ones(index),
                    weighed[index % BLOCK],
                    &members.factors[index],
                );
                if !nearest.turns_away(distance) {
                    nearest.offer(distance, *row);
                }
            }
        }
        nearest.estimates()
    }

    /// The `count` nearest allowed rows of the clusters nearest the query,
    /// at least [`Self::probes`] of them and more while too few are found,
    /// a block of rows weighed at a time. `query` is prepared. With more
    /// than one of `parts`, the clusters it must probe are split into as
    /// many runs, scanned on the read pool ([`crate::pool::reads`]) each
    /// with its own shortlist,
    /// and the shortlists merged; what it finds is the same nearest
    /// `count`, as the rows offered are, and only offers' order differs.
    fn scanned(
        &self,
        query: &[f32],
        count: usize,
        only: Option<&RoaringBitmap>,
        skipped: Skipped<'_>,
        ties: Ties<'_>,
        probing: Probing,
    ) -> Vec<(f32, u32)> {
        let Probing { probes, parts } = probing;
        let order = self.order(query);
        let probes = probes.min(order.len());
        let mut scan = Scan::new(self, query, only, skipped);
        let mut nearest = Nearest::new(count, ties);
        let runs = parts.min(probes);
        if runs > 1 {
            let scan_run = |run: usize| {
                let clusters = &order[probes * run / runs..probes * (run + 1) / runs];
                let mut scan = Scan::new(self, query, only, skipped);
                let mut nearest = Nearest::new(count, ties);
                for (_, cluster) in clusters {
                    scan.cluster(*cluster, &mut nearest);
                }
                nearest.estimates()
            };
            let shortlists: Vec<Vec<(f32, u32)>> =
                crate::pool::reads().install(|| (0..runs).into_par_iter().map(scan_run).collect());
            for (distance, row) in shortlists.into_iter().flatten() {
                if !nearest.turns_away(distance) {
                    nearest.offer(distance, row);
                }
            }
        } else {
            for (_, cluster) in &order[..probes] {
                scan.cluster(*cluster, &mut nearest);
            }
        }
        // On past the clusters it must probe, one at a time, while too few
        // rows are found.
        for (_, cluster) in &order[probes..] {
            if nearest.is_full() {
                break;
            }
            scan.cluster(*cluster, &mut nearest);
        }
        nearest.estimates()
    }
}

/// One scan's way through clusters: what it reuses from one to the next.
struct Scan<'a> {
    index: &'a ClusteredIndex,
    query: &'a [f32],
    only: Option<&'a RoaringBitmap>,
    skipped: Skipped<'a>,
    weigh: crate::fastscan::Weigh,
    weighed: [u32; BLOCK],
    estimate: estimating::Estimate,
    estimated: [f32; BLOCK],
    offered: [bool; BLOCK],
    space: Readying,
    tables: Tables,
}

impl<'a> Scan<'a> {
    fn new(
        index: &'a ClusteredIndex,
        query: &'a [f32],
        only: Option<&'a RoaringBitmap>,
        skipped: Skipped<'a>,
    ) -> Self {
        Self {
            index,
            query,
            only,
            skipped,
            weigh: chosen().1,
            weighed: [0; BLOCK],
            estimate: estimating::chosen(),
            estimated: [0.0; BLOCK],
            offered: [false; BLOCK],
            space: Readying::default(),
            tables: Tables::default(),
        }
    }

    /// Every allowed row of `cluster` estimated and offered to `nearest`,
    /// a block at a time, in the cluster's order.
    fn cluster(&mut self, cluster: usize, nearest: &mut Nearest<'_>) {
        let index = self.index;
        let probe = Probe::readied(self.query, index.centroid(cluster), &mut self.space);
        self.tables.fill(&self.space.levels);
        let members = &index.clusters[cluster];
        for block in 0..members.blocks.count() {
            let rows = &members.rows[block * BLOCK..members.rows.len().min((block + 1) * BLOCK)];
            let mut any = false;
            for (offer, row) in self.offered.iter_mut().zip(rows) {
                *offer = !self.skipped.holds(*row)
                    && index.unmeasured.binary_search(row).is_err()
                    && self.only.is_none_or(|only| only.contains(*row));
                any |= *offer;
            }
            if !any {
                continue;
            }
            (self.weigh)(members.blocks.block(block), &self.tables, &mut self.weighed);
            // The block's estimates at once, then offered in lane order as
            // before (x86 profile, fix 4).
            let lanes = rows.len();
            (self.estimate)(
                &probe,
                index.metric,
                members.blocks.ones_of_block(block),
                &self.weighed[..lanes],
                &members.factors[block * BLOCK..][..lanes],
                &mut self.estimated[..lanes],
            );
            for (lane, row) in rows.iter().enumerate() {
                if self.offered[lane] {
                    let distance = self.estimated[lane];
                    if !nearest.turns_away(distance) {
                        nearest.offer(distance, *row);
                    }
                }
            }
        }
    }
}

/// A block's estimates at once, in each way this machine can run them,
/// every way giving the portable way's estimates to the last bit: each
/// lane the same operations as [`Probe::distance_of`], in the same order,
/// rounding after each, and no fused multiply-adds.
mod estimating {
    use super::{Distance, Factor, Probe};

    /// Estimate each row of a block from its set bits, its weighed sum and
    /// its factor, into `into`.
    pub(super) type Estimate = fn(&Probe, Distance, &[u16], &[u32], &[Factor], &mut [f32]);

    /// The portable way, which every other is held to.
    pub(super) fn portably(
        probe: &Probe,
        metric: Distance,
        ones: &[u16],
        weighed: &[u32],
        factors: &[Factor],
        into: &mut [f32],
    ) {
        for (((into, ones), weighed), factor) in into.iter_mut().zip(ones).zip(weighed).zip(factors)
        {
            *into = probe.distance_of(metric, u32::from(*ones), *weighed, factor);
        }
    }

    /// Every way this machine can run, by name, the portable first.
    pub(super) fn ways_here() -> Vec<(&'static str, Estimate)> {
        #[allow(unused_mut)]
        let mut ways: Vec<(&'static str, Estimate)> = vec![("portable", portably)];
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("avx2") {
            // SAFETY: handed out only where the CPU has just said it has
            // AVX2, which is all it asks.
            ways.push((
                "avx2",
                |probe, metric, ones, weighed, factors, into| unsafe {
                    avx2::estimate(probe, metric, ones, weighed, factors, into)
                },
            ));
        }
        ways
    }

    /// The way chosen for this machine: the widest. Decided once a
    /// process.
    pub(super) fn chosen() -> Estimate {
        static CHOSEN: std::sync::OnceLock<Estimate> = std::sync::OnceLock::new();
        *CHOSEN.get_or_init(|| {
            ways_here()
                .last()
                .expect("the portable way is always here")
                .1
        })
    }

    /// In AVX2, eight rows at a time; the rows past the last eight as the
    /// portable way estimates them.
    #[cfg(target_arch = "x86_64")]
    mod avx2 {
        use std::arch::x86_64::*;

        use super::{portably, Distance, Factor, Probe};

        #[target_feature(enable = "avx2")]
        pub(super) fn estimate(
            probe: &Probe,
            metric: Distance,
            ones: &[u16],
            weighed: &[u32],
            factors: &[Factor],
            into: &mut [f32],
        ) {
            let lanes = into
                .len()
                .min(ones.len())
                .min(weighed.len())
                .min(factors.len());
            let whole = lanes / 8 * 8;
            let lower = _mm256_set1_ps(probe.lower);
            let delta = _mm256_set1_ps(probe.delta);
            let sum = _mm256_set1_ps(probe.sum);
            let scale = _mm256_set1_ps(probe.scale);
            let two = _mm256_set1_ps(2.0);
            let (mut norm, mut align, mut along) = ([0.0f32; 8], [0.0f32; 8], [0.0f32; 8]);
            let mut counts = [0i32; 8];
            for at in (0..whole).step_by(8) {
                for lane in 0..8 {
                    let factor = &factors[at + lane];
                    (norm[lane], align[lane], along[lane]) =
                        (factor.norm, factor.align, factor.along);
                    counts[lane] = i32::from(ones[at + lane]);
                }
                // SAFETY: each array holds eight values, and `weighed` at
                // least `at + 8`; nothing asks alignment.
                let (n, a, l, o, w) = unsafe {
                    (
                        _mm256_loadu_ps(norm.as_ptr()),
                        _mm256_loadu_ps(align.as_ptr()),
                        _mm256_loadu_ps(along.as_ptr()),
                        _mm256_cvtepi32_ps(_mm256_loadu_si256(counts.as_ptr().cast())),
                        _mm256_cvtepi32_ps(_mm256_loadu_si256(weighed.as_ptr().add(at).cast())),
                    )
                };
                // As `inner_of`: ((2 (lower ones + delta weighed) - sum)
                // scale) / align.
                let set = _mm256_add_ps(_mm256_mul_ps(lower, o), _mm256_mul_ps(delta, w));
                let inner = _mm256_div_ps(
                    _mm256_mul_ps(_mm256_sub_ps(_mm256_mul_ps(two, set), sum), scale),
                    a,
                );
                // As `distance_of`.
                let distance = match metric {
                    Distance::L2 => _mm256_sub_ps(
                        _mm256_add_ps(_mm256_mul_ps(n, n), _mm256_set1_ps(probe.norm_squared)),
                        _mm256_mul_ps(_mm256_mul_ps(two, n), inner),
                    ),
                    Distance::Dot | Distance::Cosine => _mm256_xor_ps(
                        _mm256_add_ps(
                            _mm256_set1_ps(probe.centroid_dot),
                            _mm256_mul_ps(n, _mm256_add_ps(inner, l)),
                        ),
                        _mm256_set1_ps(-0.0),
                    ),
                };
                // SAFETY: `into` holds at least `at + 8`.
                unsafe { _mm256_storeu_ps(into.as_mut_ptr().add(at), distance) };
            }
            portably(
                probe,
                metric,
                &ones[whole..lanes],
                &weighed[whole..lanes],
                &factors[whole..lanes],
                &mut into[whole..lanes],
            );
        }
    }
}

/// Columns on the wire as little-endian bytes.
mod le {
    use serde::{Deserializer, Serializer};

    pub trait Word: Sized {
        const SIZE: usize;
        fn to_le(self, out: &mut Vec<u8>);
        fn from_le(bytes: &[u8]) -> Self;
    }

    macro_rules! word {
        ($($t:ty),*) => {$(
            impl Word for $t {
                const SIZE: usize = std::mem::size_of::<$t>();
                fn to_le(self, out: &mut Vec<u8>) {
                    out.extend_from_slice(&self.to_le_bytes());
                }
                fn from_le(bytes: &[u8]) -> Self {
                    <$t>::from_le_bytes(bytes.try_into().expect("a whole word"))
                }
            }
        )*};
    }
    word!(u32, u64, f32);

    pub fn bytes<T: Word>(words: impl ExactSizeIterator<Item = T>) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(words.len() * T::SIZE);
        words.for_each(|word| word.to_le(&mut bytes));
        bytes
    }

    pub fn serialize<T: Word + Copy, S: Serializer>(
        words: &[T],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serde_bytes::serialize(&bytes(words.iter().copied()), serializer)
    }

    pub fn deserialize<'de, T: Word, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<T>, D::Error> {
        let bytes: Vec<u8> = serde_bytes::deserialize(deserializer)?;
        if !bytes.len().is_multiple_of(T::SIZE) {
            return Err(serde::de::Error::custom("a column is not whole words"));
        }
        Ok(bytes.chunks_exact(T::SIZE).map(T::from_le).collect())
    }
}

#[cfg(test)]
mod tests {

    /// The scan's estimate as it was first written, word by word in five
    /// passes: what any faster one must equal to the bit.
    fn inner_as_first_written(probe: &Probe, code: &[u64], factor: &Factor) -> f32 {
        let ones: u32 = code.iter().map(|word| word.count_ones()).sum();
        let weighted: u32 = (0..QUERY_BITS)
            .map(|bit| {
                let plane = &probe.planes[bit as usize * probe.words..][..probe.words];
                let count: u32 = code
                    .iter()
                    .zip(plane)
                    .map(|(c, p)| (c & p).count_ones())
                    .sum();
                count << bit
            })
            .sum();
        let set = probe.lower * ones as f32 + probe.delta * weighted as f32;
        (2.0 * set - probe.sum) * probe.scale / factor.align
    }

    /// A query readied for a cluster as first written: what any faster
    /// readying must equal to the bit.
    fn probe_as_first_written(query: &[f32], centroid: &[f32]) -> (Vec<u64>, [u32; 6]) {
        let residual: Vec<f32> = query.iter().zip(centroid).map(|(q, c)| q - c).collect();
        let (mut lower, mut upper) = (f32::INFINITY, f32::NEG_INFINITY);
        for value in &residual {
            lower = lower.min(*value);
            upper = upper.max(*value);
        }
        let levels = ((1u32 << QUERY_BITS) - 1) as f32;
        let delta = (upper - lower) / levels;
        let words = residual.len() / 64;
        let mut planes = vec![0u64; words * QUERY_BITS as usize];
        for (i, value) in residual.iter().enumerate() {
            let level = match delta > 0.0 {
                true => ((value - lower) / delta).round().clamp(0.0, levels) as u32,
                false => 0,
            };
            for bit in 0..QUERY_BITS {
                if level >> bit & 1 == 1 {
                    planes[bit as usize * words + i / 64] |= 1 << (i % 64);
                }
            }
        }
        let sum: f32 = residual.iter().sum();
        let scalars = [
            lower.to_bits(),
            delta.to_bits(),
            sum.to_bits(),
            dot(&residual, &residual).to_bits(),
            dot(query, centroid).to_bits(),
            (1.0 / (residual.len() as f32).sqrt()).to_bits(),
        ];
        (planes, scalars)
    }

    proptest::proptest! {
        /// A query is readied for each cluster as it was, to the bit.
        #[test]
        fn a_query_is_readied_for_a_cluster_as_first_written(
            seed in 0u64..u64::MAX,
            words in proptest::prop_oneof![1usize..20, 32usize..=48],
            flat in proptest::bool::weighted(0.1),
        ) {
            let mut random = Random(seed | 1);
            let width = words * 64;
            let mut unit = || (random.next() >> 40) as f32 / (1u64 << 24) as f32;
            let query: Vec<f32> = (0..width).map(|_| unit() * 2.0 - 1.0).collect();
            // A query on its centroid leaves nothing to quantize.
            let centroid: Vec<f32> = match flat {
                true => query.clone(),
                false => (0..width).map(|_| unit() - 0.5).collect(),
            };
            let probe = Probe::new(&query, &centroid);
            let (planes, scalars) = probe_as_first_written(&query, &centroid);
            proptest::prop_assert_eq!(&probe.planes, &planes);
            let got = [
                probe.lower.to_bits(),
                probe.delta.to_bits(),
                probe.sum.to_bits(),
                probe.norm_squared.to_bits(),
                probe.centroid_dot.to_bits(),
                probe.scale.to_bits(),
            ];
            proptest::prop_assert_eq!(got, scalars);
        }
    }

    proptest::proptest! {
        /// Speed is the scan's only change: every code is estimated as it
        /// was, to the bit.
        #[test]
        fn the_scan_estimates_every_code_as_first_written(
            seed in 0u64..u64::MAX,
            words in proptest::prop_oneof![1usize..20, 32usize..=48],
            align in 0.05f32..1.0,
        ) {
            let mut random = Random(seed | 1);
            let width = words * 64;
            let mut unit = || (random.next() >> 40) as f32 / (1u64 << 24) as f32;
            let query: Vec<f32> = (0..width).map(|_| unit() * 2.0 - 1.0).collect();
            let centroid: Vec<f32> = (0..width).map(|_| unit() - 0.5).collect();
            let probe = Probe::new(&query, &centroid);
            let factor = Factor { norm: 1.0, align, along: 0.0 };
            for _ in 0..8 {
                let code: Vec<u64> = (0..words).map(|_| random.next()).collect();
                let fast = probe.inner(&code, &factor);
                let first = inner_as_first_written(&probe, &code, &factor);
                proptest::prop_assert_eq!(fast.to_bits(), first.to_bits());
            }
        }
    }

    /// The scan as it was before codes were laid out in blocks: every
    /// cluster's rows estimated code by code, in the same order. What the
    /// scan of blocks must equal, estimate for estimate and in order.
    fn estimates_code_by_code(
        index: &ClusteredIndex,
        query: &[f32],
        count: usize,
        only: Option<&RoaringBitmap>,
        skipped: &[bool],
    ) -> Vec<(f32, u32)> {
        let kept = |row: u32| {
            !skipped.get(row as usize).copied().unwrap_or(false)
                && index.unmeasured.binary_search(&row).is_err()
        };
        let mut nearest = Nearest::new(count, &in_row_order);
        let query = index.prepared(query);
        let words = index.rotation.width / 64;
        let mut code = vec![0u64; words];
        let allowed = |row: u32| kept(row) && only.is_none_or(|only| only.contains(row));
        for (probed, (_, cluster)) in index.order(&query).into_iter().enumerate() {
            if probed >= index.probes && nearest.is_full() {
                break;
            }
            let probe = Probe::new(&query, index.centroid(cluster));
            let members = &index.clusters[cluster];
            for (at, row) in members.rows.iter().enumerate() {
                if allowed(*row) {
                    members.blocks.code(at, &mut code);
                    nearest.offer(
                        probe.distance(index.metric, &code, &members.factors[at]),
                        *row,
                    );
                }
            }
        }
        nearest.estimates()
    }

    /// A level is what rounding gave, for every distance a residual can be
    /// above the lowest: each `f32` from 0 to past 16 near a half step, and
    /// the edges.
    #[test]
    fn a_level_is_the_rounded_distance_as_first_written() {
        let first = |x: f32| x.round().clamp(0.0, 15.0) as u8;
        let mut x = 0.0f32;
        while x < 17.0 {
            assert_eq!(level_of(x), first(x), "{x}");
            for near in [
                x.next_down(),
                x.next_up(),
                x + 0.5,
                (x + 0.5).next_down(),
                (x + 0.5).next_up(),
            ] {
                if near >= 0.0 {
                    assert_eq!(level_of(near), first(near), "{near}");
                }
            }
            x += 1.0 / 64.0;
        }
        for edge in [
            0.0,
            f32::MIN_POSITIVE,
            0.49999997,
            0.5,
            14.5,
            15.0,
            15.000001,
            1e9,
            f32::MAX,
            f32::INFINITY,
            f32::NAN,
        ] {
            assert_eq!(level_of(edge), first(edge), "{edge}");
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(16))]
        /// A row's place in the index is found as a search of the sorted
        /// rows finds it, for rows indexed, rows between them, before the
        /// first and past the last, built or read back, whether the rows lie
        /// close enough together for a table or not.
        #[test]
        fn a_rows_place_is_found_as_by_searching_the_rows(
            seed in 1u64..u64::MAX,
            rows in 1usize..900,
            dimensions in 2usize..40,
            spread in 1u32..9,
            first in 0u32..100_000,
        ) {
            let vectors: Vec<Vec<f32>> = {
                let mut noise = Noise(seed);
                (0..rows).map(|_| noise.vector(dimensions)).collect()
            };
            let by_row: Vec<(u32, &[f32])> = vectors
                .iter()
                .enumerate()
                .map(|(n, v)| (first + n as u32 * spread, v.as_slice()))
                .collect();
            let built = ClusteredIndex::build(Distance::Cosine, &by_row).unwrap();
            let read: ClusteredIndex =
                rmp_serde::from_slice(&rmp_serde::to_vec_named(&built).unwrap()).unwrap();
            let last = first + (rows as u32 - 1) * spread;
            for index in [&built, &read] {
                proptest::prop_assert_eq!(
                    matches!(index.places, Places::Table { .. }),
                    u64::from(last - first) < SPREAD * rows as u64
                );
                for row in first.saturating_sub(9)..last + 9 {
                    proptest::prop_assert_eq!(index.position(row), index.rows.binary_search(&row).ok());
                }
                proptest::prop_assert_eq!(index.position(u32::MAX), None);
            }
        }
    }

    proptest::proptest! {
        /// What a shortlist keeps, as every caller cuts it, does not depend
        /// on the order rows are offered in: the nearest `count`, those
        /// alike in row order, whether they come in row order, the reverse
        /// or shuffled, and however many tie. The scan, the visit and a
        /// split scan each offer rows in their own order and rely on it.
        #[test]
        fn a_shortlists_cut_is_the_same_whatever_order_rows_come_in(
            seed in 1u64..u64::MAX,
            rows in 1usize..400,
            distinct in 1u64..12,
            count in 1usize..60,
        ) {
            let mut noise = Noise(seed);
            let offered: Vec<(f32, u32)> = (0..rows as u32)
                .map(|row| (((noise.unit() + 0.5) * distinct as f32).floor(), row))
                .collect();
            let mut want = offered.clone();
            want.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            want.truncate(count);
            let want: Vec<(u32, u32)> = want.iter().map(|(d, row)| (d.to_bits(), *row)).collect();
            let mut shuffled = offered.clone();
            for at in (1..shuffled.len()).rev() {
                let other = ((noise.unit() + 0.5) * (at + 1) as f32) as usize;
                shuffled.swap(at, other.min(at));
            }
            let reversed: Vec<(f32, u32)> = offered.iter().rev().copied().collect();
            for (how, order) in [("in row order", &offered), ("reversed", &reversed), ("shuffled", &shuffled)] {
                let mut nearest = Nearest::new(count, &in_row_order);
                for (distance, row) in order {
                    nearest.offer(*distance, *row);
                }
                proptest::prop_assert_eq!(cut(nearest.estimates(), count), want.clone(), "{}", how);
            }
        }
    }

    /// What finds a row's place costs memory by the rows the index holds,
    /// not by the highest row: an index of a few thousand rows spread over
    /// ten million, as one collection's rows lie in a segment of many, takes
    /// little more than one of the same rows packed together. And what an
    /// index holds is counted: codes, factors, rows, places and centroids.
    #[test]
    fn an_index_costs_memory_by_its_rows_not_by_the_highest_row() {
        let vectors = grouped(9, 3_000, 16, 12, 0.3);
        let at = |spread: u32| -> ClusteredIndex {
            let rows: Vec<(u32, &[f32])> = vectors
                .iter()
                .enumerate()
                .map(|(row, v)| (row as u32 * spread, v.as_slice()))
                .collect();
            ClusteredIndex::build(Distance::Cosine, &rows).unwrap()
        };
        let (packed, spread) = (at(1), at(3_333));
        assert!(
            packed.resident() > 3_000 * (16 + 12 + 4),
            "codes, factors and rows are counted: {}",
            packed.resident()
        );
        assert!(
            spread.resident() < packed.resident() + 64 * 1024,
            "{} spread against {} packed",
            spread.resident(),
            packed.resident()
        );
    }

    /// What a shortlist of `count` says, as every caller reads it: its
    /// nearest `count` by estimate, those alike in row order.
    fn cut(mut found: Vec<(f32, u32)>, count: usize) -> Vec<(u32, u32)> {
        found.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        found.truncate(count);
        found.iter().map(|(d, row)| (d.to_bits(), *row)).collect()
    }

    /// The visit of allowed rows as it was: each estimated from its code.
    fn visited_code_by_code(
        index: &ClusteredIndex,
        query: &[f32],
        count: usize,
        only: &RoaringBitmap,
        skipped: &[bool],
    ) -> Vec<(f32, u32)> {
        let kept = |row: u32| {
            !skipped.get(row as usize).copied().unwrap_or(false)
                && index.unmeasured.binary_search(&row).is_err()
        };
        let mut nearest = Nearest::new(count, &in_row_order);
        let query = index.prepared(query);
        let mut code = vec![0u64; index.rotation.width / 64];
        for row in only.iter().filter(|row| kept(*row)) {
            let Some(position) = index.position(row) else {
                continue;
            };
            let (cluster, at) = index.at[position];
            let probe = Probe::new(&query, index.centroid(cluster as usize));
            let members = &index.clusters[cluster as usize];
            members.blocks.code(at as usize, &mut code);
            nearest.offer(
                probe.distance(index.metric, &code, &members.factors[at as usize]),
                row,
            );
        }
        nearest.estimates()
    }

    /// The scan of the clusters a query probes, whatever share of rows is
    /// allowed.
    fn scan_only(
        index: &ClusteredIndex,
        query: &[f32],
        count: usize,
        only: Option<&RoaringBitmap>,
        skipped: &[bool],
    ) -> Vec<(f32, u32)> {
        index.scanned(
            &index.prepared(query),
            count,
            only,
            Skipped::Bytes(skipped),
            &in_row_order,
            Probing {
                probes: index.probes,
                parts: 1,
            },
        )
    }

    /// Each sample row's nearest rows, the row itself left out, found
    /// sample by sample over every row as tuning first found them: what the
    /// one pass over the rows for all samples at once must equal.
    fn neighbours_sample_by_sample(
        index: &ClusteredIndex,
        vectors: &[(u32, &[f32])],
        samples: &[usize],
    ) -> Vec<Vec<u32>> {
        samples
            .iter()
            .map(|at| {
                let (row, query) = vectors[*at];
                let scorer = Scorer::new(index.metric, query);
                let mut all: Vec<(f32, u32)> = vectors
                    .iter()
                    .filter(|(other, _)| *other != row)
                    .map(|(other, vector)| (scorer.distance(vector), *other))
                    .collect();
                all.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
                all.truncate(TUNING_NEIGHBOURS);
                all.into_iter().map(|(_, row)| row).collect()
            })
            .collect()
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(400))]
        /// Every way of readying a query for a cluster this machine runs
        /// gives the portable way's residual, lowest, step and levels to
        /// the last bit: widths of one to nineteen words, as a rotation's
        /// width is whole words, values of every size,
        /// zeros and a lowest or highest of zero, and now and then a value
        /// not finite.
        #[test]
        fn every_way_of_readying_gives_the_portable_way_to_the_last_bit(
            seed in 1u64..u64::MAX,
            words in 1usize..20,
            scale in -40i32..40,
            odd in 0u8..30,
        ) {
            let width = words * 64;
            let mut noise = Noise(seed);
            let value = |noise: &mut Noise| match (noise.unit() * 1000.0) as i32 {
                0 if odd == 0 => f32::NAN,
                1 if odd == 1 => f32::INFINITY,
                2 if odd == 2 => f32::NEG_INFINITY,
                3..=6 => 0.0,
                7 => -0.0,
                8 => f32::MIN_POSITIVE / 3.0,
                _ => (noise.unit() * 2.0 - 1.0) * 2f32.powi(scale),
            };
            let query: Vec<f32> = (0..width).map(|_| value(&mut noise)).collect();
            let mut centroid: Vec<f32> = (0..width).map(|_| value(&mut noise)).collect();
            if odd == 3 {
                // Every residual at or above zero, so the lowest is zero.
                centroid.clone_from(&query);
                centroid[0] = query[0] + 1.0;
            }
            let mut want = Readying::default();
            let (lower, delta) = readying::portably(&query, &centroid, &mut want);
            for (name, ready) in readying::ways_here() {
                let mut got = Readying::default();
                let (l, d) = ready(&query, &centroid, &mut got);
                let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
                proptest::prop_assert_eq!(bits(&got.residual), bits(&want.residual), "{} residual", name);
                proptest::prop_assert_eq!(l.to_bits(), lower.to_bits(), "{} lowest", name);
                proptest::prop_assert_eq!(d.to_bits(), delta.to_bits(), "{} step", name);
                proptest::prop_assert_eq!(&got.levels, &want.levels, "{} levels", name);
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(400))]
        /// So too where a residual lies exactly half a step between two
        /// levels, or within a few units in the last place of that, where
        /// any other rounding than the portable way's, a step multiplied
        /// by its reciprocal or a half rounded to even, would give another
        /// level. The step is an odd multiple of a power of two, so its
        /// reciprocal is not exact, and the lowest and highest residuals
        /// are set so that the step comes out exact.
        #[test]
        fn readying_rounds_as_the_portable_way_at_half_steps(
            seed in 1u64..u64::MAX,
            odd in 0u32..64,
            power in -20i32..20,
        ) {
            let step = (2 * odd + 3) as f32 * 2f32.powi(power);
            let lower = -8.0 * step;
            let mut noise = Noise(seed);
            let mut query: Vec<f32> = (0..256)
                .map(|_| {
                    let k = (noise.unit() * 15.0) as u32 as f32;
                    let at = lower + (k + 0.5) * step;
                    let nudge = (noise.unit() * 7.0) as i32 - 3;
                    f32::from_bits((at.to_bits() as i32 + nudge) as u32)
                })
                .collect();
            query[0] = lower;
            query[1] = lower + 15.0 * step;
            let centroid = vec![0.0f32; query.len()];
            let mut want = Readying::default();
            let (lower, delta) = readying::portably(&query, &centroid, &mut want);
            for (name, ready) in readying::ways_here() {
                let mut got = Readying::default();
                let (l, d) = ready(&query, &centroid, &mut got);
                proptest::prop_assert_eq!(l.to_bits(), lower.to_bits(), "{} lowest", name);
                proptest::prop_assert_eq!(d.to_bits(), delta.to_bits(), "{} step", name);
                proptest::prop_assert_eq!(&got.levels, &want.levels, "{} levels", name);
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(400))]
        /// Every way of estimating a block's rows at once gives what each
        /// row's estimate is alone to the last bit, or not a number for
        /// both: for every metric, blocks of one to thirty-two rows, and
        /// probes and factors of every size, zero, negative zero, and now
        /// and then not finite. A way that fused a multiply-add, or took
        /// the sums in another order, would not.
        #[test]
        fn every_way_of_estimating_a_block_gives_each_rows_estimate_to_the_last_bit(
            seed in 1u64..u64::MAX,
            lanes in 1usize..=32,
            metric in proptest::sample::select(vec![Distance::Cosine, Distance::L2, Distance::Dot]),
            scale in -30i32..30,
            odd in 0u8..20,
        ) {
            let mut noise = Noise(seed);
            let value = |noise: &mut Noise| match (noise.unit() * 500.0) as i32 {
                0 if odd == 0 => f32::NAN,
                1 if odd == 1 => f32::INFINITY,
                2 => 0.0,
                3 => -0.0,
                _ => (noise.unit() * 2.0 - 1.0) * 2f32.powi(scale),
            };
            let probe = Probe {
                planes: Vec::new(),
                words: 0,
                lower: value(&mut noise),
                delta: value(&mut noise).abs(),
                sum: value(&mut noise),
                norm_squared: value(&mut noise).abs(),
                centroid_dot: value(&mut noise),
                scale: value(&mut noise).abs(),
            };
            let ones: Vec<u16> = (0..lanes).map(|_| (noise.unit() * 1025.0) as u16).collect();
            let weighed: Vec<u32> = (0..lanes).map(|_| (noise.unit() * 15_361.0) as u32).collect();
            let factors: Vec<Factor> = (0..lanes)
                .map(|_| Factor {
                    norm: value(&mut noise).abs(),
                    align: value(&mut noise),
                    along: value(&mut noise),
                })
                .collect();
            let want: Vec<f32> = (0..lanes)
                .map(|lane| probe.distance_of(metric, u32::from(ones[lane]), weighed[lane], &factors[lane]))
                .collect();
            for (name, estimate) in estimating::ways_here() {
                let mut got = vec![0.0f32; lanes];
                estimate(&probe, metric, &ones, &weighed, &factors, &mut got);
                for (lane, (g, w)) in got.iter().zip(&want).enumerate() {
                    proptest::prop_assert!(
                        g.to_bits() == w.to_bits() || (g.is_nan() && w.is_nan()),
                        "{} lane {}: {} against {}", name, lane, g, w
                    );
                }
            }
        }
    }

    /// A block is estimated the widest way this machine has.
    #[test]
    fn the_way_of_estimating_chosen_is_the_widest_this_machine_has() {
        let chosen = estimating::chosen() as usize;
        assert_eq!(chosen, estimating::ways_here().last().unwrap().1 as usize);
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("avx2") {
            assert_eq!(estimating::ways_here().last().unwrap().0, "avx2");
        }
    }

    /// A query is readied the widest way this machine has.
    #[test]
    fn the_way_of_readying_chosen_is_the_widest_this_machine_has() {
        let chosen = readying::chosen() as usize;
        let widest = readying::ways_here().last().unwrap().1 as usize;
        assert_eq!(chosen, widest);
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("avx2") {
            assert_eq!(readying::ways_here().last().unwrap().0, "avx2");
        }
    }

    /// Tuning runs on a pool of one thread of its own, apart from rayon's
    /// global pool, where flushes and merges build and where it would take
    /// every core for tens of seconds a segment: it finishes while every
    /// global thread is held busy (recall note, R2.6 and R9.5).
    #[test]
    fn tuning_runs_on_one_thread_of_its_own() {
        assert_eq!(crate::pool::tuning().current_num_threads(), 1);
        let vectors = grouped(5, 3_000, 16, 12, 0.3);
        let index = indexed(Distance::Cosine, &vectors);
        let by_row: Vec<(u32, &[f32])> = numbered(&vectors).collect();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let held = std::sync::Arc::new(std::sync::Mutex::new(held));
        let (started, busy) = std::sync::mpsc::channel::<()>();
        for _ in 0..rayon::current_num_threads() {
            let (held, started) = (held.clone(), started.clone());
            rayon::spawn(move || {
                started.send(()).unwrap();
                let _ = held.lock().unwrap().recv();
            });
        }
        for _ in 0..rayon::current_num_threads() {
            busy.recv().unwrap();
        }
        let samples: Vec<usize> = (0..3_000).step_by(11).collect();
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                done.send(
                    index
                        .sample_ranks(&by_row, &samples, crate::pool::tuning())
                        .len(),
                )
                .unwrap()
            });
            let answer = finished.recv_timeout(std::time::Duration::from_secs(30));
            for _ in 0..rayon::current_num_threads() {
                release.send(()).unwrap();
            }
            assert_eq!(answer, Ok(samples.len() * TUNING_NEIGHBOURS));
        });
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(12))]
        /// An index read back from its file has no curve of its rows, and a
        /// pass over the rows it indexes gives the very curve its build
        /// gave: a segment built before curves gets the one it would have.
        #[test]
        fn a_rows_pass_over_an_index_read_back_gives_the_curve_its_build_gave(
            seed in 1u64..u64::MAX,
            rows in 30usize..1200,
            dimensions in 2usize..40,
            metric in proptest::sample::select(vec![Distance::Cosine, Distance::L2, Distance::Dot]),
        ) {
            let vectors: Vec<Vec<f32>> = {
                let mut noise = Noise(seed);
                (0..rows).map(|_| noise.vector(dimensions)).collect()
            };
            let built = indexed(metric, &vectors);
            let read: ClusteredIndex =
                rmp_serde::from_slice(&rmp_serde::to_vec_named(&built).unwrap()).unwrap();
            proptest::prop_assert_eq!(read.rows_curve(), None);
            let by_row: Vec<(u32, &[f32])> = numbered(&vectors).collect();
            proptest::prop_assert_eq!(read.curve_of_rows(&by_row), built.rows_curve());
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(16))]
        /// Tuning finds each sample row's nearest rows in one pass over the
        /// rows for all samples at once, as a pass for each sample finds
        /// them, ties in row order; and a built index's curve is of their
        /// clusters' ranks, from its rows, scanning every cluster any of
        /// them lay in, as the index's own count does.
        #[test]
        fn one_pass_finds_every_samples_nearest_rows_and_the_curve_holds_them_all(
            seed in 1u64..u64::MAX,
            rows in 30usize..1500,
            dimensions in 2usize..48,
            copies in proptest::prop_oneof![3 => proptest::strategy::Just(1usize), 1 => 2usize..4],
            metric in proptest::sample::select(vec![Distance::Cosine, Distance::L2, Distance::Dot]),
        ) {
            let vectors: Vec<Vec<f32>> = {
                let mut noise = Noise(seed);
                let distinct: Vec<Vec<f32>> =
                    (0..rows.div_ceil(copies)).map(|_| noise.vector(dimensions)).collect();
                (0..rows).map(|n| distinct[n % distinct.len()].clone()).collect()
            };
            let index = indexed(metric, &vectors);
            let by_row: Vec<(u32, &[f32])> = numbered(&vectors).collect();
            let samples: Vec<usize> = (0..rows).step_by(7).collect();
            let found = index.nearest_of_samples(&by_row, &samples, &Stop::new()).unwrap();
            proptest::prop_assert_eq!(found, neighbours_sample_by_sample(&index, &by_row, &samples));

            let curve = index.rows_curve().expect("a built index has a curve of its rows");
            proptest::prop_assert_eq!(curve.source, crate::curve::Source::Rows);
            proptest::prop_assert_eq!(curve.clusters as usize, index.clusters.len());
            proptest::prop_assert_eq!(curve.samples as usize, rows.min(TUNING_QUERIES));
            proptest::prop_assert_eq!(curve.probes(), index.probes(), "the index scans as its curve says");
            // Built twice from the same rows, the same curve.
            proptest::prop_assert_eq!(indexed(metric, &vectors).rows_curve(), Some(curve));
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(16))]
        /// Probes given, as a segment's curve gives them, scan as an index
        /// built to scan that many does, clamped to one and to every
        /// cluster.
        #[test]
        fn probes_given_scan_as_an_index_built_with_them(
            seed in 1u64..u64::MAX,
            rows in 40usize..1200,
            dimensions in 2usize..64,
            count in 1usize..200,
            probes in 0usize..80,
            share in proptest::option::of(1u32..100),
        ) {
            let vectors: Vec<Vec<f32>> = {
                let mut noise = Noise(seed);
                (0..rows).map(|_| noise.vector(dimensions)).collect()
            };
            let index = indexed(Distance::Cosine, &vectors);
            let built = ClusteredIndex {
                probes: probes.clamp(1, index.clusters.len()),
                ..index.clone()
            };
            let only: Option<RoaringBitmap> = share.map(|share| {
                (0..rows as u32 * 2)
                    .filter(|row| (row.wrapping_mul(2_654_435_761) >> 7) % 100 < share)
                    .collect()
            });
            let mut noise = Noise(seed.rotate_left(9) | 1);
            for _ in 0..4 {
                let query = noise.vector(dimensions);
                let given = index.estimates_split(&query, count, only.as_ref(), &[], &in_row_order, Probing { probes, parts: 1 });
                let as_built = built.estimates(&query, count, only.as_ref(), &[], &in_row_order);
                proptest::prop_assert_eq!(cut(given, count), cut(as_built, count));
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(24))]
        /// A scan split into parts across threads finds what one scan
        /// finds: the same nearest `count`, to the bit, for any number of
        /// parts, filtered or not, and when too few rows are allowed in the
        /// clusters it must probe and it scans on past them.
        #[test]
        fn a_scan_split_finds_what_one_scan_finds(
            seed in 1u64..u64::MAX,
            rows in 40usize..1500,
            dimensions in 2usize..96,
            metric in proptest::sample::select(vec![Distance::Cosine, Distance::L2, Distance::Dot]),
            count in 1usize..300,
            share in proptest::option::of(proptest::prop_oneof![1u32..5, 5u32..100]),
            parts in 2usize..9,
            copies in proptest::prop_oneof![3 => proptest::strategy::Just(1usize), 1 => 2usize..6],
        ) {
            // With copies, rows of one vector tie, across the runs' merge.
            let vectors: Vec<Vec<f32>> = {
                let mut noise = Noise(seed);
                let distinct: Vec<Vec<f32>> =
                    (0..rows.div_ceil(copies)).map(|_| noise.vector(dimensions)).collect();
                (0..rows).map(|n| distinct[n % distinct.len()].clone()).collect()
            };
            let index = indexed(metric, &vectors);
            let mut noise = Noise(seed.rotate_left(17) | 1);
            let only: Option<RoaringBitmap> = share.map(|share| {
                (0..rows as u32 * 2)
                    .filter(|row| (row.wrapping_mul(2_654_435_761) >> 7) % 100 < share)
                    .collect()
            });
            let skipped: Vec<bool> = (0..rows * 2).map(|row| row % 11 == 5).collect();
            for _ in 0..4 {
                let query = index.prepared(&noise.vector(dimensions));
                let one = index.scanned(&query, count, only.as_ref(), Skipped::Bytes(&skipped), &in_row_order, Probing { probes: index.probes, parts: 1 });
                let split = index.scanned(&query, count, only.as_ref(), Skipped::Bytes(&skipped), &in_row_order, Probing { probes: index.probes, parts });
                proptest::prop_assert_eq!(cut(split, count), cut(one, count));
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(24))]
        /// Laying the codes out in blocks changes no estimate: a scan of
        /// every cluster it probes gives the estimates the code-by-code
        /// scan gives, to the bit and in the same order, filtered or not,
        /// with rows skipped or not, for every metric, and with rows of
        /// one vector tied.
        #[test]
        fn the_scan_of_blocks_estimates_as_code_by_code(
            seed in 1u64..u64::MAX,
            rows in 40usize..1500,
            dimensions in 2usize..160,
            metric in proptest::sample::select(vec![Distance::Cosine, Distance::L2, Distance::Dot]),
            count in 1usize..300,
            share in proptest::option::of(1u32..100),
            skip in proptest::bool::ANY,
            copies in proptest::prop_oneof![3 => proptest::strategy::Just(1usize), 1 => 2usize..6],
        ) {
            // With copies, rows of one vector are estimated alike, so that
            // ties at the shortlist's cut go through the visit's order of
            // offers, by cluster, against the code-by-code row order.
            let vectors: Vec<Vec<f32>> = {
                let mut noise = Noise(seed);
                let distinct: Vec<Vec<f32>> =
                    (0..rows.div_ceil(copies)).map(|_| noise.vector(dimensions)).collect();
                (0..rows).map(|n| distinct[n % distinct.len()].clone()).collect()
            };
            let index = indexed(metric, &vectors);
            let mut noise = Noise(seed.rotate_left(17) | 1);
            // `indexed` numbers the rows 0, 2, 4, ...
            let only: Option<RoaringBitmap> = share.map(|share| {
                (0..rows as u32 * 2)
                    .filter(|row| (row.wrapping_mul(2_654_435_761) >> 7) % 100 < share)
                    .collect()
            });
            let skipped: Vec<bool> = (0..rows * 2)
                .map(|row| skip && row % 7 == 3)
                .collect();
            for _ in 0..4 {
                let query = noise.vector(dimensions);
                let got = scan_only(&index, &query, count, only.as_ref(), &skipped);
                // The same, the rows skipped read from their bits.
                let bits: Vec<u64> = skipped
                    .chunks(64)
                    .map(|chunk| {
                        chunk
                            .iter()
                            .enumerate()
                            .fold(0u64, |word, (at, skip)| word | (u64::from(*skip) << at))
                    })
                    .collect();
                let by_bits = index.scanned(
                    &index.prepared(&query),
                    count,
                    only.as_ref(),
                    Skipped::Bits(&bits),
                    &in_row_order,
                    Probing { probes: index.probes, parts: 1 },
                );
                proptest::prop_assert_eq!(&by_bits, &got);
                let want = estimates_code_by_code(&index, &query, count, only.as_ref(), &skipped);
                let bits = |found: &[(f32, u32)]| -> Vec<(u32, u32)> {
                    found.iter().map(|(d, row)| (d.to_bits(), *row)).collect()
                };
                proptest::prop_assert_eq!(bits(&got), bits(&want));
                if let Some(only) = &only {
                    // Offered by cluster, not in row order: the same
                    // nearest `count`, as every caller reads them.
                    let got = index.visited(&index.prepared(&query), count, only, Skipped::Bytes(&skipped), &in_row_order);
                    let want = visited_code_by_code(&index, &query, count, only, &skipped);
                    proptest::prop_assert_eq!(cut(got, count), cut(want, count));
                }
            }
        }
    }

    use super::*;
    use crate::vector::distance;
    use vellev_core::SQUARED_LENGTH_UNDER;

    impl From<Cluster> for ClusterWire {
        fn from(cluster: Cluster) -> Self {
            Self {
                codes: cluster.blocks.codes(),
                rows: cluster.rows,
                norms: cluster.factors.iter().map(|f| f.norm).collect(),
                aligns: cluster.factors.iter().map(|f| f.align).collect(),
                alongs: cluster.factors.iter().map(|f| f.along).collect(),
            }
        }
    }

    /// A cluster is written to the byte as the [`ClusterWire`] made of it:
    /// of no rows, one, part of a block, several blocks, and every row of an
    /// index whose rows are all one vector.
    #[test]
    fn a_cluster_is_written_as_its_wire_form_is() {
        let made = |rows: usize, words: usize| Cluster {
            rows: (0..rows as u32).map(|row| row * 3).collect(),
            blocks: Blocks::new(
                &(0..rows * words)
                    .map(|at| (at as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15))
                    .collect::<Vec<_>>(),
                words,
            ),
            factors: (0..rows)
                .map(|row| match row % 5 {
                    4 => Factor::UNMEASURED,
                    _ => Factor {
                        norm: row as f32,
                        align: 1.0 / (row + 1) as f32,
                        along: -(row as f32) / 7.0,
                    },
                })
                .collect(),
        };
        let one = vec![0.25f32; 64];
        let of: Vec<(u32, &[f32])> = (0..500).map(|row| (row, one.as_slice())).collect();
        let skewed = ClusteredIndex::build(Distance::Cosine, &of).unwrap();
        assert!(skewed
            .clusters
            .iter()
            .any(|cluster| cluster.rows.len() == 500));
        let sizes = [0, 1, BLOCK - 1, BLOCK, 3 * BLOCK + 5];
        for cluster in sizes
            .into_iter()
            .flat_map(|rows| [made(rows, 1), made(rows, 12)])
            .chain(skewed.clusters)
        {
            let written = rmp_serde::to_vec_named(&cluster).unwrap();
            let rows = cluster.rows.len();
            let wire = rmp_serde::to_vec_named(&ClusterWire::from(cluster)).unwrap();
            assert!(written == wire, "a cluster of {rows} rows");
        }
    }

    struct Noise(u64);

    impl Noise {
        fn unit(&mut self) -> f32 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 40) as f32 / (1u64 << 24) as f32 - 0.5
        }

        fn vector(&mut self, dimensions: usize) -> Vec<f32> {
            (0..dimensions).map(|_| self.unit()).collect()
        }
    }

    /// Vectors in `groups` groups about random centres, with a spread.
    fn grouped(
        seed: u64,
        count: usize,
        dimensions: usize,
        groups: usize,
        spread: f32,
    ) -> Vec<Vec<f32>> {
        let mut noise = Noise(seed);
        let centres: Vec<Vec<f32>> = (0..groups).map(|_| noise.vector(dimensions)).collect();
        (0..count)
            .map(|n| {
                let jitter = noise.vector(dimensions);
                centres[n % groups]
                    .iter()
                    .zip(jitter)
                    .map(|(c, e)| c + spread * e)
                    .collect()
            })
            .collect()
    }

    /// Rows written in a repeating pattern, group after group, must not be
    /// sampled in step with it: a group the sample left out would have no
    /// cluster of its own, and a query near it would find none of it. Nor
    /// may a cluster that holds several groups be passed over for its
    /// shorter centroid.
    #[test]
    fn every_group_of_rows_written_in_turn_is_found() {
        let count = 40_000;
        let k = clusters_for(count);
        let stride = count / (k * TRAINING_PER_CLUSTER);
        // More groups than clusters, as many as a multiple of the spacing
        // an evenly spaced sample would have: it would visit only some.
        for groups in [stride * 100, stride * 128] {
            let vectors = grouped(11, count, 32, groups, 0.3);
            let index = indexed(Distance::Cosine, &vectors);
            let (mut found_all, mut all) = (0, 0);
            for (group, query) in vectors.iter().take(groups).enumerate() {
                // As `indexed` numbers them.
                let members: Vec<u32> = (group..count)
                    .step_by(groups)
                    .map(|at| at as u32 * 2)
                    .collect();
                let shortlist = index.shortlist(query, members.len() * 2, None, &[], &in_row_order);
                let found = members.iter().filter(|row| shortlist.contains(row)).count();
                assert!(
                    found * 2 >= members.len(),
                    "{groups} groups: group {group} found {found} of {}",
                    members.len()
                );
                (found_all, all) = (found_all + found, all + members.len());
            }
            assert!(
                found_all * 100 >= all * 95,
                "{groups} groups: found {found_all} of {all}"
            );
        }
    }

    /// Each vector with its row: every other row, so that rows the index
    /// does not hold lie between them.
    fn numbered(vectors: &[Vec<f32>]) -> impl Iterator<Item = (u32, &[f32])> {
        vectors
            .iter()
            .enumerate()
            .map(|(row, v)| (row as u32 * 2, v.as_slice()))
    }

    fn indexed(metric: Distance, vectors: &[Vec<f32>]) -> ClusteredIndex {
        let rows: Vec<(u32, &[f32])> = numbered(vectors).collect();
        ClusteredIndex::build(metric, &rows).unwrap()
    }

    /// The `count` rows nearest `query`, nearest first and ties in row
    /// order.
    fn nearest_exactly<'a>(
        metric: Distance,
        query: &[f32],
        rows: impl IntoIterator<Item = (u32, &'a [f32])>,
        count: usize,
    ) -> Vec<u32> {
        let mut measured: Vec<(f32, u32)> = rows
            .into_iter()
            .map(|(row, v)| (distance(metric, query, v), row))
            .collect();
        measured.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        measured
            .into_iter()
            .take(count)
            .map(|(_, row)| row)
            .collect()
    }

    /// Of the true nearest ten of every twentieth vector, how many a
    /// shortlist of `count` holds, out of `total`.
    fn recall(
        index: &ClusteredIndex,
        metric: Distance,
        vectors: &[Vec<f32>],
        count: usize,
    ) -> (usize, usize) {
        let (mut found, mut total) = (0, 0);
        for query in vectors.iter().step_by(vectors.len() / 20) {
            let shortlist = index.shortlist(query, count, None, &[], &in_row_order);
            found += nearest_exactly(metric, query, numbered(vectors), 10)
                .iter()
                .filter(|row| shortlist.contains(row))
                .count();
            total += 10;
        }
        (found, total)
    }

    /// Vectors with no group structure and lengths spread over a range.
    fn scattered(seed: u64, count: usize, dimensions: usize) -> Vec<Vec<f32>> {
        let mut noise = Noise(seed);
        (0..count)
            .map(|_| {
                let scale = 0.5 + 1.5 * (noise.unit() + 0.5);
                noise
                    .vector(dimensions)
                    .into_iter()
                    .map(|x| x * scale)
                    .collect()
            })
            .collect()
    }

    #[test]
    fn the_estimated_inner_product_is_unbiased_and_close() {
        let vectors = scattered(8, 3000, 256);
        let index = indexed(Distance::L2, &vectors);
        let query = index.prepared(&scattered(9, 1, 256)[0]);
        let (mut cross, mut square, mut error, mut scale) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
        for (cluster, members) in index.clusters.iter().enumerate() {
            let centroid = index.centroid(cluster);
            let probe = Probe::new(&query, centroid);
            let residual: Vec<f32> = query.iter().zip(centroid).map(|(q, c)| q - c).collect();
            let reach = f64::from(dot(&residual, &residual));
            for (i, row) in members.rows.iter().enumerate() {
                let rotated = index.prepared(&vectors[*row as usize / 2]);
                let from: Vec<f32> = rotated.iter().zip(centroid).map(|(v, c)| v - c).collect();
                let norm = dot(&from, &from).sqrt();
                if norm == 0.0 {
                    continue;
                }
                let exact = f64::from(dot(&from, &residual) / norm);
                let mut code = vec![0u64; members.blocks.words()];
                members.blocks.code(i, &mut code);
                let estimated = f64::from(probe.inner(&code, &members.factors[i]));
                cross += estimated * exact;
                square += exact * exact;
                error += (estimated - exact) * (estimated - exact);
                scale += reach;
            }
        }
        let slope = cross / square;
        assert!((0.97..=1.03).contains(&slope), "slope {slope}");
        // The inner product lies within plus or minus the query's distance
        // from the centroid; the error is a small part of that range.
        let spread = (error / scale).sqrt();
        assert!(spread < 0.1, "error is {spread} of the range");
    }

    #[test]
    fn a_shortlist_holds_the_true_neighbours_of_scattered_vectors() {
        let vectors = scattered(5, 3000, 256);
        for metric in [Distance::Cosine, Distance::Dot, Distance::L2] {
            let index = indexed(metric, &vectors);
            let (found, total) = recall(&index, metric, &vectors, 300);
            assert!(
                found * 100 >= total * 90,
                "{metric:?}: {found} of {total} shortlisted"
            );
        }
    }

    #[test]
    fn a_shortlist_holds_the_true_neighbours_under_every_metric() {
        let vectors = grouped(42, 6000, 128, 40, 0.4);
        for metric in [Distance::Cosine, Distance::Dot, Distance::L2] {
            let index = indexed(metric, &vectors);
            assert_eq!(index.len(), 6000);
            assert_eq!(index.clusters(), 77);
            let (found, total) = recall(&index, metric, &vectors, 100);
            assert!(
                found * 100 >= total * 95,
                "{metric:?}: {found} of {total} shortlisted"
            );
        }
    }

    #[test]
    fn an_offset_shared_by_all_vectors_costs_nothing() {
        let vectors: Vec<Vec<f32>> = grouped(9, 5000, 96, 25, 0.3)
            .into_iter()
            .map(|v| v.into_iter().map(|x| x + 5.0).collect())
            .collect();
        let index = indexed(Distance::L2, &vectors);
        let (found, total) = recall(&index, Distance::L2, &vectors, 100);
        assert!(found * 100 >= total * 95, "{found} of {total} shortlisted");
    }

    /// Queries that lie apart from the rows, as a question's vector lies
    /// apart from the passages' (recall note, §3): halfway between two rows
    /// drawn at random, jittered.
    #[test]
    fn the_tuned_probes_hold_the_nearest_ten_of_queries_apart_from_the_rows() {
        let vectors = grouped(5, 20_000, 64, 200, 0.6);
        let index = indexed(Distance::Cosine, &vectors);
        let mut noise = Noise(77);
        let mut random = Random(13);
        let queries = 200;
        let held: usize = (0..queries)
            .map(|_| {
                let (a, b) = (random.below(vectors.len()), random.below(vectors.len()));
                let query: Vec<f32> = vectors[a]
                    .iter()
                    .zip(&vectors[b])
                    .zip(noise.vector(64))
                    .map(|((x, y), e)| (x + y) / 2.0 + 0.1 * e)
                    .collect();
                let probed: Vec<usize> = index
                    .order(&index.prepared(&query))
                    .into_iter()
                    .take(index.probes())
                    .map(|(_, cluster)| cluster)
                    .collect();
                nearest_exactly(Distance::Cosine, &query, numbered(&vectors), 10)
                    .into_iter()
                    .filter(|row| {
                        let position = index.position(*row).unwrap();
                        probed.contains(&(index.at[position].0 as usize))
                    })
                    .count()
            })
            .sum();
        assert!(
            index.probes() * 10 <= index.clusters(),
            "{} probes of {} clusters",
            index.probes(),
            index.clusters()
        );
        assert!(
            held * 100 >= queries * 10 * 99,
            "{held} of {} at {} probes of {} clusters",
            queries * 10,
            index.probes(),
            index.clusters()
        );
    }

    #[test]
    fn probes_are_as_few_as_the_recall_floor_allows() {
        let tight = indexed(Distance::L2, &grouped(1, 5000, 64, 50, 0.05));
        let loose = indexed(Distance::L2, &grouped(1, 5000, 64, 50, 2.0));
        assert!(
            tight.probes() < loose.probes(),
            "{} vs {}",
            tight.probes(),
            loose.probes()
        );
        assert!(tight.probes() >= 1);
        assert!(loose.probes() <= loose.clusters());
    }

    #[test]
    fn a_shortlist_keeps_to_the_rows_it_is_allowed() {
        let vectors = grouped(3, 2000, 64, 10, 0.5);
        let index = indexed(Distance::Cosine, &vectors);
        let query = &vectors[0];

        let only: RoaringBitmap = [0u32, 2, 3, 40, 198, 9999].into_iter().collect();
        let mut allowed = index.shortlist(query, 50, Some(&only), &[], &in_row_order);
        allowed.sort_unstable();
        assert_eq!(allowed, [0, 2, 40, 198], "rows 3 and 9999 are not indexed");

        let mut skipped = vec![false; 4000];
        skipped[0] = true;
        skipped[40] = true;
        let mut kept = index.shortlist(query, 50, Some(&only), &skipped, &in_row_order);
        kept.sort_unstable();
        assert_eq!(kept, [2, 198]);

        let every_other: RoaringBitmap = (0..4000u32).filter(|row| row % 4 == 0).collect();
        let wide = index.shortlist(query, 30, Some(&every_other), &skipped, &in_row_order);
        assert_eq!(wide.len(), 30, "scans on past the usual probes until full");
        assert!(wide
            .iter()
            .all(|row| row % 4 == 0 && *row != 0 && *row != 40));

        let everything = index.shortlist(query, 5000, None, &skipped, &in_row_order);
        assert_eq!(everything.len(), 1998);
        assert_eq!(
            index.shortlist(query, 0, None, &[], &in_row_order),
            Vec::<u32>::new()
        );
        assert_eq!(
            index.shortlist(&query[..10], 5, None, &[], &in_row_order),
            Vec::<u32>::new()
        );
        assert!(ClusteredIndex::build(Distance::L2, &[]).is_none());
    }

    #[test]
    fn a_filter_keeping_few_rows_finds_their_nearest_as_the_scan_would() {
        let vectors = grouped(11, 3000, 64, 30, 0.5);
        let index = indexed(Distance::L2, &vectors);
        let query = &vectors[7];
        let few: RoaringBitmap = (0..6000u32).filter(|row| row % 100 == 0).collect();
        let mut by_rows = index.shortlist(query, 30, Some(&few), &[], &in_row_order);
        by_rows.sort_unstable();
        let nearest = nearest_exactly(
            Distance::L2,
            query,
            few.iter()
                .map(|row| (row, vectors[row as usize / 2].as_slice())),
            10,
        );
        let found = by_rows.iter().filter(|row| nearest.contains(row)).count();
        assert_eq!(by_rows.len(), 30);
        assert!(found >= 9, "{found} of the nearest ten allowed rows");
    }

    #[test]
    fn a_vector_at_its_centroid_and_tiny_indexes_are_handled() {
        let same: Vec<Vec<f32>> = vec![vec![1.0, 2.0, 3.0]; 5];
        let index = indexed(Distance::L2, &same);
        assert!(index.clusters() <= 2);
        let mut rows = index.shortlist(&[1.0, 2.0, 3.0], 10, None, &[], &in_row_order);
        rows.sort_unstable();
        assert_eq!(rows, [0, 2, 4, 6, 8]);
        let one = ClusteredIndex::build(Distance::Cosine, &[(3, &[0.0, 0.0])]).unwrap();
        assert_eq!(one.shortlist(&[1.0, 0.0], 1, None, &[], &in_row_order), [3]);
    }

    /// What a row's factors say of its squared length is what it is: for
    /// rows at an everyday length, and for rows leaning far one way near
    /// the length limit, where each lies far along its centroid.
    #[test]
    fn a_rows_squared_length_is_worked_out_again_from_its_factors() {
        let everyday = scattered(41, 2000, 48);
        let mut noise = Noise(43);
        let lean = noise.vector(48);
        let far: Vec<Vec<f32>> = (0..2000)
            .map(|_| {
                let vector: Vec<f32> = lean.iter().map(|l| l + 0.3 * noise.unit()).collect();
                let scale = (0.9 * SQUARED_LENGTH_UNDER / dot(&vector, &vector)).sqrt();
                vector.into_iter().map(|v| v * scale).collect()
            })
            .collect();
        for vectors in [everyday, far] {
            for metric in [Distance::Dot, Distance::L2] {
                let index = indexed(metric, &vectors);
                assert!(index.unmeasured(None, &[]).is_empty());
                for (row, vector) in numbered(&vectors).step_by(7) {
                    let (cluster, place) = index.at[index.position(row).unwrap()];
                    let centroid = index.centroid(cluster as usize);
                    let centroid: f64 = centroid.iter().map(|v| f64::from(*v).powi(2)).sum();
                    let factor = index.clusters[cluster as usize].factors[place as usize];
                    let rotated = index.prepared(vector);
                    let exact: f64 = rotated.iter().map(|v| f64::from(*v).powi(2)).sum();
                    let worked = factor.squared(centroid);
                    assert!(
                        (worked - exact).abs() <= 1e-4 * exact,
                        "{metric:?}: {worked} against {exact}"
                    );
                }
            }
        }
    }

    /// Indexes built by the release before, which knew nothing of rows too
    /// long to measure, gave them codes and finite distances from their
    /// centroids: thirty copies each of `[±2.3e18; 32]` far from theirs,
    /// and two hundred of `[1e19; 32]` a cluster of their own, at no
    /// distance from its centroid. Read back, they are recognised from what
    /// was stored, and left to be scored exactly.
    #[test]
    fn indexes_built_before_rows_were_measured_recognise_them_on_load() {
        let fixtures: [(&[u8], usize); 2] = [
            (
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/clustered-main-legacy-rows.msgpack"
                )),
                60,
            ),
            (
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/clustered-main-own-cluster.msgpack"
                )),
                200,
            ),
        ];
        for (bytes, long) in fixtures {
            let index: ClusteredIndex = rmp_serde::from_slice(bytes).unwrap();
            assert_eq!(index.len(), 3000 + long);
            let rows: Vec<u32> = (3000..3000 + long as u32).map(|row| row * 2).collect();
            assert_eq!(index.unmeasured(None, &[]), rows, "{long} long rows");
            for query in grouped(31, 3000, 32, 10, 0.4).iter().step_by(300) {
                let shortlist = index.shortlist(query, 100, None, &[], &in_row_order);
                assert!(shortlist.iter().all(|row| *row < 6000));
            }
        }
    }

    /// Rows that cannot be measured shape nothing: the clusters, and how
    /// many a query scans, which is kept with the index and paid by every
    /// query, come out as without them.
    #[test]
    fn rows_too_long_to_measure_leave_the_index_as_it_would_be() {
        let measured = grouped(29, 3000, 32, 10, 0.4);
        let with_long: Vec<Vec<f32>> = measured
            .iter()
            .enumerate()
            .flat_map(|(at, vector)| {
                let long = (at % 50 == 0)
                    .then(|| vec![2.3e18 * if at % 100 == 0 { 1.0 } else { -1.0 }; 32]);
                std::iter::once(vector.clone()).chain(long)
            })
            .collect();
        assert_eq!(with_long.len(), 3060);
        for metric in [Distance::Dot, Distance::L2] {
            let (without, with) = (indexed(metric, &measured), indexed(metric, &with_long));
            assert_eq!(with.unmeasured(None, &[]).len(), 60);
            assert_eq!(
                (with.clusters(), with.probes()),
                (without.clusters(), without.probes()),
                "{metric:?}"
            );
            assert_eq!(with.centroids, without.centroids, "{metric:?}");
        }
    }

    /// Vectors longer than a collection accepts have no estimate: they draw
    /// no centroid to them, take no place in a shortlist, and are left for
    /// the caller to score exactly, read back from the wire as they were.
    #[test]
    fn vectors_too_long_to_measure_are_left_to_be_scored_exactly() {
        let mut vectors = grouped(23, 3000, 32, 10, 0.4);
        vectors.extend(std::iter::repeat_n(vec![2.3e18; 32], 300));
        let long: Vec<u32> = (3000..3300u32).map(|row| row * 2).collect();
        for metric in [Distance::Dot, Distance::L2] {
            let index = indexed(metric, &vectors);
            assert_eq!(index.len(), 3300);
            assert_eq!(index.unmeasured(None, &[]), long, "{metric:?}");
            let mut found = 0;
            for query in vectors[..3000].iter().step_by(300) {
                let shortlist = index.shortlist(query, 100, None, &[], &in_row_order);
                assert_eq!(shortlist.len(), 100);
                assert!(shortlist.iter().all(|row| *row < 6000), "{metric:?}");
                found += nearest_exactly(metric, query, numbered(&vectors[..3000]), 10)
                    .iter()
                    .filter(|row| shortlist.contains(row))
                    .count();
            }
            assert!(found >= 90, "{metric:?}: {found} of 100 true neighbours");
            let bytes = rmp_serde::to_vec_named(&index).unwrap();
            let back: ClusteredIndex = rmp_serde::from_slice(&bytes).unwrap();
            assert_eq!(back.unmeasured(None, &[]), long);
        }
    }

    /// A flood of rows at one distance, as of copies of one vector, holds
    /// no more than twice the count while scanned, and keeps the first of
    /// them by the caller's order.
    #[test]
    fn a_flood_of_ties_is_held_to_twice_the_count() {
        let backwards = |a: u32, b: u32| b.cmp(&a);
        let mut nearest = Nearest::new(3, &backwards);
        for row in 0..10_000 {
            let before = nearest.tied.len();
            nearest.offer(1.0, row);
            let after = nearest.tied.len();
            assert!(after <= 6, "{after} tied");
            // Let go of all but the count at once, not one at a time.
            assert!(before < 6 || after == 3, "{before} tied became {after}");
        }
        let mut rows: Vec<u32> = nearest
            .estimates()
            .into_iter()
            .map(|(_, row)| row)
            .collect();
        rows.sort_unstable();
        assert_eq!(rows, [9997, 9998, 9999]);
    }

    /// Rows tied with the farthest of the nearest are tied no longer once
    /// a nearer row puts it out and the farthest left is nearer still: none
    /// of them may then displace the rows that are kept.
    #[test]
    fn ties_with_a_farthest_that_is_put_out_are_let_go() {
        let mut nearest = Nearest::new(1, &in_row_order);
        nearest.offer(1.0, 5);
        nearest.offer(1.0, 3);
        nearest.offer(0.5, 9);
        assert_eq!(nearest.estimates(), [(0.5, 9)]);
    }

    /// A row put out of the nearest by a nearer one, when the farthest left
    /// is as far as it was, is still tied with it, and the caller's order
    /// may yet prefer it.
    #[test]
    fn a_row_put_out_by_a_nearer_one_stays_tied_with_the_farthest() {
        let backwards = |a: u32, b: u32| b.cmp(&a);
        let mut nearest = Nearest::new(2, &backwards);
        nearest.offer(1.0, 5);
        nearest.offer(1.0, 7);
        nearest.offer(0.5, 9);
        let mut rows: Vec<u32> = nearest
            .estimates()
            .into_iter()
            .map(|(_, row)| row)
            .collect();
        rows.sort_unstable();
        assert_eq!(rows, [7, 9]);
    }

    /// An index is one of just the rows, dimensions and metric it was built
    /// of: whoever reads one back for some vectors asks before trusting it.
    #[test]
    fn an_index_fits_only_the_vectors_it_was_built_of() {
        let vectors = grouped(27, 500, 16, 5, 0.4);
        let rows = |shift: u32, vectors: &'_ [Vec<f32>]| -> Vec<(u32, Vec<f32>)> {
            vectors
                .iter()
                .enumerate()
                .map(|(row, v)| (row as u32 * 2 + shift, v.clone()))
                .collect()
        };
        let index = indexed(Distance::Cosine, &vectors);
        let fit = |metric, rows: &[(u32, Vec<f32>)]| {
            let rows: Vec<(u32, &[f32])> =
                rows.iter().map(|(row, v)| (*row, v.as_slice())).collect();
            index.fit(metric, &rows)
        };
        let wider = grouped(27, 500, 17, 5, 0.4);
        assert_eq!(fit(Distance::Cosine, &rows(0, &vectors)), Ok(()));
        assert_eq!(fit(Distance::Dot, &rows(0, &vectors)), Err(Unfit::Metric));
        assert_eq!(
            fit(Distance::Cosine, &rows(0, &wider)),
            Err(Unfit::Dimensions)
        );
        assert_eq!(fit(Distance::Cosine, &rows(1, &vectors)), Err(Unfit::Rows));
        assert_eq!(
            fit(Distance::Cosine, &rows(0, &vectors[..499])),
            Err(Unfit::Rows)
        );
    }

    /// An index whose stored parts do not fit one another is refused when
    /// read: a width no rotation has, which would otherwise be sized by,
    /// and centroids, codes, factors or a count of clusters to scan that
    /// would otherwise panic at some later query. Whether it is an index of
    /// the vectors it is read for is not told here but by
    /// [`ClusteredIndex::fit`].
    #[test]
    fn an_index_whose_parts_do_not_fit_is_refused_on_load() {
        let index = indexed(Distance::L2, &grouped(21, 1000, 48, 8, 0.4));
        let bytes = rmp_serde::to_vec_named(&index).unwrap();
        type Corrupt = fn(&mut Wire);
        let reread = |corrupt: Corrupt| {
            let mut wire: Wire = rmp_serde::from_slice(&bytes).unwrap();
            corrupt(&mut wire);
            let bytes = rmp_serde::to_vec_named(&wire).unwrap();
            rmp_serde::from_slice::<ClusteredIndex>(&bytes).map(|index| index.len())
        };
        assert_eq!(reread(|_| {}).unwrap(), 1000);
        let corruptions: [(&str, Corrupt); 13] = [
            ("no clusters to scan", |wire| wire.probes = 0),
            ("more clusters to scan than there are", |wire| {
                wire.probes = usize::MAX
            }),
            ("no width", |wire| wire.rotation.width = 0),
            ("a width that is no power of two", |wire| {
                wire.rotation.width = 100
            }),
            ("a width beyond memory", |wire| {
                wire.rotation.width = 1 << 40
            }),
            ("a width the centroids and codes are not of", |wire| {
                wire.rotation.width = 128
            }),
            ("more dimensions than the width", |wire| {
                wire.dimensions = 65
            }),
            ("a centroid cut short", |wire| {
                wire.centroids.pop();
            }),
            ("codes cut short", |wire| {
                let blocks = &wire.clusters[0].blocks;
                let words = blocks.words();
                let shorter: Vec<u64> = blocks
                    .codes()
                    .chunks_exact(words)
                    .flat_map(|code| code[..words - 1].to_vec())
                    .collect();
                wire.clusters[0].blocks = Blocks::new(&shorter, words - 1);
            }),
            ("codes that are not whole rows", |wire| {
                wire.clusters[0].rows.pop();
                wire.clusters[0].factors.pop();
            }),
            ("a row without factors", |wire| {
                wire.clusters[0].factors.pop();
            }),
            ("a row in two clusters", |wire| {
                let row = wire.clusters[0].rows[0];
                wire.clusters[1].rows[0] = row;
            }),
            ("no clusters", |wire| {
                wire.clusters.clear();
                wire.centroids.clear();
            }),
        ];
        for (what, corrupt) in corruptions {
            assert!(reread(corrupt).is_err(), "an index with {what} was read");
        }
    }

    #[test]
    fn an_index_survives_the_wire() {
        let vectors = grouped(21, 1000, 48, 8, 0.4);
        let index = indexed(Distance::Dot, &vectors);
        let bytes = rmp_serde::to_vec_named(&index).unwrap();
        let back: ClusteredIndex = rmp_serde::from_slice(&bytes).unwrap();
        for query in vectors.iter().step_by(100) {
            let mut a = index.shortlist(query, 20, None, &[], &in_row_order);
            let mut b = back.shortlist(query, 20, None, &[], &in_row_order);
            a.sort_unstable();
            b.sort_unstable();
            assert_eq!(a, b);
        }
        assert_eq!(back.probes(), index.probes());
    }
}
