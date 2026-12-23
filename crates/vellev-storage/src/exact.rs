//! The true nearest rows of a collection, found in steps.
//!
//! A search over a large partition shortlists, and so may miss a near
//! neighbour. To say how often, something must find the nearest rows
//! another way: score every live row. That is too long to hold the state's
//! lock for, so it is done a few rows at a time, the lock let go between
//! steps ([`State::exact_step`]). Nothing here knows the state may have
//! changed between two steps: whoever takes them reads, in the same look
//! at the state as each step, the partition's position and layer
//! generation ([`crate::Partition::read_layers`]), and drops the scan if
//! either is not what it was when the scan began.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use vellev_core::{CollectionName, Distance, ObjectId};
use vellev_index::filter::{Filter, Predicate};
use vellev_index::vector::Scorer;

use crate::format::CollectionId;
use crate::state::State;
use crate::Result;

/// A row found, ordered nearest first, those at one distance by object id.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Found {
    distance: f32,
    id: ObjectId,
}

impl Eq for Found {}

impl PartialOrd for Found {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Found {
    fn cmp(&self, other: &Self) -> Ordering {
        self.distance
            .total_cmp(&other.distance)
            .then(self.id.cmp(&other.id))
    }
}

/// An exact scan under way: where it has got to in the state's layers, and
/// the nearest rows it has found so far. It holds nothing of the state, so
/// it may be kept while the state's lock is let go.
#[derive(Debug)]
pub struct ExactScan {
    collection: CollectionId,
    distance: Distance,
    vector: Vec<f32>,
    predicate: Option<Predicate>,
    limit: usize,
    /// The layer being read, as [`State::layers`] orders them, and the
    /// next row of it.
    layer: usize,
    row: usize,
    /// The nearest rows so far, the farthest of them on top.
    found: BinaryHeap<Found>,
    examined: u64,
    candidates: u64,
    done: bool,
}

impl ExactScan {
    /// The nearest rows found, nearest first, those at one distance in
    /// object id order, each with its distance as a search reports it. Once
    /// [`State::exact_step`] has said it is done, these are the nearest
    /// `limit` live rows of the collection that the filter allows.
    pub fn nearest(&self) -> Vec<(ObjectId, f32)> {
        let mut found: Vec<Found> = self.found.iter().copied().collect();
        found.sort_unstable();
        found.into_iter().map(|f| (f.id, f.distance)).collect()
    }

    /// How many rows of the layers it has looked at, whether or not it
    /// scored them.
    pub fn examined(&self) -> u64 {
        self.examined
    }

    /// How many rows of the collection the layers hold, live or not: all
    /// the rows of it the scan may score, known before the first step.
    pub fn candidates(&self) -> u64 {
        self.candidates
    }

    /// Whether [`State::exact_step`] has said the scan is done.
    pub fn is_done(&self) -> bool {
        self.done
    }
}

impl State {
    /// Begin an exact scan of `collection` for the `limit` rows nearest
    /// `vector` among those `filter` allows. Nothing is read until
    /// [`Self::exact_step`].
    pub fn exact_scan(
        &self,
        collection: &CollectionName,
        vector: &[f32],
        limit: usize,
        filter: Option<&Filter>,
    ) -> Result<ExactScan> {
        let (id, schema) = self.catalog().known(collection)?;
        schema.embedding.check(vector)?;
        let predicate = filter.map(|filter| filter.compile(schema)).transpose()?;
        let candidates = self
            .layers()
            .map(|layer| {
                layer
                    .indexes
                    .get(&id)
                    .map_or(0, |index| index.rows.rows().len())
            })
            .sum();
        Ok(ExactScan {
            collection: id,
            distance: schema.distance,
            vector: vector.to_vec(),
            predicate,
            limit,
            layer: 0,
            row: 0,
            found: BinaryHeap::new(),
            examined: 0,
            candidates,
            done: limit == 0,
        })
    }

    /// Look at the next rows of `scan`: as many as `max_bytes` of vectors
    /// cover, and at least one, so that a scan always goes on. Rows are
    /// read as they lie, each one's own properties tested against the
    /// filter, so a step costs what its rows do and no more, however large
    /// the layer. True once every row has been looked at.
    ///
    /// `scan` must be stepped against the state it began on: the same
    /// layers, in the same order. Stepped against another it does not panic
    /// but is wrong: a layer taken for another, rows read twice or not at
    /// all. Whoever steps it reads the partition's position and layer
    /// generation in the same look at the state as each step
    /// ([`crate::Partition::read_layers`]) and drops the scan if either is
    /// not what it was when the scan began. Any commit moves the position,
    /// so a partition written continuously rarely lets a scan finish.
    ///
    /// The step that looks at the last row says false if its budget ended
    /// with it; the next, which looks at nothing, says true.
    pub fn exact_step(&self, scan: &mut ExactScan, max_bytes: usize) -> bool {
        if scan.done {
            return true;
        }
        let row_bytes = scan.vector.len().saturating_mul(4).max(1);
        let mut budget = (max_bytes / row_bytes).max(1);
        let scorer = Scorer::new(scan.distance, &scan.vector);
        let layers = self.layers().skip(scan.layer);
        for layer in layers {
            while scan.row < layer.rows.len() {
                if budget == 0 {
                    return false;
                }
                budget -= 1;
                scan.examined += 1;
                let row = scan.row;
                scan.row += 1;
                if layer.rows[row].collection != scan.collection || layer.dead.holds(row as u32) {
                    continue;
                }
                let live = layer.live(row);
                let Some(vector) = live.vector else { continue };
                if let Some(predicate) = &scan.predicate {
                    if !predicate.matches(live.object) {
                        continue;
                    }
                }
                let found = Found {
                    distance: scorer.distance(vector),
                    id: live.object.id,
                };
                if scan.found.len() < scan.limit {
                    scan.found.push(found);
                } else if scan.found.peek().is_some_and(|farthest| found < *farthest) {
                    scan.found.pop();
                    scan.found.push(found);
                }
            }
            scan.layer += 1;
            scan.row = 0;
        }
        scan.done = true;
        true
    }
}
