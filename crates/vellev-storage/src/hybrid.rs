//! Vector and keyword search fused into one ranking.

use std::collections::HashMap;

use vellev_core::{CollectionName, Object, ObjectId};
use vellev_index::filter::Filter;
use vellev_index::fusion::{fuse, Fusion};

use crate::keyword::{searched, Keywords};
use crate::search::{Query, DEFAULT_OVERSAMPLE};
use crate::state::State;
use crate::{Result, StorageError, Work};

/// How much of a fused score is the vector search's to give.
pub const DEFAULT_ALPHA: f32 = 0.75;

/// How many results each search offers for fusing, when `limit` asks for
/// no more.
pub const DEFAULT_CANDIDATES: usize = 100;

/// The most rows a hybrid search that names no `oversample` asks each
/// segment that shortlists to score exactly, whatever its limit, unless
/// its fusion pool is larger: see [`default_oversample`].
pub const HYBRID_DEFAULT_RESCORE: usize = 2_048;

/// The oversample of a hybrid search for `limit` results that names none:
/// [`DEFAULT_OVERSAMPLE`], lowered for a large `limit` so that `limit`
/// times it is at most [`HYBRID_DEFAULT_RESCORE`], and never below 1.
pub fn default_oversample(limit: usize) -> usize {
    DEFAULT_OVERSAMPLE.min((HYBRID_DEFAULT_RESCORE / limit.max(1)).max(1))
}

/// What a hybrid search's vector leg offered for fusing: object ids and
/// distances, nearest first.
pub type VectorLeg = Vec<(ObjectId, f32)>;

#[derive(Debug, Clone)]
pub struct Hybrid<'a> {
    pub text: &'a str,
    /// What `text` means, when known. Without it the keyword search stands
    /// alone, with the whole weight.
    pub vector: Option<&'a [f32]>,
    /// The vector search's weight, from 0 to 1; the keyword search has the
    /// rest. A search with no weight is not run, though what it would have
    /// been asked is still checked.
    pub alpha: f32,
    pub fusion: Fusion,
    /// As [`Keywords::properties`].
    pub properties: &'a [(&'a str, f32)],
    pub limit: usize,
    /// How many results each search offers for fusing.
    pub candidates: usize,
    pub filter: Option<&'a Filter>,
    /// How many times `limit` rows the vector search scores exactly, and
    /// at least `candidates`: it scales the results asked for, not the
    /// pool fused from. Each segment that shortlists by one-bit codes
    /// scores up to that many of its own; the segments with a clustered
    /// index share it, less the nearest few each scores of its own (see
    /// `nearest_across` in `search.rs`); a segment too small to shortlist
    /// is scored whole. So is the memtable until it holds more allowed
    /// rows than a segment scores whole and is coded; then it shortlists
    /// as a one-bit segment does, besides its first [`crate::CODE_FROM`]
    /// rows, which are scored exactly.
    pub oversample: usize,
    /// As [`crate::Query::split`], for the vector search.
    pub split: usize,
}

impl<'a> Hybrid<'a> {
    pub fn matching(text: &'a str, vector: Option<&'a [f32]>, limit: usize) -> Self {
        Self {
            text,
            vector,
            alpha: DEFAULT_ALPHA,
            fusion: Fusion::default(),
            properties: &[],
            limit,
            candidates: DEFAULT_CANDIDATES,
            filter: None,
            oversample: DEFAULT_OVERSAMPLE,
            split: 1,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Fused<'a> {
    pub object: &'a Object,
    pub vector: Option<&'a [f32]>,
    /// Larger is better.
    pub score: f32,
    /// As [`crate::Hit`], when the vector search offered the object.
    pub distance: Option<f32>,
    pub certainty: Option<f32>,
    /// As [`crate::Scored`], when the keyword search offered the object.
    pub keyword: Option<f32>,
}

impl Fused<'_> {
    /// The object's version: of its properties and its stored vector.
    pub fn version(&self) -> vellev_core::Version {
        vellev_core::Version::of(&self.object.properties, self.vector)
    }
}

impl State {
    /// The collection's live objects that best match `query` by meaning and
    /// by wording together, best first. Equal scores are ordered by the
    /// keyword score, or without one the nearness, and then by object id.
    pub fn hybrid(
        &self,
        collection: &CollectionName,
        query: &Hybrid<'_>,
    ) -> Result<Vec<Fused<'_>>> {
        self.hybrid_counted(collection, query, &mut Work::default())
    }

    /// As [`Self::hybrid`], adding what both its legs did to `work`.
    pub fn hybrid_counted(
        &self,
        collection: &CollectionName,
        query: &Hybrid<'_>,
        work: &mut Work,
    ) -> Result<Vec<Fused<'_>>> {
        Ok(self.hybrid_with_leg(collection, query, work)?.0)
    }

    /// As [`Self::hybrid_counted`], with the list the vector leg offered
    /// for fusing: object ids and distances, nearest first, at most
    /// `candidates` of them, and none when no vector leg ran (no vector, or
    /// no weight on it). The fused answer is not that list, so the leg's own
    /// recall, which a sampler measures, is read from this.
    pub fn hybrid_with_leg(
        &self,
        collection: &CollectionName,
        query: &Hybrid<'_>,
        work: &mut Work,
    ) -> Result<(Vec<Fused<'_>>, VectorLeg)> {
        if !(0.0..=1.0).contains(&query.alpha) {
            return Err(StorageError::InvalidQuery(format!(
                "alpha must be from 0 to 1, not {}",
                query.alpha
            )));
        }
        let (_, schema) = self.catalog().known(collection)?;
        searched(schema, query.properties)?;
        query
            .vector
            .map_or(Ok(()), |vector| schema.embedding.check(vector))?;
        let alpha = query.vector.map_or(0.0, |_| query.alpha);
        let candidates = query.candidates.max(query.limit);
        let nearest = match query.vector {
            // The vector leg offers `candidates` for fusing, but scores
            // exactly only as many rows as the results asked for call for:
            // `limit × oversample`, or the pool itself if that is larger.
            // Scaling the pool instead scored a 12,800-row budget for ten
            // results, nearly every row of a mid-sized collection.
            Some(vector) if alpha > 0.0 => self.search_within(
                collection,
                &Query {
                    vector,
                    limit: candidates,
                    filter: query.filter,
                    oversample: query.oversample,
                    split: query.split,
                },
                query
                    .limit
                    .saturating_mul(query.oversample.max(1))
                    .max(candidates),
                work,
            )?,
            _ => Vec::new(),
        };
        let worded = if alpha < 1.0 {
            let keywords = Keywords {
                text: query.text,
                properties: query.properties,
                limit: candidates,
                filter: query.filter,
            };
            self.keyword_counted(collection, &keywords, work)?
        } else {
            Vec::new()
        };

        let leg: VectorLeg = nearest
            .iter()
            .map(|hit| (hit.object.id, hit.distance))
            .collect();
        let by_meaning: Vec<(ObjectId, f32)> = nearest
            .iter()
            .map(|hit| (hit.object.id, 1.0 - hit.distance))
            .collect();
        let by_wording: Vec<(ObjectId, f32)> = worded
            .iter()
            .map(|scored| (scored.object.id, scored.score))
            .collect();
        let hits: HashMap<ObjectId, &crate::Hit<'_>> =
            nearest.iter().map(|hit| (hit.object.id, hit)).collect();
        let scored: HashMap<ObjectId, &crate::Scored<'_>> = worded
            .iter()
            .map(|scored| (scored.object.id, scored))
            .collect();
        let ranked = fuse(query.fusion, alpha, &by_meaning, &by_wording, query.limit);
        let fused = ranked
            .into_iter()
            .map(|ranked| {
                let hit = hits.get(&ranked.key);
                let worded = scored.get(&ranked.key);
                let object = hit
                    .map(|hit| hit.object)
                    .or(worded.map(|scored| scored.object))
                    .expect("a fused object was offered by a search");
                Fused {
                    object,
                    vector: hit
                        .map(|hit| hit.vector)
                        .or(worded.and_then(|scored| scored.vector)),
                    score: ranked.score,
                    distance: hit.map(|hit| hit.distance),
                    certainty: hit.and_then(|hit| hit.certainty),
                    keyword: worded.map(|scored| scored.score),
                }
            })
            .collect();
        Ok((fused, leg))
    }
}
