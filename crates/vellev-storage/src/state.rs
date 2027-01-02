use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use vellev_index::curve::{Curve, Source};

use roaring::RoaringBitmap;
use vellev_core::{
    Collection, CollectionName, Distance, Embedding, Object, ObjectId, RequestId, Value, Version,
};
use vellev_index::clustered::{ClusteredIndex, Unfit};
use vellev_index::filter::{Filter, Predicate, RowIndex, RowValues};
use vellev_index::text::{
    dictionary_bytes, last_grown_at, table_bytes, FieldShape, TextIndex, Tokenized, Vocabulary,
    SCALES, VOCABULARY_OFF,
};
use vellev_index::vector::{BinaryIndex, Coded, Skipped, Ties, VectorIndex};

use crate::answers::Answers;
use crate::catalog::Catalog;
use crate::column::{frame_bytes, Column, Gathering};
use crate::coordinator::{Committed, Epoch, LogPosition};
use crate::draft::Draft;
use crate::format::FORMAT_VERSION;
use crate::format::{
    Answer, CollectionId, LogSegment, Manifest, Op, Row, SegmentCurve, SegmentFile, SegmentIndex,
    SegmentMeta,
};
use crate::freed::off_the_async_threads;
use crate::gate::Charge;
use crate::merge_builds::FlushShare;
use crate::merge_builds::MergeBuilds;
use crate::merge_builds::OnPool;
use crate::mutation::Mutation;
use crate::published::FreesHeld;
use crate::spill::{SpillAsked, SPILLED_AT_ONCE};
use crate::stopping::{MergeStage, Stopping};
use crate::{Result, StorageError};

type RowKey = (CollectionId, ObjectId);

/// Up to this many of a collection's rows a layer scores every one exactly
/// on a vector search; only beyond it is a vector index built, and with it
/// any approximation used. Scoring this many takes well under a millisecond.
pub(crate) const SHORTLIST_ABOVE: usize = 4_000;
/// A collection with more vectors than this in one segment gets a clustered
/// index, which takes a while to build and is kept in a file of its own, in
/// place of a scan of every code.
pub const CLUSTERED_ABOVE: usize = 200_000;

/// When segments are merged, and when one is large enough for a clustered
/// vector index.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Merging {
    /// A segment with at least this share of its rows dead is rewritten on
    /// its own, to give the space back.
    pub stale: f64,
    /// How long a run of adjacent small segments is when it is merged; one
    /// that can grow no further is merged at two. Fewer than two is taken as
    /// two.
    pub fanout: usize,
    /// The most live rows a merge produces; a segment holding under half
    /// of it counts as small.
    pub rows: usize,
    /// A collection with more vectors than this in one segment gets a
    /// clustered index.
    pub clustered_above: usize,
    /// How many rows a flush makes: in the size ratio, a segment of fewer
    /// live rows counts as this many.
    pub flush_rows: usize,
    /// The most a merge's build is reckoned to hold at its peak, in bytes,
    /// as it is planned: [`usize::MAX`] for no cap.
    pub build_at_most: usize,
    /// The most a run planned now may be reckoned to hold, for want of room
    /// in memory (DW-1052): [`usize::MAX`] for no such want. Unlike the cap
    /// it says nothing of which segments are full or over it.
    pub room: usize,
}

impl Merging {
    /// These, while dead rows are reclaimed: a segment is rewritten once
    /// at least [`crate::RECLAIMED_STALE`] of it is dead.
    pub(crate) fn reclaiming(self) -> Self {
        Self {
            stale: self.stale.min(crate::RECLAIMED_STALE),
            ..self
        }
    }
}

impl Default for Merging {
    fn default() -> Self {
        Self {
            stale: 0.5,
            fanout: 4,
            rows: 1_000_000,
            clustered_above: CLUSTERED_ABOVE,
            flush_rows: 50_000,
            build_at_most: usize::MAX,
            room: usize::MAX,
        }
    }
}

/// Whether the largest of `run`, as `(rows, live rows)`, holds no more live
/// rows than the others together, each counted as a flush's at least.
fn balanced(run: &[(usize, usize)], merging: &Merging) -> bool {
    // A floor past a merge's rows would count no differently, and could not
    // be summed.
    let floor = merging.flush_rows.min(merging.rows);
    let counted = run.iter().map(|&(_, live)| live.max(floor));
    let (all, most) = counted.fold((0, 0), |(all, most), live| (all + live, most.max(live)));
    most <= all - most
}

/// Whether a segment of `live` rows, a merge of it alone reckoned to hold
/// `reckoned`, is full: under half a merge's worth of rows and under half
/// the cap is what is not.
fn full(live: usize, reckoned: usize, merging: &Merging) -> bool {
    live >= merging.rows / 2 || reckoned >= merging.build_at_most.div_ceil(2)
}

/// What a plan comes to: the run of segments to merge next, if any is due.
#[derive(Debug, Default, PartialEq, Eq)]
struct Planned {
    run: Option<std::ops::Range<usize>>,
    /// The stale segments left as they are, their rewrite reckoned over the
    /// cap, by their places in the list: those before the first that fits.
    over_cap: Vec<usize>,
}

/// Whether a segment of `all`, `dead` of it dead, in rows or in bytes, is to
/// be rewritten for what has died in it.
fn is_stale(all: usize, dead: usize, merging: &Merging) -> bool {
    dead > 0 && dead as f64 >= all as f64 * merging.stale
}

/// [`planned_run_of`], a segment stale by the share of its rows that are dead.
#[cfg(test)]
fn planned_run(
    segments: &[(usize, usize)],
    merging: &Merging,
    reckoned: &dyn Fn(std::ops::Range<usize>) -> usize,
) -> Planned {
    let stale = |at: usize| {
        let (rows, live) = segments[at];
        is_stale(rows, rows - live, merging)
    };
    planned_run_of(segments, merging, reckoned, &stale)
}

/// The run of segments to merge next, of segments oldest first as
/// `(rows, live rows)`, `reckoned` saying what a merge of a run of them is
/// reckoned to hold, which no run planned takes past
/// [`Merging::build_at_most`], and `stale` which segment is to be rewritten
/// for what has died in it.
fn planned_run_of(
    segments: &[(usize, usize)],
    merging: &Merging,
    reckoned: &dyn Fn(std::ops::Range<usize>) -> usize,
    stale: &dyn Fn(usize) -> bool,
) -> Planned {
    let cap = merging.build_at_most;
    let fanout = merging.fanout.max(2);
    let mut planned = Planned::default();
    for at in 0..segments.len() {
        if !stale(at) {
            continue;
        }
        let alone = reckoned(at..at + 1);
        if alone <= cap.min(merging.room) {
            planned.run = Some(at..at + 1);
            return planned;
        }
        if alone > cap {
            planned.over_cap.push(at);
        }
    }
    // A segment is small while it holds under half a merge's worth of rows,
    // and is reckoned under half the cap: one that is not is full, and left
    // to be rewritten as it goes stale.
    let small: Vec<bool> = segments
        .iter()
        .enumerate()
        .map(|(at, &(_, live))| !full(live, reckoned(at..at + 1), merging))
        .collect();
    // A run of small ones is merged once it is `fanout` long, or once it is
    // as large as it can grow, the next being too many to add: flushes take
    // in what is written while they build, so they do not come out a neat
    // fraction of a merge.
    for start in 0..segments.len() {
        let mut end = start;
        let mut rows = 0;
        while end < segments.len()
            && small[end]
            && rows + segments[end].1 <= merging.rows
            && reckoned(start..end + 1) <= cap.min(merging.room)
        {
            rows += segments[end].1;
            end += 1;
        }
        let full = end < segments.len() && small[end]
            || rows >= merging.rows / 2
            || end > start && reckoned(start..end) >= cap.div_ceil(2);
        // The longest of it whose largest segment holds no more than the
        // rest: a merge at least doubles the segment each row is in, past a
        // flush's rows, so no row is written many times over.
        let mut held = end;
        while held > start + 1 && !balanced(&segments[start..held], merging) {
            held -= 1;
        }
        if held - start >= fanout || held - start >= 2 && held == end && full {
            planned.run = Some(start..held);
            break;
        }
    }
    planned
}

/// A run of adjacent segments to be replaced by one holding their live rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Merge {
    /// The segments' places in the list, oldest first.
    pub run: std::ops::Range<usize>,
    /// Their files' keys, to tell at commit time that the list is as it was.
    pub keys: Vec<String>,
}

/// How one collection's rows written since the last checkpoint are coded
/// for search (burst plan F2b).
#[derive(Debug, Clone, PartialEq)]
pub struct MemtableCoding {
    /// How many versions of the collection's rows with a vector have been
    /// applied since the checkpoint, dead or not: what decides coding.
    pub applied: usize,
    /// How many of the memtable's rows have a code.
    pub coded: usize,
    /// The centre the codes are taken about, in the rotated space.
    pub centre: Vec<f32>,
    /// A digest of the codes, bit for bit: see [`vellev_index`]'s
    /// `BinaryIndex::digest`.
    pub digest: u64,
}

/// What is indexed about one collection's rows in a layer: their filterable
/// values, their searchable text and, once there are too many to score one
/// by one, their vectors.
#[derive(Debug, Clone, Default)]
pub(crate) struct LayerIndex {
    pub rows: RowIndex,
    pub text: TextIndex,
    pub vectors: Option<Vectors>,
}

/// A layer's vector index: a scan of every code while the layer is small
/// enough, clusters of them above [`CLUSTERED_ABOVE`].
#[derive(Debug, Clone)]
pub(crate) enum Vectors {
    Binary(BinaryIndex),
    Clustered(Arc<ClusteredIndex>),
}

impl VectorIndex for Vectors {
    fn len(&self) -> usize {
        match self {
            Vectors::Binary(index) => index.len(),
            Vectors::Clustered(index) => index.len(),
        }
    }

    fn unmeasured(&self, only: Option<&RoaringBitmap>, skipped: &[bool]) -> Vec<u32> {
        match self {
            Vectors::Binary(index) => index.unmeasured(only, skipped),
            Vectors::Clustered(index) => index.unmeasured(only, skipped),
        }
    }

    fn estimates(
        &self,
        query: &[f32],
        count: usize,
        only: Option<&RoaringBitmap>,
        skipped: &[bool],
        ties: Ties<'_>,
    ) -> Vec<(f32, u32)> {
        match self {
            Vectors::Binary(index) => index.estimates(query, count, only, skipped, ties),
            Vectors::Clustered(index) => index.estimates(query, count, only, skipped, ties),
        }
    }
}

impl Vectors {
    /// As [`VectorIndex::unmeasured`], the dead rows given as either kind
    /// of [`Skipped`].
    pub(crate) fn unmeasured_skipping(
        &self,
        only: Option<&RoaringBitmap>,
        skipped: Skipped<'_>,
    ) -> Vec<u32> {
        match self {
            Vectors::Binary(index) => index.unmeasured_skipping(only, skipped),
            Vectors::Clustered(index) => index.unmeasured_skipping(only, skipped),
        }
    }
}

/// Clustered indexes read from a segment's index file, by collection.
pub(crate) type Stored = HashMap<CollectionId, Arc<ClusteredIndex>>;

/// The keys a segment and its companion files are written under.
#[derive(Debug, Clone)]
pub(crate) struct Names {
    pub segment: String,
    pub index: String,
    pub vectors: String,
}

/// What a segment to be written is made of, before it is named.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Shape {
    pub rows: usize,
    pub tombstones: usize,
    pub clustered: bool,
    pub vectors: bool,
}

impl Shape {
    /// Of a segment of `rows`, which have their vectors with them still.
    #[cfg(test)]
    pub fn of(catalog: &Catalog, rows: &[Row], tombstones: usize, clustered_above: usize) -> Self {
        let has = |row: usize| rows[row].object.vector.is_some();
        Self::by(catalog, rows, has, tombstones, clustered_above)
    }

    /// Of a segment of `rows`, whose vectors are gathered in `vectors`.
    pub fn of_gathered(
        catalog: &Catalog,
        rows: &[Row],
        vectors: &Gathering,
        tombstones: usize,
        clustered_above: usize,
    ) -> Self {
        let has = |row: usize| vectors.has(row);
        Self::by(catalog, rows, has, tombstones, clustered_above)
    }

    fn by(
        catalog: &Catalog,
        rows: &[Row],
        has: impl Fn(usize) -> bool,
        tombstones: usize,
        clustered_above: usize,
    ) -> Self {
        Self {
            rows: rows.len(),
            tombstones,
            clustered: clustered(catalog, rows, &has, clustered_above),
            vectors: (0..rows.len()).any(&has),
        }
    }
}

impl Names {
    /// How the manifest lists a segment of `shape` written under these
    /// names.
    pub fn meta(&self, shape: Shape) -> SegmentMeta {
        SegmentMeta {
            key: self.segment.clone(),
            rows: shape.rows as u64,
            tombstones: shape.tombstones as u64,
            index: shape.clustered.then(|| self.index.clone()),
            vectors: shape.vectors.then(|| self.vectors.clone()),
            // A new segment scans as its index was built: its curve comes
            // with the pass that makes one (recall note, R7).
            probes: vec![],
        }
    }
}

impl From<SegmentIndex> for Stored {
    fn from(index: SegmentIndex) -> Self {
        index.vectors.into_iter().collect()
    }
}

impl LayerIndex {
    fn insert(&mut self, schema: &Collection, row: u32, object: &Object) {
        self.rows.insert(schema, row, object);
        self.text.insert(schema, row, object);
    }
}

/// How many live rows of a collection have text in a property, and how many
/// words between them.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct FieldTotals {
    pub rows: u64,
    pub words: u64,
}

/// What keyword scoring needs to know about a collection's live rows as a
/// whole. It is moved with every row that becomes live or dead, so it is
/// exact at every position and costs a query nothing to read.
#[derive(Debug, Clone, Default)]
pub(crate) struct Corpus {
    pub objects: u64,
    pub fields: HashMap<String, FieldTotals>,
}

impl Corpus {
    fn count(&mut self, index: Option<&LayerIndex>, row: u32, live: bool) {
        let step = |total: &mut u64, by: u64| {
            *total = if live {
                *total + by
            } else {
                total.checked_sub(by).expect("a row dies once")
            };
        };
        step(&mut self.objects, 1);
        for (property, length) in index.into_iter().flat_map(|index| index.text.lengths(row)) {
            let field = match self.fields.get_mut(property) {
                Some(field) => field,
                None => self.fields.entry(property.to_string()).or_default(),
            };
            step(&mut field.rows, 1);
            step(&mut field.words, u64::from(length));
        }
    }
}

/// A layer's indexes, one per collection with rows in it. Like liveness
/// they are derived from the rows and never stored.
pub(crate) type Indexes = HashMap<CollectionId, LayerIndex>;

/// A live object, and its vector where the layer keeps the two apart.
#[derive(Debug, Clone, Copy)]
pub struct Live<'a> {
    pub object: &'a Object,
    pub vector: Option<&'a [f32]>,
}

impl Live<'_> {
    pub fn id(&self) -> ObjectId {
        self.object.id
    }

    /// The object whole, with its vector.
    pub fn to_object(self) -> Object {
        Object {
            vector: self.vector.map(<[f32]>::to_vec),
            ..self.object.clone()
        }
    }

    /// The object's version: of its properties and vector, as they are
    /// stored.
    pub fn version(&self) -> Version {
        Version::of(&self.object.properties, self.vector)
    }

    /// Whether this is `object`, vector and all.
    pub fn is(&self, object: &Object) -> bool {
        self.object.id == object.id
            && self.object.properties == object.properties
            && self.vector == object.vector.as_deref()
    }
}

/// The rows of one layer, a segment or the memtable, with what is known
/// about them. Later layers shadow earlier ones. A segment's rows carry no
/// vectors; its column does.
pub(crate) struct Layer<'a> {
    pub rows: &'a [Row],
    /// Which rows are dead: a byte a row for the memtable, a bit a row for
    /// a segment.
    pub dead: Skipped<'a>,
    /// How many of the rows are dead.
    pub deaths: usize,
    pub indexes: &'a Indexes,
    pub vectors: Option<&'a Column>,
    /// How many clusters each collection's clustered index scans, where
    /// the segment's curve says (recall note, R7); none for the memtable.
    pub curves: &'a [SegmentCurve],
}

impl<'a> Layer<'a> {
    pub fn vector(&self, row: usize) -> Option<&'a [f32]> {
        match self.vectors {
            Some(column) => column.get(row),
            None => self.rows[row].object.vector.as_deref(),
        }
    }

    pub fn id(&self, row: u32) -> ObjectId {
        self.rows[row as usize].object.id
    }

    pub fn live(&self, row: usize) -> Live<'a> {
        Live {
            object: &self.rows[row].object,
            vector: self.vector(row),
        }
    }
}

/// A segment as loaded: its file, without the rows' vectors, which are in
/// its column, and its indexes, built already or, failing that, read from
/// its index file as far as they were kept.
#[derive(Debug, Clone)]
pub(crate) struct Loaded {
    pub file: Arc<SegmentFile>,
    pub vectors: Arc<Column>,
    pub indexes: Option<Arc<Indexes>>,
    pub stored: Stored,
    /// How many threads split its rows' text at once, at the most, as its
    /// indexes were built here: 0 if they were not.
    pub tokenized_on: usize,
    /// How many of its rows' tokens were held at once, at the most, as its
    /// indexes were built here: 0 if they were not.
    pub tokenized_at_once: usize,
    /// What its rows and indexes come to, if worked out as they were built.
    pub parts: Option<Parts>,
    /// The index file the manifest named for it as these indexes were made,
    /// if it has been adopted, unless a load that held the segment did not
    /// take that file: a load whose manifest names another takes up that
    /// file alone.
    pub index_key: Option<String>,
    /// Set where a load that held the segment did not take the file its
    /// entry names. A first load sets none: what it cannot read it searches
    /// without, and that is counted by what the segment then lacks.
    pub not_taken: Option<NotTaken>,
    /// What a segment already in a state was charged; none for one this
    /// load reads.
    pub charged: Option<isize>,
}

/// That the index file a segment's entry names was not taken by this copy,
/// which searches as it did before. Kept with the segment, so that it is
/// adopted with the state that holds it and goes when the segment does.
#[derive(Debug, Clone)]
pub(crate) struct NotTaken {
    /// The file not taken: one named since is tried at once.
    pub index: String,
    /// How many times in a row it was not.
    pub tries: u32,
    /// Not tried again before this.
    pub until: tokio::time::Instant,
}

impl Loaded {
    pub fn fresh(file: SegmentFile, vectors: Column, stored: Stored) -> Self {
        Self {
            file: Arc::new(file),
            vectors: Arc::new(vectors),
            indexes: None,
            stored,
            tokenized_on: 0,
            tokenized_at_once: 0,
            parts: None,
            index_key: None,
            not_taken: None,
            charged: None,
        }
    }

    /// The segment, its indexes built already, searching with the clustered
    /// indexes of `stored`, read from the file under `index_key`: `None` if
    /// any of them does not fit its rows, or the file lacks one for a
    /// collection this searches by a clustered index.
    pub fn with_index(
        &self,
        stored: &Stored,
        index_key: String,
        catalog: &Catalog,
    ) -> Option<Self> {
        let mut indexes = Indexes::clone(self.indexes.as_deref()?);
        let lacks_one = indexes.iter().any(|(collection, index)| {
            matches!(index.vectors, Some(Vectors::Clustered(_)))
                && catalog.schema(*collection).is_some()
                && !stored.contains_key(collection)
        });
        if lacks_one {
            return None;
        }
        for (collection, clustered) in stored {
            // One of a collection dropped since is of no use, and no fault.
            let Some(schema) = catalog.schema(*collection) else {
                continue;
            };
            let rows: Vec<(u32, &[f32])> = self
                .file
                .rows
                .iter()
                .enumerate()
                .filter(|(_, row)| row.collection == *collection)
                .filter_map(|(row, _)| Some((row as u32, self.vectors.get(row)?)))
                .collect();
            clustered.fit(schema.distance, &rows).ok()?;
            indexes.get_mut(collection)?.vectors = Some(Vectors::Clustered(clustered.clone()));
        }
        Some(Self {
            indexes: Some(Arc::new(indexes)),
            // Worked out again, of the indexes it has now.
            parts: None,
            index_key: Some(index_key),
            not_taken: None,
            ..self.clone()
        })
    }

    /// Whether this is a segment held already whose indexes `catalog` has
    /// back a collection they have nothing of.
    pub(crate) fn to_index_again(&self, catalog: &Catalog) -> bool {
        (self.indexes.as_ref()).is_some_and(|held| self.lacking(held, catalog))
    }

    /// A segment held already, its indexes built again under `catalog`, and
    /// what that took. Where it had none of any collection, what they come
    /// to beyond their reckoning is added to its charge. Where it had some,
    /// those are made again too, and its charge was for them: it is charged
    /// afresh for the indexes alone, what its file takes beyond its
    /// reckoning left out. Only with nothing else being booked to the
    /// account meanwhile.
    pub(crate) fn indexed_again(self, key: &str, catalog: &Catalog) -> Result<(Self, isize)> {
        let had = (self.indexes.as_ref()).is_some_and(|held| !held.is_empty());
        let before = crate::account::net();
        let mut again = self.indexed_now(key, catalog)?;
        let took = before.zip(crate::account::net());
        let took = took.map(|(before, now)| now - before);
        let reckoned = again.indexes.as_deref().map_or(0, indexes_bytes)
            + again.parts.as_ref().map_or(0, Parts::resident);
        if let (Some(charged), Some(took)) = (again.charged, took) {
            let kept = if had { 0 } else { charged };
            again.charged = Some(kept + took - reckoned as isize);
        }
        Ok((again, took.unwrap_or(0)))
    }

    /// The segment with its indexes built, under the collections of
    /// `catalog`, so that building them need not wait for other segments.
    pub fn indexed_now(self, key: &str, catalog: &Catalog) -> Result<Self> {
        let (indexes, tokenized_on, tokenized_at_once) = self.indexed_on(key, catalog)?;
        // Here too, on the thread of this segment's own load, not on the
        // one that puts every segment together.
        let parts = Some(self.parts_of(&indexes));
        Ok(Self {
            indexes: Some(indexes),
            tokenized_on,
            tokenized_at_once,
            parts,
            ..self
        })
    }

    /// The segment's indexes under the collections of `catalog`, once the
    /// column is seen to fit the rows: those built already if they index
    /// every collection there that the segment has rows of, and otherwise
    /// built from its column. Indexes built while a collection was dropped
    /// have nothing of its rows, and a restore to before the drop brings
    /// the collection back: they are then built again, keeping whatever
    /// clustered indexes they had.
    fn indexed(&self, key: &str, catalog: &Catalog) -> Result<Arc<Indexes>> {
        self.indexed_on(key, catalog).map(|(indexes, ..)| indexes)
    }

    /// As [`Self::indexed`], with how many threads split the rows' text at
    /// once, at the most, and how many rows' tokens were held at once, if
    /// they were built here.
    fn indexed_on(&self, key: &str, catalog: &Catalog) -> Result<(Arc<Indexes>, usize, usize)> {
        if self.vectors.len() != self.file.rows.len() {
            return Err(StorageError::corrupt(
                key,
                "the vectors are not one per row",
            ));
        }
        let built = |stored: &Stored| {
            let column = |row| self.vectors.get(row);
            // Said once, as the segment is loaded: it is searched by a scan
            // of its codes from now until it is next merged.
            let unused = |collection: CollectionId, unfit: Unfit| {
                tracing::warn!(
                    key,
                    collection = collection.0,
                    %unfit,
                    "a segment's stored index is not used"
                );
            };
            let indexed = indexed_on(catalog, &self.file.rows, column, stored, unused, None);
            let threads = indexed.tokenized_on;
            (
                Arc::new(indexed.indexes),
                threads,
                indexed.tokenized_at_once,
            )
        };
        Ok(match &self.indexes {
            Some(indexes) if self.lacking(indexes, catalog) => built(&stored(key, indexes).into()),
            Some(indexes) => (indexes.clone(), 0, 0),
            None => built(&self.stored),
        })
    }

    /// What the segment's rows and `indexes` come to: those worked out as
    /// it was built, if `indexes` are still the ones it was built with,
    /// and otherwise afresh, as for indexes rebuilt for a collection a
    /// restore brought back.
    fn parts_of(&self, indexes: &Arc<Indexes>) -> Parts {
        let built = self
            .indexes
            .as_ref()
            .is_some_and(|built| Arc::ptr_eq(built, indexes));
        match (&self.parts, built) {
            (Some(parts), true) => parts.clone(),
            _ => Parts::of(&self.file, indexes),
        }
    }

    /// Whether `indexes` have nothing of a collection of `catalog` that the
    /// segment has rows of.
    fn lacking(&self, indexes: &Indexes, catalog: &Catalog) -> bool {
        let unindexed: Vec<CollectionId> = catalog
            .collections()
            .map(|(collection, _)| collection)
            .filter(|collection| !indexes.contains_key(collection))
            .collect();
        let rows = &self.file.rows;
        !unindexed.is_empty() && rows.iter().any(|row| unindexed.contains(&row.collection))
    }

    /// The segment as `meta` names it, seen to be fit to adopt, with its
    /// indexes built under the collections of `catalog` if they were not
    /// built already.
    pub fn fit(self, meta: SegmentMeta, catalog: &Catalog) -> Result<Fit> {
        let indexes = self.indexed(&meta.key, catalog)?;
        let parts = self.parts_of(&indexes);
        let Loaded { file, vectors, .. } = self;
        Ok(Fit {
            meta,
            file,
            vectors,
            indexes,
            parts,
        })
    }
}

impl Fit {
    /// The work of weighing what this holds, as the state will reckon it
    /// once adopted: a walk of its rows, for off the async threads.
    pub(crate) fn weighing(&self) -> impl FnOnce() -> usize + Send + 'static {
        let (file, vectors, indexes) = (
            self.file.clone(),
            self.vectors.clone(),
            self.indexes.clone(),
        );
        let parts = self.parts.resident();
        move || segment_bytes(&file.rows, &vectors) + indexes_bytes(&indexes) + parts
    }
}

/// A segment the writer built and loaded back, checked while that could
/// still fail and change nothing: its vectors are one per row and its
/// indexes built, so the state adopts it, once the commit that names it is
/// made, with nothing left that could fail part way.
#[derive(Debug)]
pub(crate) struct Fit {
    pub meta: SegmentMeta,
    file: Arc<SegmentFile>,
    vectors: Arc<Column>,
    indexes: Arc<Indexes>,
    parts: Parts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Location {
    /// A row index in the memtable.
    Memtable(usize),
    /// A segment's [`Segment::id`], and a row index in its file.
    Segment(usize, usize),
}

#[derive(Debug, Clone)]
struct Segment {
    /// Told as the segment is let go and freed, as a test asks. First of
    /// its fields, so that a test that holds it here holds the free.
    #[cfg(test)]
    probe: Option<Arc<Probe>>,
    /// What `live` knows the segment by, which does not move as segments
    /// before it are merged. Ids rise along [`State::segments`], so one is
    /// found by a binary search: a new segment takes one past the last, and
    /// a merged segment the first of its run's.
    id: usize,
    meta: SegmentMeta,
    file: Arc<SegmentFile>,
    vectors: Arc<Column>,
    indexes: Arc<Indexes>,
    dead: DeadRows,
    /// What its dead rows came to of [`Self::parts`].
    gone: Gone,
    /// About how many bytes the segment takes in memory.
    resident: usize,
    /// What the load that read it took for it beyond [`Self::resident`], or
    /// less than it: its share of the load's charge (node memory note,
    /// M6b). None until that load charges it.
    charged: Option<isize>,
    /// What its rows and indexes come to, for a merge's reckoning.
    parts: Parts,
    /// Set where the index file [`Self::meta`] names was not taken: the
    /// segment then lacks it, whatever it searches with.
    not_taken: Option<NotTaken>,
}

impl Segment {
    /// What its rows take between them, and what those of them that are dead
    /// do, in bytes: each row as [`Self::resident`] counts it, its vector only
    /// as far as vectors are held in memory. Both are kept as rows come and
    /// die.
    fn weights(&self) -> (usize, usize) {
        let vectors = self.vectors.resident();
        let values = self.vectors.values_bytes();
        let dead_vectors = match values {
            0 => 0,
            _ => (self.gone.values as u128 * vectors as u128 / values as u128) as usize,
        };
        let all = self.parts.held.saturating_add(vectors);
        (all, self.gone.held.saturating_add(dead_vectors).min(all))
    }
}

/// `held` less the share of it that `dead` bytes of `all` take.
fn live_share(held: usize, all: usize, dead: usize) -> usize {
    let live = all.saturating_sub(dead) as u128;
    (held as u128 * live / all.max(1) as u128) as usize
}

/// Where a segment a test probes has come to.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Probed {
    /// Let go by what held it, on that thread: it may be freed elsewhere.
    LetGo,
    /// Being freed, its last holder gone.
    Freed,
}

/// Tells a test where a segment has come to, on the thread that does it.
#[cfg(test)]
pub(crate) struct Probe(Arc<dyn Fn(Probed) + Send + Sync>);

#[cfg(test)]
impl std::fmt::Debug for Probe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Probe")
    }
}

#[cfg(test)]
impl Probe {
    pub(crate) fn new(told: Arc<dyn Fn(Probed) + Send + Sync>) -> Self {
        Self(told)
    }
}

#[cfg(test)]
impl Drop for Probe {
    fn drop(&mut self) {
        (self.0)(Probed::Freed);
    }
}

/// Which of a segment's rows are dead, a bit a row (row `n` bit `n % 64`
/// of word `n / 64`), and how many: the one record of it, an eighth of a
/// byte a row, which a clustered scan reads a word at a time (x86 profile).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DeadRows {
    words: Vec<u64>,
    rows: usize,
    count: usize,
}

/// What a merge takes of its run's segments under the state's lock, to
/// gather their rows from with no lock held: their files and vectors, which
/// are never changed in place, and their marks as they stood. Rows that die
/// after are carried out at the commit, as those that die as it builds are.
/// It holds the segments until its gather ends, from the plan on: so through
/// the wait for the gather's turn among the work off the async threads too,
/// and a restore that replaces them meanwhile leaves them held for that
/// wait, then for at most a chunk. What it held is freed off those threads,
/// however it is let go.
#[derive(Debug)]
pub(crate) struct Run {
    segments: Vec<(Arc<SegmentFile>, Arc<Column>)>,
    dead: Arc<[DeadRows]>,
    /// Whether anything older is left for the run's tombstones to act on.
    tombstones_act: bool,
    /// Told which thread freed it, as a test asks.
    #[cfg(test)]
    freed_on: Option<std::sync::mpsc::Sender<std::thread::ThreadId>>,
}

impl Drop for Run {
    /// Let go ungathered, as by a merge stopped before its gather begins,
    /// or one dropped: on an async thread, it may be the last to hold a
    /// replaced segment of a million rows.
    fn drop(&mut self) {
        let segments = std::mem::take(&mut self.segments);
        if segments.is_empty() {
            return;
        }
        #[cfg(test)]
        let freed_on = self.freed_on.take();
        let free = move || {
            drop(segments);
            #[cfg(test)]
            if let Some(freed_on) = freed_on {
                let _ = freed_on.send(std::thread::current().id());
            }
        };
        off_the_async_threads(free);
    }
}

impl Run {
    /// The marks as they stood: what the merge's commit holds them to.
    pub(crate) fn dead(&self) -> Arc<[DeadRows]> {
        self.dead.clone()
    }

    /// The segment that replaces the run: its live rows, oldest first, and
    /// its tombstones if there is anything older left for them to act on.
    /// `position` is the one the rows are taken at. The rows come without
    /// their vectors, which are gathered once into the merged segment's
    /// column, sized exactly beforehand: not copied into each row and then
    /// gathered again; and what the rows come to, as [`copied_bytes`]
    /// counts them.
    ///
    /// Before each `chunk` of a segment's rows, in sizing it and in copying
    /// it, `goes_on` is told how many are copied so far: `None` as soon as
    /// it says not, so that nothing runs on for more than a chunk past it.
    ///
    /// With `spill`, the vectors go to local disk as they are copied, if
    /// there are any: rows with none have no vectors file to take a spill
    /// up. A disk that fails it fails the merge: nothing the merge was
    /// planned on is left to go on from.
    pub(crate) fn merged(
        mut self,
        position: LogPosition,
        chunk: usize,
        spill: Option<SpillAsked>,
        mut goes_on: impl FnMut(usize) -> bool,
    ) -> Result<Option<(SegmentFile, Gathering, usize)>> {
        let segments = std::mem::take(&mut self.segments);
        let dead = self.dead.clone();
        let of = |rows: usize| {
            let chunks = (0..rows).step_by(chunk);
            chunks.map(move |from| from..(from + chunk).min(rows))
        };
        let (mut count, mut values) = (0, 0);
        for ((file, column), dead) in segments.iter().zip(dead.iter()) {
            for rows in of(file.rows.len()) {
                if !goes_on(0) {
                    return Ok(None);
                }
                for row in rows.filter(|row| !dead.is_dead(*row)) {
                    count += 1;
                    values += column.get(row).map_or(0, <[f32]>::len);
                }
            }
        }
        // Before the rows, so that what asks next comes after them.
        let tombstones: Vec<RowKey> = match self.tombstones_act {
            false => Vec::new(),
            true => {
                let mut seen = HashSet::new();
                segments
                    .iter()
                    .flat_map(|(file, _)| file.tombstones.iter().copied())
                    .filter(|key| seen.insert(*key))
                    .collect()
            }
        };
        let mut rows: Vec<Row> = Vec::with_capacity(count);
        let mut vectors = match spill.filter(|_| values > 0) {
            None => Gathering::with_capacity(values, count),
            Some(asked) => match asked.begin(frame_bytes(values, count) as u64)? {
                Some(spilling) => Gathering::spilled(values, count, spilling),
                None => return Ok(None),
            },
        };
        // What the rows copied come to, as they are, for the reckoning.
        let mut copied = 0;
        for ((file, column), dead) in segments.iter().zip(dead.iter()) {
            for at in of(file.rows.len()) {
                if !goes_on(rows.len()) {
                    return Ok(None);
                }
                for row in at.filter(|row| !dead.is_dead(*row)) {
                    let Row { collection, object } = &file.rows[row];
                    let vector = column.get(row);
                    if !vectors.with_room_for(vector.map_or(0, <[f32]>::len))? {
                        return Ok(None);
                    }
                    vectors.push(vector);
                    let row = Row {
                        collection: *collection,
                        object: Object {
                            id: object.id,
                            properties: object.properties.clone(),
                            vector: None,
                        },
                    };
                    copied += copied_bytes(&row);
                    rows.push(row);
                }
            }
        }
        let file = SegmentFile {
            position,
            rows,
            tombstones,
        };
        Ok(Some((file, vectors, copied)))
    }
}

#[cfg(test)]
std::thread_local! {
    /// How many rows this thread has read, by [`touch`].
    static TOUCHED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Count a row read, for a test that holds a walk over rows to where it may
/// run: said by what reads a row's marks, or its size, or which collection
/// it is of. Nothing outside a test.
#[inline(always)]
fn touch() {
    #[cfg(test)]
    TOUCHED.with(|touched| touched.set(touched.get() + 1));
}

/// What `work` comes to, and how many rows it read.
#[cfg(test)]
pub(crate) fn touching<T>(work: impl FnOnce() -> T) -> (T, usize) {
    let before = TOUCHED.with(std::cell::Cell::get);
    let done = work();
    (done, TOUCHED.with(std::cell::Cell::get) - before)
}

impl DeadRows {
    /// Of `rows` rows, those `dead` says.
    fn of(dead: impl ExactSizeIterator<Item = bool>) -> Self {
        let rows = dead.len();
        let mut words = vec![0u64; rows.div_ceil(64)];
        let mut count = 0;
        for (row, dead) in dead.enumerate() {
            if dead {
                words[row / 64] |= 1 << (row % 64);
                count += 1;
            }
        }
        Self { words, rows, count }
    }

    /// Whether `row` is dead; a row past the last is not.
    #[inline(always)]
    pub(crate) fn is_dead(&self, row: usize) -> bool {
        touch();
        self.words
            .get(row / 64)
            .is_some_and(|word| word >> (row % 64) & 1 == 1)
    }

    /// Mark `row` dead; whether it was live till now.
    pub(crate) fn mark(&mut self, row: usize) -> bool {
        debug_assert!(row < self.rows, "row {row} of {}", self.rows);
        let (word, bit) = (&mut self.words[row / 64], 1u64 << (row % 64));
        let was_live = *word & bit == 0;
        *word |= bit;
        self.count += usize::from(was_live);
        was_live
    }

    /// How many rows are dead.
    pub(crate) fn count(&self) -> usize {
        self.count
    }

    /// How many rows, dead or not.
    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// How many of the rows of the `block`th [`ROWS_IN_BLOCK`] are dead.
    fn dead_in_block(&self, block: usize) -> usize {
        let words = ROWS_IN_BLOCK / 64;
        let those = self.words.iter().skip(block * words).take(words);
        those.map(|word| word.count_ones() as usize).sum()
    }

    /// The marks as words, for a scan to read.
    pub(crate) fn as_words(&self) -> &[u64] {
        &self.words
    }

    /// Mark `row` live again, as only a test simulating a restore would.
    #[cfg(test)]
    fn revive(&mut self, row: usize) {
        if self.is_dead(row) {
            self.words[row / 64] &= !(1u64 << (row % 64));
            self.count -= 1;
        }
    }
}

/// About how many bytes a segment of `rows` with `vectors` takes in memory:
/// its rows and what indexes them, and its vectors if they are held in
/// memory rather than read in place.
fn segment_bytes(rows: &[Row], vectors: &Column) -> usize {
    rows.iter().map(row_bytes).sum::<usize>() + vectors.resident()
}

/// How many times its plan a merge build may hold at its peak, as the
/// reckoning's bounds have it: a cap is its allowance over this.
pub const PLANNED_FACTOR: usize = 2;

/// About what a merge is reckoned to hold for each row of 768 dimensions and
/// a short text, gathered on disk: what a cap is told in rows by.
pub const MERGE_ROW_BYTES: usize = 2_100;

/// How many merge builds an `allowance` of bytes is shared among, where none
/// is set.
pub fn merge_builds_for(allowance: usize) -> usize {
    let one = 2 * CLUSTERED_ABOVE * MERGE_ROW_BYTES * PLANNED_FACTOR;
    (allowance / one).max(1)
}

/// What a merge holds at its peak, reckoned by stage (node memory note,
/// §2.1, and merge note, §7.7): what it gathers, and on top of that the
/// most of what each stage of its build holds. Each is what the live rows of
/// the run's segments hold less what has died in them, as it is planned; the
/// rows and vectors are what was gathered once they are.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Reckoning {
    /// The rows copied, as [`copied_bytes`] counts them.
    pub rows: f64,
    /// Their vectors, of what is held in memory through the build: all of
    /// them gathered there; gathered on disk, only where each row's start.
    pub vectors: f64,
    /// A vectors frame's piece as it is written, gathered on disk: all that
    /// is in memory of it then, gone before anything else is built.
    pub piece: f64,
    /// What is in memory of that frame as it goes up, a store's part of it,
    /// beside what was built and the segment's frame.
    pub part: f64,
    /// The most a store holds of a frame going up, which `part` never
    /// passes, whatever frame was gathered: none, gathered in memory.
    pub part_at_most: f64,
    /// A clustered index's file: whole from when it is encoded, once the
    /// index is built, until the vectors have gone up.
    pub index_file: f64,
    /// The longest column of a clustered index, were one cluster to hold all
    /// its rows: held beside the file as it is encoded, and no longer.
    pub index_column: f64,
    /// What the run's tombstones take, if they are carried on.
    pub tombstones: f64,
    /// Their segment's frame, as [`encoded_bytes`] counts it.
    pub encoded: f64,
    /// What their indexes come to once built.
    pub indexed: f64,
    /// The most that indexing them holds, from the first chunk of tokens to
    /// the last.
    pub indexing: f64,
    /// The most that any collection's training holds, a build training one
    /// at a time: a clustered index's sample, rotated, its centroids, and for
    /// every row its code as it is made; or a scan of codes' centre's sample
    /// and what each row holds as it is coded.
    pub training: f64,
}

/// What a row holds as it is coded, past its code: its place in the list of
/// vectors a build makes of a collection, 24 bytes, and in what is measured
/// of them, 16, and the 24 of what coding sorts them by.
const CODING_EACH_ROW: f64 = 64.0;
/// What a row's code keeps besides its bits: its number and its factors.
const CODE_EACH_ROW: f64 = 12.0;
/// What a segment's encoding holds at its crest, for each byte of its frame:
/// the frame, once, as it is counted first and written where it stays (see
/// [`crate::format::encode_as`]). An index file holds beside it one column of
/// the cluster being written, which [`index_column_bytes`] counts.
pub const ENCODED_AT_PEAK: f64 = 1.0;

impl Reckoning {
    /// Add a clustered index to be built of `rows` vectors of `dimensions`:
    /// its file, and its longest column, one file being encoded at a time.
    fn index_of(&mut self, rows: f64, dimensions: usize) {
        self.index_file += index_file_bytes(rows, dimensions);
        self.index_column = self.index_column.max(index_column_bytes(rows, dimensions));
    }

    /// About how many bytes the merge holds at its peak.
    pub(crate) fn peak(&self) -> usize {
        let built = self.indexed + self.training.max(self.encoded * ENCODED_AT_PEAK);
        let holding = self.indexed + self.encoded + self.index_file;
        let staged = self
            .piece
            .max(self.indexing)
            .max(built)
            .max(holding + self.index_column)
            .max(holding + self.part);
        (self.rows + self.vectors + self.tombstones + staged) as usize
    }

    /// As reckoned at plan, its rows and vectors now what was gathered:
    /// `copied` bytes of rows as [`copied_bytes`] counts them, and `vectors`.
    /// What was planned from those rows moves with them, as rows may have
    /// died since.
    pub(crate) fn gathered(self, copied: usize, vectors: &Gathering) -> Self {
        let by = match self.rows > 0.0 {
            true => copied as f64 / self.rows,
            false => 1.0,
        };
        Self {
            rows: copied as f64,
            vectors: vectors.bytes() as f64,
            piece: vectors.piece_bytes() as f64,
            part: match vectors.is_spilled() {
                true => self.part_at_most.min(vectors.frame_bytes() as f64),
                false => 0.0,
            },
            encoded: self.encoded * by,
            indexed: self.indexed * by,
            index_file: self.index_file * by,
            index_column: self.index_column * by,
            indexing: self.indexing * by,
            ..self
        }
    }
}

/// How many rows a [`Block`] goes by: 16 words of a segment's [`DeadRows`].
const ROWS_IN_BLOCK: usize = 1_024;

/// [`ROWS_IN_BLOCK`] of a segment's rows, so that a plan can say which chunk
/// the tokens of those still live fall in.
#[derive(Debug, Clone, Copy, Default)]
struct Block {
    /// How many bytes of tokens they make.
    tokens: usize,
}

/// What a segment's rows and text come to for a merge's [`Reckoning`], past
/// what adds up: shared, as it is walked only once.
#[derive(Debug, Clone, Default)]
struct Walked {
    /// Each searchable property, by collection.
    fields: Vec<(CollectionId, String, FieldShape)>,
    /// Its rows, in order.
    blocks: Vec<Block>,
}

/// What a segment's dead rows came to of its [`Parts`], added to as each
/// dies: live is the one less the other, however unevenly the rows of each
/// collection died.
#[derive(Debug, Clone, Default, PartialEq)]
struct Gone {
    /// As [`copied_bytes`] and [`encoded_bytes`] count the rows.
    copied: usize,
    /// As [`object_bytes`] counts them.
    held: usize,
    encoded: usize,
    /// The bytes of their vectors' values.
    values: usize,
    /// How many of each collection's rows, and the bytes of the filter
    /// values they alone held and held at all.
    collections: HashMap<CollectionId, (usize, usize, usize)>,
    /// About how many bytes each block's rows take tokenized.
    tokens: Vec<usize>,
    /// How many of each field's holders, and of the rows that have it, in
    /// the order [`Walked`] has them.
    holders: Vec<usize>,
    with_field: Vec<usize>,
}

impl Gone {
    fn add(&mut self, row: &Row, at: usize, vectors: &Column, parts: &Parts) {
        let (copied, encoded) = row_sizes(row);
        self.copied += copied;
        self.encoded += encoded;
        self.held += object_bytes(&row.object);
        self.values += vectors.get(at).map_or(0, std::mem::size_of_val);
        let of = self.collections.entry(row.collection).or_default();
        let values = parts
            .collections
            .iter()
            .find(|filtered| filtered.collection == row.collection)
            .and_then(|filtered| {
                let by_row = &filtered.by_row;
                let of = by_row.binary_search_by_key(&(at as u32), |of| of.row);
                of.ok().map(|of| by_row[of])
            });
        let (alone, held) = values.map_or((0, 0), |of| (of.alone, of.held));
        *of = (of.0 + 1, of.1 + alone as usize, of.2 + held as usize);
        self.tokens.resize(parts.walked.blocks.len(), 0);
        self.holders.resize(parts.walked.fields.len(), 0);
        self.with_field.resize(parts.walked.fields.len(), 0);
        let fields = &parts.walked.fields;
        let first = fields.partition_point(|(collection, ..)| *collection < row.collection);
        let its = fields[first..]
            .iter()
            .take_while(|(collection, ..)| *collection == row.collection);
        let counts = self.holders[first..]
            .iter_mut()
            .zip(&mut self.with_field[first..]);
        for ((_, _, shape), (holders, with_field)) in its.zip(counts) {
            if let Ok(of) = shape.rows.binary_search(&(at as u32)) {
                *holders += shape.per_row[of] as usize;
                *with_field += 1;
                if let Some(tokens) = self.tokens.get_mut(at / ROWS_IN_BLOCK) {
                    *tokens += shape.row_bytes[of] as usize;
                }
            }
        }
    }

    /// What the rows `dead` marks come to, of a segment built with them.
    fn of(dead: &DeadRows, file: &SegmentFile, vectors: &Column, parts: &Parts) -> Self {
        let mut gone = Self::default();
        for (at, row) in file.rows.iter().enumerate() {
            if dead.is_dead(at) {
                gone.add(row, at, vectors, parts);
            }
        }
        gone
    }
}

/// What a segment holds of one collection indexed.
#[derive(Debug, Clone)]
struct Filtered {
    collection: CollectionId,
    rows: usize,
    /// The bytes of its filter index, of those the ones that are no value's,
    /// and what each row holds of the values, with their sum.
    index: usize,
    rest: usize,
    by_row: Arc<Vec<RowValues>>,
    held: usize,
}

/// What a segment's rows and indexes come to, for a merge's [`Reckoning`]:
/// worked out once, as the segment is built or loaded, off the state's
/// lock, so that planning a merge is a walk over its run's segments, not
/// over their rows.
#[derive(Debug, Clone, Default)]
pub(crate) struct Parts {
    /// Told as the last of the segment goes, however far it got, as a test
    /// asks: these go with it from its build on.
    #[cfg(test)]
    pub(crate) probe: Option<Arc<Probe>>,
    count: usize,
    /// Its rows, as [`copied_bytes`] counts them.
    copied: usize,
    /// Its rows, as [`object_bytes`] counts them: what [`Segment::resident`]
    /// counts them by.
    held: usize,
    /// How many tombstones it carries.
    tombstones: usize,
    /// Its frame's rows, as [`encoded_bytes`] counts them.
    encoded: usize,
    collections: Vec<Filtered>,
    walked: Arc<Walked>,
}

impl Parts {
    /// About how many bytes it takes in memory.
    fn resident(&self) -> usize {
        let values: usize = self
            .collections
            .iter()
            .map(|filtered| std::mem::size_of_val(filtered.by_row.as_slice()))
            .sum();
        let fields = self.walked.fields.iter();
        let fields: usize = fields.map(|(.., shape)| shape.resident()).sum();
        values + fields + std::mem::size_of_val(self.walked.blocks.as_slice())
    }

    /// Of a segment of `file`'s rows, indexed as `indexes`. A walk over
    /// every row, token and value, each once, on as many threads as there
    /// are to take them: the rows, a property's values and its tokens all at
    /// once.
    pub(crate) fn of(file: &SegmentFile, indexes: &Indexes) -> Self {
        use rayon::prelude::*;
        let rows = || {
            let sizes = file.rows.par_iter().map(row_sizes);
            let sizes: Vec<(usize, usize)> = sizes.collect();
            let (copied, encoded) = sizes.iter().fold((0, 0), |(a, b), (c, d)| (a + c, b + d));
            let held = file.rows.par_iter().map(|row| object_bytes(&row.object));
            (copied, encoded, held.sum::<usize>())
        };
        let indexed = || {
            let (mut collections, mut fields) = (Vec::new(), Vec::new());
            let mut tokens = vec![0; file.rows.len().div_ceil(ROWS_IN_BLOCK)];
            for (collection, index) in indexes {
                let ((bytes, (by_row, values)), shapes) = rayon::join(
                    || (index.rows.resident(), index.rows.held_by_row()),
                    || index.text.shapes(ROWS_IN_BLOCK, &mut tokens),
                );
                let rows = index.rows.rows().len() as usize;
                collections.push(Filtered {
                    collection: *collection,
                    rows,
                    index: bytes,
                    rest: bytes.saturating_sub(values),
                    held: by_row.iter().map(|of| of.held as usize).sum(),
                    by_row: Arc::new(by_row),
                });
                for (name, shape) in shapes {
                    fields.push((*collection, name.to_string(), shape));
                }
            }
            (collections, fields, tokens)
        };
        let ((copied, encoded, held), (collections, fields, tokens)) = rayon::join(rows, indexed);
        let blocks = tokens.into_iter().map(|tokens| Block { tokens }).collect();
        Self {
            #[cfg(test)]
            probe: None,
            count: file.rows.len(),
            copied,
            held,
            tombstones: file.tombstones.len(),
            encoded,
            collections,
            walked: Arc::new(Walked {
                fields: {
                    let mut fields = fields;
                    fields.sort_by_key(|(collection, ..)| *collection);
                    fields
                },
                blocks,
            }),
        }
    }
}

/// What a field keeps for each row that has it: the row and its length.
const ROW_AND_LENGTH: usize = 2 * std::mem::size_of::<u32>();

/// One property of a run's text: what its segments come to together.
#[derive(Debug, Default)]
struct RunField {
    /// How many segments hold it, how many tokens the most of them does,
    /// and how many all do, shared or not.
    segments: usize,
    most_tokens: usize,
    tokens: usize,
    token_bytes: usize,
    /// How many times its live rows hold a token, which is the most
    /// different tokens a merge of them can have, a sketch taking nothing
    /// away for the rows that die.
    live_holders: f64,
    /// Their live rows' postings, as [`FieldShape::postings`] tells them for
    /// each size of merged field.
    postings: [f64; SCALES],
    vocabulary: Vocabulary,
}

impl RunField {
    /// Add a segment's `shape`, of which `live` of the holders are in live
    /// rows, and `rows` of the rows that have the field are live. Of what it holds past
    /// its dictionary, a row and a length for each row that has the field go
    /// by the rows, and the postings by the holders.
    fn add(&mut self, shape: &FieldShape, live: f64, rows: f64) {
        self.segments += 1;
        self.most_tokens = self.most_tokens.max(shape.tokens);
        self.tokens += shape.tokens;
        self.token_bytes += shape.token_bytes;
        self.live_holders += shape.holders as f64 * live;
        for (postings, &of_shape) in self.postings.iter_mut().zip(&shape.postings) {
            let of_rows = (shape.rows.len() * ROW_AND_LENGTH).min(of_shape);
            *postings += of_rows as f64 * rows + (of_shape - of_rows) as f64 * live;
        }
        self.vocabulary.union(&shape.vocabulary);
    }

    /// Its postings, as those of the field its segments make together: as
    /// many times as large as each as there are segments.
    fn postings(&self) -> f64 {
        let scale = (self.segments.max(1) as f64).log2().round() as usize;
        self.postings[scale.min(SCALES - 1)]
    }

    /// How many different tokens the run holds: one segment's own count, or
    /// the sketches' together, which cannot be off past where the counts
    /// are, and no more than its live rows hold. `off` is how far over the
    /// sketch to go.
    fn merged_tokens(&self, off: f64) -> usize {
        let tokens = match self.segments {
            0 | 1 => self.most_tokens,
            _ => ((self.vocabulary.estimate() * off) as usize)
                .clamp(self.most_tokens, self.tokens.max(1)),
        };
        tokens.min(self.live_holders.ceil() as usize)
    }

    /// How many tokens its map is made for: as far over as a sketch can be
    /// off, a table being twice the size past a doubling, the larger for
    /// what the sketch can't tell. A run in that band is reckoned a table
    /// over.
    fn tabled_tokens(&self) -> usize {
        self.merged_tokens(1.0 + VOCABULARY_OFF)
    }

    /// What its dictionary comes to, merged.
    fn dictionary(&self) -> f64 {
        let (tokens, tabled) = (self.merged_tokens(1.0), self.tabled_tokens());
        let each = self.token_bytes as f64 / self.tokens.max(1) as f64;
        let bytes = dictionary_bytes(tokens, (tokens as f64 * each) as usize);
        (bytes - table_bytes(tokens) + table_bytes(tabled)) as f64
    }
}

/// The tokens of each chunk a build will tokenize of rows given in order, as
/// `(rows, bytes of tokens)` by [`Block`], each even within itself:
/// `TOKENIZED_AT_ONCE` rows at a time, however the rows fall across
/// segments.
fn chunked(rows: impl Iterator<Item = (f64, f64)>) -> Vec<(f64, f64)> {
    let at_once = TOKENIZED_AT_ONCE as f64;
    let mut chunks = Vec::new();
    let (mut held, mut tokens) = (0.0, 0.0);
    for (mut left, mut those) in rows {
        while left > 0.0 {
            let taken = left.min(at_once - held);
            let share = those * taken / left;
            (held, tokens) = (held + taken, tokens + share);
            (left, those) = (left - taken, those - share);
            if held >= at_once {
                chunks.push((held, tokens));
                (held, tokens) = (0.0, 0.0);
            }
        }
    }
    if held > 0.0 {
        chunks.push((held, tokens));
    }
    chunks
}

/// The most held while a run's rows are indexed, of `chunks` of them, past
/// what was gathered. The build makes each chunk's tokens before it indexes
/// any, so that a chunk's tokens lie beside the indexes of those before it;
/// `besides` is what else grows with the rows.
///
/// As a row's tokens are indexed they go, those new to the dictionary into
/// it: a chunk's crest lies between the index of those before it and of
/// those up to it, so it is reckoned at the latter, the sooner to count over,
/// and the dictionary whole from the first chunk, as most vocabularies are
/// nearly whole early on. And a map holds its old table beside its new as
/// it doubles, which is the crest of text of few repeats.
fn indexing_crest(chunks: &[(f64, f64)], fields: &[RunField], besides: f64) -> f64 {
    let dictionary: f64 = fields.iter().map(RunField::dictionary).sum();
    let postings: f64 = fields.iter().map(RunField::postings).sum();
    let rows: f64 = chunks.iter().map(|(rows, _)| rows).sum();
    let tokens: f64 = chunks.iter().map(|(_, tokens)| tokens).sum();
    let share = |rows_up_to: f64, tokens_up_to: f64| match tokens > 0.0 {
        true => tokens_up_to / tokens,
        false => rows_up_to / rows.max(1.0),
    };
    let (mut crest, mut rows_up_to, mut tokens_up_to) = (0.0f64, 0.0, 0.0);
    for (rows_of, tokens_of) in chunks {
        rows_up_to += rows_of;
        tokens_up_to += tokens_of;
        let index = dictionary + postings * share(rows_up_to, tokens_up_to);
        crest = crest.max(index + besides * rows_up_to / rows.max(1.0) + tokens_of);
    }
    for field in fields {
        let merged = field.tabled_tokens();
        let Some(grown_at) = last_grown_at(merged) else {
            continue;
        };
        let table = table_bytes(merged) as f64;
        let by_then = (grown_at as f64 / field.merged_tokens(1.0).max(1) as f64).min(1.0);
        let index = dictionary + postings - table;
        // What is left of the chunk that many tokens in.
        let mut before = 0.0;
        let tokens_left = chunks.iter().find_map(|(_, tokens_of)| {
            before += tokens_of;
            (before >= by_then * tokens).then_some(before - by_then * tokens)
        });
        let grown = (index + besides) * by_then + 1.5 * table + tokens_left.unwrap_or(0.0);
        crest = crest.max(grown);
    }
    crest
}

/// The bytes of a leaf of a row's map of properties, and of a node above
/// leaves, which adds its twelve edges.
const MAP_LEAF: usize = 11 * std::mem::size_of::<(String, Value)>() + 16;
const MAP_NODE: usize = MAP_LEAF + 12 * std::mem::size_of::<usize>();

/// What a row's map of `properties` properties holds in nodes, built in
/// order, as it is decoded and cloned: a leaf of 11, each later one of 7 as
/// the last leaf splits, and a node above every 12 leaves.
fn map_bytes(properties: usize) -> usize {
    match properties {
        0 => 0,
        1..=11 => MAP_LEAF,
        _ => {
            let leaves = 1 + (properties - 11).div_ceil(7);
            leaves * MAP_LEAF + (leaves - 1).div_ceil(11) * MAP_NODE
        }
    }
}

/// How many bytes a string of `length` takes in a frame, with its header.
fn framed_text(length: usize) -> usize {
    length
        + match length {
            ..=31 => 1,
            32..=255 => 2,
            256..=65_535 => 3,
            _ => 5,
        }
}

/// How long a date is as text in a frame: to the second, and in threes of
/// digits past it as far as it has them.
fn framed_date(date: &chrono::DateTime<chrono::Utc>) -> usize {
    use chrono::Timelike;
    20 + match date.nanosecond() {
        0 => 0,
        nanos if nanos.is_multiple_of(1_000_000) => 4,
        nanos if nanos.is_multiple_of(1_000) => 7,
        _ => 10,
    }
}

/// How many bytes an integer takes in a frame, with its header.
fn framed_int(value: i64) -> usize {
    match value {
        -32..=127 => 1,
        -128..=255 => 2,
        -32_768..=65_535 => 3,
        -2_147_483_648..=4_294_967_295 => 5,
        _ => 9,
    }
}

fn row_sizes(Row { object, .. }: &Row) -> (usize, usize) {
    // The field names of a row and its object, written in full.
    const FRAMED_ROW: usize = 62;
    let held = std::mem::size_of::<Row>() + map_bytes(object.properties.len());
    let (mut copied, mut encoded) = (held, FRAMED_ROW);
    for (name, value) in &object.properties {
        copied += name.len();
        encoded += framed_text(name.len());
        // A map of one entry, the value's kind by name.
        encoded += match value {
            Value::Text(text) => {
                copied += text.len();
                1 + framed_text(4) + framed_text(text.len())
            }
            Value::TextArray(texts) => {
                copied += texts.len() * std::mem::size_of::<String>();
                let mut framed = 1 + framed_text(9) + if texts.len() < 16 { 1 } else { 3 };
                for text in texts {
                    copied += text.len();
                    framed += framed_text(text.len());
                }
                framed
            }
            Value::Int(value) => 1 + framed_text(3) + framed_int(*value),
            Value::Number(_) => 1 + framed_text(6) + 9,
            Value::Bool(_) => 1 + framed_text(4) + 1,
            Value::Date(date) => 1 + framed_text(4) + framed_text(framed_date(date)),
        };
    }
    (copied, encoded)
}

/// About how many bytes a copy of a row takes, as [`row_sizes`] says.
fn copied_bytes(row: &Row) -> usize {
    row_sizes(row).0
}

/// What a tombstone takes in a frame: its collection and id, in a pair.
const FRAMED_TOMBSTONE: usize = 20;

/// How wide a collection of `dimensions` is rotated to: the next power of
/// two, 64 at the least.
fn rotated_width(dimensions: usize) -> f64 {
    dimensions.next_power_of_two().max(64) as f64
}

/// What the codes of `rows` vectors of `dimensions` hold once built, for a
/// scan of them.
fn coded_bytes(rows: f64, dimensions: usize) -> f64 {
    rows * (rotated_width(dimensions) / 8.0 + CODE_EACH_ROW)
}

/// About how many bytes coding `rows` vectors of `dimensions` holds as it
/// builds, past [`coded_bytes`]: its centre's sample, rotated, and what
/// each row holds as it is coded.
fn coding_bytes(rows: f64, dimensions: usize) -> f64 {
    rows.min(4_096.0) * (rotated_width(dimensions) * 4.0 + 24.0) + rows * CODING_EACH_ROW
}

/// About how many bytes training a clustered index of `rows` vectors of
/// `dimensions` holds: its sample of 64
/// rows a cluster, rotated to the next power of two wide, its centroids,
/// and every row's code and factors as they are made.
fn training_bytes(rows: f64, dimensions: usize) -> f64 {
    let width = rotated_width(dimensions);
    let clusters = clusters_of(rows);
    let sample = (clusters * 64.0).min(rows);
    sample * (width * 4.0 + 24.0) + clusters * width * 4.0 + rows * (width / 8.0 + 64.0)
}

/// How many clusters a clustered index of `rows` vectors trains.
fn clusters_of(rows: f64) -> f64 {
    rows.sqrt().clamp(1.0, 4096.0).floor()
}

/// What each row comes to in a clustered index's file past its code's bits:
/// its row's number, a `u32`, and its three `f32` factors.
const FILED_EACH_ROW: f64 = 16.0;

/// What each value of a centroid comes to in a clustered index's file: an
/// `f32`, which MessagePack writes after a byte that says so.
const FILED_EACH_VALUE: f64 = 5.0;

/// About how many bytes the file of a clustered index of `rows` vectors of
/// `dimensions` comes to, encoded before its merge's vectors go up and held
/// as they do: each row's code and what it keeps beside it, and the
/// centroids.
fn index_file_bytes(rows: f64, dimensions: usize) -> f64 {
    let width = rotated_width(dimensions);
    rows * (width / 8.0 + FILED_EACH_ROW) + clusters_of(rows) * width * FILED_EACH_VALUE
}

/// The bytes of the codes of `rows` vectors of `dimensions` in one cluster:
/// the longest column an index file of them can hold.
fn index_column_bytes(rows: f64, dimensions: usize) -> f64 {
    rows * rotated_width(dimensions) / 8.0
}

/// About how many bytes a segment's vector indexes take in memory: its
/// clustered indexes' codes, factors, rows and centroids, or its one-bit
/// codes.
fn indexes_bytes(indexes: &Indexes) -> usize {
    indexes
        .values()
        .map(|index| match &index.vectors {
            Some(Vectors::Clustered(clustered)) => clustered.resident(),
            Some(Vectors::Binary(codes)) => codes.resident(),
            None => 0,
        })
        .sum()
}

/// About what the row `mutation` writes would take, by what the mutation
/// itself carries: nothing for one that writes no row. A vector still to be
/// made is not counted, as the collection it would be made for is not known
/// to be there.
pub(crate) fn carried_bytes(mutation: &Mutation) -> usize {
    let json = |properties: &serde_json::Map<String, serde_json::Value>| {
        let values = properties.iter().map(|(name, value)| {
            let value = match value {
                serde_json::Value::String(text) => text.len() * 2,
                serde_json::Value::Array(texts) => texts
                    .iter()
                    .map(|text| text.as_str().map_or(0, str::len) * 2 + 24)
                    .sum(),
                _ => 0,
            };
            name.len() + 80 + value
        });
        ROW_BYTES + values.sum::<usize>()
    };
    match mutation {
        Mutation::Upsert {
            properties, vector, ..
        }
        | Mutation::Insert {
            properties, vector, ..
        }
        | Mutation::Patch {
            properties, vector, ..
        } => json(properties) + vector.as_ref().map_or(0, |vector| vector.len() * 4),
        Mutation::Increment { property, .. } => ROW_BYTES + property.len() + 80,
        Mutation::Append {
            property, values, ..
        } => {
            let values: usize = values.iter().map(|text| text.len() * 2 + 24).sum();
            ROW_BYTES + property.len() + 80 + values
        }
        _ => 0,
    }
}

/// What a row takes in [`row_bytes`] beside its own text and values.
const ROW_BYTES: usize = 160 + 64;

/// About how many bytes a row takes in memory, with its place among the
/// live rows and what the filter and keyword indexes hold of it: about as
/// much again as its text, and a little for each value.
fn row_bytes(Row { object, .. }: &Row) -> usize {
    touch();
    object_bytes(object)
}

/// What `object`'s vector takes of [`object_bytes`].
fn vector_bytes(object: &Object) -> usize {
    object.vector.as_ref().map_or(0, |vector| vector.len() * 4)
}

/// As [`row_bytes`], of an object.
pub(crate) fn object_bytes(object: &Object) -> usize {
    let properties: usize = object
        .properties
        .iter()
        .map(|(name, value)| {
            name.len()
                + 80
                + match value {
                    Value::Text(text) => text.len() * 2,
                    Value::TextArray(texts) => texts.iter().map(|text| text.len() * 2 + 24).sum(),
                    _ => 0,
                }
        })
        .sum();
    ROW_BYTES + properties + vector_bytes(object)
}

/// What the memtable's rows come to, added to as each is applied, dead or
/// not: by collection, so that a flush's reckoning can take out each one's
/// dead by its own share.
#[derive(Debug, Clone, Default)]
struct Sizes {
    collections: HashMap<CollectionId, RowSizes>,
    /// About how many bytes each [`ROWS_IN_BLOCK`] rows take tokenized, so
    /// that a flush's reckoning can say which chunk they fall in.
    tokens: Blocks,
}

/// A collection's rows, as [`row_sizes`] counts each and by their vectors'
/// bytes.
#[derive(Debug, Clone, Copy, Default)]
struct RowSizes {
    copied: usize,
    encoded: usize,
    values: usize,
}

impl Sizes {
    fn add(&mut self, row: &Row) {
        let (copied, encoded) = row_sizes(row);
        let of = self.collections.entry(row.collection).or_default();
        of.copied += copied;
        of.encoded += encoded;
        let vector = row.object.vector.as_deref();
        of.values += vector.map_or(0, std::mem::size_of_val);
    }
}

/// Token bytes by block of rows, in row order.
#[derive(Debug, Clone, Default)]
struct Blocks(Vec<usize>);

impl Blocks {
    fn add(&mut self, row: usize, bytes: usize) {
        let block = row / ROWS_IN_BLOCK;
        if block >= self.0.len() {
            self.0.resize(block + 1, 0);
        }
        self.0[block] += bytes;
    }
}

/// About how many bytes the rows `index` holds take tokenized: from running
/// totals, so that a row's is what it grows by as the row goes in.
fn tokenized_bytes(index: &LayerIndex) -> usize {
    index
        .text
        .tallies()
        .map(|tally| tally.tokenized_bytes)
        .sum()
}

#[derive(Debug, Clone, Default)]
struct Memtable {
    rows: Vec<Row>,
    dead: Vec<bool>,
    deaths: usize,
    /// What the dead among `rows` take of `bytes`.
    dead_bytes: usize,
    /// What the vectors of the live among `rows` take.
    vectors: usize,
    /// The rows deleted since the last checkpoint. Keyed, as every upsert
    /// looks its row up among them while the state is locked to apply it,
    /// and there may be millions: a scan would cost far more than the
    /// writer's bound in memory allows for (DW-1173).
    tombstones: BTreeSet<RowKey>,
    indexes: Indexes,
    /// About how many bytes `rows` take, with what indexes them.
    bytes: usize,
    /// What replaying logs into these rows took beyond what they are
    /// reckoned at, or less than it, until the first flush.
    charged: isize,
    /// What `rows` come to for a flush's reckoning.
    sizes: Sizes,
    /// For each collection, how many versions of its rows with a vector
    /// have been applied since the checkpoint, dead or not: what decides
    /// when its rows are coded (see [`CODE_FROM`]). It only rises.
    applied: HashMap<CollectionId, usize>,
    /// Moved on whenever a collection's memtable is coded afresh or let
    /// go, so that codes prepared before are known for another centre's.
    /// Unique in the process, not just in this state, so that codes
    /// prepared from a state another has since replaced are known too.
    coding: Coding,
}

/// A coding generation: drawn from one count for the whole process, so
/// that no two states, and no two codings of one, share one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Coding(u64);

impl Coding {
    fn next() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }
}

impl Default for Coding {
    fn default() -> Self {
        Self::next()
    }
}

/// Codes worked out for a log's rows before it is applied: see
/// [`State::prepared`]. Keyed by the row's place among the log's ops.
#[derive(Debug, Default)]
pub(crate) struct Prepared {
    coding: Option<Coding>,
    codes: HashMap<usize, Option<Coded>>,
    /// Each upsert's text split into tokens, with the searchable properties
    /// of its collection it was split by: used only if they are still the
    /// searchable properties as the upsert is applied.
    texts: HashMap<usize, (std::sync::Arc<Vec<String>>, Tokenized)>,
}

/// The searchable properties of `schema`, in its order: what splitting an
/// object's text into tokens depends on.
fn searchable(schema: &Collection) -> Vec<String> {
    schema
        .properties
        .iter()
        .filter(|property| property.searchable)
        .map(|property| property.name.clone())
        .collect()
}

/// The memtable a flush keeps, made before the state is locked to adopt
/// the flush: see [`State::kept`].
#[derive(Debug)]
pub(crate) struct Kept {
    held: usize,
    rows: usize,
    indexes: Indexes,
    applied: HashMap<CollectionId, usize>,
    sizes: Sizes,
}

/// From how many versions of a collection's rows with a vector applied
/// since the checkpoint the memtable's rows of it are coded one bit a
/// dimension, for a search to shortlist as it does a segment's (burst plan
/// F2b). The codes are taken about the mean of those first versions, dead
/// or not, in log order: what any copy replaying the log from the same
/// checkpoint arrives at too. Once coded, the memtable stays coded until
/// it is flushed, however many of its rows die.
///
/// Those first versions are never coded, and are scored exactly beside the
/// shortlist: reaching the threshold sums them and codes nothing, so that
/// the apply that does it holds the lock readers wait on for well under a
/// millisecond.
pub const CODE_FROM: usize = 1_024;

/// The memtable's rows of `collection` with a vector, centred on the mean
/// of the first [`CODE_FROM`] of them in row order, which is log order
/// since the checkpoint: those first rows taken to be scored exactly and
/// never coded, every row after them coded. At the threshold that is a sum
/// and no code; at a flush, a code for each row kept past the first
/// [`CODE_FROM`], as applying them would have made.
fn coded(rows: &[Row], collection: CollectionId, metric: Distance) -> Option<Vectors> {
    let vectored: Vec<(u32, &[f32])> = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row.collection == collection)
        .filter_map(|(at, row)| Some((at as u32, row.object.vector.as_deref()?)))
        .collect();
    let first: Vec<&[f32]> = vectored
        .iter()
        .take(CODE_FROM)
        .map(|(_, vector)| *vector)
        .collect();
    let mut codes = BinaryIndex::about_mean(metric, &first)?;
    for (at, (row, vector)) in vectored.iter().enumerate() {
        match at < CODE_FROM {
            true => codes.push_exact(*row),
            false => codes.push(*row, vector),
        }
    }
    Some(Vectors::Binary(codes))
}

/// What a partition's live rows are kept in while segments are attached:
/// the ordered map itself, or a hashed one that is ordered once, when all
/// are in.
trait LiveRows {
    /// Make `location` the live row of `key`; the one it replaces.
    fn put(&mut self, key: RowKey, location: Location) -> Option<Location>;
    /// Remove the live row of `key`.
    fn take(&mut self, key: &RowKey) -> Option<Location>;
}

impl LiveRows for BTreeMap<RowKey, Location> {
    fn put(&mut self, key: RowKey, location: Location) -> Option<Location> {
        self.insert(key, location)
    }
    fn take(&mut self, key: &RowKey) -> Option<Location> {
        self.remove(key)
    }
}

impl LiveRows for HashMap<RowKey, Location> {
    fn put(&mut self, key: RowKey, location: Location) -> Option<Location> {
        self.insert(key, location)
    }
    fn take(&mut self, key: &RowKey) -> Option<Location> {
        self.remove(key)
    }
}

/// A partition in memory as of one position: flushed segments, the rows
/// written since the last checkpoint, and which row is the live one for each
/// key. Liveness is derived on load and never stored; it is a function of the
/// committed files.
#[derive(Debug, Clone, Default)]
pub struct State {
    /// What the load that last charged the segments took for those it read,
    /// with `again`, what it took to index again those held already. Where it
    /// read no segment, the excess is taken off, and is in
    /// [`Self::built_took`]. The memtable's share is worked out from it.
    segments_took: isize,
    /// What the load that made this state took to build what it holds over
    /// every row, its row map among it: no one segment's, and made afresh by
    /// each load, so never carried to the next.
    built_took: isize,
    /// How many rows were live as the load charged [`Self::built_took`],
    /// which is charged in the share of them that still are. Counted after the
    /// manifest's own logs are replayed, `built_took` measured before: not
    /// the same moment. Where an open replays in lots, it is counted before
    /// those logs are replayed, not after.
    built_over: usize,
    position: LogPosition,
    head: Option<String>,
    /// The latest checkpoint's key.
    checkpoint: Option<String>,
    catalog: Catalog,
    /// The least id a restore's checkpoint may give out next: see
    /// [`Self::lost_at`] and [`Self::carry`].
    ids_from: u64,
    segments: Vec<Segment>,
    memtable: Memtable,
    /// Where the live row of each key lies, in key order: a collection's
    /// live rows are a range of it, by id, which is how they are paged.
    live: BTreeMap<RowKey, Location>,
    /// How many `live` entries a flush has visited to renumber the rows it
    /// keeps: a test's count of the work done under the write lock.
    #[cfg(test)]
    flush_visits: usize,
    /// How many flushes have swapped in a memtable made beforehand. A test's
    /// count, by which it knows which way a flush went.
    #[cfg(test)]
    flushes_swapped: usize,
    /// How many `live` entries a merge has visited to place its run's rows:
    /// a test's count of the work done under the write lock.
    #[cfg(test)]
    merge_visits: usize,
    corpora: HashMap<CollectionId, Corpus>,
    /// The logs applied since the last checkpoint, oldest first: what is
    /// in the memtable and in no segment.
    since: Vec<String>,
    answers: Answers,
    texts_applied: TextsApplied,
    /// What tells this content from an earlier of the same name that it
    /// may have gone backwards to: as the coordinator said with the head
    /// this state is at, and moved with it, never apart from it (DW-672).
    epoch: Epoch,
}

/// How the text of the upserts a state applied was split into tokens: by
/// [`State::prepared`], before the state was locked, or under the lock,
/// because it was not prepared or the searchable properties it was split
/// by had changed. Counted so a test can hold that prepared tokens are
/// used, and not split again under the lock.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TextsApplied {
    /// Upserts indexed with the tokens prepared for them.
    pub prepared: usize,
    /// Upserts whose text was split into tokens under the lock.
    pub under_lock: usize,
}

/// What a checkpoint takes out of the state: the rows and indexes a flush
/// takes out of the memtable, and the segments a merge replaces. Freeing it
/// takes long enough that it is better done without holding the state: of
/// replaced segments, most of what a merge's commit would hold the state's
/// write lock for (node memory note, §2.9).
pub(crate) struct Discarded {
    /// Told as it is freed, as a test asks.
    #[cfg(test)]
    pub(crate) probe: Option<Arc<Probe>>,
    /// Where a test holds its free, if it does.
    pub(crate) held: Option<Arc<FreesHeld>>,
    /// What its free holds, to be heard of: see [`crate::freed::Whole`].
    pub(crate) whole: Option<crate::freed::Whole>,
    rows: Vec<Row>,
    indexes: Indexes,
    segments: Vec<Segment>,
    /// About how many bytes the state's figures counted it at.
    bytes: usize,
    /// Those bytes as counted until they are freed, if they are.
    counted: Vec<Counted>,
    /// And as charged to the allowance on merges until then, if a merge
    /// replaced segments.
    charged: Option<Charge>,
}

/// `bytes` counted in `freeing` until this goes.
struct Counted {
    freeing: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.freeing.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

impl Discarded {
    /// This, and the segments `replaced` holds: what a merge's commit takes
    /// out of the state, along with what the flush committed with it does.
    pub(crate) fn and(mut self, mut replaced: Discarded) -> Discarded {
        self.segments.append(&mut replaced.segments);
        self.bytes += replaced.bytes;
        self
    }

    /// Count it in `freeing`, as it leaves what the state comes to, until
    /// it is freed.
    pub(crate) fn count_in(&mut self, freeing: &Arc<AtomicUsize>) {
        let bytes = self.bytes;
        freeing.fetch_add(bytes, Ordering::SeqCst);
        let freeing = freeing.clone();
        self.counted.push(Counted { freeing, bytes });
    }

    /// Charge it to `builds`' allowance until it is freed, if a merge
    /// replaced segments: they are held beside whatever is built.
    pub(crate) fn charge_to(&mut self, builds: &MergeBuilds) {
        if self.replaced() {
            self.charged = Some(builds.charge(self.bytes));
        }
    }

    /// Whether it holds segments a merge replaced: all of it then goes on
    /// alone, the rows of the flush committed with them too.
    pub(crate) fn replaced(&self) -> bool {
        !self.segments.is_empty()
    }

    /// Free it here: for a thread off the async ones.
    pub(crate) fn free(mut self) {
        self.taken()();
    }

    /// What frees all it holds, which leaves it nothing to free.
    fn taken(&mut self) -> impl FnOnce() + Send + 'static {
        let rows = std::mem::take(&mut self.rows);
        let indexes = std::mem::take(&mut self.indexes);
        let segments = std::mem::take(&mut self.segments);
        let counted = std::mem::take(&mut self.counted);
        let charged = self.charged.take();
        let held = self.held.take();
        #[cfg(test)]
        let probe = self.probe.take();
        move || {
            if let Some(held) = held {
                held.wait();
            }
            #[cfg(test)]
            drop(probe);
            drop((segments, rows, indexes));
            drop((counted, charged));
        }
    }
}

impl Drop for Discarded {
    /// Let go on an async thread, as a merge's commit lets it go, and as a
    /// checkpoint dropped once adopted does where it stood: it may be the
    /// last to hold a replaced segment of a million rows. What lets it go
    /// holds the building lock, and whatever waits for that, as a flush
    /// does, would wait for a turn and the free too.
    fn drop(&mut self) {
        #[cfg(test)]
        for segment in &self.segments {
            if let Some(probe) = &segment.probe {
                (probe.0)(Probed::LetGo);
            }
        }
        if self.rows.is_empty() && self.indexes.is_empty() && self.segments.is_empty() {
            return;
        }
        let (whole, free) = (self.whole.take(), self.taken());
        match whole {
            Some(whole) => {
                crate::freed::carrying(Some(whole), || off_the_async_threads(free));
            }
            None => off_the_async_threads(free),
        }
    }
}

/// What a flush takes from the state to build its segment while commits go
/// on: the memtable's live rows and tombstones at `position`, and where
/// each row lies in the memtable.
#[derive(Debug)]
pub(crate) struct Snapshot {
    pub position: LogPosition,
    pub checkpoint: Option<String>,
    pub catalog: Catalog,
    /// The rows taken, without their vectors, which are in `vectors`.
    pub rows: Vec<Row>,
    /// The rows' vectors, gathered once into the frame of the column the
    /// flushed segment keeps, rather than copied with each row and gathered
    /// again.
    vectors: Gathering,
    pub tombstones: Vec<RowKey>,
    /// Where each of `rows` lies in the memtable.
    at: Vec<usize>,
    /// How many rows the memtable held: every one of them is in the
    /// flushed segment or dead by the time the flush is adopted.
    held: usize,
    /// How many of the logs since the checkpoint it covers.
    logs: usize,
    /// What the flush of it is counted to hold, until it is adopted or
    /// dropped: see [`FlushShare`].
    pub share: Option<Arc<FlushShare>>,
}

#[cfg(test)]
impl State {
    /// Have each segment held now tell `told` where it comes to.
    pub(crate) fn probe_segments(&mut self, told: Arc<dyn Fn(Probed) + Send + Sync>) {
        for segment in &mut self.segments {
            segment.probe = Some(Arc::new(Probe(told.clone())));
        }
    }

    /// What the segments held now are counted to take.
    pub(crate) fn segments_held(&self) -> usize {
        self.segments.iter().map(|segment| segment.resident).sum()
    }

    /// Move the state on to `position` with nothing committed there, as
    /// nothing a writer lets happen does.
    pub(crate) fn moved_to(&mut self, position: LogPosition) {
        self.position = position;
    }
}

impl Snapshot {
    /// How many rows the memtable held as it was taken: what the
    /// checkpoint takes out of memory.
    pub(crate) fn held(&self) -> usize {
        self.held
    }

    /// The taken rows' vectors as gathered, taken out of the snapshot, to
    /// be sealed into their column where nothing waits on it.
    pub(crate) fn gathered(&mut self) -> Gathering {
        std::mem::replace(&mut self.vectors, Gathering::with_capacity(0, 0))
    }
}

#[cfg(test)]
impl Snapshot {
    /// The taken rows with their vectors put back, as a segment file's rows
    /// carry them before they are built.
    pub(crate) fn rows_with_vectors(&self) -> Vec<Row> {
        self.rows
            .iter()
            .enumerate()
            .map(|(n, row)| {
                let mut row = row.clone();
                row.object.vector = self.vectors.get(n).map(<[f32]>::to_vec);
                row
            })
            .collect()
    }

    /// As this, having taken none of the rows there were.
    pub(crate) fn taking_none(self) -> Self {
        Self {
            at: Vec::new(),
            ..self
        }
    }

    /// As this, taken of a memtable of `held` rows.
    pub(crate) fn of(self, held: usize) -> Self {
        Self { held, ..self }
    }
}

/// As [`indexed_stopping`], which nothing stops.
pub(crate) fn indexed_on<'a>(
    catalog: &Catalog,
    rows: &'a [Row],
    vector_of: impl Fn(usize) -> Option<&'a [f32]> + Sync,
    stored: &Stored,
    unused: impl Fn(CollectionId, Unfit),
    clustered_above: Option<usize>,
) -> Indexed {
    let never = Stopping::never();
    match indexed_stopping(
        catalog,
        rows,
        vector_of,
        stored,
        unused,
        clustered_above,
        &never,
        OnPool::global(),
    ) {
        Some(indexed) => indexed,
        None => unreachable!("indexing nothing stops is never stopped"),
    }
}

/// How many rows the indexing of filterable values and text goes through
/// between askings of its stop.
const ROWS_BETWEEN_ASKING: usize = 4_096;

/// How many rows' text a build holds tokenized at once, at the most: as a
/// merge, a flush or a load of a segment index its rows, not as logs are
/// replayed, which are prepared a log at a time. A bound in rows, not bytes:
/// a chunk of long documents holds what they come to, which the reckoning
/// counts. For tests that hold it to that, not for use.
#[doc(hidden)]
pub const TOKENIZED_AT_ONCE: usize = 16_384;

/// A segment's rows indexed, and how their text went.
#[derive(Debug)]
pub(crate) struct Indexed {
    pub indexes: Indexes,
    /// How many threads split the rows' text at once, at the most.
    pub tokenized_on: usize,
    /// How many rows' tokens were held at once, at the most: split and not
    /// yet indexed. The rows the build counts in, which is its chunks' size:
    /// it cannot see tokens kept on after they are indexed, as the counting
    /// allocator of `flush_memory` does.
    pub tokenized_at_once: usize,
}

/// Index `rows` for filtering, keyword search and vector search, for the
/// collections `catalog` knows, numbered as the rows lie. A clustered index
/// in `stored` for a collection is used rather than built again if it is
/// one of just the collection's rows with vectors here, of their
/// dimensions and by its metric, and `unused` is told of one that is not;
/// otherwise one is built for a collection with
/// more vectors than `clustered_above`, when that is given, which only the
/// writer does. The filter indexes are summarised, the rows being all
/// there will be. An index built under an older catalog stays right: a
/// property never changes once added, and neither a property nor a
/// collection added since has anything in an older layer.
///
/// The rows go through [`TOKENIZED_AT_ONCE`] at a time: their text split on
/// several threads, and then indexed in row order, which is what indexing
/// each row in turn makes, its tokens dropped before the next chunk's are
/// made, so that a chunk's are what is held of them, however many rows
/// there are.
///
/// Gives up, `None`, once `stopping` is stopped: asked as each row's text
/// is split, at every [`ROWS_BETWEEN_ASKING`] rows of the values and text
/// indexed in row order, and by the vector indexes' builds in their own
/// passes. No chunk is begun once it is.
#[allow(clippy::too_many_arguments)]
pub(crate) fn indexed_stopping<'a>(
    catalog: &Catalog,
    rows: &'a [Row],
    vector_of: impl Fn(usize) -> Option<&'a [f32]> + Sync,
    stored: &Stored,
    unused: impl Fn(CollectionId, Unfit),
    clustered_above: Option<usize>,
    stopping: &Stopping,
    on: OnPool<'_>,
) -> Option<Indexed> {
    use rayon::prelude::*;
    let threads = Threads::default();
    let asked = |row: usize| {
        row.is_multiple_of(ROWS_BETWEEN_ASKING) && stopping.stopped(MergeStage::Indexing)
    };
    let mut indexes = Indexes::new();
    let mut vectors: HashMap<CollectionId, Vec<(u32, &[f32])>> = HashMap::new();
    let mut texts: HashMap<CollectionId, TextIndex> = HashMap::new();
    let (mut held, mut tokenized_at_once) = (0, 0);
    let at_once = stopping.tokenized_at_once();
    for (chunk, chunk_rows) in rows.chunks(at_once).enumerate() {
        if stopping.is_stopped() {
            return None;
        }
        let tokenized: Vec<Option<Tokenized>> = on.section("tokenizing", || {
            chunk_rows
                .par_iter()
                .map(|Row { collection, object }| {
                    if stopping.stopped(MergeStage::Indexing) {
                        return None;
                    }
                    let schema = catalog.schema(*collection)?;
                    Some(threads.on(|| TextIndex::tokenize(schema, object)))
                })
                .collect()
        });
        if stopping.is_stopped() {
            return None;
        }
        held += tokenized.iter().flatten().count();
        tokenized_at_once = tokenized_at_once.max(held);
        let numbered = || (chunk * at_once..).zip(chunk_rows);
        // The filterable values and vectors on one thread, the text on
        // another: each in row order, as indexing each row in turn makes
        // them.
        on.section("indexing", || {
            rayon::join(
                || {
                    for (row, Row { collection, object }) in numbered() {
                        if asked(row) {
                            break;
                        }
                        if let Some(schema) = catalog.schema(*collection) {
                            let index = indexes.entry(*collection).or_default();
                            index.rows.insert(schema, row as u32, object);
                            if let Some(vector) = vector_of(row) {
                                vectors
                                    .entry(*collection)
                                    .or_default()
                                    .push((row as u32, vector));
                            }
                        }
                    }
                },
                || {
                    for ((row, Row { collection, .. }), tokenized) in numbered().zip(tokenized) {
                        if asked(row) {
                            break;
                        }
                        if let Some(tokenized) = tokenized {
                            held -= 1;
                            texts
                                .entry(*collection)
                                .or_default()
                                .insert_tokenized(row as u32, tokenized);
                        }
                    }
                },
            );
        });
    }
    if stopping.is_stopped() {
        return None;
    }
    for (collection, text) in texts {
        indexes.entry(collection).or_default().text = text;
    }
    let stop = stopping.stop();
    for (collection, vectors) in vectors.iter().filter(|(_, v)| v.len() > SHORTLIST_ABOVE) {
        let Some((index, schema)) = indexes.get_mut(collection).zip(catalog.schema(*collection))
        else {
            continue;
        };
        let kept = stored.get(collection).filter(|clustered| {
            clustered
                .fit(schema.distance, vectors)
                .map_err(|unfit| unused(*collection, unfit))
                .is_ok()
        });
        index.vectors = match kept {
            Some(clustered) => Some(Vectors::Clustered(clustered.clone())),
            None if clustered_above
                .is_some_and(|above| vectors.len() > above.max(SHORTLIST_ABOVE)) =>
            {
                ClusteredIndex::build_stopping_on(schema.distance, vectors, stop, on)
                    .ok()?
                    .map(|clustered| Vectors::Clustered(Arc::new(clustered)))
            }
            None => BinaryIndex::build_stopping_on(schema.distance, vectors, stop, on)
                .ok()?
                .map(Vectors::Binary),
        };
    }
    for index in indexes.values_mut() {
        if stopping.stopped(MergeStage::Indexing) {
            return None;
        }
        on.section("summarising", || index.rows.summarise());
    }
    Some(Indexed {
        indexes,
        tokenized_on: threads.most(),
        tokenized_at_once,
    })
}

/// How many threads were at some work at once, at the most.
#[derive(Debug, Default)]
pub(crate) struct Threads {
    now: std::sync::atomic::AtomicUsize,
    most: std::sync::atomic::AtomicUsize,
}

impl Threads {
    /// Run `work`, counted as one thread at it while it runs.
    pub(crate) fn on<T>(&self, work: impl FnOnce() -> T) -> T {
        use std::sync::atomic::Ordering::Relaxed;
        let now = self.now.fetch_add(1, Relaxed) + 1;
        self.most.fetch_max(now, Relaxed);
        let done = work();
        self.now.fetch_sub(1, Relaxed);
        done
    }

    pub(crate) fn most(&self) -> usize {
        self.most.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Whether indexing `rows` with `clustered_above` builds any clustered
/// index, which is to say whether the segment has an index file.
pub(crate) fn clustered(
    catalog: &Catalog,
    rows: &[Row],
    has_vector: impl Fn(usize) -> bool,
    clustered_above: usize,
) -> bool {
    let mut counts: HashMap<CollectionId, usize> = HashMap::new();
    for (row, Row { collection, .. }) in rows.iter().enumerate() {
        touch();
        if has_vector(row) && catalog.schema(*collection).is_some() {
            *counts.entry(*collection).or_default() += 1;
        }
    }
    counts
        .values()
        .any(|count| *count > clustered_above.max(SHORTLIST_ABOVE))
}

/// The clustered indexes among `indexes`, as the index file of the segment
/// under `segment` keeps them.
pub(crate) fn stored(segment: &str, indexes: &Indexes) -> SegmentIndex {
    let mut vectors: Vec<(CollectionId, Arc<ClusteredIndex>)> = indexes
        .iter()
        .filter_map(|(collection, index)| match &index.vectors {
            Some(Vectors::Clustered(clustered)) => Some((*collection, clustered.clone())),
            _ => None,
        })
        .collect();
    vectors.sort_by_key(|(collection, _)| *collection);
    SegmentIndex {
        segment: segment.to_string(),
        vectors,
    }
}

/// Say, once a process for each, that a segment's curve for a collection
/// does not fit its index, so that the segment scans by its index's own
/// count: corruption, or a bug, as no version writes such a curve.
fn unfit_once(segment: &str, collection: CollectionId, curve: &Curve, clusters: usize) {
    static SAID: std::sync::Mutex<Option<std::collections::HashSet<(String, CollectionId)>>> =
        std::sync::Mutex::new(None);
    let mut said = SAID.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if said
        .get_or_insert_with(Default::default)
        .insert((segment.to_string(), collection))
    {
        tracing::warn!(
            segment,
            collection = collection.0,
            curve_clusters = curve.clusters,
            ranks = curve.ranks.len(),
            index_clusters = clusters,
            "a segment's probe curve does not fit its index; it scans by the index's own count"
        );
    }
}

/// The clustered indexes of the segments held, one for each, by where
/// their probes come from (recall note, R7): see [`State::probes`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Probes {
    /// Scanning as the curve of the index's rows says.
    pub rows: u64,
    /// Scanning as the curve of questions asked of it says.
    pub queries: u64,
    /// With a curve of a source this version does not know, as a newer
    /// version may write: scanning by the index's own count.
    pub unknown: u64,
    /// With a curve of a known source that does not fit the index, which
    /// no version writes: scanning by the index's own count, and said.
    pub unfit: u64,
    /// With no curve, as a segment from before curves: scanning by the
    /// index's own count until its rows pass.
    pub index: u64,
}

impl std::ops::AddAssign for Probes {
    fn add_assign(&mut self, other: Self) {
        self.rows += other.rows;
        self.queries += other.queries;
        self.unknown += other.unknown;
        self.unfit += other.unfit;
        self.index += other.index;
    }
}

/// A clustered index of a segment that has no curve for it: see
/// [`State::curves_missing`].
pub(crate) struct Missing {
    pub key: String,
    pub collection: CollectionId,
    pub index: Arc<ClusteredIndex>,
    file: Arc<SegmentFile>,
    vectors: Arc<Column>,
}

/// What a curve pass is reckoned to hold for each row of a segment: its two
/// lists of rows, as they grow.
const CURVE_ROW_BYTES: usize = 96;
/// And what it is reckoned to hold however many rows there are: its samples,
/// and what each thread of its pool works with.
const CURVE_FIXED_BYTES: usize = 8 << 20;

impl Missing {
    /// What making the curve is reckoned to hold, beside the segment's
    /// rows and vectors, which are held already.
    pub fn reckoned(&self) -> usize {
        self.file
            .rows
            .len()
            .saturating_mul(CURVE_ROW_BYTES)
            .saturating_add(CURVE_FIXED_BYTES)
    }

    /// The curve the index's build would have given: of the rows it
    /// indexes, the segment's rows of its collection with a vector, in row
    /// order, as they were given to the build.
    pub fn curve(&self) -> Option<SegmentCurve> {
        let rows: Vec<(u32, &[f32])> = self
            .file
            .rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row.collection == self.collection)
            .filter_map(|(row, _)| Some((row as u32, self.vectors.get(row)?)))
            .collect();
        Some(SegmentCurve {
            collection: self.collection,
            band: 0,
            curve: self.index.curve_of_rows(&rows)?,
        })
    }
}

/// `meta` holding the curves of `curves` named for it, each in place of any
/// of the same collection and band, the curves in collection and band
/// order.
fn with_curves(meta: &mut SegmentMeta, curves: &[(String, SegmentCurve)]) {
    for (key, entry) in curves {
        if *key != meta.key {
            continue;
        }
        meta.probes
            .retain(|kept| (kept.collection, kept.band) != (entry.collection, entry.band));
        meta.probes.push(entry.clone());
    }
    meta.probes
        .sort_by_key(|entry| (entry.collection, entry.band));
}

/// The curves of the rows each clustered index among `indexes` was tuned
/// on when built, as the segment's manifest entry keeps them (recall note,
/// R7): none for an index read back from a file.
pub(crate) fn curves(indexes: &Indexes) -> Vec<SegmentCurve> {
    let mut curves: Vec<SegmentCurve> = indexes
        .iter()
        .filter_map(|(collection, index)| match &index.vectors {
            Some(Vectors::Clustered(clustered)) => Some(SegmentCurve {
                collection: *collection,
                band: 0,
                curve: clustered.rows_curve()?,
            }),
            _ => None,
        })
        .collect();
    curves.sort_by_key(|entry| entry.collection);
    curves
}

/// A segment to be given the index file it lacks: one with a collection due
/// a clustered index that is searched by a scan, as when a restore passed a
/// damaged file over, or whose clustered index is in memory and in no file.
pub(crate) struct Unindexed {
    pub key: String,
    /// The index file the segment's entry names, if any.
    pub listed: Option<String>,
    /// The clustered indexes it holds already, with their dimensions and,
    /// but for a collection dropped since, their metric.
    held: Vec<(CollectionId, Arc<ClusteredIndex>, usize, Option<Distance>)>,
    /// The collections searched by a scan.
    scanned: Vec<Scanned>,
    file: Arc<SegmentFile>,
    vectors: Arc<Column>,
}

/// A collection of a segment searched by a scan that is due a clustered
/// index.
struct Scanned {
    collection: CollectionId,
    distance: Distance,
    rows: usize,
    dimensions: usize,
}

/// [`Unindexed::peak`], of the most its training holds, the rows and
/// dimensions of each index it builds and of each it holds, and whether the
/// segment names a file to read first.
fn repair_peak(
    training: f64,
    built: &[(usize, usize)],
    held: &[(usize, usize)],
    listed: bool,
) -> usize {
    let files = |indexes: &[(usize, usize)]| -> f64 {
        indexes
            .iter()
            .map(|&(rows, dimensions)| index_file_bytes(rows as f64, dimensions))
            .sum()
    };
    let column = built
        .iter()
        .chain(held)
        .map(|&(rows, dimensions)| index_column_bytes(rows as f64, dimensions))
        .fold(0.0, f64::max);
    let (built, held) = (files(built), files(held));
    // A file named is read first: its bytes, and what they decode to.
    let read = match listed {
        true => 2.0 * (built + held),
        false => 0.0,
    };
    // Its file is encoded as a merge's is, beside what was built.
    let encoding = (built + held) * ENCODED_AT_PEAK + column;
    (read + built + training.max(encoding)) as usize
}

/// What [`Unindexed::build`] made.
pub(crate) struct Rebuilt {
    /// Every clustered index the segment is to hold, in collection order.
    pub indexes: Vec<(CollectionId, Arc<ClusteredIndex>)>,
    /// The curves of those built here, in place of any their collections
    /// had.
    pub curves: Vec<SegmentCurve>,
    /// Whether any was built here, rather than held or read from the file
    /// named already.
    pub built: bool,
}

impl Unindexed {
    /// About how many bytes [`Self::build`] and the encoding of its file
    /// hold at their peak, past what the segment holds already: the rows
    /// given to one build at a time, its training, and the file.
    pub fn peak(&self) -> usize {
        let each = std::mem::size_of::<(u32, &[f32])>() as f64;
        let training = self
            .scanned
            .iter()
            .map(|scanned| {
                training_bytes(scanned.rows as f64, scanned.dimensions) + scanned.rows as f64 * each
            })
            .fold(0.0, f64::max);
        let sizes = |scanned: &Scanned| (scanned.rows, scanned.dimensions);
        let built: Vec<_> = self.scanned.iter().map(sizes).collect();
        let held: Vec<_> = self
            .held
            .iter()
            .map(|(_, index, dimensions, _)| (index.len(), *dimensions))
            .collect();
        repair_peak(training, &built, &held, self.listed.is_some())
    }

    /// Each collection searched by a scan given its index: the one in
    /// `listed`, the file the segment names, if that fits its vectors, and
    /// otherwise one built here, as a merge would. An index held already is
    /// kept; where `listed` has none for its collection, or one that does
    /// not fit, the file is to be written anew, as though one had been
    /// built.
    pub fn build(
        &self,
        listed: &Stored,
        stop: &vellev_index::stop::Stop,
        on: OnPool<'_>,
    ) -> std::result::Result<Rebuilt, vellev_index::stop::Stopped> {
        let mut indexes: Vec<(CollectionId, Arc<ClusteredIndex>)> = self
            .held
            .iter()
            .map(|(collection, index, ..)| (*collection, index.clone()))
            .collect();
        let mut curves = Vec::new();
        let rows_of = |collection: CollectionId| -> Vec<(u32, &[f32])> {
            self.file
                .rows
                .iter()
                .enumerate()
                .filter(|(_, row)| row.collection == collection)
                .filter_map(|(row, _)| Some((row as u32, self.vectors.get(row)?)))
                .collect()
        };
        let mut built = self.held.iter().any(|(collection, _, _, distance)| {
            // None for a collection dropped since, which the file may lack.
            distance.is_some_and(|distance| {
                listed
                    .get(collection)
                    .is_none_or(|index| index.fit(distance, &rows_of(*collection)).is_err())
            })
        });
        for scanned in &self.scanned {
            let collection = scanned.collection;
            let rows = rows_of(collection);
            let kept = listed
                .get(&collection)
                .filter(|index| index.fit(scanned.distance, &rows).is_ok());
            if let Some(index) = kept {
                indexes.push((collection, index.clone()));
                continue;
            }
            let index = ClusteredIndex::build_stopping_on(scanned.distance, &rows, stop, on)?;
            let Some(index) = index else {
                continue;
            };
            if let Some(curve) = index.rows_curve() {
                curves.push(SegmentCurve {
                    collection,
                    band: 0,
                    curve,
                });
            }
            built = true;
            indexes.push((collection, Arc::new(index)));
        }
        indexes.sort_by_key(|(collection, _)| *collection);
        Ok(Rebuilt {
            indexes,
            curves,
            built,
        })
    }
}

/// `meta` naming the index file under `index`, with `curves` in place of
/// every curve their collections had, of the indexes they replace.
fn reindexed_meta(meta: &mut SegmentMeta, index: &str, curves: &[SegmentCurve]) {
    meta.index = Some(index.to_string());
    meta.probes.retain(|kept| {
        curves
            .iter()
            .all(|curve| curve.collection != kept.collection)
    });
    meta.probes.extend(curves.iter().cloned());
    meta.probes
        .sort_by_key(|entry| (entry.collection, entry.band));
}

impl State {
    /// The collections of `segment` searched by a scan that are due a
    /// clustered index, a writer building one for more vectors than `above`.
    fn scanned(&self, segment: &Segment, above: usize) -> Vec<Scanned> {
        let above = above.max(SHORTLIST_ABOVE);
        segment
            .indexes
            .iter()
            .filter_map(|(collection, index)| match &index.vectors {
                Some(Vectors::Binary(codes)) if codes.len() > above => {
                    let schema = self.catalog.schema(*collection)?;
                    Some(Scanned {
                        collection: *collection,
                        distance: schema.distance,
                        rows: codes.len(),
                        dimensions: schema.embedding.dimensions as usize,
                    })
                }
                _ => None,
            })
            .collect()
    }

    /// Whether `segment` lacks an index file it is due.
    fn lacks_index(&self, segment: &Segment, above: usize) -> bool {
        let clustered = |index: &LayerIndex| matches!(index.vectors, Some(Vectors::Clustered(_)));
        // A note on a segment with no clustered index is of nothing a
        // repair could write.
        segment.not_taken.is_some() && segment.indexes.values().any(clustered)
            || !self.scanned(segment, above).is_empty()
            || segment.meta.index.is_none() && segment.indexes.values().any(clustered)
    }

    /// How many segments lack an index file they are due, a writer building
    /// clustered indexes for more vectors than `above`.
    pub fn index_missing(&self, above: usize) -> usize {
        self.segments
            .iter()
            .filter(|segment| self.lacks_index(segment, above))
            .count()
    }

    /// Each segment [`Self::index_missing`] counts, oldest first.
    pub(crate) fn unindexed(&self, above: usize) -> Vec<Unindexed> {
        self.segments
            .iter()
            .filter(|segment| self.lacks_index(segment, above))
            .map(|segment| {
                let held = stored(&segment.meta.key, &segment.indexes).vectors;
                let held = held.into_iter().map(|(collection, index)| {
                    let schema = self.catalog.schema(collection);
                    let dimensions =
                        schema.map_or(0, |schema| schema.embedding.dimensions as usize);
                    let distance = schema.map(|schema| schema.distance);
                    (collection, index, dimensions, distance)
                });
                Unindexed {
                    key: segment.meta.key.clone(),
                    listed: segment.meta.index.clone(),
                    held: held.collect(),
                    scanned: self.scanned(segment, above),
                    file: segment.file.clone(),
                    vectors: segment.vectors.clone(),
                }
            })
            .collect()
    }

    /// Whether the segment `key` is held, its entry naming `listed`.
    pub(crate) fn names_index(&self, key: &str, listed: Option<&str>) -> bool {
        self.segments
            .iter()
            .any(|segment| segment.meta.key == key && segment.meta.index.as_deref() == listed)
    }

    /// The manifest a commit of the index file under `index` for the segment
    /// `key` makes at `position`, as a flush built from `snapshot` commits:
    /// none if the segment is no longer there, or names another file than
    /// `listed` now.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn reindexed_manifest(
        &self,
        position: LogPosition,
        snapshot: &Snapshot,
        flushed: Option<&Fit>,
        key: &str,
        listed: Option<&str>,
        index: &str,
        curves: &[SegmentCurve],
    ) -> Result<Option<Manifest>> {
        if !self.names_index(key, listed) {
            return Ok(None);
        }
        let mut manifest = self.flushed_manifest(position, snapshot, flushed)?;
        for meta in manifest.segments.iter_mut().filter(|meta| meta.key == key) {
            reindexed_meta(meta, index, curves);
        }
        Ok(Some(manifest))
    }

    /// Have the segment `key` search with `indexes`, and name the index file
    /// under `index` with `curves`.
    pub(crate) fn reindexed(
        &mut self,
        key: &str,
        index: &str,
        indexes: &[(CollectionId, Arc<ClusteredIndex>)],
        curves: &[SegmentCurve],
    ) {
        for segment in self.segments.iter_mut().filter(|s| s.meta.key == key) {
            let before = indexes_bytes(&segment.indexes);
            let held = Arc::make_mut(&mut segment.indexes);
            for (collection, clustered) in indexes {
                if let Some(layer) = held.get_mut(collection) {
                    layer.vectors = Some(Vectors::Clustered(clustered.clone()));
                }
            }
            let after = indexes_bytes(&segment.indexes);
            segment.resident = (segment.resident + after).saturating_sub(before);
            reindexed_meta(&mut segment.meta, index, curves);
            segment.not_taken = None;
        }
    }
}

/// What a state comes to, for what is read of a partition without its
/// lock: what it holds in memory, what waits for a flush, and its
/// segments by whether they are clustered, with their rows and where their
/// probes come from. Worked out as each change is made, and published by
/// the partition with it (see [`crate::Partition::figures`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Figures {
    /// As [`State::position`].
    pub position: LogPosition,
    /// As [`State::resident`].
    pub resident: usize,
    /// As [`State::charge`].
    pub charge: isize,
    /// As [`State::resident_live`].
    pub resident_live: usize,
    /// As [`State::unflushed`].
    pub unflushed: usize,
    /// As [`State::unflushed_bytes`].
    pub unflushed_bytes: usize,
    /// As [`State::unflushed_live`].
    pub unflushed_live: usize,
    /// What the vectors of the live rows not yet flushed take.
    pub unflushed_vectors: usize,
    /// Segments with an index file, and their rows as written.
    pub clustered: usize,
    pub clustered_rows: u64,
    /// The rest, and their rows as written.
    pub plain: usize,
    pub plain_rows: u64,
    /// Segments as a flush or a restore wrote them, which no merge has
    /// taken in yet, and their rows as written: the rows awaiting a merge.
    pub unmerged: usize,
    pub unmerged_rows: u64,
    /// As [`State::probes`].
    pub probes: Probes,
    /// As [`State::full_unclustered`], under the writer's [`Merging`].
    pub full_unclustered: usize,
    /// As [`State::index_missing`], under the writer's [`Merging`].
    pub index_missing: usize,
    /// Whether the segments have a merge due under the writer's [`Merging`],
    /// as of the last change of segments, or the last
    /// [`crate::Writer::look_for_merge`]. Worked out with no account of the
    /// room there is, in memory or on disk: a merge there is no room for is
    /// due for as long as there is none, with no time limit. A node counts
    /// those passed over for memory in
    /// `vellev_merges_skipped_total{reason="no_room_in_memory"}`.
    pub merge_due: bool,
}

impl Figures {
    /// What the partition is held to the memory budget at: what it is
    /// reckoned to take, put right by what its loads took.
    pub fn counted(&self) -> usize {
        self.resident.saturating_add_signed(self.charge)
    }
}

impl State {
    /// What the loads of what is held took beyond [`Self::resident`], or
    /// less than it where negative (node memory note, M6b).
    pub fn charge(&self) -> isize {
        let segments = self.segments.iter();
        let segments: isize = segments.filter_map(|segment| segment.charged).sum();
        segments + self.built_charge() + self.memtable.charged
    }

    /// What building the state over its rows took, scaled by the rows live
    /// now against those live when it was charged, so that deletes and
    /// dropped collections take their part of it with them; and never more
    /// than was measured, however many rows are written since. The state's
    /// whole charge can still rise above what the load took: where rows the
    /// load's replay deleted are written again, this share comes back, and the
    /// memtable's, worked out without it, stays until a flush.
    fn built_charge(&self) -> isize {
        if self.built_over == 0 {
            return self.built_took;
        }
        let left = self.live.len().min(self.built_over);
        (self.built_took as i128 * left as i128 / self.built_over as i128) as isize
    }

    /// Charge the segments a load has just read with what it took for them,
    /// `took`, beyond what they are reckoned at, each by its size.
    /// What building the state over them all took is `built`.
    /// What segments held already took to be indexed again is `again`,
    /// charged to them already.
    pub(crate) fn charge_segments(&mut self, took: isize, built: isize, again: isize) {
        self.segments_took = took + again;
        self.built_took = built;
        self.built_over = self.live.len();
        let unread = |segment: &&mut Segment| segment.charged.is_none();
        let read: usize = (self.segments.iter_mut().filter(unread))
            .map(|segment| segment.resident)
            .sum();
        let excess = took as i128 - read as i128;
        for segment in self.segments.iter_mut().filter(unread) {
            let share = excess * segment.resident as i128 / read.max(1) as i128;
            segment.charged = Some(share as isize);
        }
        // With none read, it is no segment's. One read is reckoned at some
        // bytes even with no rows, so it has a size to take its share by.
        // Moved, not copied: the memtable's share is what is left of the
        // load after both.
        if read == 0 {
            self.built_took += excess as isize;
            self.segments_took -= excess as isize;
        }
    }

    /// Charge the memtable with what a load that has ended, temporaries and
    /// all, holds beyond its segments and what the rows are reckoned at.
    pub(crate) fn charge_memtable(&mut self, holds: isize) {
        let reckoned = self.unflushed_bytes() as isize;
        self.memtable.charged = holds - self.segments_took - self.built_charge() - reckoned;
    }

    /// The epoch of the content this state holds.
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// What tells the collection `name` as this state holds it from one of
    /// the same name that this content may have gone back to or from: the
    /// coordinator's era, the partition's incarnation, the restores it has
    /// had, and the collection's id, which a restore keeps. Opaque, and to
    /// be compared for equality only. `None` if there is no such collection.
    pub fn identity(&self, name: &CollectionName) -> Option<String> {
        let (id, _) = self.catalog.get(name)?;
        let Epoch {
            era,
            incarnation,
            restores,
        } = self.epoch;
        Some(format!("{era}.{}.{restores}.{}", incarnation.0, id.0))
    }

    /// Say the state is at `position`, the head `head`, with nothing
    /// loaded: the state of a writer opened where the files of what is
    /// committed are lost (see [`crate::Writer::open_lost`]); `ids_from` is
    /// the least collection id it may give out, past those it cannot know.
    pub(crate) fn lost_at(&mut self, position: LogPosition, head: Option<String>, ids_from: u64) {
        self.position = position;
        self.head = head;
        self.ids_from = ids_from;
    }

    /// Take what a restore keeps of a state that was not replayed, and the
    /// least collection id it may give out, past those it may not know.
    pub(crate) fn carry(
        &mut self,
        checkpoint: Option<String>,
        catalog: Catalog,
        answers: Answers,
        ids_from: u64,
    ) {
        self.checkpoint = checkpoint;
        self.catalog = catalog;
        self.answers = answers;
        self.ids_from = ids_from;
    }

    pub(crate) fn set_epoch(&mut self, epoch: Epoch) {
        self.epoch = epoch;
    }

    pub(crate) fn with_epoch(mut self, epoch: Epoch) -> Self {
        self.epoch = epoch;
        self
    }
    /// What the state comes to: a walk over its segments, not its rows.
    pub fn figures(&self) -> Figures {
        let mut figures = Figures {
            position: self.position(),
            resident: self.resident(),
            charge: self.charge(),
            resident_live: self.resident_live(),
            unflushed: self.unflushed(),
            unflushed_bytes: self.unflushed_bytes(),
            unflushed_live: self.unflushed_live(),
            unflushed_vectors: self.unflushed_vectors(),
            probes: self.probes(),
            ..Figures::default()
        };
        for meta in self.segments() {
            figures.count(meta);
        }
        figures
    }
}

impl State {
    /// How many segments `merging` leaves as full, to be merged with no
    /// other, that still have vectors with no clustered index.
    pub fn full_unclustered(&self, merging: &Merging) -> usize {
        let scanned = |segment: &&Segment| {
            let mut indexes = segment.indexes.values();
            indexes.any(|index| matches!(index.vectors, Some(Vectors::Binary(_))))
        };
        let is_full = |(at, segment): &(usize, &Segment)| {
            let live = segment.dead.rows() - segment.dead.count();
            full(live, self.reckoned_alone(*at, merging), merging)
        };
        let segments = self.segments.iter().enumerate();
        let segments = segments.filter(|(_, segment)| scanned(segment));
        segments.filter(is_full).count()
    }

    /// What a merge of the segment at `at` alone is reckoned to hold:
    /// nothing with no cap to hold it to.
    fn reckoned_alone(&self, at: usize, merging: &Merging) -> usize {
        if merging.build_at_most == usize::MAX {
            return 0;
        }
        let merge = Merge {
            run: at..at + 1,
            keys: Vec::new(),
        };
        self.merge_reckoning(&merge, merging.clustered_above, None)
            .peak()
    }
}

impl Figures {
    /// Count the segment `meta` names: clustered if it has an index file.
    pub fn count(&mut self, meta: &SegmentMeta) {
        if !crate::blobs::merged_segment(&meta.key) {
            self.unmerged += 1;
            self.unmerged_rows += meta.rows;
        }
        match meta.index.is_some() {
            true => {
                self.clustered += 1;
                self.clustered_rows += meta.rows;
            }
            false => {
                self.plain += 1;
                self.plain_rows += meta.rows;
            }
        }
    }
}

impl State {
    /// How the text of the upserts this state applied was split into
    /// tokens: see [`TextsApplied`].
    pub fn texts_applied(&self) -> TextsApplied {
        self.texts_applied
    }

    pub fn position(&self) -> LogPosition {
        self.position
    }

    /// The checkpoint the state rests on, if any.
    pub(crate) fn checkpoint(&self) -> Option<&str> {
        self.checkpoint.as_deref()
    }

    /// About how many bytes the segments' vector indexes take: counted in
    /// [`Self::resident`].
    pub fn indexes_resident(&self) -> usize {
        self.segments
            .iter()
            .map(|segment| indexes_bytes(&segment.indexes))
            .sum()
    }

    /// About how many bytes the state takes in memory: its rows, what
    /// indexes them, and whatever vectors are held in memory rather than
    /// read in place from local files. Rough, and cheap to ask: each part
    /// is counted as it is made.
    pub fn resident(&self) -> usize {
        let segments: usize = self.segments.iter().map(|segment| segment.resident).sum();
        segments + self.unflushed_bytes()
    }

    /// About how many bytes the stored rows that `mutations`, written now in
    /// `format`, write over take, if every row they write is one there
    /// already: none if any adds a row, or if they cannot be made. A row
    /// written again as it is counts for nothing, as in [`Self::foreseen`]:
    /// it would otherwise make room for a larger one beside it.
    pub fn replaced(&self, mutations: &[Mutation], format: u16) -> Option<usize> {
        let mut draft = Draft::new(self, format);
        draft.batch(mutations).ok()?;
        let (ops, _) = draft.finish();
        let mut bytes = 0;
        // A row changed more than once counts once, by its last change.
        let mut seen = std::collections::HashSet::new();
        for op in ops.iter().rev() {
            let (collection, id, object) = match op {
                Op::Upsert { collection, object } => (*collection, object.id, Some(object)),
                Op::Delete { collection, id } => (*collection, *id, None),
                _ => continue,
            };
            if !seen.insert((collection, id)) || object.is_none() {
                continue;
            }
            let live = self.row(collection, id)?;
            // A segment holds its rows' vectors apart from them.
            let apart = match live.object.vector {
                Some(_) => 0,
                None => live.vector.map_or(0, |vector| vector.len() * 4),
            };
            let codes = live.vector.map_or(0, |vector| vector.len() / 4);
            bytes += object_bytes(live.object) + apart + codes;
        }
        Some(bytes)
    }

    /// [`Self::resident`], less the share of it that rows deleted or
    /// replaced still take until a merge leaves them out: what the tenant's
    /// data is charged at, so that deleting rows makes room at once.
    pub fn resident_live(&self) -> usize {
        let segments: usize = self
            .segments
            .iter()
            .map(|segment| {
                let (all, dead) = segment.weights();
                live_share(segment.resident, all, dead)
            })
            .sum();
        segments + self.unflushed_live()
    }

    /// What the rows not yet flushed come to in [`Self::resident_live`]: their
    /// vectors are held whole until they are, so this is more than they will
    /// come to in a segment.
    pub fn unflushed_live(&self) -> usize {
        let memtable = &self.memtable;
        live_share(self.unflushed_bytes(), memtable.bytes, memtable.dead_bytes)
    }

    /// What the vectors of the live rows not yet flushed take: what a flush
    /// frees where they are then read from local disk.
    pub fn unflushed_vectors(&self) -> usize {
        self.memtable.vectors
    }

    /// How many rows are live. What a writer does in memory as it commits
    /// a checkpoint takes about as long as there are of them.
    pub fn rows(&self) -> usize {
        self.live.len()
    }

    /// How the memtable's rows of `collection` are coded for search, if
    /// they are: see [`MemtableCoding`].
    pub fn memtable_coding(&self, collection: &CollectionName) -> Option<MemtableCoding> {
        let (id, _) = self.catalog.known(collection).ok()?;
        match &self.memtable.indexes.get(&id)?.vectors {
            Some(Vectors::Binary(codes)) => Some(MemtableCoding {
                applied: self.memtable.applied.get(&id).copied().unwrap_or(0),
                coded: codes.coded(),
                centre: codes.centre().to_vec(),
                digest: codes.digest(),
            }),
            _ => None,
        }
    }

    /// Code the memtable's row `row` of `collection`, just applied, if it
    /// has a vector: on its own once the collection's rows are coded, or
    /// with every row before it as this version is the
    /// [`CODE_FROM`]th applied since the checkpoint.
    fn code(&mut self, collection: CollectionId, row: usize, prepared: Option<Option<Coded>>) {
        let Some(schema) = self.catalog.schema(collection) else {
            return;
        };
        let metric = schema.distance;
        let Memtable {
            rows,
            indexes,
            applied,
            ..
        } = &mut self.memtable;
        let Some(vector) = rows[row].object.vector.as_deref() else {
            return;
        };
        let applied = applied.entry(collection).or_default();
        *applied += 1;
        let Some(index) = indexes.get_mut(&collection) else {
            return;
        };
        match (&mut index.vectors, prepared) {
            (Some(Vectors::Binary(codes)), Some(coded)) => codes.push_coded(row as u32, coded),
            (Some(Vectors::Binary(codes)), None) => codes.push(row as u32, vector),
            _ if *applied == CODE_FROM => {
                index.vectors = coded(rows, collection, metric);
                self.memtable.coding = Coding::next();
            }
            _ => {}
        };
    }

    /// How many rows have been written since the last checkpoint, counting
    /// those since replaced: what a flush would move out of memory.
    pub fn unflushed(&self) -> usize {
        self.memtable.rows.len()
    }

    /// Whether a flush has anything to take out of memory: rows written
    /// since the last checkpoint, or tombstones, which [`Self::unflushed`]
    /// does not count.
    pub fn holds_unflushed(&self) -> bool {
        !self.memtable.rows.is_empty() || !self.memtable.tombstones.is_empty()
    }

    /// About how many bytes what is held in memory until the next flush
    /// takes: the rows written since the last checkpoint, with whatever
    /// codes they are searched by. Counted in [`Self::resident`] too.
    pub fn unflushed_bytes(&self) -> usize {
        let codes: usize = self
            .memtable
            .indexes
            .values()
            .map(|index| match &index.vectors {
                Some(Vectors::Binary(codes)) => codes.resident(),
                _ => 0,
            })
            .sum();
        self.memtable.bytes + codes
    }

    pub fn head(&self) -> Option<&str> {
        self.head.as_deref()
    }

    /// The segments the flushed data is in, oldest first.
    pub fn segments(&self) -> impl Iterator<Item = &SegmentMeta> {
        self.segments.iter().map(|segment| &segment.meta)
    }

    /// Whether the state holds all of `committed`: it is past it, or at it
    /// with its head. At one position under another head, the two are of
    /// histories that parted, as a restore of the coordinator's database
    /// makes (DW-997).
    pub fn holds(&self, committed: &Committed) -> bool {
        let head = committed.manifest.as_ref().map(|head| head.0.as_str());
        self.position > committed.log_position
            || (self.position == committed.log_position && self.head.as_deref() == head)
    }

    pub(crate) fn at(&self) -> (LogPosition, Option<String>) {
        (self.position, self.head.clone())
    }

    pub fn collections(&self) -> impl Iterator<Item = &Collection> {
        self.catalog.collections().map(|(_, schema)| schema)
    }

    pub fn collection(&self, name: &CollectionName) -> Option<&Collection> {
        self.catalog.get(name).map(|(_, schema)| schema)
    }

    /// What [`Self::foreseen`] says `mutations` will add to what is held.
    pub fn bytes_to_be_held(&self, mutations: &[Mutation]) -> usize {
        self.foreseen(mutations, FORMAT_VERSION).1
    }

    /// What `mutations`, written now in `format`, will want: the vectors
    /// to be made, and about the bytes they will add to what is held until
    /// the next flush (DW-1052). Counted from the rows the commit would
    /// hold, so a row changed in part is counted whole, once for each change
    /// of it, one written again as it is not at all, and one whose vector is
    /// still to be made as if it had it. About, and not a ceiling: the codes
    /// its vectors are searched by are taken as a quarter of a byte a dimension, and can
    /// come to a few bytes a row more, as can room kept spare.
    pub fn foreseen(
        &self,
        mutations: &[Mutation],
        format: u16,
    ) -> (Vec<(Embedding, String)>, usize) {
        let mut draft = Draft::new(self, format);
        // One that cannot be made now is refused by its commit, unless
        // another write makes it possible in between: it is reckoned from
        // what it carries, so that it is not then taken uncounted.
        let made = draft.batch(mutations).is_ok();
        // None of a batch that cannot be made.
        let wanted = draft.wanted();
        let bytes = match made {
            true => draft.held_bytes(&wanted),
            false => mutations.iter().map(carried_bytes).sum(),
        };
        let wanted = wanted
            .into_iter()
            .map(|wanted| (wanted.embedding, wanted.text))
            .collect();
        (wanted, bytes)
    }

    /// Why `mutations`, written now in `format`, could not be made, if they
    /// could not.
    pub fn cannot_be_made(&self, mutations: &[Mutation], format: u16) -> Option<StorageError> {
        Draft::new(self, format).batch(mutations).err()
    }

    pub fn get(&self, collection: &CollectionName, id: ObjectId) -> Option<Live<'_>> {
        self.row(self.catalog.get(collection)?.0, id)
    }

    /// Whether reading the vector of the object [`Self::get`] would find
    /// may wait on the disk.
    pub fn vector_may_read_disk(&self, collection: &CollectionName, id: ObjectId) -> bool {
        let found = self.catalog.get(collection);
        match found.and_then(|(collection, _)| self.live.get(&(collection, id))) {
            Some(Location::Segment(id, _)) => {
                self.segments[self.place_of(*id)].vectors.may_read_disk()
            }
            _ => false,
        }
    }

    /// Where along [`Self::segments`] the segment `id` is, which `live`
    /// leads to: ids rise along them ([`Segment::id`]).
    fn place_of(&self, id: usize) -> usize {
        self.segments
            .binary_search_by_key(&id, |segment| segment.id)
            .expect("a live row is in a segment held")
    }

    /// The id of a segment added as the newest.
    fn next_id(&self) -> usize {
        self.segments.last().map_or(0, |segment| segment.id + 1)
    }

    pub(crate) fn row(&self, collection: CollectionId, id: ObjectId) -> Option<Live<'_>> {
        self.live
            .get(&(collection, id))
            .map(|location| self.located(*location))
    }

    /// The row at `location`, which must be a live one.
    fn located(&self, location: Location) -> Live<'_> {
        match location {
            Location::Memtable(row) => Live {
                object: &self.memtable.rows[row].object,
                vector: self.memtable.rows[row].object.vector.as_deref(),
            },
            Location::Segment(id, row) => {
                let segment = &self.segments[self.place_of(id)];
                Live {
                    object: &segment.file.rows[row].object,
                    vector: segment.vectors.get(row),
                }
            }
        }
    }

    /// The collection's live rows in id order, from just after `after`.
    fn in_order(
        &self,
        collection: CollectionId,
        after: Option<ObjectId>,
    ) -> impl Iterator<Item = (&RowKey, &Location)> {
        let from = match after {
            Some(after) => Bound::Excluded((collection, after)),
            None => Bound::Included((collection, ObjectId(uuid::Uuid::nil()))),
        };
        self.live
            .range((from, Bound::Unbounded))
            .take_while(move |((c, _), _)| *c == collection)
    }

    /// Every live object in the collection, in no particular order.
    pub fn scan<'a>(&'a self, collection: &CollectionName) -> impl Iterator<Item = Live<'a>> {
        let wanted = self.catalog.get(collection).map(|(id, _)| id);
        self.layers().flat_map(move |layer| {
            (0..layer.rows.len())
                .filter(move |row| {
                    !layer.dead.holds(*row as u32) && Some(layer.rows[*row].collection) == wanted
                })
                .map(move |row| layer.live(row))
        })
    }

    pub fn count(&self, collection: &CollectionName) -> usize {
        self.scan(collection).count()
    }

    /// Every live object in the collection that passes `filter`, in no
    /// particular order.
    pub fn select(&self, collection: &CollectionName, filter: &Filter) -> Result<Vec<Live<'_>>> {
        let (id, schema) = self.catalog.known(collection)?;
        let predicate = filter.compile(schema)?;
        Ok(self.matching(id, &predicate).collect())
    }

    /// One page of the collection in object id order: at most `limit`
    /// objects after `after` that pass `filter`. Paging by the last id seen
    /// stays correct while rows are written and deleted in between.
    ///
    /// The live rows are kept in key order, so a page with no filter costs
    /// a seek and its own size, and a walk of the whole collection costs
    /// its size once. With a filter, the rows that pass are found in each
    /// layer's index, as a search finds them, and the page is taken from
    /// them in whichever of two ways is cheaper, both giving the same
    /// rows: when few pass, the ones after `after` are partly sorted; when
    /// many do, the live rows are met in order from `after` and kept if
    /// they pass, which costs about the page's size times the share that
    /// do not. Either way a walk with a filter costs about the collection's
    /// size in all, where it used to cost that for every page.
    pub fn list(
        &self,
        collection: &CollectionName,
        filter: Option<&Filter>,
        after: Option<ObjectId>,
        limit: usize,
    ) -> Result<Vec<Live<'_>>> {
        let (id, schema) = self.catalog.known(collection)?;
        let Some(filter) = filter else {
            let page = self.in_order(id, after).take(limit);
            return Ok(page.map(|(_, location)| self.located(*location)).collect());
        };
        let predicate = filter.compile(schema)?;
        let passing: Vec<RoaringBitmap> = self
            .layers()
            .map(|layer| {
                layer
                    .indexes
                    .get(&id)
                    .map(|index| predicate.select(&index.rows))
                    .unwrap_or_default()
            })
            .collect();
        let matches: u64 = passing.iter().map(RoaringBitmap::len).sum();
        let rows = self.corpora.get(&id).map_or(0, |corpus| corpus.objects);
        // Sorting the matches costs about as many steps as there are of
        // them; meeting them in order costs about `limit` times the rows
        // there are for each that passes.
        if matches.saturating_mul(matches) <= (limit as u64).saturating_mul(rows) {
            let mut page: Vec<Live<'_>> = self
                .layers()
                .zip(&passing)
                .flat_map(|(layer, passing)| {
                    passing
                        .iter()
                        .map(|row| row as usize)
                        .filter(move |row| !layer.dead.holds(*row as u32))
                        .map(move |row| layer.live(row))
                })
                .filter(|found| after.is_none_or(|after| found.id() > after))
                .collect();
            if page.len() > limit {
                page.select_nth_unstable_by_key(limit, Live::id);
                page.truncate(limit);
            }
            page.sort_unstable_by_key(Live::id);
            return Ok(page);
        }
        let memtable = self.segments.len();
        let page = self
            .in_order(id, after)
            .filter(|(_, location)| match **location {
                Location::Memtable(row) => passing[memtable].contains(row as u32),
                Location::Segment(id, row) => passing[self.place_of(id)].contains(row as u32),
            })
            .take(limit);
        Ok(page.map(|(_, location)| self.located(*location)).collect())
    }

    /// Every layer, oldest first.
    pub(crate) fn layers(&self) -> impl Iterator<Item = Layer<'_>> {
        let memtable = Layer {
            rows: &self.memtable.rows,
            dead: Skipped::Bytes(&self.memtable.dead),
            deaths: self.memtable.deaths,
            indexes: &self.memtable.indexes,
            vectors: None,
            curves: &[],
        };
        self.segments
            .iter()
            .map(|segment| Layer {
                rows: &segment.file.rows,
                dead: Skipped::Bits(segment.dead.as_words()),
                deaths: segment.dead.count(),
                indexes: &segment.indexes,
                vectors: Some(&segment.vectors),
                curves: &segment.meta.probes,
            })
            .chain([memtable])
    }

    pub(crate) fn matching<'a, 'p>(
        &'a self,
        collection: CollectionId,
        predicate: &'p Predicate,
    ) -> impl Iterator<Item = Live<'a>> + 'p
    where
        'a: 'p,
    {
        self.layers().flat_map(move |layer| {
            layer
                .indexes
                .get(&collection)
                .map(|index| predicate.select(&index.rows))
                .unwrap_or_default()
                .into_iter()
                .map(|row| row as usize)
                .filter(move |row| !layer.dead.holds(*row as u32))
                .map(move |row| layer.live(row))
        })
    }

    pub(crate) fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub(crate) fn corpus(&self, collection: CollectionId) -> Option<&Corpus> {
        self.corpora.get(&collection)
    }

    pub(crate) fn loaded_segments(&self) -> impl Iterator<Item = (&str, Loaded)> {
        self.segments.iter().map(|segment| {
            let loaded = Loaded {
                file: segment.file.clone(),
                vectors: segment.vectors.clone(),
                indexes: Some(segment.indexes.clone()),
                stored: Stored::default(),
                tokenized_on: 0,
                tokenized_at_once: 0,
                parts: Some(segment.parts.clone()),
                // None where it was not taken, so that a load tries again.
                index_key: match segment.not_taken {
                    Some(_) => None,
                    None => segment.meta.index.clone(),
                },
                not_taken: segment.not_taken.clone(),
                charged: Some(segment.charged.unwrap_or(0)),
            };
            (segment.meta.key.as_str(), loaded)
        })
    }

    /// As [`Self::loaded_segments`], each with the key of its vectors
    /// file, if it has one.
    pub(crate) fn loaded_with_vectors(&self) -> impl Iterator<Item = (&str, Option<&str>, Loaded)> {
        let vectors = self
            .segments
            .iter()
            .map(|segment| segment.meta.vectors.as_deref());
        let loaded = self.loaded_segments().zip(vectors);
        loaded.map(|((key, loaded), vectors)| (key, vectors, loaded))
    }

    fn mark_dead(&mut self, location: Location) {
        let (rows, indexes, row) = match location {
            Location::Memtable(row) => {
                let Memtable {
                    rows,
                    dead,
                    deaths,
                    dead_bytes,
                    vectors,
                    indexes,
                    ..
                } = &mut self.memtable;
                if !dead[row] {
                    *deaths += 1;
                    *dead_bytes += object_bytes(&rows[row].object);
                    *vectors -= vector_bytes(&rows[row].object);
                }
                dead[row] = true;
                (rows.as_slice(), &*indexes, row)
            }
            Location::Segment(id, row) => {
                let place = self.place_of(id);
                let segment = &mut self.segments[place];
                if segment.dead.mark(row) {
                    let dying = &segment.file.rows[row];
                    segment
                        .gone
                        .add(dying, row, &segment.vectors, &segment.parts);
                }
                (segment.file.rows.as_slice(), &*segment.indexes, row)
            }
        };
        let collection = rows[row].collection;
        if let Some(corpus) = self.corpora.get_mut(&collection) {
            corpus.count(indexes.get(&collection), row as u32, false);
        }
    }

    fn forget(&mut self, key: RowKey) -> bool {
        let mut live = std::mem::take(&mut self.live);
        let was = self.forget_in(&mut live, key);
        self.live = live;
        was
    }

    /// [`Self::forget`] where the live rows are `live`, which may be a
    /// map being built for `self` and not yet in it.
    fn forget_in(&mut self, live: &mut impl LiveRows, key: RowKey) -> bool {
        match live.take(&key) {
            Some(location) => {
                self.mark_dead(location);
                true
            }
            None => false,
        }
    }

    /// Rebuild the partition as of a checkpoint. `segments` are the
    /// manifest's in its order, oldest first; a newer segment's rows and
    /// tombstones shadow an older one's.
    pub(crate) fn from_manifest(
        key: &str,
        manifest: Manifest,
        segments: Vec<Loaded>,
    ) -> Result<Self> {
        let catalog = Catalog::restore(manifest.next_collection_id, manifest.collections)
            .map_err(|reason| StorageError::corrupt(key, reason))?
            .leaving_out(&manifest.left_out);
        let state = State {
            position: manifest.position,
            head: Some(key.to_string()),
            checkpoint: Some(key.to_string()),
            catalog,
            answers: Answers::of(manifest.answered),
            texts_applied: TextsApplied::default(),
            ..State::default()
        };
        manifest
            .segments
            .into_iter()
            .zip(segments)
            .try_fold(
                (state, HashMap::new()),
                |(mut state, mut live), (meta, loaded)| {
                    state.attach_in(&mut live, meta, loaded)?;
                    Ok((state, live))
                },
            )
            .map(|(mut state, live)| {
                // Hashed while the segments were read, so that no row
                // is placed in the ordered map one at a time; sorted
                // and built in one go. The rows of the segments are as
                // they were written: only this map is ordered here.
                let mut live: Vec<_> = live.into_iter().collect();
                live.sort_unstable_by_key(|(key, _)| *key);
                state.live = live.into_iter().collect();
                state
            })
    }

    /// Add a segment as the newest. The file is checked before anything is
    /// changed, so on error the state is as it was.
    #[cfg(test)]
    fn attach(&mut self, meta: SegmentMeta, loaded: Loaded) -> Result<()> {
        let mut live = std::mem::take(&mut self.live);
        let attached = self.attach_in(&mut live, meta, loaded);
        self.live = live;
        attached
    }

    /// [`Self::attach`] where the live rows are `live`.
    fn attach_in(
        &mut self,
        live_rows: &mut impl LiveRows,
        meta: SegmentMeta,
        loaded: Loaded,
    ) -> Result<()> {
        let indexes = loaded.indexed(&meta.key, &self.catalog)?;
        let parts = loaded.parts_of(&indexes);
        let Loaded {
            file,
            vectors,
            not_taken,
            charged,
            ..
        } = loaded;
        let corrupt = |reason: &str| StorageError::corrupt(&meta.key, reason);
        if u32::try_from(file.rows.len()).is_err() {
            return Err(corrupt("more rows than a segment can number"));
        }
        if (file.rows.len() as u64, file.tombstones.len() as u64) != (meta.rows, meta.tombstones) {
            return Err(corrupt("row or tombstone count differs from the manifest"));
        }
        let mut keys = HashSet::with_capacity(file.rows.len());
        if !file
            .rows
            .iter()
            .all(|row| keys.insert((row.collection, row.object.id)))
        {
            return Err(corrupt("a key appears twice"));
        }
        let id = self.next_id();
        for key in &file.tombstones {
            self.forget_in(live_rows, *key);
        }
        let dead: Vec<bool> = file
            .rows
            .iter()
            .enumerate()
            .map(|(row, Row { collection, object })| {
                let live = self.catalog.contains(*collection);
                if live {
                    let location = Location::Segment(id, row);
                    if let Some(shadowed) = live_rows.put((*collection, object.id), location) {
                        self.mark_dead(shadowed);
                    }
                    self.corpora.entry(*collection).or_default().count(
                        indexes.get(collection),
                        row as u32,
                        true,
                    );
                }
                !live
            })
            .collect();
        let dead = DeadRows::of(dead.into_iter());
        self.segments.push(Segment {
            #[cfg(test)]
            probe: None,
            id,
            resident: segment_bytes(&file.rows, &vectors)
                + indexes_bytes(&indexes)
                + parts.resident(),
            gone: Gone::of(&dead, &file, &vectors, &parts),
            meta,
            file,
            vectors,
            indexes,
            dead,
            parts,
            not_taken,
            charged,
        });
        Ok(())
    }

    /// Apply one committed log segment, which must be the commit made
    /// directly on top of this state. Either the whole commit is applied or,
    /// on error, none of it. Its text is split into tokens as it is
    /// applied: a test's way of applying one log as it is.
    #[cfg(test)]
    pub(crate) fn apply(&mut self, key: &str, log: &LogSegment) -> Result<()> {
        self.apply_prepared(key, log, Prepared::default())
    }

    /// Whether any collection's rows in the memtable are coded.
    pub(crate) fn coding_anything(&self) -> bool {
        self.memtable
            .indexes
            .values()
            .any(|index| matches!(index.vectors, Some(Vectors::Binary(_))))
    }

    /// The codes of `log`'s rows with a vector whose collection's memtable
    /// is coded now, worked out without changing the state: so that they
    /// can be made before the state is locked to apply the log, and the
    /// apply only stores them. A row whose collection is coded only during
    /// the log, at its threshold, is coded as it is applied.
    pub(crate) fn prepared(&self, log: &LogSegment) -> Prepared {
        let codes = log
            .ops
            .iter()
            .enumerate()
            .filter_map(|(at, op)| match op {
                Op::Upsert { collection, object } => {
                    let vector = object.vector.as_deref()?;
                    match &self.memtable.indexes.get(collection)?.vectors {
                        Some(Vectors::Binary(codes)) => Some((at, codes.code(vector))),
                        _ => None,
                    }
                }
                _ => None,
            })
            .collect();
        let mut by: HashMap<CollectionId, std::sync::Arc<Vec<String>>> = HashMap::new();
        let texts = log
            .ops
            .iter()
            .enumerate()
            .filter_map(|(at, op)| match op {
                Op::Upsert { collection, object } => {
                    let schema = self.catalog.schema(*collection)?;
                    let by = by
                        .entry(*collection)
                        .or_insert_with(|| std::sync::Arc::new(searchable(schema)))
                        .clone();
                    Some((at, (by, TextIndex::tokenize(schema, object))))
                }
                _ => None,
            })
            .collect();
        Prepared {
            coding: Some(self.memtable.coding),
            codes,
            texts,
        }
    }

    /// As [`Self::apply`], storing the codes `prepared` holds for the rows
    /// it holds them for, if it was prepared from the state as it is.
    pub(crate) fn apply_prepared(
        &mut self,
        key: &str,
        log: &LogSegment,
        mut prepared: Prepared,
    ) -> Result<()> {
        if prepared.coding != Some(self.memtable.coding) {
            prepared.codes.clear();
        }
        let corrupt = |reason: String| StorageError::corrupt(key, reason);
        if self.position.next() != Some(log.position) || log.prev.as_deref() != self.head() {
            return Err(corrupt(format!(
                "commit {:?} on {:?} does not follow {:?} at {:?}",
                log.position, log.prev, self.head, self.position
            )));
        }
        self.catalog = log
            .ops
            .iter()
            .try_fold(self.catalog.clone(), |mut catalog, op| {
                catalog.apply(op).map_err(corrupt)?;
                Ok::<_, StorageError>(catalog)
            })?;
        // The catalog is the commit's whole catalog by now: each
        // collection's searchable properties are worked out once for it.
        let mut searchable_now: HashMap<CollectionId, Vec<String>> = HashMap::new();
        for (op_at, op) in log.ops.iter().enumerate() {
            match op {
                Op::CreateCollection { .. } | Op::AddProperty { .. } => {}
                Op::DropCollection { collection } => {
                    let dropped: Vec<RowKey> = self
                        .in_order(*collection, None)
                        .map(|(key, _)| *key)
                        .collect();
                    dropped.into_iter().for_each(|key| {
                        self.forget(key);
                    });
                    self.memtable.tombstones.retain(|(c, _)| c != collection);
                    // Nothing can ask for a dropped collection's rows;
                    // this only frees the memory.
                    self.memtable.indexes.remove(collection);
                    self.memtable.applied.remove(collection);
                    self.memtable.coding = Coding::next();
                    self.corpora.remove(collection);
                }
                Op::Upsert { collection, object } => {
                    let key = (*collection, object.id);
                    self.forget(key);
                    self.memtable.tombstones.remove(&key);
                    let row = self.memtable.rows.len();
                    self.live.insert(key, Location::Memtable(row));
                    // A memtable is flushed long before it holds as many
                    // rows as a segment may number. Its rows with a vector
                    // are coded once a collection has CODE_FROM of them
                    // (see `code`), the first of them scored one by one.
                    //
                    // A collection dropped later in the same commit is
                    // already gone from the catalog; its rows go unindexed.
                    let text = prepared.texts.remove(&op_at);
                    let texts_applied = &mut self.texts_applied;
                    let index = self.catalog.schema(*collection).map(|schema| {
                        let now = searchable_now
                            .entry(*collection)
                            .or_insert_with(|| searchable(schema));
                        let index = self.memtable.indexes.entry(*collection).or_default();
                        let before = tokenized_bytes(index);
                        match text.filter(|(by, _)| **by == *now) {
                            Some((_, tokenized)) => {
                                texts_applied.prepared += 1;
                                index.rows.insert(schema, row as u32, object);
                                index.text.insert_tokenized(row as u32, tokenized);
                            }
                            None => {
                                texts_applied.under_lock += 1;
                                index.insert(schema, row as u32, object);
                            }
                        }
                        let grown = tokenized_bytes(index) - before;
                        self.memtable.sizes.tokens.add(row, grown);
                        &*index
                    });
                    self.corpora
                        .entry(*collection)
                        .or_default()
                        .count(index, row as u32, true);
                    let at = row;
                    let row = Row {
                        collection: *collection,
                        object: object.clone(),
                    };
                    self.memtable.bytes += row_bytes(&row);
                    self.memtable.vectors += vector_bytes(&row.object);
                    self.memtable.sizes.add(&row);
                    self.memtable.rows.push(row);
                    self.memtable.dead.push(false);
                    self.code(*collection, at, prepared.codes.remove(&op_at));
                }
                Op::Delete { collection, id } => {
                    let key = (*collection, *id);
                    if self.forget(key) {
                        self.memtable.tombstones.insert(key);
                    }
                }
            }
        }
        for answered in &log.answered {
            self.answers.remember(log.position, answered.clone());
        }
        self.position = log.position;
        self.head = Some(key.to_string());
        self.since.push(key.to_string());
        Ok(())
    }

    /// Whether this partition answered `request` lately, so that a try of
    /// it again will be answered as it was.
    pub fn answered(&self, request: RequestId) -> bool {
        self.answers.get(request).is_some()
    }

    /// Where `request` became visible and how it was answered, if this
    /// partition answered it lately.
    pub(crate) fn answer(&self, request: RequestId) -> Option<(LogPosition, &Answer)> {
        self.answers.get(request)
    }

    /// When a commit made at `now`, in milliseconds since the epoch, is to
    /// say it was made: see [`Answers::stamp`].
    pub(crate) fn stamp(&self, now: u64) -> u64 {
        self.answers.stamp(now)
    }

    /// The merge most worth doing, if any: see [`planned_run_of`]; and the
    /// keys of the segments whose stale rewrite it leaves as over the cap.
    /// `spilled` as [`Self::merge_reckoning`] takes it.
    pub(crate) fn merge_within(
        &self,
        merging: &Merging,
        spilled: Option<usize>,
    ) -> (Option<Merge>, Vec<String>) {
        self.merge_judged(merging, spilled, false)
    }

    /// [`Self::merge_within`] while dead rows are being reclaimed: a segment
    /// is stale by the share of its rows or of its bytes that are dead, so
    /// that a few large ones are not left among many small ones, and what is
    /// due by the ordinary rule is made too.
    pub(crate) fn merge_reclaiming(
        &self,
        merging: &Merging,
        spilled: Option<usize>,
    ) -> (Option<Merge>, Vec<String>) {
        self.merge_judged(merging, spilled, true)
    }

    fn merge_judged(
        &self,
        merging: &Merging,
        spilled: Option<usize>,
        by_bytes: bool,
    ) -> (Option<Merge>, Vec<String>) {
        let stale = |at: usize| {
            let segment = &self.segments[at];
            let by_rows = is_stale(segment.dead.rows(), segment.dead.count(), merging);
            by_rows
                || by_bytes && {
                    let (all, dead) = segment.weights();
                    is_stale(all, dead, merging)
                }
        };
        let sizes = self.segments.iter();
        let sizes: Vec<(usize, usize)> = sizes
            .map(|segment| {
                (
                    segment.file.rows.len(),
                    segment.dead.rows() - segment.dead.count(),
                )
            })
            .collect();
        let reckoned = |run: std::ops::Range<usize>| {
            // Nothing is reckoned with no cap to hold it to.
            if merging.build_at_most == usize::MAX && merging.room == usize::MAX {
                return 0;
            }
            let merge = Merge {
                run,
                keys: Vec::new(),
            };
            self.merge_reckoning(&merge, merging.clustered_above, spilled)
                .peak()
        };
        let planned = planned_run_of(&sizes, merging, &reckoned, &stale);
        let key = |at: usize| self.segments[at].meta.key.clone();
        let merge = planned.run.map(|run| Merge {
            keys: run.clone().map(key).collect(),
            run,
        });
        (merge, planned.over_cap.into_iter().map(key).collect())
    }

    /// As [`Self::merge_within`], the merge alone, its vectors on the heap.
    #[cfg(test)]
    pub(crate) fn merge_plan(&self, merging: &Merging) -> Option<Merge> {
        self.merge_within(merging, None).0
    }

    /// What gathering `merge`'s run takes of its segments, in moments, as
    /// it was planned just now under the same lock: a walk of the segments
    /// and a copy of their marks' words, no row of them touched.
    pub(crate) fn merge_run(&self, merge: &Merge) -> Run {
        let run = &self.segments[merge.run.clone()];
        Run {
            segments: run
                .iter()
                .map(|segment| (segment.file.clone(), segment.vectors.clone()))
                .collect(),
            dead: run.iter().map(|segment| segment.dead.clone()).collect(),
            tombstones_act: merge.run.start > 0,
            #[cfg(test)]
            freed_on: None,
        }
    }

    /// What a flush of `snapshot` is reckoned to hold at its peak beyond
    /// the rows in memory it writes, which stay until it is adopted (node
    /// memory note, M9): a copy of those rows, their vectors gathered, and
    /// their segment built as a merge's is, by the same parts. From running
    /// totals of the memtable, its dead rows and any applied since the
    /// snapshot taken out of each by the share of rows it takes.
    pub(crate) fn flush_reckoning(&self, snapshot: &Snapshot, clustered_above: usize) -> usize {
        let memtable = &self.memtable;
        let taken = snapshot.at.len();
        let sizes = &memtable.sizes;
        // Each collection's rows the snapshot took, of those it was taken
        // over: as it took them, whatever has died since. A walk of an id
        // a row.
        let mut counted: HashMap<CollectionId, (usize, usize)> = HashMap::new();
        for row in &memtable.rows[..snapshot.held] {
            counted.entry(row.collection).or_default().1 += 1;
        }
        let mut in_block = vec![0usize; snapshot.held.div_ceil(ROWS_IN_BLOCK)];
        for &row in &snapshot.at {
            counted.entry(memtable.rows[row].collection).or_default().0 += 1;
            in_block[row / ROWS_IN_BLOCK] += 1;
        }
        // The share of a collection's rows that a flush takes. Those applied
        // since the snapshot are in the running totals too, and in no count
        // here: a total is at most that much over.
        let share = |collection: &CollectionId| match counted.get(collection) {
            Some((taken, all)) => *taken as f64 / (*all).max(1) as f64,
            None => 0.0,
        };
        let tombstones = snapshot.tombstones.len();
        let mut reckoning = Reckoning {
            vectors: (8 * taken) as f64,
            tombstones: (tombstones * std::mem::size_of::<RowKey>()) as f64,
            encoded: (tombstones * FRAMED_TOMBSTONE) as f64,
            ..Reckoning::default()
        };
        for (collection, of) in &sizes.collections {
            let share = share(collection);
            reckoning.rows += of.copied as f64 * share;
            reckoning.vectors += of.values as f64 * share;
            reckoning.encoded += of.encoded as f64 * share;
        }
        let mut besides = 0.0;
        let mut fields = Vec::new();
        for (collection, index) in &memtable.indexes {
            // A dropped collection's rows are dead, and no more is made of
            // them.
            let Some(schema) = self.catalog.schema(*collection) else {
                continue;
            };
            let share = share(collection);
            let rows = index.rows.rows().len() as f64 * share;
            besides += index.rows.running_bytes() as f64 * share;
            for tally in index.text.tallies() {
                fields.push(RunField {
                    segments: 1,
                    most_tokens: tally.tokens,
                    tokens: tally.tokens,
                    token_bytes: tally.token_bytes,
                    live_holders: tally.holders as f64 * share,
                    postings: [tally.postings as f64 * share; SCALES],
                    vocabulary: Vocabulary::default(),
                });
            }
            let dimensions = schema.embedding.dimensions as usize;
            if rows <= SHORTLIST_ABOVE as f64 || dimensions == 0 {
                continue;
            }
            besides += coded_bytes(rows, dimensions);
            let clustered = rows > clustered_above as f64;
            if clustered {
                reckoning.index_of(rows, dimensions);
            }
            reckoning.training = reckoning.training.max(match clustered {
                true => training_bytes(rows, dimensions),
                false => coding_bytes(rows, dimensions),
            });
        }
        let text: f64 = fields
            .iter()
            .map(|field| field.dictionary() + field.postings())
            .sum();
        reckoning.indexed = besides + text;
        // Each block's tokens go by the share of its rows taken.
        let blocks = in_block.iter().zip(&sizes.tokens.0).enumerate();
        let chunks = chunked(blocks.map(|(block, (&live, &tokens))| {
            let rows = (snapshot.held - block * ROWS_IN_BLOCK).min(ROWS_IN_BLOCK);
            (live as f64, tokens as f64 * live as f64 / rows as f64)
        }));
        reckoning.indexing = indexing_crest(&chunks, &fields, besides);
        reckoning.peak()
    }

    /// What a merge of `merge`'s run is reckoned to hold at its peak, as it
    /// is planned, before any row is gathered: what the run's segments hold
    /// less what has died in them, collection by collection, their vectors wherever they lie, what their
    /// text comes to together, and the training of an index for each
    /// collection with more vectors than a shortlist takes, clustered past
    /// `clustered_above`.
    /// From each segment's [`Parts`], worked out as it was built or loaded:
    /// a walk over the run's segments, not their rows. Refined by
    /// [`Reckoning::gathered`] once the rows are gathered. With `spilled`,
    /// its vectors are to be gathered on local disk, and held by nothing here
    /// but where each row's start, a piece as they are written, and as
    /// they go up as many bytes as it says.
    pub(crate) fn merge_reckoning(
        &self,
        merge: &Merge,
        clustered_above: usize,
        spilled: Option<usize>,
    ) -> Reckoning {
        let Some(run) = self.segments.get(merge.run.clone()) else {
            return Reckoning::default();
        };
        let mut reckoning = Reckoning::default();
        let mut rows_of: HashMap<CollectionId, f64> = HashMap::new();
        let mut fields: HashMap<(CollectionId, &str), RunField> = HashMap::new();
        let mut tokens = Vec::new();
        let (mut besides, mut values, mut frames) = (0.0, 0.0, 0.0);
        for segment in run {
            let parts = &segment.parts;
            // Tombstones, which a merge carries if anything older is left
            // for them to act on, whether or not it has any rows.
            if merge.run.start > 0 {
                let tombstones = parts.tombstones;
                reckoning.tombstones += (tombstones * std::mem::size_of::<RowKey>()) as f64;
                reckoning.encoded += (tombstones * FRAMED_TOMBSTONE) as f64;
            }
            if parts.count == 0 {
                continue;
            }
            let gone = &segment.gone;
            let live_rows = parts.count - segment.dead.count();
            let copied = parts.copied.saturating_sub(gone.copied) as f64;
            reckoning.rows += copied;
            reckoning.encoded += parts.encoded.saturating_sub(gone.encoded) as f64;
            // Their values, and where each row's start.
            let held = segment.vectors.values_bytes().saturating_sub(gone.values);
            let kept = (held + 8 * live_rows) as f64;
            reckoning.vectors += kept;
            frames += kept;
            values += held as f64;
            for filtered in &parts.collections {
                let (dead, alone, held) = gone
                    .collections
                    .get(&filtered.collection)
                    .copied()
                    .unwrap_or_default();
                let live = filtered.rows.saturating_sub(dead);
                *rows_of.entry(filtered.collection).or_default() += live as f64;
                // No more values are left than all but those a dead row alone
                // held, nor than the live rows hold between them.
                let but_alone = filtered.index.saturating_sub(alone);
                let by_live = filtered.rest + filtered.held.saturating_sub(held);
                if live > 0 {
                    besides += but_alone.min(by_live) as f64;
                }
            }
            for (at, (collection, name, shape)) in parts.walked.fields.iter().enumerate() {
                // A dropped collection's text counts for nothing.
                if self.catalog.schema(*collection).is_none() {
                    continue;
                }
                let dead = gone.holders.get(at).copied().unwrap_or(0);
                let share = 1.0 - dead as f64 / shape.holders.max(1) as f64;
                let dead = gone.with_field.get(at).copied().unwrap_or(0);
                let rows = 1.0 - dead as f64 / shape.rows.len().max(1) as f64;
                let field = fields.entry((*collection, name.as_str())).or_default();
                field.add(shape, share, rows);
            }
            tokens.extend(parts.walked.blocks.iter().enumerate().map(|(at, block)| {
                let rows = (parts.count - at * ROWS_IN_BLOCK).min(ROWS_IN_BLOCK);
                let live = rows - segment.dead.dead_in_block(at);
                let dead = gone.tokens.get(at).copied().unwrap_or(0);
                (live as f64, block.tokens.saturating_sub(dead) as f64)
            }));
        }
        for (collection, rows) in rows_of {
            let dimensions = self
                .catalog
                .schema(collection)
                .map_or(0, |schema| schema.embedding.dimensions as usize);
            if rows <= SHORTLIST_ABOVE as f64 || dimensions == 0 {
                continue;
            }
            besides += coded_bytes(rows, dimensions);
            if rows > clustered_above as f64 {
                reckoning.index_of(rows, dimensions);
            }
            // Clustered as `clustered` says a merged segment's vectors are,
            // and one collection's at a time, as `indexed_stopping` builds.
            reckoning.training = reckoning.training.max(match rows > clustered_above as f64 {
                true => training_bytes(rows, dimensions),
                false => coding_bytes(rows, dimensions),
            });
        }
        // As `Run::merged` spills only a run with vectors.
        if let Some(going_up) = spilled.filter(|_| values > 0.0) {
            reckoning.vectors -= values;
            reckoning.piece = frames.min(SPILLED_AT_ONCE as f64);
            reckoning.part = frames.min(going_up as f64);
            reckoning.part_at_most = going_up as f64;
        }
        let fields: Vec<RunField> = fields.into_values().collect();
        let text: f64 = fields
            .iter()
            .map(|field| field.dictionary() + field.postings())
            .sum();
        reckoning.indexed = besides + text;
        reckoning.indexing = indexing_crest(&chunked(tokens.into_iter()), &fields, besides);
        reckoning
    }

    /// Whether the run `merge` was planned over is still the same
    /// segments, so that a file built from them still describes it.
    pub(crate) fn unchanged(&self, merge: &Merge) -> bool {
        self.segments.get(merge.run.clone()).is_some_and(|run| {
            run.iter()
                .map(|segment| segment.meta.key.as_str())
                .eq(merge.keys.iter().map(String::as_str))
        })
    }

    /// The manifest a merge commits at `position`: as a flush built from
    /// `snapshot` commits (see [`Self::flushed_manifest`]), with the run
    /// replaced by `merged`. None if the run is no longer the segments the
    /// merge was planned over, when `merged` describes nothing there is.
    pub(crate) fn merged_manifest(
        &self,
        position: LogPosition,
        snapshot: &Snapshot,
        flushed: Option<&Fit>,
        merge: &Merge,
        merged: SegmentMeta,
    ) -> Result<Option<Manifest>> {
        if !self.unchanged(merge) {
            return Ok(None);
        }
        let mut manifest = self.flushed_manifest(position, snapshot, flushed)?;
        manifest.segments.splice(merge.run.clone(), [merged]);
        Ok(Some(manifest))
    }

    /// The manifest a commit of `curves` makes at `position`: as a flush
    /// built from `snapshot` commits (see [`Self::flushed_manifest`]), each
    /// segment named in `curves` holding its curve in place of any of the
    /// same collection and band. None if no segment named is still there,
    /// as a merge may have replaced it since the curve was made: then there
    /// is nothing to commit.
    pub(crate) fn tuned_manifest(
        &self,
        position: LogPosition,
        snapshot: &Snapshot,
        flushed: Option<&Fit>,
        curves: &[(String, SegmentCurve)],
    ) -> Result<Option<Manifest>> {
        let there = |key: &str| self.segments.iter().any(|segment| segment.meta.key == key);
        if !curves.iter().any(|(key, _)| there(key)) {
            return Ok(None);
        }
        let mut manifest = self.flushed_manifest(position, snapshot, flushed)?;
        for meta in &mut manifest.segments {
            with_curves(meta, curves);
        }
        Ok(Some(manifest))
    }

    /// Whether the segment `key` holds a clustered index of `collection`.
    pub(crate) fn clustered_in(&self, key: &str, collection: CollectionId) -> bool {
        self.clustered_curves()
            .any(|(segment, of, _, _)| segment.meta.key == key && of == collection)
    }

    /// Each clustered index of the segments held, with the segment, its
    /// collection, and the curve of band 0 its entry has for that
    /// collection, if any.
    fn clustered_curves(
        &self,
    ) -> impl Iterator<Item = (&Segment, CollectionId, &Arc<ClusteredIndex>, Option<&Curve>)> {
        self.segments.iter().flat_map(|segment| {
            segment
                .indexes
                .iter()
                .filter_map(move |(collection, index)| match &index.vectors {
                    Some(Vectors::Clustered(clustered)) => {
                        let curve = segment
                            .meta
                            .probes
                            .iter()
                            .find(|entry| entry.collection == *collection && entry.band == 0)
                            .map(|entry| &entry.curve);
                        Some((segment, *collection, clustered, curve))
                    }
                    _ => None,
                })
        })
    }

    /// Each clustered index of a segment whose entry has no curve of band 0
    /// for its collection, as a segment written before curves has none: the
    /// segment's key, the collection, the index, and the rows it indexes
    /// with their vectors, to make the curve its build would have from.
    pub(crate) fn curves_missing(&self) -> Vec<Missing> {
        let mut missing = Vec::new();
        for (segment, collection, clustered, curve) in self.clustered_curves() {
            match curve {
                // One of a source this version knows that does not fit its
                // index is not what any version writes: said, once.
                Some(curve) => {
                    if curve.source != Source::Unknown && !curve.fits(clustered.clusters()) {
                        unfit_once(&segment.meta.key, collection, curve, clustered.clusters());
                    }
                }
                None => missing.push(Missing {
                    key: segment.meta.key.clone(),
                    collection,
                    index: clustered.clone(),
                    file: segment.file.clone(),
                    vectors: segment.vectors.clone(),
                }),
            }
        }
        missing
    }

    /// The clustered indexes of the segments held, one for each, by where
    /// their probes come from (recall note, R7), as a search finds them.
    pub fn probes(&self) -> Probes {
        let mut probes = Probes::default();
        for (_, _, clustered, curve) in self.clustered_curves() {
            let counted = match curve {
                None => &mut probes.index,
                Some(curve) if curve.source == Source::Unknown => &mut probes.unknown,
                Some(curve) if !curve.fits(clustered.clusters()) => &mut probes.unfit,
                Some(curve) => match curve.source {
                    Source::Rows => &mut probes.rows,
                    Source::Queries => &mut probes.queries,
                    Source::Unknown => &mut probes.unknown,
                },
            };
            *counted += 1;
        }
        probes
    }

    /// Carry out a committed commit of `curves`: the segments named hold
    /// them. The flush committed with it is adopted after, by
    /// [`Self::flushed`].
    pub(crate) fn tuned(&mut self, curves: &[(String, SegmentCurve)]) {
        for segment in &mut self.segments {
            with_curves(&mut segment.meta, curves);
        }
    }

    /// Whether every segment's dead rows are just those the live map does
    /// not lead to, and counted as many: what a segment's [`DeadRows`] must
    /// always be. And whether the memtable's counts of its dead rows' bytes
    /// and of its live rows' vectors are what its rows come to. For tests.
    #[doc(hidden)]
    pub fn dead_rows_agree(&self) -> bool {
        let memtable = &self.memtable;
        let dead = memtable.rows.iter().zip(&memtable.dead);
        let dead = dead.filter(|(_, dead)| **dead);
        let dead: usize = dead.map(|(row, _)| object_bytes(&row.object)).sum();
        if dead != memtable.dead_bytes {
            return false;
        }
        let live = memtable.rows.iter().zip(&memtable.dead);
        let live = live.filter(|(_, dead)| !**dead);
        let live: usize = live.map(|(row, _)| vector_bytes(&row.object)).sum();
        if live != memtable.vectors {
            return false;
        }
        self.segments.iter().all(|segment| {
            let dead = &segment.dead;
            let marked = (0..dead.rows()).filter(|row| dead.is_dead(*row)).count();
            dead.rows() == segment.file.rows.len()
                && marked == dead.count()
                && segment
                    .file
                    .rows
                    .iter()
                    .enumerate()
                    .all(|(row, Row { collection, object })| {
                        let led = self.live.get(&(*collection, object.id))
                            == Some(&Location::Segment(segment.id, row));
                        dead.is_dead(row) != led
                    })
        })
    }

    /// Which rows of `merge`'s run are live now, segment by segment: taken
    /// when a merge is planned, as what its merged segment is made of.
    /// Which rows of each segment are dead, segment by segment. For tests
    /// that hold a writer's state to a copy loaded afresh.
    #[doc(hidden)]
    pub fn dead_rows(&self) -> Vec<Vec<bool>> {
        self.segments
            .iter()
            .map(|segment| {
                (0..segment.dead.rows())
                    .map(|row| segment.dead.is_dead(row))
                    .collect()
            })
            .collect()
    }

    /// Whether `merged`, made for `merge` of the rows `dead` left when it
    /// was planned, holds every row the run holds live now, so that
    /// carrying the merge out can place each: a merge is committed only
    /// then. It does if it holds the rows that were live, the same rows in
    /// the same order, as [`Run::merged`] gathers them, and no row of the
    /// run is live now that was not then; rows of the run that died since
    /// are no matter, being dead in the merged segment too. Only a restore
    /// brings a row back to life. One pass over the run's marks and the
    /// merged rows, side by side: nothing is hashed or looked up.
    pub(crate) fn covers(&self, merge: &Merge, dead: &[DeadRows], merged: &Fit) -> bool {
        let Some(run) = self.segments.get(merge.run.clone()) else {
            return false;
        };
        if run.len() != dead.len() {
            return false;
        }
        let mut gathered = merged.file.rows.iter();
        for (segment, dead) in run.iter().zip(dead) {
            if segment.dead.rows() != dead.rows() || segment.file.rows.len() != dead.rows() {
                return false;
            }
            for (at, row) in segment.file.rows.iter().enumerate() {
                let was = !dead.is_dead(at);
                if !segment.dead.is_dead(at) && !was {
                    return false;
                }
                if was {
                    let same = gathered.next().is_some_and(|got| {
                        (got.collection, got.object.id) == (row.collection, row.object.id)
                    });
                    if !same {
                        return false;
                    }
                }
            }
        }
        gathered.next().is_none()
    }

    /// Carry out a committed merge: the run's segments go, and the merged
    /// one takes their place. A row of the run that died since the merged
    /// file was made is dead in it too. The flush committed with it is
    /// adopted after, by [`Self::flushed`]. Returns the run's segments, to
    /// be freed without holding the state.
    pub(crate) fn compacted(&mut self, merge: &Merge, merged: Fit) -> Discarded {
        let Fit {
            meta,
            file,
            vectors,
            indexes,
            parts,
        } = merged;
        let run = merge.run.clone();
        // The merged segment takes the first id of the run, which keeps the
        // ids rising. No other segment's id changes, so only the run's rows
        // are led anywhere new (DW-694 §2.9).
        let replaced = &self.segments[run.clone()];
        let ids = replaced[0].id..=replaced[replaced.len() - 1].id;
        let id = *ids.start();
        let alive: usize = replaced
            .iter()
            .map(|segment| segment.dead.rows() - segment.dead.count())
            .sum();
        let mut placed = 0;
        // The merged file holds every row of the run that is live
        // ([`Self::covers`]), so each is found here by its key.
        let dead: Vec<bool> = file
            .rows
            .iter()
            .enumerate()
            .map(|(row, Row { collection, object })| {
                #[cfg(test)]
                {
                    self.merge_visits += 1;
                }
                match self.live.get_mut(&(*collection, object.id)) {
                    Some(location)
                        if matches!(*location, Location::Segment(of, _) if ids.contains(&of)) =>
                    {
                        *location = Location::Segment(id, row);
                        placed += 1;
                        false
                    }
                    _ => true,
                }
            })
            .collect();
        assert_eq!(
            placed, alive,
            "a merged segment lacks a live row of its run"
        );
        let dead = DeadRows::of(dead.into_iter());
        let merged = Segment {
            #[cfg(test)]
            probe: None,
            id,
            resident: segment_bytes(&file.rows, &vectors)
                + indexes_bytes(&indexes)
                + parts.resident(),
            gone: Gone::of(&dead, &file, &vectors, &parts),
            meta,
            file,
            vectors,
            indexes,
            dead,
            parts,
            not_taken: None,
            charged: Some(0),
        };
        let segments: Vec<Segment> = self.segments.splice(run, [merged]).collect();
        Discarded {
            #[cfg(test)]
            probe: None,
            held: None,
            whole: None,
            rows: Vec::new(),
            indexes: Indexes::new(),
            bytes: segments.iter().map(|segment| segment.resident).sum(),
            segments,
            counted: Vec::new(),
            charged: None,
        }
    }

    /// What a flush needs to build its segment without the writer, or
    /// `None` when nothing was committed since the last checkpoint. Its
    /// rows are left to be copied by [`Self::copy_rows`], a part at a time,
    /// so that commits are not held up while all of them are.
    pub(crate) fn snapshot(&self) -> Option<Snapshot> {
        (!self.since.is_empty()).then(|| self.taken())
    }

    /// As [`Self::snapshot`], of whatever was committed since the last
    /// checkpoint, be it nothing: what a merge flushes along with it.
    pub(crate) fn taken(&self) -> Snapshot {
        let at: Vec<usize> = (0..self.memtable.rows.len())
            .filter(|row| !self.memtable.dead[*row])
            .collect();
        let values: usize = at
            .iter()
            .map(|row| {
                self.memtable.rows[*row]
                    .object
                    .vector
                    .as_ref()
                    .map_or(0, Vec::len)
            })
            .sum();
        let vectors = Gathering::with_capacity(values, at.len());
        Snapshot {
            position: self.position,
            checkpoint: self.checkpoint.clone(),
            catalog: self.catalog.clone(),
            rows: Vec::with_capacity(at.len()),
            vectors,
            tombstones: self.memtable.tombstones.iter().copied().collect(),
            at,
            held: self.memtable.rows.len(),
            logs: self.since.len(),
            share: None,
        }
    }

    /// Copy into `snapshot` up to `most` more of its rows. A memtable row
    /// never changes once written, and none goes until the flush that took
    /// the snapshot is adopted, so they may be copied in parts while
    /// commits go on. Returns whether any are left to copy.
    pub(crate) fn copy_rows(&self, snapshot: &mut Snapshot, most: usize) -> bool {
        let from = snapshot.rows.len();
        let to = (from + most).min(snapshot.at.len());
        for &row in &snapshot.at[from..to] {
            let Row { collection, object } = &self.memtable.rows[row];
            snapshot.vectors.push(object.vector.as_deref());
            snapshot.rows.push(Row {
                collection: *collection,
                object: Object {
                    id: object.id,
                    properties: object.properties.clone(),
                    vector: None,
                },
            });
        }
        to < snapshot.at.len()
    }

    /// The manifest a flush built from `snapshot` commits at `position`:
    /// the segments there are, then the flushed one if any, the collections
    /// as at the snapshot, and the logs committed since to apply on top.
    ///
    /// It is made only for a flush this state can adopt (see
    /// [`Self::unadoptable`]), and whoever makes it holds the writer from
    /// here until [`Self::flushed`] adopts the flush, so that what held
    /// here holds there, where nothing may fail any more.
    pub(crate) fn flushed_manifest(
        &self,
        position: LogPosition,
        snapshot: &Snapshot,
        flushed: Option<&Fit>,
    ) -> Result<Manifest> {
        if let Some(reason) = self.unadoptable(snapshot, flushed) {
            let key = self.head.as_deref().unwrap_or_default();
            return Err(StorageError::corrupt(key, reason));
        }
        let flushed = flushed.map(|fit| fit.meta.clone());
        Ok(Manifest {
            replay: self.since[snapshot.logs..].to_vec(),
            replay_after: snapshot.position,
            // As of now, so that it says what the logs it replays make.
            left_out: self.catalog.left_out().collect(),
            ..self.manifest(position, &snapshot.catalog, flushed)
        })
    }

    /// Why this state cannot adopt a flush built from `snapshot` with
    /// `flushed` for its segment, if it cannot: none of which the writer
    /// lets happen, and any of which would leave the state wrong once the
    /// flush was committed. A memtable row only ever dies and the logs
    /// since the checkpoint only grow until a checkpoint is adopted, so
    /// what holds now holds until then.
    fn unadoptable(&self, snapshot: &Snapshot, flushed: Option<&Fit>) -> Option<&'static str> {
        let Memtable { rows, dead, .. } = &self.memtable;
        let taken = |row: &usize| snapshot.at.binary_search(row).is_ok();
        if self.checkpoint != snapshot.checkpoint {
            Some("a checkpoint was committed since the flush was begun")
        } else if snapshot.held > rows.len() || snapshot.logs > self.since.len() {
            Some("the flush was begun from more than there is")
        } else if flushed.map_or(0, |fit| fit.file.rows.len()) != snapshot.at.len() {
            Some("the flushed segment does not hold the rows the flush took")
        } else if !(0..snapshot.held).all(|row| dead[row] || taken(&row)) {
            Some("a row the flush did not take is still live")
        } else {
            None
        }
    }

    /// A manifest at `position` that puts the partition back as `target`,
    /// with its rows in memory written as `flushed`: the next checkpoint
    /// after this state's, keeping the requests this state answered lately,
    /// which were answered whatever is restored.
    pub(crate) fn restored_manifest(
        &self,
        position: LogPosition,
        target: &State,
        flushed: Option<SegmentMeta>,
    ) -> Manifest {
        Manifest {
            prev: self.checkpoint.clone(),
            next_collection_id: (self.catalog.next_id())
                .max(target.catalog.next_id())
                .max(self.ids_from),
            answered: self.answers.kept(),
            // The segments are the target's, and their rows with them; the
            // ids this state knows are never given out again.
            left_out: (self.catalog.left_out())
                .chain(target.catalog.left_out())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            ..target.manifest(position, &target.catalog, flushed)
        }
    }

    /// A manifest at `position` of the segments there are, then `flushed`,
    /// with the collections of `catalog` and nothing to replay.
    fn manifest(
        &self,
        position: LogPosition,
        catalog: &Catalog,
        flushed: Option<SegmentMeta>,
    ) -> Manifest {
        Manifest {
            position,
            prev: self.checkpoint.clone(),
            next_collection_id: catalog.next_id(),
            collections: catalog
                .collections()
                .map(|(id, schema)| (id, schema.clone()))
                .collect(),
            left_out: catalog.left_out().collect(),
            segments: self
                .segments
                .iter()
                .map(|segment| segment.meta.clone())
                .chain(flushed)
                .collect(),
            replay: Vec::new(),
            replay_after: LogPosition::default(),
            answered: self.answers.kept(),
        }
    }

    /// Adopt a committed flush built from `snapshot`, returning the rows
    /// and indexes it takes out of memory. Each of its rows
    /// still live moves from the memtable to the new segment, where it is
    /// live; one replaced or deleted since is dead there too. The memtable
    /// then keeps only what was committed after the snapshot, indexed
    /// afresh: as much as was committed while the flush was built.
    ///
    /// The flush must be one [`Self::flushed_manifest`] made a manifest
    /// for, with the writer held since: its segment then has a row for
    /// each the snapshot took, and every row the memtable held by then is
    /// one of those or dead.
    pub(crate) fn flushed(
        &mut self,
        manifest_key: &str,
        position: LogPosition,
        snapshot: Snapshot,
        segment: Option<Fit>,
        kept: Option<Kept>,
    ) -> Discarded {
        if let Some(Fit {
            meta,
            file,
            vectors,
            indexes,
            parts,
        }) = segment
        {
            let id = self.next_id();
            let dead: Vec<bool> = file
                .rows
                .iter()
                .zip(&snapshot.at)
                .enumerate()
                .map(|(at, (Row { collection, object }, row))| {
                    let key = (*collection, object.id);
                    let still = self.live.get(&key) == Some(&Location::Memtable(*row));
                    if still {
                        self.live.insert(key, Location::Segment(id, at));
                        self.memtable.dead[*row] = true;
                        self.memtable.deaths += 1;
                        self.memtable.dead_bytes += object_bytes(&self.memtable.rows[*row].object);
                        self.memtable.vectors -= vector_bytes(&self.memtable.rows[*row].object);
                    }
                    !still
                })
                .collect();
            let dead = DeadRows::of(dead.into_iter());
            self.segments.push(Segment {
                #[cfg(test)]
                probe: None,
                id,
                resident: segment_bytes(&file.rows, &vectors)
                    + indexes_bytes(&indexes)
                    + parts.resident(),
                gone: Gone::of(&dead, &file, &vectors, &parts),
                meta,
                file,
                vectors,
                indexes,
                dead,
                parts,
                not_taken: None,
                charged: Some(0),
            });
        }
        // The rows replayed leave with the flush, or are indexed afresh.
        self.memtable.charged = 0;
        let flushed: HashSet<RowKey> = snapshot.tombstones.into_iter().collect();
        self.memtable
            .tombstones
            .retain(|tombstone| !flushed.contains(tombstone));
        let discarded = self.drop_flushed_rows(snapshot.held, kept);
        self.since.drain(..snapshot.logs);
        self.position = position;
        self.head = Some(manifest_key.to_string());
        self.checkpoint = Some(manifest_key.to_string());
        discarded
    }

    /// Adopt a flush built from `snapshot` that nothing has committed, as an
    /// open in lots does: its rows leave memory for the segment, and the
    /// state stays at the position, head and checkpoint it had, for the
    /// logs after them to be applied to.
    pub(crate) fn adopted_uncommitted(
        &mut self,
        snapshot: Snapshot,
        segment: Option<Fit>,
        kept: Kept,
    ) -> Discarded {
        let (position, head, checkpoint) =
            (self.position, self.head.clone(), self.checkpoint.clone());
        let discarded = self.flushed("", position, snapshot, segment, Some(kept));
        self.head = head;
        self.checkpoint = checkpoint;
        discarded
    }

    /// The memtable as a flush that holds its first `held` rows leaves it:
    /// the rows after them indexed and, past [`CODE_FROM`] versions of a
    /// collection, coded, numbered as they will be. Made under the state's
    /// read lock, which readers share, so that adopting the flush under
    /// the write lock only swaps it in, however many rows were written
    /// beside the flush.
    pub(crate) fn kept(&self, snapshot: &Snapshot) -> Kept {
        let held = snapshot.held;
        let rows = &self.memtable.rows;
        let kept = rows.get(held..).unwrap_or_default();
        let mut indexes = Indexes::default();
        let mut applied: HashMap<CollectionId, usize> = HashMap::new();
        let mut sizes = Sizes::default();
        for (row, taken) in kept.iter().enumerate() {
            sizes.add(taken);
            let Row { collection, object } = taken;
            if let Some(schema) = self.catalog.schema(*collection) {
                let index = indexes.entry(*collection).or_default();
                let before = tokenized_bytes(index);
                index.insert(schema, row as u32, object);
                sizes.tokens.add(row, tokenized_bytes(index) - before);
            }
            if object.vector.is_some() {
                *applied.entry(*collection).or_default() += 1;
            }
        }
        for (collection, versions) in &applied {
            if *versions < CODE_FROM {
                continue;
            }
            let (Some(schema), Some(index)) = (
                self.catalog.schema(*collection),
                indexes.get_mut(collection),
            ) else {
                continue;
            };
            index.vectors = coded(kept, *collection, schema.distance);
        }
        Kept {
            held,
            rows: rows.len(),
            indexes,
            applied,
            sizes,
        }
    }

    /// Take out the memtable's first `held` rows, every one of them dead,
    /// renumbering and indexing afresh those after them. Returns what was
    /// taken out, to be freed without holding the state.
    fn drop_flushed_rows(&mut self, held: usize, kept: Option<Kept>) -> Discarded {
        // Made beforehand of just these rows, it is swapped in; else the
        // rows kept are indexed and coded here.
        let kept = kept.filter(|kept| kept.held == held && kept.rows == self.memtable.rows.len());
        self.memtable.coding = Coding::next();
        let Memtable {
            rows,
            dead,
            deaths,
            dead_bytes,
            indexes,
            bytes,
            sizes,
            applied,
            ..
        } = &mut self.memtable;
        let mut discarded = Discarded {
            #[cfg(test)]
            probe: None,
            held: None,
            whole: None,
            rows: rows.drain(..held).collect(),
            indexes: std::mem::take(indexes),
            segments: Vec::new(),
            bytes: *bytes,
            counted: Vec::new(),
            charged: None,
        };
        *bytes = rows.iter().map(row_bytes).sum();
        discarded.bytes -= *bytes;
        // Every one of those taken out was dead.
        *dead_bytes = dead_bytes.saturating_sub(discarded.bytes);
        dead.drain(..held);
        *deaths -= held;
        if let Some(Kept {
            indexes: made,
            applied: counted,
            sizes: counted_again,
            ..
        }) = kept
        {
            *sizes = counted_again;
            *indexes = made;
            *applied = counted;
            #[cfg(test)]
            {
                self.flushes_swapped += 1;
            }
            self.lead_to_kept_rows(held);
            return discarded;
        }
        *sizes = Sizes::default();
        for (row, kept) in rows.iter().enumerate() {
            sizes.add(kept);
            let Row { collection, object } = kept;
            if let Some(schema) = self.catalog.schema(*collection) {
                let index = indexes.entry(*collection).or_default();
                let before = tokenized_bytes(index);
                index.insert(schema, row as u32, object);
                sizes.tokens.add(row, tokenized_bytes(index) - before);
            }
        }
        // The rows kept are the versions applied since the new checkpoint,
        // dead ones among them: coded again as a copy replaying the log
        // from that checkpoint codes them.
        applied.clear();
        for row in rows.iter().filter(|row| row.object.vector.is_some()) {
            *applied.entry(row.collection).or_default() += 1;
        }
        for (collection, versions) in applied.iter() {
            if *versions < CODE_FROM {
                continue;
            }
            let (Some(schema), Some(index)) = (
                self.catalog.schema(*collection),
                indexes.get_mut(collection),
            ) else {
                continue;
            };
            index.vectors = coded(rows, *collection, schema.distance);
        }
        self.lead_to_kept_rows(held);
        discarded
    }

    /// Lead `live` to the memtable's rows by their numbers now that the
    /// flushed rows before them are gone. Every row a flush takes out is
    /// dead, and `live` leads to no dead row, so the rows still here are the
    /// only ones it leads to in memory: the write lock is held for them, not
    /// for every row of the tenant (DW-694 §2.9). Each was numbered `held`
    /// more before.
    fn lead_to_kept_rows(&mut self, held: usize) {
        let Memtable { rows, dead, .. } = &self.memtable;
        for (row, (kept, dead)) in rows.iter().zip(dead).enumerate() {
            if *dead {
                continue;
            }
            #[cfg(test)]
            {
                self.flush_visits += 1;
            }
            let location = self.live.get_mut(&(kept.collection, kept.object.id));
            debug_assert_eq!(location.as_deref(), Some(&Location::Memtable(row + held)));
            if let Some(location) = location {
                *location = Location::Memtable(row);
            }
        }
    }

    /// The state rebuilt from a manifest's segments, brought through the
    /// manifest's replayed logs to the manifest itself, under `key` at
    /// `position`. The logs must start just after `after`, the position
    /// the segments hold, as applying them checks, and end just before
    /// the manifest.
    pub(crate) fn replayed(
        self,
        key: &str,
        position: LogPosition,
        after: LogPosition,
        logs: &[(String, LogSegment)],
    ) -> Result<(Self, Together)> {
        let Some((_, first)) = logs.first() else {
            return Ok((self, Together::default()));
        };
        let mut state = self;
        state.rewound(after, first.prev.clone());
        let together = state.apply_together(logs)?;
        state.reached(key, position)?;
        Ok((state, together))
    }

    /// Stand the state of a manifest's segments at `after`, on `head`, for
    /// the manifest's replayed logs to be applied to.
    pub(crate) fn rewound(&mut self, after: LogPosition, head: Option<String>) {
        self.position = after;
        self.head = head;
    }

    /// Stand at the manifest under `key` at `position` again, its replayed
    /// logs applied.
    pub(crate) fn reached(&mut self, key: &str, position: LogPosition) -> Result<()> {
        if self.position.next() != Some(position) {
            return Err(StorageError::corrupt(
                key,
                "its replayed logs do not end just before it",
            ));
        }
        self.position = position;
        self.head = Some(key.to_string());
        self.checkpoint = Some(key.to_string());
        Ok(())
    }

    /// Applies `logs` in turn, [`REPLAYED_TOGETHER`] at a time: the text
    /// and codes of each run of them made together on several threads
    /// from the state as the run begins, and only stored as each log is
    /// applied. A collection made, coded or made searchable during a run
    /// has its rows split or coded as they are applied.
    ///
    /// How many threads made them at once, at the most.
    pub(crate) fn apply_together(&mut self, logs: &[(String, LogSegment)]) -> Result<Together> {
        let mut together = Together::default();
        for run in logs.chunks(REPLAYED_TOGETHER) {
            let (prepared, most) = self.prepared_together(run);
            together.tokenized_on = together.tokenized_on.max(most);
            if self.coding_anything() {
                together.coded_on = together.coded_on.max(most);
            }
            for ((key, log), prepared) in run.iter().zip(prepared) {
                self.apply_prepared(key, log, prepared)?;
            }
        }
        Ok(together)
    }

    /// What [`Self::prepared`] makes of each of `run`, made on several
    /// threads, and how many made them at once, at the most.
    pub(crate) fn prepared_together(&self, run: &[(String, LogSegment)]) -> (Vec<Prepared>, usize) {
        use rayon::prelude::*;
        let threads = Threads::default();
        let prepared = run
            .par_iter()
            .map(|(_, log)| threads.on(|| self.prepared(log)))
            .collect();
        (prepared, threads.most())
    }
}

/// How many logs a replay prepares together before applying them.
pub(crate) const REPLAYED_TOGETHER: usize = 16;

/// How many threads at once, at the most, split rows' text into tokens
/// and coded their vectors for logs applied together.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Together {
    pub tokenized_on: usize,
    pub coded_on: usize,
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_note_on_a_segment_with_no_clustered_index_counts_nothing() {
        let mut built = Built::new(&["notes"]);
        built.commit(vec![upsert(0, 1, 1)]);
        built.flush();
        built.state.segments[0].not_taken = Some(NotTaken {
            index: "index-1".to_string(),
            tries: 1,
            until: tokio::time::Instant::now(),
        });
        assert_eq!(built.state.index_missing(0), 0);
    }

    /// Indexes held in memory alone, as of several collections, are all in
    /// the one file encoded, at what encoding holds at its peak, beside the
    /// largest column of them: the codes of 5,000 rows 1,024 bits wide.
    #[test]
    fn a_repair_is_reckoned_to_encode_its_file_as_a_merge_does() {
        let held = [(5_000, 768), (9_000, 384)];
        let files: f64 = held
            .iter()
            .map(|&(rows, dimensions)| super::index_file_bytes(rows as f64, dimensions))
            .sum();
        let encoded = (files * super::ENCODED_AT_PEAK + 640_000.0) as usize;
        assert_eq!(super::repair_peak(0.0, &[], &held, false), encoded);
        let read = (2.0 * files + files * super::ENCODED_AT_PEAK + 640_000.0) as usize;
        assert_eq!(super::repair_peak(0.0, &[], &held, true), read);
    }

    use serde_json::json;
    use vellev_core::{Bm25, DataType, Distance, Embedding, EmbeddingProvider, Property};

    use super::*;
    use crate::column::Column;
    use crate::partition::GATHERED_AT_ONCE;

    fn schema(name: &str) -> Collection {
        Collection {
            name: CollectionName::new(name).unwrap(),
            properties: vec![
                Property::new("n", DataType::Int),
                Property::new("k", DataType::Text),
            ],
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
        }
    }

    fn oid(id: u128) -> ObjectId {
        ObjectId(uuid::Uuid::from_u128(id))
    }

    /// One row in 199 has `k == "x"`; the rest `"y"`.
    fn k(n: i64) -> &'static str {
        if n % 199 == 0 {
            "x"
        } else {
            "y"
        }
    }

    fn upsert(collection: u64, id: u128, n: i64) -> Op {
        Op::Upsert {
            collection: CollectionId(collection),
            object: Object {
                id: oid(id),
                properties: BTreeMap::from([
                    ("n".to_string(), Value::Int(n)),
                    ("k".to_string(), Value::Text(k(n).to_string())),
                ]),
                vector: Some(vec![n as f32, 0.5]),
            },
        }
    }

    /// A row still waiting for its vector when its collection is dropped in
    /// the same write never gets one, and is not counted with one (DW-1052).
    #[test]
    fn a_row_dropped_before_it_has_a_vector_is_not_counted_with_one() {
        let mut wide = schema("wide");
        wide.embedding.dimensions = 4096;
        wide.embedding.provider = EmbeddingProvider::Local;
        wide.embedding.properties = vec!["k".into()];
        let name = wide.name.clone();
        let row = Mutation::Upsert {
            collection: name.clone(),
            id: oid(1),
            properties: serde_json::Map::from_iter([("k".into(), "text".into())]),
            vector: None,
            only_if_version: None,
        };
        let create = Mutation::CreateCollection(Box::new(wide));
        let kept = State::default().bytes_to_be_held(&[create.clone(), row.clone()]);
        let drop = Mutation::DropCollection(name);
        let dropped = State::default().bytes_to_be_held(&[create, row, drop]);
        assert!(kept >= 4096 * 4, "{kept}");
        assert!(dropped < 4096, "{dropped}");
    }

    /// A row of a collection that embeds nothing is never given a vector, so
    /// a new one is not charged for one, and a correction of one takes no
    /// more than the row it writes over (DW-1052).
    #[test]
    fn a_row_that_will_have_no_vector_is_not_charged_for_one() {
        let mut built = Built::new(&["a"]);
        built.commit(vec![without_vector(0, 1)]);
        let name = CollectionName::new("a").unwrap();
        let new = |vector| Mutation::Upsert {
            collection: name.clone(),
            id: oid(2),
            properties: serde_json::Map::from_iter([("n".into(), json!(2))]),
            vector,
            only_if_version: None,
        };
        let held = |mutation| built.state.bytes_to_be_held(&[mutation]);
        assert_eq!(held(new(Some(vec![0.0, 0.0]))), held(new(None)) + 2 * 4);

        let correction = [Mutation::Increment {
            collection: name.clone(),
            id: oid(1),
            property: "n".into(),
            by: 1.0,
        }];
        assert_eq!(
            Some(built.state.bytes_to_be_held(&correction)),
            built.state.replaced(&correction, FORMAT_VERSION)
        );
    }

    /// A write that cannot be made as it is weighed, its collection not there
    /// yet, is reckoned from what it carries: another may make it possible
    /// before it is committed (DW-1052).
    #[test]
    fn a_write_that_cannot_be_made_yet_is_reckoned_from_what_it_carries() {
        let row = Mutation::Upsert {
            collection: schema("later").name,
            id: oid(1),
            properties: Default::default(),
            vector: Some(vec![0.0; 1024]),
            only_if_version: None,
        };
        let reckoned = State::default().bytes_to_be_held(&[row]);
        assert!(reckoned >= 4096, "{reckoned}");
    }

    fn without_vector(collection: u64, id: u128) -> Op {
        match upsert(collection, id, id as i64) {
            Op::Upsert {
                collection,
                mut object,
            } => {
                object.vector = None;
                Op::Upsert { collection, object }
            }
            _ => unreachable!("an upsert is one"),
        }
    }

    fn delete(collection: u64, id: u128) -> Op {
        Op::Delete {
            collection: CollectionId(collection),
            id: oid(id),
        }
    }

    /// DW-1173: what an upsert costs as it is applied, with the state locked,
    /// does not grow with the rows deleted since the last checkpoint: after
    /// a mass delete, a bulk write is as quick as before it. A scan of a
    /// million delete markers for each upsert takes hundreds of times as
    /// long, and longer than the writer's bound in memory.
    #[test]
    fn an_upsert_does_not_scan_the_rows_deleted_before_it() {
        /// The quickest of three commits of 500 upserts.
        fn quickest(built: &mut Built) -> std::time::Duration {
            (0..3u128)
                .map(|round| {
                    let ops = (0..500u128)
                        .map(|n| upsert(0, round * 500 + n, n as i64))
                        .collect();
                    let begun = std::time::Instant::now();
                    built.commit(ops);
                    begun.elapsed()
                })
                .min()
                .unwrap()
        }

        let without = quickest(&mut Built::new(&["notes"]));
        let mut built = Built::new(&["notes"]);
        built
            .state
            .memtable
            .tombstones
            .extend((0..1_000_000u128).map(|n| (CollectionId(0), oid(1_000_000 + n))));
        let with = quickest(&mut built);
        // Wide margins, for a busy machine.
        assert!(
            with < without * 5 + std::time::Duration::from_millis(250),
            "{with:?} with a million rows deleted, {without:?} with none"
        );
    }

    /// Rows of two collections with text to search, and of one dropped
    /// since, which go unindexed: a word of their own and a few each shares,
    /// some in a text array as well, some with no text at all, and two in
    /// three with a vector.
    fn texts(rows: usize) -> (Catalog, Vec<Row>) {
        let created = |id: u64, name: &str| Op::CreateCollection {
            id: CollectionId(id),
            schema: Box::new(Collection {
                properties: vec![
                    Property::new("title", DataType::Text).searchable(),
                    Property::new("tags", DataType::TextArray).searchable(),
                    Property::new("n", DataType::Int),
                ],
                ..schema(name)
            }),
        };
        let mut built = Built::new(&[]);
        built.commit(vec![created(0, "first"), created(1, "second")]);
        let rows = (0..rows)
            .map(|n| {
                let mut properties = BTreeMap::from([("n".to_string(), Value::Int(n as i64))]);
                if n % 11 != 0 {
                    let title = format!("the fox {} own{n} ÉCOLE", n % 50);
                    properties.insert("title".to_string(), Value::Text(title));
                }
                if n % 5 == 0 {
                    let tags = vec!["den of the fox".to_string(), format!("tag{}", n % 7)];
                    properties.insert("tags".to_string(), Value::TextArray(tags));
                }
                let collection = match n % 13 {
                    0 => CollectionId(9),
                    other => CollectionId((other % 2) as u64),
                };
                let object = Object {
                    id: oid(n as u128),
                    properties,
                    vector: (n % 3 != 0).then(|| vec![n as f32 + 1.0, 1.0]),
                };
                Row { collection, object }
            })
            .collect();
        (built.state.catalog.clone(), rows)
    }

    /// `rows` indexed as `stopping` has them, their vectors with them.
    fn indexed_as(catalog: &Catalog, rows: &[Row], stopping: &Stopping) -> Option<Indexed> {
        let vector_of = |row: usize| rows[row].object.vector.as_deref();
        let unused = |_: CollectionId, _: Unfit| {};
        let stored = Stored::default();
        let on = OnPool::global();
        indexed_stopping(
            catalog, rows, vector_of, &stored, unused, None, stopping, on,
        )
    }

    /// The vectors of an index built, by a digest of their codes and rows.
    fn digest(index: &LayerIndex) -> Option<u64> {
        match &index.vectors {
            Some(Vectors::Binary(codes)) => Some(codes.digest()),
            _ => None,
        }
    }

    /// M1-R2. Indexing a chunk at a time makes, whatever the chunk's size,
    /// the very indexes each row taken in turn makes: its text, filter
    /// values and vector codes, numbered as the rows lie, the last chunk
    /// short of the rest and rows with no text and of a dropped collection
    /// among them; and no more rows' tokens are held at once than a chunk's.
    #[test]
    fn indexes_made_a_chunk_at_a_time_are_what_taking_each_row_in_turn_makes() {
        const ROWS: usize = 20_011;
        let (catalog, rows) = texts(ROWS);
        let mut in_turn: HashMap<CollectionId, TextIndex> = HashMap::new();
        let mut filters: HashMap<CollectionId, RowIndex> = HashMap::new();
        let mut vectors: HashMap<CollectionId, Vec<(u32, &[f32])>> = HashMap::new();
        for (at, Row { collection, object }) in rows.iter().enumerate() {
            if let Some(schema) = catalog.schema(*collection) {
                let text = in_turn.entry(*collection).or_default();
                text.insert(schema, at as u32, object);
                let values = filters.entry(*collection).or_default();
                values.insert(schema, at as u32, object);
                if let Some(vector) = object.vector.as_deref() {
                    vectors
                        .entry(*collection)
                        .or_default()
                        .push((at as u32, vector));
                }
            }
        }
        filters.values_mut().for_each(RowIndex::summarise);
        let codes: HashMap<CollectionId, u64> = vectors
            .iter()
            .map(|(collection, vectors)| {
                let metric = catalog.schema(*collection).unwrap().distance;
                let index = BinaryIndex::build(metric, vectors).unwrap();
                (*collection, index.digest())
            })
            .collect();
        assert_eq!(in_turn.len(), 2);
        assert!(vectors.values().all(|them| them.len() > SHORTLIST_ABOVE));
        for at_once in [1, 7, 4_096, ROWS] {
            let stopping = Stopping::never().tokenizing(at_once);
            let indexed = indexed_as(&catalog, &rows, &stopping).unwrap();
            assert_eq!(indexed.indexes.len(), 2);
            for (collection, text) in &in_turn {
                let index = &indexed.indexes[collection];
                // Not `assert_eq!`: the indexes are too long to print.
                assert!(
                    index.text == *text,
                    "{at_once} rows at a time made another text index of {collection:?}"
                );
                assert!(
                    index.rows == filters[collection],
                    "{at_once} rows at a time made another filter index of {collection:?}"
                );
                assert_eq!(
                    digest(index),
                    Some(codes[collection]),
                    "{at_once} rows at a time coded other rows of {collection:?}"
                );
            }
            assert!(
                indexed.tokenized_at_once <= at_once,
                "{} rows' tokens held at once, {at_once} at a time",
                indexed.tokenized_at_once
            );
        }
    }

    /// Flushes and opens ask nothing of how they tokenize: they take the
    /// chunks a merge does, unless a test asks otherwise of all three.
    #[test]
    fn a_build_nothing_asks_of_tokenizes_a_chunk_at_a_time() {
        assert_eq!(Stopping::never().tokenized_at_once(), TOKENIZED_AT_ONCE);
    }

    /// Rows and a chunk's size for the two rules below: chunks of more
    /// rows than the stop is asked between as they are indexed.
    const ASKED_ROWS: usize = 20_000;
    const ASKED_AT_ONCE: usize = 5_000;

    /// How often the indexing of `ASKED_ROWS` rows asks its stop as it goes
    /// through them in row order, the values and the text each: the most
    /// it can have asked once a stop stops it, and all it asks unstopped.
    fn asked_in_row_order() -> usize {
        ASKED_ROWS.div_ceil(ROWS_BETWEEN_ASKING) * 2
    }

    /// M1-R4. Tokenizing in chunks asks a stop as finely as tokenizing
    /// every row at once did (the merge stop's rule, #162): as each row's
    /// text is split, and at every `ROWS_BETWEEN_ASKING` rows of the values
    /// and the text indexed, whatever the size of a chunk.
    #[test]
    fn a_chunk_asks_its_stop_for_every_row_it_splits_and_as_it_is_indexed() {
        let (catalog, rows) = texts(ASKED_ROWS);
        let (stopping, asked) = Stopping::never()
            .tokenizing(ASKED_AT_ONCE)
            .counted(usize::MAX);
        let indexed = indexed_as(&catalog, &rows, &stopping).unwrap();
        // And once for each index summarised.
        let at_least = ASKED_ROWS + asked_in_row_order() + indexed.indexes.len();
        let times = asked.times.load(std::sync::atomic::Ordering::SeqCst);
        assert!(times >= at_least, "asked {times} times, not {at_least}");
    }

    /// M1-R4. A stop that comes as a chunk is split gives the build up
    /// there: no later chunk is tokenized, and the rest of the text goes
    /// unindexed.
    #[test]
    fn a_stop_while_a_chunk_is_split_begins_no_further_chunk() {
        let (catalog, rows) = texts(ASKED_ROWS);
        // In the second chunk's splitting, the first's being done.
        let (stopping, asked) = Stopping::never()
            .tokenizing(ASKED_AT_ONCE)
            .counted(ASKED_AT_ONCE + ASKED_AT_ONCE / 2);
        assert!(indexed_as(&catalog, &rows, &stopping).is_none());
        // Every row of the two chunks is asked of, stopped or not, so a
        // further chunk begun would ask far more.
        let at_most = 2 * ASKED_AT_ONCE + asked_in_row_order();
        let times = asked.times.load(std::sync::atomic::Ordering::SeqCst);
        assert!(times <= at_most, "asked {times} times, not {at_most}");
    }

    /// M1-R4. A stop that comes as a chunk's rows are indexed ends both
    /// their passes at the next asking, within `ROWS_BETWEEN_ASKING` rows,
    /// not at the chunk's end: neither asks again.
    #[test]
    fn a_stop_while_a_chunk_is_indexed_ends_it_within_a_few_thousand_rows() {
        let (catalog, rows) = texts(ASKED_ROWS);
        // One chunk of all the rows: each row split asks once, row 0 asks
        // twice, each pass's own, and row 4,096 stops whichever comes first.
        let (stopping, asked) = Stopping::never()
            .tokenizing(ASKED_ROWS)
            .counted(ASKED_ROWS + 3);
        assert!(indexed_as(&catalog, &rows, &stopping).is_none());
        // The other pass's row 4,096, and no more.
        let at_most = ASKED_ROWS + 4;
        let times = asked.times.load(std::sync::atomic::Ordering::SeqCst);
        assert!(times <= at_most, "asked {times} times, not {at_most}");
    }

    /// A frame is what `row_sizes` counts of its rows and tombstones, to
    /// within a hundredth, a value of every kind among them.
    #[test]
    fn a_frame_is_reckoned_from_its_rows() {
        let (_, mut rows) = texts(4_000);
        for (at, row) in rows.iter_mut().enumerate() {
            row.object.vector = None;
            let properties = &mut row.object.properties;
            properties.insert("score".to_string(), Value::Number(at as f64 / 3.0));
            properties.insert("kept".to_string(), Value::Bool(at % 2 == 0));
            // Whole seconds, and to the milli, micro and nanosecond.
            let nanos = [0, 7_000_000, 7_000, 7][at % 4];
            let date = chrono::DateTime::from_timestamp(at as i64, nanos).unwrap();
            properties.insert("at".to_string(), Value::Date(date));
            properties.insert("big".to_string(), Value::Int((at as i64) << 34));
        }
        let tombstones: Vec<RowKey> = (0..1_000)
            .map(|at| (CollectionId(at % 3), oid(u128::from(at))))
            .collect();
        let file = SegmentFile {
            position: LogPosition(1),
            rows,
            tombstones,
        };
        let frame = crate::format::encode(crate::format::Kind::Segment, &file)
            .unwrap()
            .len() as f64;
        let rows: usize = file.rows.iter().map(|row| row_sizes(row).1).sum();
        let reckoned = rows + file.tombstones.len() * FRAMED_TOMBSTONE;
        let off = (reckoned as f64 - frame) / frame;
        assert!(off.abs() < 0.01, "{reckoned} bytes, of a frame of {frame}");
        // A date's text is what it is to the byte, however fine.
        for nanos in [0, 7_000_000, 7_000, 7] {
            let date = chrono::DateTime::from_timestamp(5, nanos).unwrap();
            let text = serde_json::to_string(&date).unwrap();
            assert_eq!(framed_date(&date), text.len() - 2, "{text}");
        }
    }

    /// A row's map is what a `BTreeMap` built in order allocates, and a
    /// map of a row with many properties takes the leaves it needs.
    #[test]
    fn a_rows_map_is_reckoned_by_its_nodes() {
        assert_eq!(map_bytes(0), 0);
        assert_eq!(MAP_LEAF, 632);
        assert_eq!(map_bytes(1), MAP_LEAF);
        assert_eq!(map_bytes(11), MAP_LEAF);
        assert_eq!(map_bytes(12), 2 * MAP_LEAF + MAP_NODE);
        assert_eq!(map_bytes(18), 2 * MAP_LEAF + MAP_NODE);
        assert_eq!(map_bytes(19), 3 * MAP_LEAF + MAP_NODE);
        assert_eq!(map_bytes(30), 4 * MAP_LEAF + MAP_NODE);
    }

    /// Rows that die together are counted as they are: a plan of a
    /// segment whose short rows have gone reckons what the long rows
    /// left hold, and one whose long rows have gone, what the short ones do.
    #[test]
    fn a_plan_counts_each_blocks_own_live_rows() {
        let at_once = TOKENIZED_AT_ONCE as u128;
        let plan_with = |dying: std::ops::Range<u128>| {
            let mut built = Built::new(&[]);
            built.commit(vec![long_text_collection()]);
            let rows = (0..2 * at_once).map(|n| long_or_short(n, n < at_once));
            built.commit(rows.collect());
            built.flush();
            built.commit(dying.map(|n| delete(0, n)).collect());
            let plan = Merge {
                run: 0..1,
                keys: Vec::new(),
            };
            built.state.merge_reckoning(&plan, CLUSTERED_ABOVE, None)
        };
        let (long, short) = (plan_with(at_once..2 * at_once), plan_with(0..at_once));
        // Reckoned alike were the dead given one share of the segment.
        assert!(long.rows > 1.2 * short.rows, "{long:?}, {short:?}");
        assert!(long.encoded > 3.0 * short.encoded, "{long:?}, {short:?}");
        assert!(long.indexing > 2.0 * short.indexing, "{long:?}, {short:?}");
    }

    /// A segment's map is what its live rows leave of it, however the
    /// sketch or the count of it stands: a stale rewrite of words each in
    /// one row is not reckoned as the segment it was.
    #[test]
    fn a_dictionary_holds_no_more_tokens_than_its_live_rows_do() {
        let mut built = Built::new(&[]);
        built.commit(vec![long_text_collection()]);
        let rows = (0..8_192).map(|n| Op::Upsert {
            collection: CollectionId(0),
            object: Object {
                id: oid(n),
                properties: BTreeMap::from([("title".to_string(), Value::Text(format!("o{n}")))]),
                vector: None,
            },
        });
        built.commit(rows.collect());
        built.flush();
        let whole = Merge {
            run: 0..1,
            keys: Vec::new(),
        };
        let all = built.state.merge_reckoning(&whole, CLUSTERED_ABOVE, None);
        built.commit((0..7_372).map(|n| delete(0, n)).collect());
        let tenth = built.state.merge_reckoning(&whole, CLUSTERED_ABOVE, None);
        // 820 tokens' map, not 8,192's, which is most of what they hold.
        assert!(tenth.indexed < 0.2 * all.indexed, "{tenth:?}, of {all:?}");
    }

    /// A dropped collection's rows are dead, so that its dictionary is
    /// bounded by none, and it reckons nothing.
    #[test]
    fn a_dropped_collection_reckons_nothing() {
        let mut built = Built::new(&[]);
        built.commit(vec![long_text_collection()]);
        built.commit((0..2_000).map(|n| long_or_short(n, true)).collect());
        built.flush();
        built.commit(vec![Op::DropCollection {
            collection: CollectionId(0),
        }]);
        let plan = Merge {
            run: 0..1,
            keys: Vec::new(),
        };
        let reckoning = built.state.merge_reckoning(&plan, CLUSTERED_ABOVE, None);
        assert_eq!(reckoning.peak(), 0, "{reckoning:?}");
    }

    /// M6-R2b: what building the state took goes with the rows it was built
    /// over, as deletes and dropped collections take them, and rows written
    /// since never raise it past what was measured.
    #[test]
    fn what_building_took_goes_with_the_rows() {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..1_000).map(|n| titled(0, n, 2)).collect());
        built.flush();
        built.state.charge_segments(0, 1_000_000, 0);
        assert_eq!(built.state.charge(), 1_000_000);
        built.commit((0..750).map(|n| delete(0, n)).collect());
        assert_eq!(built.state.charge(), 250_000);
        built.commit((2_000..4_000).map(|n| titled(0, n, 2)).collect());
        assert_eq!(built.state.charge(), 1_000_000);
        built.commit(vec![Op::DropCollection {
            collection: CollectionId(0),
        }]);
        assert_eq!(built.state.charge(), 0);
    }

    /// M6-R2b: what a load took is charged whether it read no segment, so
    /// that none has a share of it, or only segments of tombstones.
    #[test]
    fn what_a_load_took_is_charged_where_it_read_no_rows() {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..100).map(|n| titled(0, n, 2)).collect());
        built.flush();
        for deleted in [0..10, 10..20] {
            built.commit(deleted.map(|n| delete(0, n)).collect());
            built.flush();
        }
        // Every segment held already, and charged.
        built.state.charge_segments(10_000, 0, 0);
        assert_eq!(built.state.charge(), 10_000);
        // And once: the memtable's share is what the load holds beyond it.
        built.state.charge_memtable(50_000);
        assert_eq!(built.state.charge(), 50_000);
        built.state.memtable.charged = 0;
        // Those of tombstones alone read, the one of rows held.
        let mut read = 0;
        for segment in &mut built.state.segments[1..] {
            segment.charged = None;
            read += segment.resident as isize;
        }
        built.state.charge_segments(10_000, 0, 0);
        assert_eq!(built.state.charge(), 10_000 - read);
    }

    /// A collection dropped beside a live one in a segment counts for
    /// nothing of its text, though the segment's rows are not all dead: it
    /// comes to no more than if nothing of it had been searchable.
    #[test]
    fn a_dropped_collection_beside_a_live_one_reckons_none_of_its_text() {
        let reckoned = |searchable: bool| {
            let title = Property::new("title", DataType::Text);
            let mut built = Built::new(&[]);
            built.commit(vec![
                long_text_collection(),
                Op::CreateCollection {
                    id: CollectionId(5),
                    schema: Box::new(Collection {
                        properties: vec![match searchable {
                            true => title.searchable(),
                            false => title,
                        }],
                        ..schema("dropped")
                    }),
                },
            ]);
            built.commit((0..2_000).map(|n| long_or_short(n, false)).collect());
            let rows = (0..2_000u128).map(|n| Op::Upsert {
                collection: CollectionId(5),
                object: Object {
                    id: oid(n),
                    properties: BTreeMap::from([(
                        "title".to_string(),
                        Value::Text(format!("o{n}")),
                    )]),
                    vector: None,
                },
            });
            built.commit(rows.collect());
            built.flush();
            built.commit(vec![Op::DropCollection {
                collection: CollectionId(5),
            }]);
            let plan = Merge {
                run: 0..1,
                keys: Vec::new(),
            };
            built.state.merge_reckoning(&plan, CLUSTERED_ABOVE, None)
        };
        let (dropped, untexted) = (reckoned(true), reckoned(false));
        assert!(dropped.indexed > 0.0, "{dropped:?}");
        assert!(
            dropped.indexed <= untexted.indexed,
            "{dropped:?}, {untexted:?}"
        );
    }

    fn sized(flush_rows: usize) -> Merging {
        Merging {
            flush_rows,
            ..Merging::default()
        }
    }

    fn whole(sizes: &[usize]) -> Vec<(usize, usize)> {
        sizes.iter().map(|&rows| (rows, rows)).collect()
    }

    /// M2-R2: a run's largest segment holds no more than the rest of it
    /// together, so a large segment waits until what follows it comes to as
    /// much, and the small ones behind it merge among themselves.
    #[test]
    fn a_large_segment_waits_for_the_rest_of_its_run_to_come_to_as_much() {
        let t0 = whole(&[400_000, 60_000, 60_000, 60_000, 10_000]);
        assert_eq!(uncapped(&t0, &sized(10_000)), Some(1..5));
        // Once they come to as much, it is taken in.
        let grown = whole(&[200_000, 60_000, 60_000, 60_000, 20_000]);
        assert_eq!(uncapped(&grown, &sized(10_000)), Some(0..5));
        // Its live rows are what it holds, those dead short of stale aside.
        let part_dead = [
            (100_000, 60_000),
            (20_000, 20_000),
            (20_000, 20_000),
            (20_000, 20_000),
        ];
        assert_eq!(uncapped(&part_dead, &sized(10_000)), Some(0..4));
        // The longest of a run that holds to it, not all or nothing.
        let after = whole(&[40_000, 40_000, 40_000, 40_000, 400_000]);
        assert_eq!(uncapped(&after, &sized(10_000)), Some(0..4));
    }

    /// M2-R2, invariant (iii): a segment under a flush's rows counts as one,
    /// so that what let-goes flush, of a few rows each, merges at `fanout`.
    #[test]
    fn segments_under_a_flush_count_as_one() {
        let tail = whole(&[9_000, 10, 1, 500]);
        assert_eq!(uncapped(&tail, &sized(10_000)), Some(0..4));
        assert_eq!(uncapped(&tail, &sized(1)), None);
        // However large a flush, the sum of those counted holds.
        let tail = whole(&[10; 12]);
        assert_eq!(uncapped(&tail, &sized(usize::MAX / 8)), Some(0..12));
    }

    /// A run the ratio cuts short is not a full one: it waits to be
    /// `fanout` long, though the run it was cut from could grow no further.
    #[test]
    fn a_run_cut_short_by_the_ratio_is_not_full() {
        let sizes = whole(&[200_000, 200_000, 450_000, 450_000]);
        assert_eq!(uncapped(&sizes, &sized(10_000)), Some(2..4));
    }

    /// [`planned_run`] under a cap of `build_at_most`, a merge reckoned to
    /// hold a byte a live row of its run.
    fn capped(segments: &[(usize, usize)], build_at_most: usize) -> Planned {
        let merging = Merging {
            build_at_most,
            ..sized(10)
        };
        planned_run(segments, &merging, &|run| {
            segments[run].iter().map(|&(_, live)| live).sum()
        })
    }

    /// M2-R1: a run grows only while its merge is reckoned within the cap,
    /// and one that can grow no further, or comes to half the cap, is merged
    /// though shorter than `fanout`.
    #[test]
    fn a_run_grows_no_further_than_the_cap() {
        assert_eq!(capped(&whole(&[30; 5]), 100).run, Some(0..3));
        assert_eq!(capped(&whole(&[30; 2]), 100).run, Some(0..2));
        assert_eq!(capped(&whole(&[20; 2]), 100).run, None);
    }

    /// A segment reckoned at half the cap or more is full: merged with no
    /// other.
    #[test]
    fn a_full_segment_is_merged_with_no_other() {
        assert_eq!(capped(&whole(&[50, 10, 10, 10, 10]), 100).run, Some(1..5));
        assert_eq!(capped(&whole(&[50, 50]), 100).run, None);
    }

    /// M2-R5 and R5b: a stale segment whose rewrite is reckoned over the cap
    /// is not rewritten, and said to be left; another that fits is taken,
    /// and failing that a run, as if the one left were full.
    #[test]
    fn a_stale_segment_over_the_cap_blocks_nothing() {
        let over = (400, 90);
        let fits = (60, 20);
        let small = (10, 10);
        let alone = capped(&[over], 80);
        assert_eq!((alone.run, alone.over_cap), (None, vec![0]));
        let among = capped(&[over, small, small, small, small, fits], 80);
        assert_eq!((among.run, among.over_cap), (Some(5..6), vec![0]));
        let beside = capped(&[over, small, small, small, small], 80);
        assert_eq!((beside.run, beside.over_cap), (Some(1..5), vec![0]));
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(512))]
        /// M2-R1: whatever the segments and the cap, what is planned is
        /// reckoned within it.
        #[test]
        fn every_plan_is_reckoned_within_the_cap(
            sizes in proptest::collection::vec((1usize..1_000, 0.0..1.0f64), 0..24),
            cap in 1usize..3_000,
        ) {
            let segments: Vec<(usize, usize)> = sizes
                .iter()
                .map(|&(rows, live)| (rows, (rows as f64 * live) as usize))
                .collect();
            if let Some(run) = capped(&segments, cap).run {
                let held: usize = segments[run.clone()].iter().map(|&(_, live)| live).sum();
                proptest::prop_assert!(held <= cap, "{run:?} holds {held} of {cap}");
            }
        }
    }

    /// Many tiny rows deleted beside one large live one give back no more than
    /// they took: the large one is charged at least what it is alone (DW-1052).
    #[test]
    fn many_tiny_rows_dead_beside_a_large_one_give_back_no_more_than_they_took() {
        let large = || {
            let mut large = upsert(0, 0, 0);
            if let Op::Upsert { object, .. } = &mut large {
                let text = Value::Text("x".repeat(100_000));
                object.properties.insert("k".into(), text);
            }
            large
        };
        let mut alone = Built::new(&["a"]);
        alone.commit(vec![large()]);
        alone.flush();
        let alone = alone.state.resident_live();

        let mut built = Built::new(&["a"]);
        let mut rows: Vec<Op> = (1..=2_000).map(|n| upsert(0, n, n as i64)).collect();
        rows.push(large());
        built.commit(rows);
        built.flush();
        built.commit((1..=2_000).map(|n| delete(0, n)).collect());
        let left = built.state.resident_live();
        assert!(
            left >= alone,
            "{left} left of the {alone} the large row takes"
        );
    }

    /// While dead rows are reclaimed, a segment is rewritten for the share of
    /// its bytes that are dead, however few of its rows they are (DW-1052).
    #[test]
    fn one_large_row_dead_among_many_small_ones_is_reclaimed_for_its_bytes() {
        let mut built = Built::new(&["a"]);
        let mut rows: Vec<Op> = (1..200).map(|n| upsert(0, n, n as i64)).collect();
        let mut large = upsert(0, 0, 0);
        if let Op::Upsert { object, .. } = &mut large {
            let text = Value::Text("x".repeat(100_000));
            object.properties.insert("k".into(), text);
        }
        rows.push(large);
        built.commit(rows);
        built.flush();
        let before = built.state.resident_live();
        built.commit(vec![delete(0, 0)]);
        assert!(built.state.resident_live() < before / 2);

        let reclaimed = Merging {
            stale: crate::RECLAIMED_STALE,
            ..Merging::default()
        };
        let by_rows = built.state.merge_within(&reclaimed, None).0;
        assert!(by_rows.is_none(), "one row in 200 is not a share of them");
        let by_bytes = built.state.merge_reclaiming(&reclaimed, None).0;
        assert_eq!(by_bytes.map(|merge| merge.run), Some(0..1));
    }

    /// While dead rows are reclaimed, a segment is rewritten with at least a
    /// twentieth of it dead, and left short of that.
    #[test]
    fn a_segment_is_reclaimed_at_a_twentieth_of_it_dead_and_not_before() {
        let mut built = Built::new(&["a"]);
        built.commit((0..200).map(|n| upsert(0, n, n as i64)).collect());
        built.flush();
        let reclaimed = Merging {
            stale: crate::RECLAIMED_STALE,
            ..Merging::default()
        };
        let planned = |built: &Built| {
            let planned = built.state.merge_reclaiming(&reclaimed, None).0;
            planned.map(|merge| merge.run)
        };

        built.commit((0..9).map(|n| delete(0, n)).collect());
        assert_eq!(planned(&built), None, "9 rows of 200 are under it");

        built.commit(vec![delete(0, 9)]);
        assert_eq!(planned(&built), Some(0..1), "10 rows of 200 are at it");
    }

    /// A plan is held to the cap by what its build holds as it will be
    /// built: with its vectors gathered on disk, less.
    #[test]
    fn a_plan_is_reckoned_as_it_is_to_be_gathered() {
        let mut built = Built::new(&["a"]);
        for flush in 0..4u128 {
            built.commit(
                (0..100)
                    .map(|n| upsert(0, flush * 100 + n, n as i64))
                    .collect(),
            );
            built.flush();
        }
        let whole = Merge {
            run: 0..4,
            keys: Vec::new(),
        };
        let peak = |spilled| {
            let reckoning = built
                .state
                .merge_reckoning(&whole, CLUSTERED_ABOVE, spilled);
            reckoning.peak()
        };
        let (on_disk, on_heap) = (peak(Some(0)), peak(None));
        assert!(on_disk < on_heap, "{on_disk}, {on_heap}");
        let merging = Merging {
            flush_rows: 100,
            build_at_most: on_disk,
            ..Merging::default()
        };
        let run = |spilled| built.state.merge_within(&merging, spilled).0.map(|m| m.run);
        assert_eq!(run(Some(0)), Some(0..4));
        assert_ne!(run(None), Some(0..4));
    }

    /// M2-R1, of a state's own segments: under a cap short of the whole
    /// run's reckoning, what is planned is reckoned within it.
    #[test]
    fn a_states_plan_is_reckoned_within_its_cap() {
        let mut built = Built::new(&["a"]);
        for flush in 0..6u128 {
            built.commit(
                (0..100)
                    .map(|n| upsert(0, flush * 100 + n, n as i64))
                    .collect(),
            );
            built.flush();
        }
        let whole = Merge {
            run: 0..6,
            keys: Vec::new(),
        };
        let all = built.state.merge_reckoning(&whole, CLUSTERED_ABOVE, None);
        let merging = Merging {
            flush_rows: 100,
            build_at_most: all.peak() / 2,
            ..Merging::default()
        };
        let plan = built.state.merge_plan(&merging).expect("a run fits");
        let planned = built.state.merge_reckoning(&plan, CLUSTERED_ABOVE, None);
        assert!(planned.peak() <= all.peak() / 2, "{planned:?}, of {all:?}");
    }

    /// As [`planned_run`], with no cap: the run.
    fn uncapped(sizes: &[(usize, usize)], merging: &Merging) -> Option<std::ops::Range<usize>> {
        planned_run(sizes, merging, &|_| 0).run
    }

    /// A rewrite there is no room for is passed over for the next merge
    /// that fits, and is not said to be over the cap.
    #[test]
    fn a_merge_with_no_room_gives_way_to_one_that_fits() {
        let segments = [(1000, 400), (100, 100), (100, 100), (100, 100), (100, 100)];
        let rows = |run: std::ops::Range<usize>| segments[run].iter().map(|s| s.0).sum();
        let merging = |room| Merging {
            flush_rows: 100,
            room,
            ..Merging::default()
        };
        let plan = planned_run(&segments, &merging(usize::MAX), &rows);
        assert_eq!(plan.run, Some(0..1));
        let plan = planned_run(&segments, &merging(500), &rows);
        assert_eq!(plan.run, Some(1..5));
        assert!(plan.over_cap.is_empty(), "{:?}", plan.over_cap);
        assert_eq!(planned_run(&segments, &merging(0), &rows).run, None);
    }

    /// A tenant of the benchmark: its segments' live rows, oldest first, and
    /// those not yet flushed.
    struct Soaked {
        segments: Vec<usize>,
        unflushed: usize,
    }

    /// What the step-3 benchmark's preload and soak come to under a cap of
    /// `cap` rows, a merge reckoned to hold a unit a row, `turns` merges
    /// built at once: the build-priority note's §9.5, six tenants, three of
    /// them active, the set moving on by one each minute, 999 rows a second
    /// between them, each flushed at 10,000 or just past; turns asked for in
    /// order; 2,000 rows a second built (a build of 300,000 rows took 150 s).
    /// No tenant is let go. Without `preload_flushes`, the tenants begin with
    /// their merged segments alone.
    fn soaked(cap: usize, turns: usize, preload_flushes: bool) -> Soak {
        const FLUSH: usize = 10_000;
        const SOAK: usize = 1_800;
        const TURN: usize = 60;
        const ACTIVE: usize = 3;
        const RATE: usize = 1_000;
        const BUILT: usize = 2_000;
        let preload = [
            (400_000, 60_000),
            (300_000, 50_000),
            (0, 80_000),
            (0, 60_000),
            (0, 40_000),
            (0, 30_000),
        ];
        let mut tenants: Vec<Soaked> = preload
            .iter()
            .map(|&(merged, flushed)| Soaked {
                segments: [merged, flushed, flushed, flushed]
                    .into_iter()
                    .take(if preload_flushes { 4 } else { 1 })
                    .filter(|&rows| rows > 0)
                    .collect(),
                unflushed: 0,
            })
            .collect();
        let merging = Merging {
            build_at_most: cap,
            ..sized(FLUSH)
        };
        let due = |segments: &[usize]| {
            let sizes = whole(segments);
            planned_run(&sizes, &merging, &|run| segments[run].iter().sum()).run
        };
        let mut queue = std::collections::VecDeque::new();
        // Each tenant building, its run, and the second it commits.
        let mut building: Vec<(usize, std::ops::Range<usize>, usize)> = Vec::new();
        let mut soaked = Soak::default();
        for now in 0..SOAK {
            for place in 0..ACTIVE {
                let at = (now / TURN + place) % tenants.len();
                let tenant = &mut tenants[at];
                tenant.unflushed += RATE / ACTIVE;
                if tenant.unflushed >= FLUSH {
                    tenant.segments.push(tenant.unflushed);
                    tenant.unflushed = 0;
                }
            }
            building.retain(|(at, run, ends)| {
                if *ends > now {
                    return true;
                }
                let rows: usize = tenants[*at].segments[run.clone()].iter().sum();
                tenants[*at].segments.splice(run.clone(), [rows]);
                soaked.largest = soaked.largest.max(rows);
                if rows > CLUSTERED_ABOVE {
                    soaked.first_clustered.get_or_insert(now);
                }
                false
            });
            for (at, tenant) in tenants.iter().enumerate() {
                let busy = queue.contains(&at) || building.iter().any(|b| b.0 == at);
                if !busy && due(&tenant.segments).is_some() {
                    queue.push_back(at);
                }
            }
            while building.len() < turns {
                let Some(at) = queue.pop_front() else {
                    break;
                };
                if let Some(run) = due(&tenants[at].segments) {
                    let rows: usize = tenants[at].segments[run.clone()].iter().sum();
                    building.push((at, run, now + rows.div_ceil(BUILT)));
                }
            }
        }
        soaked.segments = tenants.iter().map(|tenant| tenant.segments.len()).collect();
        soaked
    }

    /// What [`soaked`] comes to: the largest segment a merge made, the second
    /// the first one past [`CLUSTERED_ABOVE`] was committed, and each
    /// tenant's segments at the end.
    #[derive(Debug, Default)]
    struct Soak {
        largest: usize,
        first_clustered: Option<usize>,
        segments: Vec<usize>,
    }

    /// M2-R6: at caps of 400,000 and 230,000 rows the soak makes a clustered
    /// merge, with one merge turn or two. The design's hand count had none at
    /// 230,000: it left out the preload's flushed segments, which bring the
    /// first one earlier, though the soak makes one without them too. How
    /// early, and how many segments are left, are printed, not held.
    #[test]
    fn the_benchmarks_soak_makes_a_clustered_merge() {
        for (cap, turns) in [(400_000, 1), (400_000, 2), (230_000, 1), (230_000, 2)] {
            let soak = soaked(cap, turns, true);
            println!("cap {cap}, {turns} turns: {soak:?}");
            assert!(soak.largest <= cap, "{soak:?}, past {cap}");
            assert!(soak.first_clustered.is_some(), "{soak:?} at {cap}");
        }
        let with = soaked(230_000, 1, true).first_clustered;
        let without = soaked(230_000, 1, false).first_clustered;
        println!("cap 230000: first at {with:?} s, {without:?} s without preload flushes");
        assert!(with.unwrap() < without.unwrap_or(usize::MAX));
    }

    /// M2-R1 at the cap itself: a run, or a stale rewrite, reckoned at just
    /// the cap is within it.
    #[test]
    fn a_merge_reckoned_at_the_cap_is_within_it() {
        assert_eq!(capped(&whole(&[30; 4]), 90).run, Some(0..3));
        assert_eq!(capped(&[(100, 40)], 40).run, Some(0..1));
    }

    /// Writes to a tenant: rows flushed, some upserted over or deleted from
    /// the segments there are, then merged until nothing is due. What the
    /// merges wrote, and the segments left.
    fn simulated(flushes: &[(usize, usize)], merging: &Merging) -> (usize, Vec<(usize, usize)>) {
        let (mut segments, mut written) = (Vec::new(), 0);
        for (at, &(rows, mut killed)) in flushes.iter().enumerate() {
            // Spread over the segments, from another each time.
            let count = segments.len();
            for place in 0..count {
                let (_, live): &mut (usize, usize) = &mut segments[(at + place) % count];
                let taken = killed.min(live.div_ceil(3));
                (*live, killed) = (*live - taken, killed - taken);
            }
            segments.push((rows, rows));
            while let Some(run) = uncapped(&segments, merging) {
                let live: usize = segments[run.clone()].iter().map(|&(_, live)| live).sum();
                written += live;
                segments.splice(run, (live > 0).then_some((live, live)));
            }
        }
        (written, segments)
    }

    /// M2-R3: under steady flushes a row is written by merges about once
    /// each time its segment doubles or more, however much the tenant holds.
    #[test]
    fn steady_flushes_are_each_merged_a_few_times() {
        let merging = Merging {
            rows: 1_024_000,
            ..sized(1_000)
        };
        let (written, _) = simulated(&[(1_000, 0); 500], &merging);
        assert!(written <= 6 * 500_000, "{written} rows written for 500,000");
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(256))]
        /// M2-R3 and invariant (iv): whatever is flushed and killed, what
        /// merges write stays within the worst the ratio allows, and the
        /// segments left are few. With L = log2(rows / flush_rows): a row is
        /// in at most L + 1 merges that at least double its segment; a stale
        /// rewrite writes no more rows than the dead it drops, and those may
        /// climb again, a series under 1.5 of the rows killed; merges under a
        /// flush's rows write at most `fanout` of them.
        #[test]
        fn merges_write_a_row_about_as_often_as_its_segment_doubles(
            flushes in proptest::collection::vec((1usize..=4_000, 0usize..1_200), 1..400),
        ) {
            let merging = Merging { rows: 64_000, ..sized(1_000) };
            let (written, segments) = simulated(&flushes, &merging);
            let flushed: usize = flushes.iter().map(|flush| flush.0).sum();
            let killed: usize = flushes.iter().map(|flush| flush.1).sum();
            let levels = (merging.rows / merging.flush_rows).next_power_of_two().ilog2() as usize;
            let flushes_of = merging.flush_rows * flushes.len();
            let bound = (levels + 1) * flushed.max(flushes_of) + killed * 3 / 2
                + merging.fanout * merging.flush_rows;
            proptest::prop_assert!(written <= bound, "{written} rows written, of {bound}");
            let live: usize = segments.iter().map(|segment| segment.1).sum();
            let most = merging.fanout * (live / (merging.rows / 2) + levels + 1);
            proptest::prop_assert!(segments.len() <= most, "{segments:?}");
        }

        /// M2-R2: no run's largest segment exceeds the rest of it.
        #[test]
        fn a_planned_run_is_balanced(
            sizes in proptest::collection::vec(1usize..100_000, 0..24),
        ) {
            let merging = sized(1_000);
            if let Some(run) = uncapped(&whole(&sizes), &merging) {
                let counted = sizes[run].iter().map(|&rows| rows.max(merging.flush_rows));
                let (all, most) = counted.fold((0, 0), |(all, most), rows| {
                    (all + rows, most.max(rows))
                });
                proptest::prop_assert!(most <= all - most, "{most} of {all}: {sizes:?}");
            }
        }
    }

    /// "a" and "b", each with a searchable title and a filterable number,
    /// with vectors of 2 and 8 dimensions.
    fn two_shapes(ids: &[u64]) -> Vec<Op> {
        ids.iter()
            .map(|&id| Op::CreateCollection {
                id: CollectionId(id),
                schema: Box::new(Collection {
                    properties: vec![
                        Property::new("title", DataType::Text).searchable(),
                        Property::new("n", DataType::Int),
                        Property::new("tags", DataType::TextArray),
                        Property {
                            filterable: false,
                            ..Property::new("body", DataType::Text)
                        },
                    ],
                    embedding: Embedding {
                        dimensions: [2, 8][id as usize],
                        ..schema("any").embedding
                    },
                    ..schema(["a", "b"][id as usize])
                }),
            })
            .collect()
    }

    /// Row `n` of `collection`, of [`two_shapes`], its title `words` words.
    fn titled(collection: u64, n: u128, words: u128) -> Op {
        let title: Vec<String> = (0..words)
            .map(|at| format!("w{}", (n + at) % 500))
            .collect();
        Op::Upsert {
            collection: CollectionId(collection),
            object: Object {
                id: oid(n),
                properties: BTreeMap::from([
                    ("title".to_string(), Value::Text(title.join(" "))),
                    ("n".to_string(), Value::Int(n as i64)),
                ]),
                vector: Some(vec![1.0; [2, 8][collection as usize]]),
            },
        }
    }

    /// Row `n` of "a" with `title`, and `tags` to filter by.
    fn with_title(n: u128, title: &str, tags: &[String]) -> Op {
        let Op::Upsert {
            collection,
            mut object,
        } = titled(0, n, 0)
        else {
            unreachable!("a row is upserted");
        };
        let title = Value::Text(title.to_string());
        object.properties.insert("title".to_string(), title);
        if !tags.is_empty() {
            let tags = Value::TextArray(tags.to_vec());
            object.properties.insert("tags".to_string(), tags);
        }
        Op::Upsert { collection, object }
    }

    /// Row `n` of "a" with a `body`, which is not filtered by.
    fn with_body(n: u128, body: String) -> Op {
        let Op::Upsert {
            collection,
            mut object,
        } = with_title(n, "a", &[])
        else {
            unreachable!("a row is upserted");
        };
        let body = Value::Text(body);
        object.properties.insert("body".to_string(), body);
        Op::Upsert { collection, object }
    }

    fn reckoned_whole(state: &State) -> Reckoning {
        let plan = Merge {
            run: 0..1,
            keys: Vec::new(),
        };
        state.merge_reckoning(&plan, CLUSTERED_ABOVE, None)
    }

    /// `got`, of a segment with dead rows, comes to what `want`, of one of
    /// its live rows alone, does: each sum to a fiftieth, its indexes no
    /// further short than `under` nor over than `over`.
    fn comes_to_within(got: Reckoning, want: Reckoning, under: f64, over: f64) {
        for (name, got, want, under, over) in [
            ("rows", got.rows, want.rows, 0.98, 1.02),
            ("encoded", got.encoded, want.encoded, 0.98, 1.02),
            ("vectors", got.vectors, want.vectors, 0.98, 1.02),
            ("indexed", got.indexed, want.indexed, under, over),
            ("indexing", got.indexing, want.indexing, under, over),
            ("index file", got.index_file, want.index_file, 0.98, 1.02),
            ("training", got.training, want.training, 0.98, 1.02),
        ] {
            assert!(
                got >= under * want && got <= over * want,
                "{name}: {got}, of {want}"
            );
        }
    }

    /// As [`comes_to_within`], its indexes to a fiftieth too: nothing of a
    /// survivor has died.
    fn comes_to(got: Reckoning, want: Reckoning) {
        comes_to_within(got, want, 0.98, 1.02);
    }

    /// Nine rows of ten are "b"'s, long, between "a"'s short ones.
    fn mostly_b(n: u128) -> Op {
        match n % 10 {
            0 => titled(0, n, 2),
            _ => titled(1, n, 40),
        }
    }

    fn only_a() -> Reckoning {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..4_000).step_by(10).map(mostly_b).collect());
        built.flush();
        reckoned_whole(&built.state)
    }

    /// §2.9 item 9: a survivor is reckoned as what it holds, however many of
    /// another collection's rows beside it have died.
    #[test]
    fn deaths_all_of_one_collection_shrink_nothing_of_another() {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0, 1]));
        built.commit((0..4_000).map(mostly_b).collect());
        built.flush();
        built.commit(
            (0..4_000)
                .filter(|n| n % 10 != 0)
                .map(|n| delete(1, n))
                .collect(),
        );
        comes_to(reckoned_whole(&built.state), only_a());
    }

    /// A collection dropped before its segment was loaded has no index, and
    /// its rows are dead: the survivor is reckoned as what it holds.
    #[test]
    fn a_segment_loaded_with_a_dropped_collection_reckons_the_others_whole() {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0, 1]));
        built.commit((0..4_000).map(mostly_b).collect());
        built.flush();
        let segment = &built.state.segments[0];
        let mut rows = segment.file.rows.clone();
        for (at, row) in rows.iter_mut().enumerate() {
            row.object.vector = segment.vectors.get(at).map(<[f32]>::to_vec);
        }
        let column = Column::taken_from(&mut rows);
        let file = SegmentFile {
            position: segment.file.position,
            rows,
            tombstones: Vec::new(),
        };
        let mut loaded = Built::new(&[]);
        loaded.commit(two_shapes(&[0]));
        loaded
            .state
            .attach(
                segment.meta.clone(),
                Loaded::fresh(file, column, Stored::default()),
            )
            .unwrap();
        comes_to(reckoned_whole(&loaded.state), only_a());
    }

    /// Deaths uneven within a collection: the long rows left when the short
    /// ones went are reckoned as long, and the short ones as short.
    #[test]
    fn deaths_of_one_length_leave_the_others_length() {
        for short_die in [true, false] {
            let row = |n: u128| titled(0, n, if n.is_multiple_of(2) { 40 } else { 1 });
            let dies = |n: u128| n.is_multiple_of(2) != short_die;
            let mut built = Built::new(&[]);
            built.commit(two_shapes(&[0]));
            built.commit((0..4_000).map(row).collect());
            built.flush();
            built.commit(
                (0..4_000)
                    .filter(|&n| dies(n))
                    .map(|n| delete(0, n))
                    .collect(),
            );
            let mut left = Built::new(&[]);
            left.commit(two_shapes(&[0]));
            left.commit((0..4_000).filter(|&n| !dies(n)).map(row).collect());
            left.flush();
            comes_to_within(
                reckoned_whole(&built.state),
                reckoned_whole(&left.state),
                0.95,
                2.0,
            );
        }
    }

    /// Nor does text no filter indexes count for them, however much of it
    /// dies.
    #[test]
    fn deaths_of_unfiltered_text_take_no_filters() {
        let row = |n: u128| {
            let tags: Vec<String> = (0..100).map(|at| format!("t{}", n * 100 + at)).collect();
            match n % 2 {
                0 => with_body(n, "b".repeat(30_000)),
                _ => with_title(n, "a", &tags),
            }
        };
        left_after(1_000, row, |n| n % 2 == 0);
    }

    /// Many rows share a value and a few long ones each hold their own, and
    /// die: the values only they held go, though nearly all rows are left.
    #[test]
    fn deaths_of_few_rows_that_hold_nearly_all_the_values_take_them() {
        let row = |n: u128| {
            let tags: Vec<String> = match n % 100 {
                0 => (0..1_000)
                    .map(|at| format!("t{}", n * 1_000 + at))
                    .collect(),
                _ => vec!["shared".to_string()],
            };
            with_title(n, "a", &tags)
        };
        left_after(1_000, row, |n| n % 100 == 0);
    }

    /// Most rows die, holding a value or two between them; the few left each
    /// hold their own, which stay whole.
    #[test]
    fn deaths_of_rows_that_share_a_value_leave_each_others_own() {
        let row = |n: u128| {
            let Op::Upsert {
                collection,
                mut object,
            } = only_a_title(n, None)
            else {
                unreachable!("a row is upserted");
            };
            let tag = match n % 10 {
                0 => format!("own{n}"),
                _ => "shared".to_string(),
            };
            let tags = Value::TextArray(vec![tag]);
            object.properties.insert("tags".to_string(), tags);
            Op::Upsert { collection, object }
        };
        left_after(10_000, row, |n| n % 10 != 0);
    }

    /// Long rows lie in every chunk of a merge; one chunk's die. The other
    /// chunk's tokens are still all in it.
    #[test]
    fn deaths_of_one_chunks_long_rows_leave_anothers() {
        let at_once = TOKENIZED_AT_ONCE as u128;
        let row = |n: u128| match n % 100 {
            0 => {
                let words: Vec<String> = (0..2_000).map(|at| format!("w{}", at % 1_000)).collect();
                with_title(n, &words.join(" "), &[])
            }
            _ => titled(0, n, 1),
        };
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..2 * at_once).map(row).collect());
        built.flush();
        let dies = |n: u128| n < at_once && n.is_multiple_of(100);
        let dead = (0..at_once).filter(|&n| dies(n));
        built.commit(dead.map(|n| delete(0, n)).collect());
        let mut left = Built::new(&[]);
        left.commit(two_shapes(&[0]));
        left.commit((0..2 * at_once).filter(|&n| !dies(n)).map(row).collect());
        left.flush();
        let (got, want) = (reckoned_whole(&built.state), reckoned_whole(&left.state));
        let crest = |of: &Reckoning| of.indexing - of.indexed;
        assert!(crest(&got) >= 0.9 * crest(&want), "{got:?}, of {want:?}");
    }

    /// A field keeps a row and a length for each row that has it, which go by
    /// the rows left; its postings past those go by the holders left.
    #[test]
    fn a_fields_rows_go_by_rows_left_and_its_postings_by_holders_left() {
        let shape = FieldShape {
            holders: 300,
            postings: [1_800; SCALES],
            rows: (0..100).collect(),
            ..FieldShape::default()
        };
        for (holders, rows) in [(0.1, 0.9), (0.9, 0.1)] {
            let mut field = RunField::default();
            field.add(&shape, holders, rows);
            assert_eq!(
                field.postings(),
                800.0 * rows + 1_000.0 * holders,
                "{holders} of holders, {rows} of rows"
            );
            assert_eq!(field.live_holders, 300.0 * holders);
        }
    }

    /// Long filtered values, a text each their own, die and short ones stay:
    /// what is left is not reckoned as a share of the long ones' text.
    #[test]
    fn deaths_of_long_filtered_values_take_their_text() {
        let row = |n: u128| {
            let tag = match n < 2_000 {
                true => format!("v{n:05}").repeat(2_000),
                false => format!("v{n:05}"),
            };
            let Op::Upsert {
                collection,
                mut object,
            } = only_a_title(n, None)
            else {
                unreachable!("a row is upserted");
            };
            let tags = Value::TextArray(vec![tag]);
            object.properties.insert("tags".to_string(), tags);
            Op::Upsert { collection, object }
        };
        left_after(3_000, row, |n| n < 2_000);
    }

    /// Row `n` of "a" holding `title`, if any, and nothing else.
    fn only_a_title(n: u128, title: Option<&str>) -> Op {
        let Op::Upsert {
            collection,
            mut object,
        } = titled(0, n, 0)
        else {
            unreachable!("a row is upserted");
        };
        object.properties.clear();
        if let Some(title) = title {
            let title = Value::Text(title.to_string());
            object.properties.insert("title".to_string(), title);
        }
        Op::Upsert { collection, object }
    }

    /// The rows that die have no title: the field keeps every row it had,
    /// however few of the collection's are left.
    #[test]
    fn deaths_of_rows_without_a_field_leave_the_fields_rows() {
        let row = |n: u128| only_a_title(n, n.is_multiple_of(10).then_some("a"));
        left_after(20_000, row, |n| !n.is_multiple_of(10));
    }

    /// Rows of words each in no other die, beside rows that say a few words
    /// over and over between them: what is left reads no shorter for it.
    #[test]
    fn deaths_of_words_said_once_leave_what_the_rest_share() {
        let row = |n: u128| match n % 2 {
            0 => {
                let own: Vec<String> = (0..400).map(|at| format!("u{}", n * 400 + at)).collect();
                with_title(n, &own.join(" "), &[])
            }
            _ => titled(0, n, 100),
        };
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..2_000).map(row).collect());
        built.flush();
        built.commit((0..2_000).step_by(2).map(|n| delete(0, n)).collect());
        let mut left = Built::new(&[]);
        left.commit(two_shapes(&[0]));
        left.commit((1..2_000).step_by(2).map(row).collect());
        left.flush();
        let (got, want) = (reckoned_whole(&built.state), reckoned_whole(&left.state));
        assert!(got.indexed >= 0.95 * want.indexed, "{got:?}, of {want:?}");
    }

    /// Long rows, most of a segment's, die and short ones stay: what is left
    /// is reckoned as the short rows, not as a share of the long rows'.
    #[test]
    fn deaths_of_most_rows_that_hold_nearly_all_the_tokens_leave_little() {
        let row = |n: u128| titled(0, n, if n < 2_000 { 400 } else { 1 });
        left_after(3_000, row, |n| n < 2_000);
    }

    /// Codes, training and an index's file go by each collection's own live
    /// rows, past where its vectors take them.
    #[test]
    fn a_collections_index_is_reckoned_for_its_own_live_rows() {
        let row = |n: u128| titled(u64::from(n.is_multiple_of(7)), n, 1);
        let dies = |n: u128| !n.is_multiple_of(7) && n % 4 == 1;
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0, 1]));
        built.commit((0..7_000).map(row).collect());
        built.flush();
        built.commit(
            (0..7_000)
                .filter(|&n| dies(n))
                .map(|n| delete(0, n))
                .collect(),
        );
        let mut left = Built::new(&[]);
        left.commit(two_shapes(&[0, 1]));
        left.commit((0..7_000).filter(|&n| !dies(n)).map(row).collect());
        left.flush();
        let plan = Merge {
            run: 0..1,
            keys: Vec::new(),
        };
        let of = |built: &Built| built.state.merge_reckoning(&plan, 1_000, None);
        assert!(of(&left).index_file > 0.0, "{:?}", of(&left));
        comes_to_within(of(&built), of(&left), 0.95, 2.0);
    }

    /// Rows that die as their flush builds are dead in its segment.
    #[test]
    fn deaths_as_a_flush_builds_are_counted() {
        let row = |n: u128| titled(0, n, 20);
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..500).map(row).collect());
        built.flush_while((250..500).map(|n| delete(0, n)).collect());
        let mut left = Built::new(&[]);
        left.commit(two_shapes(&[0]));
        left.commit((0..250).map(row).collect());
        left.flush();
        comes_to_within(
            reckoned_whole(&built.state),
            reckoned_whole(&left.state),
            0.95,
            2.0,
        );
    }

    /// `comes_to` a segment of the rows `dies` leaves, of `rows` of "a".
    fn left_after(rows: u128, row: impl Fn(u128) -> Op, dies: impl Fn(u128) -> bool) {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..rows).map(&row).collect());
        built.flush();
        built.commit(
            (0..rows)
                .filter(|&n| dies(n))
                .map(|n| delete(0, n))
                .collect(),
        );
        let mut left = Built::new(&[]);
        left.commit(two_shapes(&[0]));
        left.commit((0..rows).filter(|&n| !dies(n)).map(&row).collect());
        left.flush();
        comes_to_within(
            reckoned_whole(&built.state),
            reckoned_whole(&left.state),
            0.95,
            2.0,
        );
    }

    /// The rows that die share their values two by two, so no value of theirs
    /// is one row's alone: they still go.
    #[test]
    fn deaths_of_values_that_dead_rows_share_take_them() {
        // Nothing but its tag, so no value here is one dead row's alone.
        let row = |n: u128| {
            let tag = match n % 2 {
                0 => format!("own{n}"),
                _ => format!("pair{}{}", n / 4, "p".repeat(200)),
            };
            let Op::Upsert {
                collection,
                mut object,
            } = only_a_title(n, None)
            else {
                unreachable!("a row is upserted");
            };
            let tags = Value::TextArray(vec![tag]);
            object.properties.insert("tags".to_string(), tags);
            Op::Upsert { collection, object }
        };
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..4_000).map(row).collect());
        built.flush();
        built.commit((1..4_000).step_by(2).map(|n| delete(0, n)).collect());
        let mut left = Built::new(&[]);
        left.commit(two_shapes(&[0]));
        left.commit((0..4_000).step_by(2).map(row).collect());
        left.flush();
        let (got, want) = (reckoned_whole(&built.state), reckoned_whole(&left.state));
        // All the index keeps besides its values is kept whole, so this
        // reads no shorter at all.
        let fresh = left.state.segments[0].parts.collections[0].index;
        assert!(got.indexed >= fresh as f64, "{got:?}, of {fresh}");
        assert!(got.indexed <= 1.2 * want.indexed, "{got:?}, of {want:?}");
    }

    /// Rows of short words die beside rows of long ones: each takes its own
    /// bytes with it, not an average row's.
    #[test]
    fn deaths_of_short_words_leave_the_long_ones_bytes() {
        let row = |n: u128| {
            let long = if n.is_multiple_of(2) {
                "l".repeat(200)
            } else {
                String::new()
            };
            let words: Vec<String> = (0..100).map(|at| format!("{long}{at}")).collect();
            with_title(n, &words.join(" "), &[])
        };
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..2_000).map(row).collect());
        built.flush();
        built.commit((1..2_000).step_by(2).map(|n| delete(0, n)).collect());
        let mut left = Built::new(&[]);
        left.commit(two_shapes(&[0]));
        left.commit((0..2_000).step_by(2).map(row).collect());
        left.flush();
        let (got, want) = (reckoned_whole(&built.state), reckoned_whole(&left.state));
        let crest = |of: &Reckoning| of.indexing - of.indexed;
        assert!(crest(&got) >= 0.95 * crest(&want), "{got:?}, of {want:?}");
    }

    /// A dead row's tokens come off its own block's.
    #[test]
    fn a_dead_rows_tokens_come_off_its_own_block() {
        let block = ROWS_IN_BLOCK as u128;
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..2 * block).map(|n| titled(0, n, 3)).collect());
        built.flush();
        built.commit((block..2 * block).map(|n| delete(0, n)).collect());
        let segment = &built.state.segments[0];
        let blocks = &segment.parts.walked.blocks;
        assert_eq!(segment.gone.tokens, [0, blocks[1].tokens]);
    }

    /// What a segment keeps to reckon its merges by is memory it holds.
    #[test]
    fn a_segments_resident_counts_what_it_keeps_for_reckoning() {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..2_000).map(|n| titled(0, n, 3)).collect());
        built.flush();
        let segment = &built.state.segments[0];
        let besides =
            segment_bytes(&segment.file.rows, &segment.vectors) + indexes_bytes(&segment.indexes);
        // A row, its holders and its bytes of one field, and its values.
        assert!(
            segment.resident >= besides + 2_000 * 24,
            "{}",
            segment.resident - besides
        );
    }

    /// A row's postings are its different words, not its words: rows of one
    /// word over and over leave little when they die.
    #[test]
    fn deaths_of_repeated_words_take_few_postings() {
        let row = |n: u128| match n % 2 {
            0 => with_title(n, &vec!["again"; 400].join(" "), &[]),
            _ => titled(0, n, 40),
        };
        left_after(4_000, row, |n| n % 2 == 0);
    }

    /// Filterable values go with the rows that hold them, however many of
    /// those that hold none die.
    #[test]
    fn deaths_of_rows_without_values_take_no_filters() {
        let row = |n: u128| {
            let tags: Vec<String> = (0..100).map(|at| format!("t{}", n * 100 + at)).collect();
            match n % 2 {
                0 => with_title(n, "a", &[]),
                _ => with_title(n, "a", &tags),
            }
        };
        left_after(2_000, row, |n| n % 2 == 0);
    }

    /// The totals a segment keeps of its dead rows are a walk of its marks,
    /// however they died: by delete, by upsert, as their flush or a merge of
    /// them built, or by their collection's drop.
    #[test]
    fn a_segments_dead_totals_are_a_walk_of_its_marks() {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0, 1]));
        let held = |built: &Built| {
            for segment in &built.state.segments {
                let walked = Gone::of(
                    &segment.dead,
                    &segment.file,
                    &segment.vectors,
                    &segment.parts,
                );
                assert_eq!(segment.gone, walked);
            }
        };
        let row = |n: u128| titled(n as u64 % 2, n, 1 + n % 7);
        for round in 0..6u128 {
            let from = round * 150;
            built.commit((from..from + 300).map(row).collect());
            built.commit(
                (from..from + 300)
                    .step_by(7)
                    .map(|n| delete(n as u64 % 2, n))
                    .collect(),
            );
            built.flush_while((from..from + 300).step_by(11).map(row).collect());
            held(&built);
            built.commit((from..from + 300).step_by(5).map(row).collect());
            held(&built);
            // Deaths as the merge builds, which its commit carries out.
            if built.state.segments.len() > 1 {
                let (plan, fit) = built.planned();
                // Every third of the rows it merged.
                let dying = fit.file.rows.iter().step_by(3);
                let deletes = dying.map(|row| delete(row.collection.0, row.object.id.0.as_u128()));
                built.commit(deletes.collect());
                built.state.compacted(&plan, fit);
                let merged = &built.state.segments[plan.run.start];
                assert!(merged.dead.count() > 0, "none died as it merged");
                held(&built);
            }
        }
        built.commit(vec![Op::DropCollection {
            collection: CollectionId(1),
        }]);
        held(&built);
        let dead: usize = built.state.segments.iter().map(|s| s.dead.count()).sum();
        assert!(dead > 500, "{dead} rows died");
    }

    /// M3-R2: the row a node's cap is counted in comes to what a merge of
    /// real ones is reckoned at, gathered on disk: 768 dimensions and a short
    /// text.
    #[test]
    fn the_reference_row_is_what_a_merge_of_short_text_reckons_a_row() {
        const ROWS: u128 = 20_000;
        let mut built = Built::new(&[]);
        let mut schema = schema("docs");
        schema.properties = vec![Property::new("text", DataType::Text).searchable()];
        schema.embedding.dimensions = 768;
        built.commit(vec![Op::CreateCollection {
            id: CollectionId(0),
            schema: Box::new(schema),
        }]);
        for quarter in 0..4 {
            let rows = (0..ROWS / 4).map(|n| {
                let n = quarter * (ROWS / 4) + n;
                let words: Vec<String> =
                    (0..12).map(|at| format!("w{}", (n + at) % 2_000)).collect();
                Op::Upsert {
                    collection: CollectionId(0),
                    object: Object {
                        id: oid(n),
                        properties: BTreeMap::from([(
                            "text".to_string(),
                            Value::Text(words.join(" ")),
                        )]),
                        vector: Some(vec![1.0; 768]),
                    },
                }
            });
            built.commit(rows.collect());
            built.flush();
        }
        let whole = Merge {
            run: 0..4,
            keys: Vec::new(),
        };
        let reckoning = built
            .state
            .merge_reckoning(&whole, CLUSTERED_ABOVE, Some(0));
        let row = reckoning.peak() as f64 / ROWS as f64;
        let off = MERGE_ROW_BYTES as f64 / row - 1.0;
        assert!(off.abs() <= 0.3, "{MERGE_ROW_BYTES} a row, reckoned {row}");
    }

    /// M3-R2: unset, the count of merge builds is the largest whose cap holds
    /// twice `CLUSTERED_ABOVE` reference rows, and at least one.
    #[test]
    fn an_allowance_derives_as_many_builds_as_each_hold_a_clustered_merge() {
        // What one build's allowance must be: its rows, twice over, as the
        // plan's factor has it.
        let one = 2 * CLUSTERED_ABOVE * MERGE_ROW_BYTES * PLANNED_FACTOR;
        for (allowance, builds) in [
            (0, 1),
            (one - 1, 1),
            (one, 1),
            (2 * one - 1, 1),
            (2 * one, 2),
            (7 * one + 1, 7),
        ] {
            assert_eq!(merge_builds_for(allowance), builds, "{allowance}");
        }
    }

    /// A segment too large to be merged again, by its rows or by the cap,
    /// whose vectors are scanned, is counted.
    #[test]
    fn full_segments_with_no_clustered_index_are_counted() {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        let rows = SHORTLIST_ABOVE as u128 + 1;
        for segment in 0..2 {
            let from = segment * rows;
            built.commit((from..from + rows).map(|n| titled(0, n, 1)).collect());
            built.flush();
        }
        // And a small one.
        built.commit((2 * rows..2 * rows + 10).map(|n| titled(0, n, 1)).collect());
        built.flush();
        let full = |merging: Merging| built.state.full_unclustered(&merging);
        let by_rows = Merging {
            rows: 2 * rows as usize,
            ..Merging::default()
        };
        assert_eq!(full(by_rows), 2);
        assert_eq!(full(Merging::default()), 0);
        let by_cap = Merging {
            build_at_most: 1_000_000,
            ..Merging::default()
        };
        assert_eq!(full(by_cap), 2);
    }

    /// A run of tombstones alone is what they take, when anything older is
    /// left for them to act on, not nothing.
    #[test]
    fn a_run_of_tombstones_alone_is_reckoned() {
        let mut built = Built::new(&["a"]);
        built.commit((0..100).map(|n| upsert(0, n, n as i64)).collect());
        built.flush();
        built.commit((0..100).map(|n| delete(0, n)).collect());
        built.flush();
        let plan = Merge {
            run: 1..2,
            keys: Vec::new(),
        };
        let reckoning = built.state.merge_reckoning(&plan, CLUSTERED_ABOVE, None);
        assert!(reckoning.peak() > 0, "{reckoning:?}");
        assert!(reckoning.tombstones > 0.0, "{reckoning:?}");
    }

    /// Within what a sketch can be off of a doubling, a map is reckoned the
    /// larger: a table missed reads under by nearly half.
    #[test]
    fn a_sketch_near_a_doubling_reckons_the_larger_table() {
        let field = |tokens: usize| {
            let mut field = RunField {
                segments: 2,
                most_tokens: tokens / 2,
                tokens: 2 * tokens,
                token_bytes: 2 * tokens * 8,
                live_holders: 4.0 * tokens as f64,
                ..RunField::default()
            };
            (0..tokens).for_each(|token| field.vocabulary.add(&format!("t{token}")));
            field
        };
        // Under a doubling at 28,672 by less than the sketch can be off.
        let near = field(28_000);
        assert_eq!(table_bytes(near.tabled_tokens()), table_bytes(30_000));
        assert!(table_bytes(near.tabled_tokens()) > table_bytes(28_000));
        // Far under, there is nothing to be unsure of.
        let far = field(20_000);
        assert_eq!(table_bytes(far.tabled_tokens()), table_bytes(20_000));
        // Nor with a count that is one segment's own.
        let own = RunField {
            segments: 1,
            ..field(28_000)
        };
        assert_eq!(own.tabled_tokens(), own.most_tokens);
    }

    /// A plan to gather on local disk reckons nothing of the vectors' values
    /// through the build, but where each row's start, and a piece written
    /// at a time: as much as the same plan held in memory takes for its
    /// values, less. What is dead is no more reckoned than in memory.
    #[test]
    fn a_plan_to_gather_on_disk_reckons_its_vectors_at_where_each_row_starts() {
        let mut built = Built::new(&[]);
        built.commit(vec![long_text_collection()]);
        let rows = (0..2_048).map(|n| Op::Upsert {
            collection: CollectionId(0),
            object: Object {
                id: oid(n),
                properties: BTreeMap::new(),
                vector: Some(vec![0.5; 4]),
            },
        });
        built.commit(rows.collect());
        built.flush();
        built.commit((0..1_024).map(|n| delete(0, n)).collect());
        let whole = Merge {
            run: 0..1,
            keys: Vec::new(),
        };
        let held = built.state.merge_reckoning(&whole, CLUSTERED_ABOVE, None);
        let spilled = built
            .state
            .merge_reckoning(&whole, CLUSTERED_ABOVE, Some(1_000));
        let (values, offsets) = (1_024.0 * 4.0 * 4.0, 2_049.0 * 8.0 / 2.0);
        assert!((held.vectors - values - offsets).abs() < 8.0, "{held:?}");
        assert!((spilled.vectors - offsets).abs() < 8.0, "{spilled:?}");
        assert_eq!(held.piece, 0.0);
        // As a gathering's piece holds: its frame's, up to 4 MiB.
        assert!(
            (spilled.piece - values - offsets).abs() < 8.0,
            "{spilled:?}"
        );
        assert_eq!(spilled.part, 1_000.0, "a part of the frame, no more");
        assert_eq!(spilled.indexed, held.indexed);
        assert_eq!(spilled.encoded, held.encoded);
        // A piece is held alone, gone before any stage it could add to.
        assert!(spilled.peak() < held.peak());
        let alone = Reckoning {
            rows: 1.0,
            piece: 100.0,
            indexing: 40.0,
            indexed: 30.0,
            ..Reckoning::default()
        };
        assert_eq!(alone.peak(), 101);
        // What goes up is held beside what was built and the segment's frame.
        let going_up = Reckoning {
            part: 100.0,
            ..alone
        };
        assert_eq!(going_up.peak(), 131);
    }

    /// What is planned of indexes and encoding moves with what was gathered.
    #[test]
    fn a_gathering_of_fewer_rows_than_planned_reckons_fewer() {
        let planned = Reckoning {
            rows: 1_000.0,
            encoded: 500.0,
            indexed: 2_000.0,
            indexing: 3_000.0,
            ..Reckoning::default()
        };
        let gathered = planned.gathered(500, &Gathering::with_capacity(0, 0));
        assert_eq!(gathered.rows, 500.0);
        assert_eq!(gathered.encoded, 250.0);
        assert_eq!(gathered.indexed, 1_000.0);
        assert_eq!(gathered.indexing, 1_500.0);
    }

    /// A run of `rows` rows of `width` values each, of one collection of
    /// that width, in one segment: the vector of each row its own.
    fn of_vectors(rows: usize, width: usize) -> Built {
        let mut built = Built::new(&[]);
        let Op::CreateCollection { id, mut schema } = long_text_collection() else {
            unreachable!()
        };
        schema.embedding.dimensions = width.max(1) as _;
        built.commit(vec![Op::CreateCollection { id, schema }]);
        let upserts = (0..rows).map(|n| Op::Upsert {
            collection: CollectionId(0),
            object: Object {
                id: oid(n as u128),
                properties: BTreeMap::new(),
                vector: (width > 0).then(|| row_vector(n, width)),
            },
        });
        built.commit(upserts.collect());
        built.flush();
        built
    }

    /// Row `n`'s vector of `width` values: spread, as an index is built of.
    fn row_vector(n: usize, width: usize) -> Vec<f32> {
        (0..width)
            .map(|at| ((n * 31 + at * 17) % 97) as f32 / 97.0 - 0.5)
            .collect()
    }

    /// A clustered merge's index file is encoded before its vectors go up,
    /// and held as they do: reckoned going up, beside its indexes, the
    /// segment's frame and a part, at within a few percent of the file the
    /// merge writes, as `prepared` encodes it. A merge whose vectors are
    /// coded, not clustered, writes no index file.
    #[test]
    fn a_clustered_merge_reckons_its_index_file_going_up() {
        for (rows, width) in [(5_000, 4), (4_096, 384)] {
            let built = of_vectors(rows, width);
            let whole = Merge {
                run: 0..1,
                keys: Vec::new(),
            };
            let coded = built
                .state
                .merge_reckoning(&whole, CLUSTERED_ABOVE, Some(1_000));
            assert_eq!(coded.index_file, 0.0);
            let clustered = built.state.merge_reckoning(&whole, 1_000, Some(1_000));
            let vectors: Vec<Vec<f32>> = (0..rows).map(|n| row_vector(n, width)).collect();
            let rows_of: Vec<(u32, &[f32])> = vectors
                .iter()
                .enumerate()
                .map(|(n, vector)| (n as u32, vector.as_slice()))
                .collect();
            let index = ClusteredIndex::build(Distance::Cosine, &rows_of).unwrap();
            let file = SegmentIndex {
                segment: "k".into(),
                vectors: vec![(CollectionId(0), Arc::new(index))],
            };
            use crate::format::{encode_as, Kind, FORMAT_VERSION};
            let written = encode_as(Kind::Index, FORMAT_VERSION, &file).unwrap().len() as f64;
            let off = (clustered.index_file - written) / written;
            assert!(
                off.abs() < 0.03,
                "{rows} x {width}: reckoned {} for a file of {written}, {:.1}% off",
                clustered.index_file,
                off * 100.0
            );
        }
        let going_up = Reckoning {
            part: 100.0,
            index_file: 50.0,
            ..Reckoning::default()
        };
        assert_eq!(going_up.peak(), 150);
    }

    /// A clustered merge holds its index file once, beside its indexes and
    /// the segment's frame, from when it is encoded to when the vectors
    /// have gone up: no more as it is encoded than as they go up.
    #[test]
    fn a_clustered_merge_reckons_its_index_file_once() {
        let clustered = Reckoning {
            indexed: 10.0,
            encoded: 20.0,
            index_file: 100.0,
            part: 50.0,
            ..Reckoning::default()
        };
        assert_eq!(clustered.peak(), 10 + 20 + 100 + 50);
    }

    /// Where one cluster holds every row of an index, its codes are a column
    /// of them all, held beside the file as it is encoded: reckoned as the
    /// longest the file holds, and as a stage of its own, before anything
    /// goes up.
    #[test]
    fn a_clustered_merge_reckons_its_index_column_as_a_stage_of_its_own() {
        #[derive(serde::Deserialize)]
        struct File {
            vectors: Vec<(CollectionId, Index)>,
        }
        #[derive(serde::Deserialize)]
        struct Index {
            clusters: Vec<Codes>,
        }
        #[derive(serde::Deserialize)]
        struct Codes {
            codes: serde_bytes::ByteBuf,
        }
        let (rows, width) = (5_000, 384);
        let built = of_vectors(rows, width);
        let whole = Merge {
            run: 0..1,
            keys: Vec::new(),
        };
        let reckoned = built.state.merge_reckoning(&whole, 1_000, None);
        let one = row_vector(0, width);
        let rows_of: Vec<(u32, &[f32])> = (0..rows as u32).map(|n| (n, one.as_slice())).collect();
        let index = ClusteredIndex::build(Distance::Cosine, &rows_of).unwrap();
        let file = SegmentIndex {
            segment: "k".into(),
            vectors: vec![(CollectionId(0), Arc::new(index))],
        };
        use crate::format::{encode_as, Kind, FORMAT_VERSION};
        let frame = encode_as(Kind::Index, FORMAT_VERSION, &file).unwrap();
        let written: File = crate::format::decode("k", Kind::Index, &frame).unwrap();
        assert_eq!(written.vectors[0].0, CollectionId(0));
        let longest = written.vectors[0]
            .1
            .clusters
            .iter()
            .map(|cluster| cluster.codes.len())
            .max();
        assert_eq!(longest, Some(reckoned.index_column as usize));
        let encoding = Reckoning {
            indexed: 10.0,
            encoded: 20.0,
            index_file: 100.0,
            index_column: 80.0,
            part: 50.0,
            ..Reckoning::default()
        };
        assert_eq!(encoding.peak(), 10 + 20 + 100 + 80);
        let going_up = Reckoning {
            part: 90.0,
            ..encoding
        };
        assert_eq!(going_up.peak(), 10 + 20 + 100 + 90);
    }

    /// A run with no vectors gathers none on disk, and so is reckoned to
    /// hold none of a frame going up, nor a piece of it written, however
    /// a store spills.
    #[test]
    fn a_plan_of_rows_without_vectors_reckons_nothing_of_a_spill() {
        let built = of_vectors(2_048, 0);
        let whole = Merge {
            run: 0..1,
            keys: Vec::new(),
        };
        let spilled = built
            .state
            .merge_reckoning(&whole, CLUSTERED_ABOVE, Some(1_000));
        assert_eq!(spilled.piece, 0.0);
        assert_eq!(spilled.part, 0.0);
        assert_eq!(spilled.part_at_most, 0.0);
    }

    /// A gathering that stayed in memory, as one of rows with no vectors
    /// does whatever was planned, holds nothing of a frame going up from
    /// local disk: its frame goes up with the segment's, as in memory.
    #[test]
    fn a_gathering_kept_in_memory_reckons_nothing_going_up() {
        let planned = Reckoning {
            rows: 1_000.0,
            piece: 100.0,
            part: 100.0,
            ..Reckoning::default()
        };
        let gathered = planned.gathered(1_000, &Gathering::with_capacity(0, 0));
        assert_eq!(gathered.piece, 0.0);
        assert_eq!(gathered.part, 0.0);
    }

    /// `rows` rows of `width` values each, gathered into a spill in `dir`
    /// as a merge gathers them, unfinished.
    async fn spilled_gathering(dir: &std::path::Path, rows: usize, width: usize) -> Gathering {
        use crate::blobs::Disk;
        use crate::spill::Spills;
        use crate::stopping::Stopping;
        let spills = Spills::in_dir(dir.to_path_buf(), Disk::shared().clone(), None);
        let runtime = tokio::runtime::Handle::current();
        let asked = spills.asked(runtime, Stopping::never(), "k".into());
        tokio::task::spawn_blocking(move || {
            let frame = crate::column::frame_bytes(rows * width, rows) as u64;
            let spilling = asked.begin(frame).unwrap().unwrap();
            let mut gathering = Gathering::spilled(rows * width, rows, spilling);
            let vector = vec![0.5; width];
            for _ in 0..rows {
                assert!(gathering.with_room_for(width).unwrap());
                gathering.push(Some(&vector));
            }
            gathering
        })
        .await
        .unwrap()
    }

    /// A gathered frame larger than the one planned, as when the rows that
    /// died were those with no vector, is reckoned going up at as much of
    /// it as a store's part holds, not at what was planned. A plan takes
    /// what dies as dying evenly, so it reckons half the frame of a run half
    /// of which died, where every row left has a vector.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_gathering_larger_than_planned_goes_up_at_as_much_as_a_part_holds() {
        let mut built = Built::new(&[]);
        built.commit(vec![long_text_collection()]);
        let rows = (0..2_048).map(|n| Op::Upsert {
            collection: CollectionId(0),
            object: Object {
                id: oid(n),
                properties: BTreeMap::new(),
                vector: (n >= 1_024).then(|| vec![0.5; 4]),
            },
        });
        built.commit(rows.collect());
        built.flush();
        built.commit((0..1_024).map(|n| delete(0, n)).collect());
        let whole = Merge {
            run: 0..1,
            keys: Vec::new(),
        };
        let planned = built
            .state
            .merge_reckoning(&whole, CLUSTERED_ABOVE, Some(1 << 20));
        let dir = tempfile::tempdir().unwrap();
        // The live rows, every one with its vector.
        let gathering = spilled_gathering(dir.path(), 1_024, 4).await;
        let frame = gathering.frame_bytes() as f64;
        assert!(frame > planned.part, "{frame} against {planned:?}");
        let copied = planned.rows as usize;
        let gathered = planned.gathered(copied, &gathering);
        assert_eq!(gathered.part, frame);
        // And never at more than a part holds.
        let capped = built
            .state
            .merge_reckoning(&whole, CLUSTERED_ABOVE, Some(1_000));
        assert_eq!(capped.gathered(copied, &gathering).part, 1_000.0);
    }

    /// An open works out what its segment comes to on that segment's own
    /// thread, not all of them on the one that puts them together.
    #[test]
    fn a_segment_loaded_knows_what_it_comes_to() {
        let (catalog, mut rows) = texts(100);
        rows.iter_mut().for_each(|row| row.object.vector = None);
        let file = SegmentFile {
            position: LogPosition(1),
            rows,
            tombstones: Vec::new(),
        };
        let column = Column::taken_from(&mut file.rows.clone());
        let loaded = Loaded::fresh(file, column, Stored::default())
            .indexed_now("a key", &catalog)
            .unwrap();
        assert!(loaded.parts.is_some_and(|parts| parts.count == 100));
    }

    /// A run's rows go into chunks as a build will take them, across its
    /// segments' ends, and a block of tokens is a chunk's however few of
    /// the run's rows it is.
    #[test]
    fn tokens_are_reckoned_by_the_chunk_they_fall_in() {
        let at_once = TOKENIZED_AT_ONCE as f64;
        let quiet = (at_once / 2.0, 100.0);
        let block = (at_once / 2.0, 500_000.0);
        let run = [quiet, quiet, quiet, block, block, quiet, quiet];
        let chunks = chunked(run.into_iter());
        let tokens: Vec<f64> = chunks.iter().map(|(_, tokens)| *tokens).collect();
        assert_eq!(tokens, [200.0, 500_100.0, 500_100.0, 100.0]);
        assert_eq!(chunks.last().map(|(rows, _)| *rows), Some(at_once / 2.0));
    }

    /// A collection with text to search.
    fn long_text_collection() -> Op {
        Op::CreateCollection {
            id: CollectionId(0),
            schema: Box::new(Collection {
                properties: vec![Property::new("title", DataType::Text).searchable()],
                ..schema("texts")
            }),
        }
    }

    /// Row `n` of it: 40 words of its own and its neighbours' if `long`, and
    /// "row" if not.
    fn long_or_short(n: u128, long: bool) -> Op {
        let words: Vec<String> = (0..40).map(|at| format!("w{}", n + at)).collect();
        let title = if long {
            words.join(" ")
        } else {
            "row".to_string()
        };
        Op::Upsert {
            collection: CollectionId(0),
            object: Object {
                id: oid(n),
                properties: BTreeMap::from([("title".to_string(), Value::Text(title))]),
                vector: None,
            },
        }
    }

    /// A plan counts a block of long rows as the chunk it falls in, not
    /// spread over a run of which it is the third part: rows stay in order
    /// through a merge.
    #[test]
    fn a_block_of_long_rows_is_reckoned_as_the_chunk_it_falls_in() {
        let mut built = Built::new(&[]);
        built.commit(vec![long_text_collection()]);
        let at_once = TOKENIZED_AT_ONCE as u128;
        for segment in 0..3u128 {
            let rows = (0..at_once).map(|n| long_or_short(segment * at_once + n, segment == 2));
            built.commit(rows.collect());
            built.flush();
        }
        let merging = Merging {
            fanout: 3,
            ..Merging::default()
        };
        let plan = built.state.merge_plan(&merging).unwrap();
        let reckoning = built.state.merge_reckoning(&plan, CLUSTERED_ABOVE, None);
        let blocks = &built.state.segments[2].parts.walked.blocks;
        let block: usize = blocks.iter().map(|block| block.tokens).sum();
        let beside = reckoning.indexing - reckoning.indexed;
        let off = (beside - block as f64).abs() / block as f64;
        assert!(
            off < 0.05,
            "{beside} beside the indexes, of {block} in the block"
        );
    }

    /// What indexing holds at its crest: the last chunk's tokens beside the
    /// indexes of those before it, not whichever is more.
    #[test]
    fn indexing_is_reckoned_at_a_chunks_tokens_beside_the_index_so_far() {
        let field = RunField {
            segments: 1,
            most_tokens: 4,
            tokens: 4,
            token_bytes: 40,
            live_holders: 4.0,
            postings: [3_000_000.0; SCALES],
            vocabulary: Vocabulary::default(),
        };
        let chunks = [(10.0, 1_000_000.0); 3];
        let crest = indexing_crest(&chunks, std::slice::from_ref(&field), 300_000.0);
        // All of each, and one chunk's tokens: the last chunk's crest.
        let expected = field.dictionary() + 3_000_000.0 + 300_000.0 + 1_000_000.0;
        assert!((crest - expected).abs() < 1.0, "{crest}, not {expected}");
    }

    /// A map holds its old table beside its new as it doubles: what a text
    /// of few repeats comes to at its crest, past where it ends.
    #[test]
    fn indexing_is_reckoned_with_both_tables_as_a_map_doubles() {
        let field = RunField {
            segments: 1,
            most_tokens: 1_000_000,
            tokens: 1_000_000,
            token_bytes: 8_000_000,
            live_holders: 1_000_000.0,
            ..RunField::default()
        };
        let crest = indexing_crest(&[(10.0, 1.0)], std::slice::from_ref(&field), 0.0);
        let table = table_bytes(1_000_000) as f64;
        // What the old table's holders come to by then, and both tables.
        let by_then = 917_504.0 / 1_000_000.0;
        let expected = (field.dictionary() - table) * by_then + 1.5 * table;
        let off = (crest - expected).abs() / expected;
        assert!(off < 0.01, "{crest}, not {expected}, of a table of {table}");
    }

    /// A partition in memory, with the writer's part of flushing and
    /// merging done here: segments are built from what the state gives
    /// and adopted as a committed flush or merge would be.
    struct Built {
        state: State,
        files: u64,
    }

    impl Built {
        fn new(collections: &[&str]) -> Self {
            let mut built = Self {
                state: State::default(),
                files: 0,
            };
            let created = collections
                .iter()
                .enumerate()
                .map(|(id, name)| Op::CreateCollection {
                    id: CollectionId(id as u64),
                    schema: Box::new(schema(name)),
                })
                .collect();
            built.commit(created);
            built
        }

        fn commit(&mut self, ops: Vec<Op>) {
            let position = self.state.position().next().unwrap();
            let log = LogSegment {
                position,
                prev: self.state.head().map(str::to_string),
                ops,
                answered: Vec::new(),
            };
            self.state
                .apply(&format!("log-{}", position.0), &log)
                .unwrap();
        }

        /// A segment of `file`, whose rows have their vectors with them,
        /// as the writer builds and loads one back.
        fn fit(&mut self, mut file: SegmentFile, catalog: &Catalog) -> Fit {
            self.files += 1;
            let shape = Shape::of(catalog, &file.rows, file.tombstones.len(), CLUSTERED_ABOVE);
            let column = Column::taken_from(&mut file.rows);
            let names = Names {
                segment: format!("segment-{}", self.files),
                index: format!("index-{}", self.files),
                vectors: format!("vectors-{}", self.files),
            };
            Loaded::fresh(file, column, Stored::default())
                .fit(names.meta(shape), catalog)
                .unwrap()
        }

        fn flush(&mut self) {
            self.flush_while(Vec::new());
        }

        /// Flush, `ops` committed as the segment is built.
        fn flush_while(&mut self, ops: Vec<Op>) {
            self.flush_as(ops, false);
        }

        /// [`Self::flush_while`], with the memtable to be kept made before
        /// the flush is adopted where `made_before`.
        fn flush_as(&mut self, ops: Vec<Op>, made_before: bool) {
            let Some(mut snapshot) = self.state.snapshot() else {
                // Nothing to flush: what was to be written beside it is
                // written all the same.
                if !ops.is_empty() {
                    self.commit(ops);
                }
                return;
            };
            while self.state.copy_rows(&mut snapshot, 7) {}
            let some = !snapshot.rows.is_empty() || !snapshot.tombstones.is_empty();
            let fit = some.then(|| {
                let file = SegmentFile {
                    position: snapshot.position,
                    rows: snapshot.rows_with_vectors(),
                    tombstones: snapshot.tombstones.clone(),
                };
                let catalog = snapshot.catalog.clone();
                self.fit(file, &catalog)
            });
            if !ops.is_empty() {
                self.commit(ops);
            }
            let kept = made_before.then(|| self.state.kept(&snapshot));
            let position = self.state.position().next().unwrap();
            self.state.flushed(
                &format!("manifest-{}", position.0),
                position,
                snapshot,
                fit,
                kept,
            );
        }

        /// Merge a run of segments if there is one to merge.
        fn merge(&mut self) -> bool {
            let merging = Merging {
                fanout: 2,
                ..Merging::default()
            };
            let Some(plan) = self.state.merge_plan(&merging) else {
                return false;
            };
            let file = self.gathered(&plan, GATHERED_AT_ONCE);
            let catalog = self.state.catalog().clone();
            let fit = self.fit(file, &catalog);
            self.state.compacted(&plan, fit);
            true
        }

        /// Merge the segments of `run`, whichever they are, `ops` committed
        /// once the merged segment is made.
        fn merge_of(&mut self, run: std::ops::Range<usize>, ops: Vec<Op>) {
            let plan = Merge {
                keys: self.state.segments[run.clone()]
                    .iter()
                    .map(|segment| segment.meta.key.clone())
                    .collect(),
                run,
            };
            let file = self.gathered(&plan, GATHERED_AT_ONCE);
            let catalog = self.state.catalog().clone();
            let fit = self.fit(file, &catalog);
            if !ops.is_empty() {
                self.commit(ops);
            }
            self.state.compacted(&plan, fit);
        }

        /// The plan and the merged segment a merge would commit, made now.
        fn planned(&mut self) -> (Merge, Fit) {
            let merging = Merging {
                fanout: 2,
                ..Merging::default()
            };
            let plan = self.state.merge_plan(&merging).unwrap();
            let file = self.gathered(&plan, GATHERED_AT_ONCE);
            let catalog = self.state.catalog().clone();
            let fit = self.fit(file, &catalog);
            (plan, fit)
        }

        /// What `plan`'s run comes to, gathered `chunk` rows at a time,
        /// its rows' vectors put back.
        fn gathered(&self, plan: &Merge, chunk: usize) -> SegmentFile {
            let run = self.state.merge_run(plan);
            let position = self.state.position();
            let merged = run.merged(position, chunk, None, |_| true);
            let (mut file, gathered, _) = merged.unwrap().unwrap();
            for (row, at) in file.rows.iter_mut().zip(0..) {
                row.object.vector = gathered.get(at).map(<[f32]>::to_vec);
            }
            file
        }

        fn walk(&self, collection: &str, filter: Option<&Filter>, page: usize) -> Vec<ObjectId> {
            let name = CollectionName::new(collection).unwrap();
            let mut walked = Vec::new();
            let mut after = None;
            loop {
                let found = self.state.list(&name, filter, after, page).unwrap();
                let ids: Vec<ObjectId> = found.iter().map(Live::id).collect();
                assert!(ids.len() <= page, "a page of {page} held {}", ids.len());
                let ascending = ids.windows(2).all(|pair| pair[0] < pair[1]);
                assert!(
                    ascending && after.is_none_or(|after| ids.first().is_none_or(|id| *id > after)),
                    "a page after {after:?} held {ids:?}"
                );
                walked.extend(ids);
                if found.len() < page {
                    return walked;
                }
                after = walked.last().copied();
            }
        }

        /// The page as the release before listed it: every match, sorted
        /// and cut.
        fn as_before(
            &self,
            collection: &str,
            filter: Option<&Filter>,
            after: Option<ObjectId>,
            limit: usize,
        ) -> Vec<ObjectId> {
            let name = CollectionName::new(collection).unwrap();
            let mut page: Vec<ObjectId> = match filter {
                Some(filter) => self.state.select(&name, filter).unwrap(),
                None => self.state.scan(&name).collect(),
            }
            .iter()
            .map(Live::id)
            .filter(|id| after.is_none_or(|after| *id > after))
            .collect();
            page.sort_unstable();
            page.truncate(limit);
            page
        }
    }

    /// What is live, as the test knows it: `n` by collection and id.
    type Oracle = BTreeMap<(u64, u128), i64>;

    fn expected(oracle: &Oracle, collection: u64, passes: impl Fn(i64) -> bool) -> Vec<ObjectId> {
        oracle
            .iter()
            .filter(|((c, _), n)| *c == collection && passes(**n))
            .map(|((_, id), _)| oid(*id))
            .collect()
    }

    fn dense(half: i64) -> Filter {
        Filter::Gte {
            property: "n".into(),
            value: json!(half),
        }
    }

    fn sparse() -> Filter {
        Filter::Eq {
            property: "k".into(),
            value: json!("x"),
        }
    }

    /// A small deterministic generator.
    struct Random(u64);

    impl Random {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    /// M9-R1. Rows overwritten or deleted after a flush's snapshot was taken
    /// are in the flush still, and reckoned so.
    #[test]
    fn a_flush_is_reckoned_of_the_rows_it_took_whatever_dies_after() {
        let mut built = Built::new(&["notes"]);
        built.commit((0..3_000).map(|n| upsert(0, n, 1)).collect());
        let snapshot = built.state.snapshot().unwrap();
        let before = built.state.flush_reckoning(&snapshot, CLUSTERED_ABOVE);
        built.commit((0..3_000).map(|n| delete(0, n)).collect());
        let after = built.state.flush_reckoning(&snapshot, CLUSTERED_ABOVE);
        assert!(before > 0);
        assert_eq!(after, before);
    }

    /// Rows applied since a flush's snapshot are in the running totals it takes
    /// its share of, and in no count of the rows it took: it is reckoned no
    /// lower for them, and over by at most their share of the rows it took.
    #[test]
    fn a_flush_is_reckoned_no_lower_for_rows_applied_after_its_snapshot() {
        let mut built = Built::new(&[]);
        built.commit(two_shapes(&[0]));
        built.commit((0..3_000).map(|n| titled(0, n, 40)).collect());
        let snapshot = built.state.snapshot().unwrap();
        let before = built.state.flush_reckoning(&snapshot, CLUSTERED_ABOVE) as f64;
        built.commit((3_000..6_000).map(|n| titled(0, n, 40)).collect());
        let after = built.state.flush_reckoning(&snapshot, CLUSTERED_ABOVE) as f64;
        // As many applied since as the snapshot holds.
        assert!(
            (1.0..=2.0).contains(&(after / before)),
            "{after} after, {before} before"
        );
    }

    /// Rows dead before the snapshot are in the running totals still, and a
    /// flush takes its share of them: close to what the live rows alone are.
    #[test]
    fn a_flush_with_dead_rows_is_reckoned_as_one_of_its_live_rows() {
        let reckoned = |rows: u128, dies: fn(u128) -> bool| {
            let mut built = Built::new(&[]);
            built.commit(two_shapes(&[0]));
            let live = (0..rows).filter(|&n| !dies(n));
            built.commit((0..rows).map(|n| titled(0, n, 40)).collect());
            built.commit(
                (0..rows)
                    .filter(|&n| dies(n))
                    .map(|n| delete(0, n))
                    .collect(),
            );
            let snapshot = built.state.snapshot().unwrap();
            assert_eq!(snapshot.at.len(), live.count());
            built.state.flush_reckoning(&snapshot, CLUSTERED_ABOVE) as f64
        };
        let (with_dead, alone) = (reckoned(6_000, |n| n % 2 == 1), reckoned(3_000, |_| false));
        assert!(
            (0.85..=1.15).contains(&(with_dead / alone)),
            "{with_dead} with dead rows, {alone} of the live alone"
        );
    }

    #[test]
    fn pages_walk_every_live_row_once_in_id_order_however_the_rows_lie() {
        let mut built = Built::new(&["notes", "other"]);
        let mut oracle = Oracle::new();
        let mut random = Random(0x5eed);
        let (ids, rows) = (3_000u64, 2_000);
        let mut n = 0i64;
        for step in 0..200 {
            let mut ops = Vec::new();
            for _ in 0..rows / 100 {
                let id = u128::from(random.below(ids));
                n += 1;
                ops.push(upsert(0, id, n));
                oracle.insert((0, id), n);
                // The other collection shares ids with this one.
                if random.below(3) == 0 {
                    ops.push(upsert(1, id, -n));
                    oracle.insert((1, id), -n);
                }
            }
            for _ in 0..3 {
                let id = u128::from(random.below(ids));
                ops.push(delete(0, id));
                oracle.remove(&(0, id));
            }
            built.commit(ops);
            if step % 5 == 4 {
                built.flush();
            }
            if step % 11 == 10 {
                assert!(built.merge(), "two segments lie side by side");
            }
        }
        // And some rows written since the last flush.
        let since: Vec<Op> = (0..20)
            .map(|_| {
                let id = u128::from(random.below(ids));
                n += 1;
                oracle.insert((0, id), n);
                upsert(0, id, n)
            })
            .collect();
        built.commit(since);
        let segments = built.state.segments().count();
        assert!(
            segments >= 2 && built.state.unflushed() > 0,
            "{segments} segments and {} unflushed rows: rows lie in several places",
            built.state.unflushed()
        );
        let live = expected(&oracle, 0, |_| true).len() as u64;
        assert!(live > 1_000, "{live}");

        let half = n / 2;
        type Passes = Box<dyn Fn(i64) -> bool>;
        let cases: [(Option<Filter>, Passes); 3] = [
            (None, Box::new(|_| true)),
            (Some(dense(half)), Box::new(move |n| n >= half)),
            (Some(sparse()), Box::new(|n| k(n) == "x")),
        ];
        for (filter, passes) in &cases {
            let want = expected(&oracle, 0, passes);
            for page in [1, 2, 3, 7, 50, 1_000, 10_000] {
                assert_eq!(
                    built.walk("notes", filter.as_ref(), page),
                    want,
                    "{filter:?} at page {page}"
                );
            }
        }
        // A dense filter at a small page is met along the live rows, a
        // sparse one is sorted: both ways of taking a filtered page are
        // walked above.
        let matching = |filter: &Filter| {
            built
                .state
                .select(&CollectionName::new("notes").unwrap(), filter)
                .unwrap()
                .len() as u64
        };
        let (many, few) = (matching(&dense(half)), matching(&sparse()));
        assert!(
            many * many > live,
            "{many} of {live} are met in order at page 1"
        );
        assert!(few * few <= live, "{few} of {live} are sorted at page 1");

        // Every boundary: a page after any id, held or not, is the ids
        // after it, and a page past the end is empty.
        let all = expected(&oracle, 0, |_| true);
        let notes = CollectionName::new("notes").unwrap();
        for (at, id) in all.iter().enumerate() {
            let page = built.state.list(&notes, None, Some(*id), 3).unwrap();
            let ids: Vec<ObjectId> = page.iter().map(Live::id).collect();
            assert_eq!(ids, all[at + 1..(at + 4).min(all.len())]);
            let gone = oid(id.0.as_u128() + 1);
            if !oracle.contains_key(&(0, gone.0.as_u128())) {
                let page = built.state.list(&notes, None, Some(gone), 3).unwrap();
                let ids: Vec<ObjectId> = page.iter().map(Live::id).collect();
                assert_eq!(ids, all[at + 1..(at + 4).min(all.len())]);
            }
        }
        assert!(built
            .state
            .list(&notes, None, Some(oid(u128::MAX)), 3)
            .unwrap()
            .is_empty());
        assert!(built.state.list(&notes, None, None, 0).unwrap().is_empty());

        // And at random: as the release before listed it, which found
        // every match and sorted them.
        for _ in 0..300 {
            let filter = match random.below(3) {
                0 => None,
                1 => Some(dense(random.below(n as u64) as i64)),
                _ => Some(sparse()),
            };
            let after = match random.below(3) {
                0 => None,
                1 => Some(oid(u128::from(random.below(ids)))),
                _ => all.get(random.below(all.len() as u64) as usize).copied(),
            };
            let limit = 1 + random.below(60) as usize;
            let page = built
                .state
                .list(&notes, filter.as_ref(), after, limit)
                .unwrap();
            let ids: Vec<ObjectId> = page.iter().map(Live::id).collect();
            let before = built.as_before("notes", filter.as_ref(), after, limit);
            assert_eq!(ids, before, "{filter:?} after {after:?} limit {limit}");
            for (found, id) in page.iter().zip(&ids) {
                assert_eq!(
                    found.object.properties["n"],
                    Value::Int(oracle[&(0, id.0.as_u128())]),
                    "the live row of {id}"
                );
            }
        }
        assert_eq!(built.walk("other", None, 7), expected(&oracle, 1, |_| true));
    }

    #[test]
    fn a_row_written_again_or_deleted_is_listed_once_or_not_at_all_wherever_its_copies_lie() {
        let mut built = Built::new(&["notes"]);
        let notes = CollectionName::new("notes").unwrap();
        let listed = |built: &Built| -> Vec<(ObjectId, i64)> {
            built
                .state
                .list(&notes, None, None, 100)
                .unwrap()
                .iter()
                .map(|found| match found.object.properties["n"] {
                    Value::Int(n) => (found.id(), n),
                    ref other => panic!("{other:?}"),
                })
                .collect()
        };
        built.commit((1..=6).map(|id| upsert(0, id, id as i64)).collect());
        built.flush();
        // Written again in a second segment, and again in the memtable;
        // deleted from a segment, and deleted from the memtable.
        built.commit(vec![upsert(0, 2, 20), upsert(0, 3, 30), delete(0, 4)]);
        built.flush();
        built.commit(vec![upsert(0, 3, 300), upsert(0, 7, 7), delete(0, 5)]);
        built.commit(vec![delete(0, 7), upsert(0, 8, 8)]);
        let want = vec![
            (oid(1), 1),
            (oid(2), 20),
            (oid(3), 300),
            (oid(6), 6),
            (oid(8), 8),
        ];
        assert_eq!(listed(&built), want);
        // The first segment is mostly dead and is rewritten alone.
        assert!(built.merge());
        assert_eq!(built.state.segments().count(), 2);
        assert_eq!(listed(&built), want);
        built.flush();
        assert_eq!(listed(&built), want);
        while built.merge() {
            assert_eq!(listed(&built), want);
        }
        assert_eq!(built.state.segments().count(), 1);
        assert_eq!(listed(&built), want);
        let paged = |after| {
            built
                .state
                .list(&notes, None, Some(oid(after)), 2)
                .unwrap()
                .iter()
                .map(Live::id)
                .collect::<Vec<_>>()
        };
        assert_eq!(paged(2), [oid(3), oid(6)]);
        assert_eq!(paged(4), [oid(6), oid(8)]);
        assert_eq!(paged(8), []);
    }

    #[test]
    fn a_dropped_collection_takes_only_its_own_rows_and_a_page_of_one_never_holds_anothers() {
        let mut built = Built::new(&["a", "b", "c"]);
        let ops = (1..=9u128)
            .flat_map(|id| [upsert(0, id, 1), upsert(1, id, 2), upsert(2, id, 3)])
            .collect();
        built.commit(ops);
        built.flush();
        built.commit(vec![upsert(1, 10, 2), upsert(0, 10, 1)]);
        let ids: Vec<ObjectId> = (1..=10).map(oid).collect();
        for name in ["a", "b", "c"] {
            let want = if name == "c" { &ids[..9] } else { &ids[..] };
            assert_eq!(built.walk(name, None, 4), want, "{name}");
        }
        built.commit(vec![Op::DropCollection {
            collection: CollectionId(1),
        }]);
        assert_eq!(built.state.rows(), 19);
        assert_eq!(built.walk("a", None, 4), ids);
        assert_eq!(built.walk("c", None, 4), &ids[..9]);
        let b = CollectionName::new("b").unwrap();
        assert!(matches!(
            built.state.list(&b, None, None, 4),
            Err(StorageError::UnknownCollection(_))
        ));
        built.commit(vec![Op::CreateCollection {
            id: CollectionId(3),
            schema: Box::new(schema("b")),
        }]);
        assert!(built.state.list(&b, None, None, 4).unwrap().is_empty());
        built.commit(vec![upsert(3, 5, 5)]);
        assert_eq!(built.walk("b", None, 4), [oid(5)]);
        assert_eq!(built.state.count(&b), 1);
    }

    /// Codes prepared for a log before a flush that codes the memtable
    /// afresh, about another centre, are not stored when the log is applied
    /// after it: the row is coded about the centre it is stored beside.
    #[test]
    fn codes_prepared_before_the_memtable_is_coded_afresh_are_not_stored() {
        let index = |built: &Built| -> BinaryIndex {
            match &built.state.memtable.indexes[&CollectionId(0)].vectors {
                Some(Vectors::Binary(codes)) => codes.clone(),
                _ => panic!("coded"),
            }
        };
        let mut built = Built::new(&["notes"]);
        built.commit((0..1_100).map(|n| upsert(0, n, n as i64)).collect());
        let mut snapshot = built.state.snapshot().unwrap();
        while built.state.copy_rows(&mut snapshot, 7) {}
        // Beside the flush, more than CODE_FROM rows of other directions.
        let beside: Vec<Op> = (5_000..6_100).map(|n| upsert(0, n, -(n as i64))).collect();
        let late = vec![upsert(0, 9_999, 77)];
        built.commit(beside.clone());
        let position = built.state.position().next().unwrap();
        let log = LogSegment {
            position,
            prev: built.state.head().map(str::to_string),
            ops: late.clone(),
            answered: Vec::new(),
        };
        let prepared = built.state.prepared(&log);
        let before = index(&built).centre().to_vec();
        let file = SegmentFile {
            position: snapshot.position,
            rows: snapshot.rows_with_vectors(),
            tombstones: snapshot.tombstones.clone(),
        };
        let catalog = snapshot.catalog.clone();
        let fit = built.fit(file, &catalog);
        let at = built.state.position().next().unwrap();
        built
            .state
            .flushed(&format!("manifest-{}", at.0), at, snapshot, Some(fit), None);
        assert_ne!(index(&built).centre(), before.as_slice(), "coded afresh");
        let position = built.state.position().next().unwrap();
        let log = LogSegment {
            prev: built.state.head().map(str::to_string),
            position,
            ..log
        };
        built
            .state
            .apply_prepared(&format!("log-{}", position.0), &log, prepared)
            .unwrap();
        // The rows the flush kept, and the late one, coded with nothing
        // prepared.
        let mut plain = Built::new(&["notes"]);
        plain.commit(beside.into_iter().chain(late).collect());
        let query = [0.3f32, -0.9];
        let ranked = |codes: &BinaryIndex| {
            codes
                .estimates(
                    &query,
                    10_000,
                    None,
                    &[],
                    &vellev_index::vector::in_row_order,
                )
                .into_iter()
                .map(|(estimate, _)| estimate.to_bits())
                .collect::<Vec<_>>()
        };
        assert_eq!(ranked(&index(&built)), ranked(&index(&plain)));
    }

    /// Codes prepared from one state are not stored by another, however
    /// alike the two have been changed: a state replaced, as a writer's is
    /// when it reopens or restores, is coded about its own centre.
    #[test]
    fn codes_prepared_from_one_state_are_not_stored_by_another() {
        let index = |built: &Built| -> BinaryIndex {
            match &built.state.memtable.indexes[&CollectionId(0)].vectors {
                Some(Vectors::Binary(codes)) => codes.clone(),
                _ => panic!("coded"),
            }
        };
        // Alike in every count, coded about different centres.
        let mut one = Built::new(&["notes"]);
        one.commit((0..1_100).map(|n| upsert(0, n, n as i64)).collect());
        let mut other = Built::new(&["notes"]);
        other.commit((0..1_100).map(|n| upsert(0, n, -(n as i64) - 7)).collect());
        assert_ne!(index(&one).centre(), index(&other).centre());
        let late = vec![upsert(0, 9_999, 77)];
        let position = other.state.position().next().unwrap();
        let log = LogSegment {
            position,
            prev: other.state.head().map(str::to_string),
            ops: late.clone(),
            answered: Vec::new(),
        };
        let prepared = one.state.prepared(&log);
        other
            .state
            .apply_prepared(&format!("log-{}", position.0), &log, prepared)
            .unwrap();
        let mut plain = Built::new(&["notes"]);
        plain.commit((0..1_100).map(|n| upsert(0, n, -(n as i64) - 7)).collect());
        plain.commit(late);
        let query = [0.3f32, -0.9];
        let ranked = |codes: &BinaryIndex| {
            codes
                .estimates(
                    &query,
                    10_000,
                    None,
                    &[],
                    &vellev_index::vector::in_row_order,
                )
                .into_iter()
                .map(|(estimate, _)| estimate.to_bits())
                .collect::<Vec<_>>()
        };
        assert_eq!(ranked(&index(&other)), ranked(&index(&plain)));
    }

    /// Final review of #165, L2: applying a commit publishes only what it
    /// changes, as it never changes the segments. One that did is caught
    /// where the debug assertions are built in, as in every test.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "applying a commit changed what only a change of segments may")]
    fn applying_what_changes_the_segments_is_caught() {
        let mut built = Built::new(&["notes"]);
        built.commit((1..=4).map(|n| upsert(0, n, n as i64)).collect());
        built.flush();
        let published = crate::published::Published::default();
        let state = std::mem::take(&mut built.state);
        published.changing(|now| *now = state);
        published.applying(|state| state.segments[0].meta.rows += 1);
    }

    /// A run let go on an async thread, as a merge stopped before it gathers
    /// lets its go, is freed off it: it may be the last to hold a replaced
    /// segment of a million rows.
    #[tokio::test(flavor = "current_thread")]
    async fn a_run_let_go_on_an_async_thread_is_freed_off_it() {
        let mut built = Built::new(&["notes"]);
        built.commit((1..=4).map(|n| upsert(0, n, n as i64)).collect());
        built.flush();
        built.commit((5..=8).map(|n| upsert(0, n, n as i64)).collect());
        built.flush();
        let (plan, _) = built.planned();
        let mut run = built.state.merge_run(&plan);
        let (told, freed) = std::sync::mpsc::channel();
        run.freed_on = Some(told);
        drop(run);
        let on = freed
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the run freed within 10 s");
        assert_ne!(on, std::thread::current().id(), "freed on an async thread");
    }

    /// A merged segment is taken to cover its run only if it holds every
    /// row the run holds live: one that lacks a live row, as a merge made
    /// before a restore that brought it back would, is not, so it is never
    /// carried out; rows of the run that died since are no matter.
    #[test]
    fn a_merged_segment_covers_its_run_only_if_it_holds_every_live_row() {
        let mut built = Built::new(&["notes"]);
        built.commit((1..=4).map(|n| upsert(0, n, n as i64)).collect());
        built.flush();
        built.commit((5..=8).map(|n| upsert(0, n, n as i64)).collect());
        built.flush();
        let (plan, fit) = built.planned();
        let dead = built.state.merge_run(&plan).dead();
        assert!(built.state.covers(&plan, &dead, &fit));
        // A row of the run dies after the merge was made: still covered.
        built.commit(vec![delete(0, 3)]);
        assert!(built.state.covers(&plan, &dead, &fit));
        // A row of the run live again that was not when the merge was made,
        // as only a restore could make one: not.
        let (plan, fit) = built.planned();
        let dead = built.state.merge_run(&plan).dead();
        let segment = plan.run.start;
        let marks = &built.state.segments[segment].dead;
        let row = (0..marks.rows())
            .find(|row| marks.is_dead(*row))
            .expect("the row deleted above");
        built.state.segments[segment].dead.revive(row);
        assert!(!built.state.covers(&plan, &dead, &fit));
        built.state.segments[segment].dead.mark(row);
        // A merged file that lacks a row the run held live: not.
        let mut file = (*fit.file).clone();
        file.rows.retain(|row| row.object.id != oid(6));
        let catalog = built.state.catalog().clone();
        let short = built.fit(file, &catalog);
        assert!(!built.state.covers(&plan, &dead, &short));
        // One with as many rows, one of them not the run's: not.
        let mut file = (*fit.file).clone();
        let wrong = file
            .rows
            .iter_mut()
            .find(|row| row.object.id == oid(6))
            .expect("row 6 in the merged file");
        wrong.object.id = oid(99);
        let wrong = built.fit(file, &catalog);
        assert!(!built.state.covers(&plan, &dead, &wrong));
        assert!(built.state.covers(&plan, &dead, &fit));
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]
        /// A gather comes to the same file whatever the size of its chunks
        /// (M4): the run's live rows, oldest first, each with its vector or
        /// without one, and the run's tombstones if anything older is left
        /// for them to act on, with dead rows lying at chunks' edges and
        /// segments no multiple of a chunk.
        #[test]
        fn a_gather_in_chunks_makes_the_file_a_gather_whole_would(
            segments in proptest::collection::vec(
                proptest::collection::vec((1u128..200, 0u8..5), 1..60),
                2..5,
            ),
            start in 0usize..2,
            chunk in 1usize..70,
        ) {
            let mut built = Built::new(&["notes"]);
            built.commit(vec![upsert(0, 1_000, 0)]);
            built.flush();
            for segment in &segments {
                let ops = segment.iter().map(|(id, what)| match what {
                    0 => delete(0, *id),
                    1 => without_vector(0, *id),
                    _ => upsert(0, *id, *id as i64),
                });
                built.commit(ops.collect());
                built.flush();
            }
            let run = start..built.state.segments.len();
            let plan = Merge {
                keys: built.state.segments[run.clone()]
                    .iter()
                    .map(|segment| segment.meta.key.clone())
                    .collect(),
                run,
            };
            let run = &built.state.segments[plan.run.clone()];
            let rows: Vec<Row> = run
                .iter()
                .flat_map(|segment| {
                    let live = (0..segment.file.rows.len())
                        .filter(|row| !segment.dead.is_dead(*row));
                    live.map(|at| {
                        let mut row = segment.file.rows[at].clone();
                        row.object.vector = segment.vectors.get(at).map(<[f32]>::to_vec);
                        row
                    })
                })
                .collect();
            let mut tombstones: Vec<RowKey> = Vec::new();
            for segment in run.iter().filter(|_| start > 0) {
                for key in &segment.file.tombstones {
                    if !tombstones.contains(key) {
                        tombstones.push(*key);
                    }
                }
            }
            let file = built.gathered(&plan, chunk);
            proptest::prop_assert_eq!(&file.rows, &rows);
            proptest::prop_assert_eq!(&file.tombstones, &tombstones);
        }

        /// A segment's dead rows are just those the live map does not lead
        /// to, and counted as many, after any run of writes, deletes,
        /// flushes and merges: what a scan and a walk read them by. So are
        /// the memtable's counts of its dead rows' bytes and of its live
        /// rows' vectors.
        #[test]
        fn a_segments_dead_rows_are_what_the_live_map_leaves_after_anything(
            steps in proptest::collection::vec((0u8..5, 0u128..90), 1..120),
        ) {
            let mut built = Built::new(&["notes"]);
            for (step, id) in steps {
                match step {
                    0 => built.commit(vec![upsert(0, id, id as i64)]),
                    1 => built.commit(vec![delete(0, id)]),
                    2 => built.flush(),
                    3 => built.commit(vec![without_vector(0, id)]),
                    _ => {
                        built.merge();
                    }
                }
                proptest::prop_assert!(built.state.dead_rows_agree());
            }
        }
    }

    /// Whether every `live` entry leads to a row that is not dead and has
    /// its key, and there are as many entries as rows not dead.
    fn live_leads_to_its_rows(state: &State) -> bool {
        let led = state.live.iter().all(|(key, location)| {
            let (row, dead) = match *location {
                Location::Memtable(row) => (
                    state.memtable.rows.get(row),
                    state.memtable.dead.get(row) != Some(&false),
                ),
                Location::Segment(id, row) => {
                    match state.segments.iter().find(|segment| segment.id == id) {
                        Some(segment) => (segment.file.rows.get(row), segment.dead.is_dead(row)),
                        None => (None, true),
                    }
                }
            };
            !dead && row.is_some_and(|row| (row.collection, row.object.id) == *key)
        });
        let in_memory = state.memtable.dead.iter().filter(|dead| !**dead).count();
        let in_segments: usize = state
            .segments
            .iter()
            .map(|segment| segment.dead.rows() - segment.dead.count())
            .sum();
        let rising = state.segments.windows(2).all(|two| two[0].id < two[1].id);
        led && rising && state.live.len() == in_memory + in_segments
    }

    /// DW-694 §2.9: a flush holds the state's write lock for the rows it
    /// keeps in memory, those written beside it, however many the tenant
    /// has.
    #[test]
    fn a_flush_visits_only_the_rows_it_keeps() {
        let rows = |ids: std::ops::Range<u128>| -> Vec<Op> {
            ids.map(|id| upsert(0, id, id as i64)).collect()
        };
        for made_before in [false, true] {
            let mut built = Built::new(&["notes"]);
            built.commit(rows(0..20_000));
            built.flush();
            built.commit(rows(20_000..20_010));
            built.state.flush_visits = 0;
            let swapped = built.state.flushes_swapped;
            built.flush_as(rows(30_000..30_003), made_before);
            assert_eq!(
                built.state.flushes_swapped - swapped,
                usize::from(made_before)
            );
            let visits = built.state.flush_visits;
            assert_eq!(visits, 3, "made before: {made_before}");
            assert_eq!(built.state.live.len(), 20_013);
            assert!(live_leads_to_its_rows(&built.state));
        }
    }

    /// DW-694 §2.9: a merge holds the state's write lock for the rows of
    /// its run, however many the tenant has beside them, older or newer.
    #[test]
    fn a_merge_visits_only_the_rows_of_its_run() {
        let rows = |ids: std::ops::Range<u128>| -> Vec<Op> {
            ids.map(|id| upsert(0, id, id as i64)).collect()
        };
        let mut built = Built::new(&["notes"]);
        for ids in [0..20_000, 20_000..20_010, 20_010..20_020] {
            built.commit(rows(ids));
            built.flush();
        }
        // A later segment, which takes one row of the run from it and
        // deletes another.
        let mut later = rows(30_000..30_005);
        later.extend(rows(20_000..20_001));
        later.push(delete(0, 20_010));
        built.commit(later);
        built.flush();
        assert_eq!(built.state.segments.len(), 4);
        built.state.merge_visits = 0;
        built.merge_of(1..3, Vec::new());
        assert_eq!(built.state.segments.len(), 3);
        // The run's 20 rows, two of them dead.
        let visits = built.state.merge_visits;
        assert_eq!(visits, 18, "entries visited");
        assert_eq!(built.state.live.len(), 20_024);
        assert!(live_leads_to_its_rows(&built.state));

        // Reads find their segments now that ids and places differ: the
        // later one has the id 3 and stands third.
        let notes = CollectionName::new("notes").unwrap();
        let filter = dense(0);
        let listed = |state: &State| -> Vec<ObjectId> {
            let page = state.list(&notes, Some(&filter), Some(oid(19_999)), 5);
            page.unwrap().iter().map(Live::id).collect()
        };
        let next: Vec<ObjectId> = (20_000..20_005).map(oid).collect();
        assert_eq!(listed(&built.state), next);
        assert!(reads_its_rows(&built.state));
        assert!(!built.state.vector_may_read_disk(&notes, oid(30_000)));

        // And a run whose first id is not its first place.
        built.commit(rows(40_000..40_003));
        built.flush();
        built.merge_of(2..4, Vec::new());
        assert_eq!(built.state.segments.len(), 3);
        assert!(live_leads_to_its_rows(&built.state));
        assert_eq!(listed(&built.state), next);
        assert!(reads_its_rows(&built.state));
    }

    /// Whether [`State::row`] gives every live key its own row.
    fn reads_its_rows(state: &State) -> bool {
        state.live.keys().all(|(collection, id)| {
            let row = state.row(*collection, *id);
            row.is_some_and(|row| row.id() == *id)
        })
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]
        /// The live map leads to the right rows after any run of writes,
        /// deletes, merges and flushes, with rows written beside a flush and
        /// without, the memtable they leave made beforehand or not.
        #[test]
        fn the_live_map_leads_to_its_rows_after_anything(
            steps in proptest::collection::vec(
                (0u8..7, 0u128..40, proptest::collection::vec((0u8..2, 0u128..40), 0..6)),
                1..80,
            ),
        ) {
            let mut built = Built::new(&["notes"]);
            for (step, id, beside) in steps {
                let beside = beside.into_iter().map(|(what, id)| match what {
                    0 => delete(0, id),
                    _ => upsert(0, id, id as i64),
                });
                match step {
                    0 => built.commit(vec![upsert(0, id, id as i64)]),
                    1 => built.commit(vec![delete(0, id)]),
                    2 => built.commit(vec![without_vector(0, id)]),
                    3 => built.flush_as(beside.collect(), false),
                    4 => built.flush_as(beside.collect(), true),
                    5 => {
                        built.merge();
                    }
                    // Any two segments or more that lie together, with rows
                    // written after the merged one is made.
                    _ => {
                        let held = built.state.segments.len();
                        if held >= 2 {
                            let start = id as usize % (held - 1);
                            let end = start + 2 + id as usize / 7 % (held - start - 1);
                            built.merge_of(start..end, beside.collect());
                        }
                    }
                }
                proptest::prop_assert!(live_leads_to_its_rows(&built.state));
                proptest::prop_assert!(reads_its_rows(&built.state));
            }
        }
    }

    proptest::proptest! {
        /// Dead rows kept a bit a row answer as a mark a row does: whether
        /// each is dead, how many are, and whether a mark found one live.
        #[test]
        fn dead_rows_answer_as_a_mark_a_row_does(
            rows in 0usize..300,
            first in proptest::collection::vec(proptest::bool::ANY, 0..300),
            marks in proptest::collection::vec(0usize..300, 0..200),
        ) {
            let mut model: Vec<bool> = (0..rows).map(|row| first.get(row).copied().unwrap_or(false)).collect();
            let mut dead = DeadRows::of(model.clone().into_iter());
            for row in marks.into_iter().filter(|row| *row < rows) {
                proptest::prop_assert_eq!(dead.mark(row), !model[row]);
                model[row] = true;
            }
            proptest::prop_assert_eq!(dead.rows(), rows);
            proptest::prop_assert_eq!(dead.count(), model.iter().filter(|d| **d).count());
            for (row, want) in model.iter().enumerate() {
                proptest::prop_assert_eq!(dead.is_dead(row), *want);
            }
            proptest::prop_assert!(!dead.is_dead(rows) && !dead.is_dead(rows + 64));
            // No bit past the last row is ever set.
            let words = dead.as_words();
            proptest::prop_assert_eq!(words.len(), rows.div_ceil(64));
            if rows % 64 != 0 {
                proptest::prop_assert_eq!(words[rows / 64] >> (rows % 64), 0);
            }
        }
    }
}
