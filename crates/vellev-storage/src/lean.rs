//! The files a backup keeps of a partition that has collections left out of
//! backups (DW-666).
//!
//! A partition's files hold every collection's rows together, so none can be
//! passed over whole. A backup keeps each as a copy without what is left
//! out, under the key the file had, marked:
//!
//! - a segment keeps each row left out as its collection and id alone, so
//!   that every other row keeps its place, which its indexes go by;
//! - its vectors file holds no vector for those rows, and its index file no
//!   index of those collections;
//! - the checkpoint's manifest does not name those collections, so their
//!   rows are dead as a dropped collection's are;
//! - a log writes and deletes nothing of them, and drops one it creates as
//!   soon as it has, which keeps its id from being given out again;
//! - neither the manifest nor a log keeps what requests were answered.
//!
//! A file never changes, and neither does whether its collections are left
//! out, so a copy is made once, and made again the same if it is lost.
//!
//! A copy is made a piece at a time (DW-1125): of a file, what is held is a
//! part of it as read, one row or operation, and a piece of the copy,
//! however large the file, and to copy vectors a few bytes a row of the
//! segment besides. The checkpoint's manifest alone is held whole, as it is
//! to plan any backup.
//!
//! So a file is read several times. A frame's header says how long its body
//! is and what it sums to, so each copy is measured and then made. A
//! segment, an index or a log is read through before that, to see that it is
//! whole before anything is decoded from it; an index and a log once more,
//! to count what is kept. To copy vectors, the segment is read twice for
//! which rows are left out, and the vectors file once for how wide each
//! row's vector is.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use vellev_core::Object;

use crate::blobs::Blobs;
use crate::format::{
    decode, encode_as, CollectionId, Kind, Manifest, Op, Row, SegmentIndex, SegmentMeta, BODY,
};
use crate::piecewise::{
    made, put_array, put_map, put_value, stamped, unwritten, Attempt, Body, Input, Source,
};
use crate::{Result, StorageError};

/// What marks the key of a copy. No key of a partition's file holds it.
const MARK: &str = ".lean";
/// How far into a vectors file's body its values start, so that they are
/// aligned for reading in place.
const PADDING: usize = (4 - BODY % 4) % 4;

/// The key a backup keeps the copy of the file under `key` as, leaving
/// `out` out. A copy that leaves out what the collections' own settings say
/// is marked alike by every backup, so that it is kept once; one that
/// leaves out something else, as a request asked, says what, so that
/// neither is taken for the other.
pub(crate) fn marked(key: &str, out: &[CollectionId], as_set: bool) -> String {
    if as_set {
        return format!("{key}{MARK}");
    }
    let mut digest = Sha256::new();
    out.iter().for_each(|id| digest.update(id.0.to_le_bytes()));
    let digest: String = digest
        .finalize()
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{key}{MARK}-{digest}")
}

/// The key the file had that a backup keeps as `kept`.
pub(crate) fn original(kept: &str) -> &str {
    match kept.rsplit_once(MARK) {
        Some((key, rest)) if rest.is_empty() || rest.starts_with('-') => key,
        _ => kept,
    }
}

/// What makes the copies of one partition's files.
pub(crate) struct Lean {
    primary: Arc<dyn Blobs>,
    out: Arc<BTreeSet<CollectionId>>,
    /// The checkpoint the files are of, by its key, if the partition has one
    /// and the primary still does.
    checkpoint: Option<(String, Manifest)>,
}

impl Lean {
    /// For the files among `kept` of a partition, leaving `out` out.
    pub async fn new(
        primary: Arc<dyn Blobs>,
        out: &[CollectionId],
        kept: &[String],
    ) -> Result<Self> {
        let checkpoint = kept
            .iter()
            .map(|key| original(key))
            .find(|key| key.ends_with(".manifest"));
        let checkpoint = match checkpoint {
            Some(key) => match primary.get(key).await {
                Ok(bytes) => Some((key.to_string(), decode(key, Kind::Manifest, &bytes)?)),
                Err(StorageError::Missing { .. }) => None,
                Err(error) => return Err(error),
            },
            None => None,
        };
        Ok(Self {
            primary,
            out: Arc::new(out.iter().copied().collect()),
            checkpoint,
        })
    }

    /// The copy of the file under `key`, a piece at a time;
    /// [`StorageError::Missing`] if the primary no longer has what it is made
    /// from. One that cannot be made to its end ends in a failure, so that a
    /// put of it never completes.
    pub async fn copy_of(
        &self,
        key: &str,
        attempt: &Arc<Attempt>,
    ) -> Result<BoxStream<'static, Result<Bytes>>> {
        let out = self.out.clone();
        if let Some((checkpoint, manifest)) = &self.checkpoint {
            if checkpoint == key {
                let file = self.manifest(key, manifest.clone()).await?;
                return Ok(stream::once(async { Ok(file) }).boxed());
            }
            for meta in &manifest.segments {
                if meta.key == key {
                    let source = self.source(key, Kind::Segment, attempt);
                    return made(move || Copy::segment(source, out)).await;
                }
                if meta.index.as_deref() == Some(key) {
                    let source = self.source(key, Kind::Index, attempt);
                    let segment = meta.key.clone();
                    return made(move || Copy::index(source, segment, out)).await;
                }
                if meta.vectors.as_deref() == Some(key) {
                    return self.vectors(meta, key, attempt).await;
                }
            }
        }
        if !key.ends_with(".log") {
            return Err(StorageError::Missing { key: key.into() });
        }
        let source = self.source(key, Kind::Log, attempt);
        made(move || Copy::log(source, out)).await
    }

    fn source(&self, key: &str, kind: Kind, attempt: &Arc<Attempt>) -> Source {
        Source::new(self.primary.clone(), key, kind, attempt.clone())
    }

    async fn vectors(
        &self,
        meta: &SegmentMeta,
        key: &str,
        attempt: &Arc<Attempt>,
    ) -> Result<BoxStream<'static, Result<Bytes>>> {
        let segment = self.source(&meta.key, Kind::Segment, attempt);
        let source = self.source(key, Kind::Vectors, attempt);
        let out = self.out.clone();
        made(move || Copy::vectors(segment, source, out)).await
    }

    async fn manifest(&self, key: &str, mut manifest: Manifest) -> Result<Bytes> {
        let version = stamped(&self.primary.get(key).await?);
        manifest
            .collections
            .retain(|(id, _)| !self.out.contains(id));
        // An answer does not say what it wrote, and may hold a value it came
        // to; a restore keeps the answers of the tenant it is made into.
        manifest.answered.clear();
        for segment in &mut manifest.segments {
            segment.probes.retain(|p| !self.out.contains(&p.collection));
        }
        encode_as(Kind::Manifest, version, &manifest)
    }
}

/// What of a row says whether it is left out.
#[derive(Deserialize)]
struct Of {
    collection: CollectionId,
}

/// How many values each row of a vectors file has and whether they are
/// kept. A row costs two bytes, in whatever order the rows lie: an index
/// into the few kinds of row there are.
#[derive(Default)]
struct Widths {
    kinds: Vec<(u64, bool)>,
    found: BTreeMap<(u64, bool), u16>,
    rows: Vec<u16>,
}

impl Widths {
    /// `false` if there are more kinds of row than any segment has.
    fn add(&mut self, kind: (u64, bool)) -> bool {
        let at = match self.found.get(&kind) {
            Some(&at) => at,
            None => {
                let Ok(at) = u16::try_from(self.kinds.len()) else {
                    return false;
                };
                self.kinds.push(kind);
                self.found.insert(kind, at);
                at
            }
        };
        self.rows.push(at);
        true
    }

    /// Each run of rows alike: the values of each, whether they are kept and
    /// how many rows they are.
    fn runs(&self) -> impl Iterator<Item = (u64, bool, u64)> + '_ {
        self.rows.chunk_by(|a, b| a == b).map(|run| {
            let (width, kept) = self.kinds[usize::from(run[0])];
            (width, kept, run.len() as u64)
        })
    }
}

/// How one copy is made, with what was to be learnt first.
enum Copy {
    /// The segment, its rows left out emptied.
    Segment(Source, u16, Arc<BTreeSet<CollectionId>>),
    /// The vectors, without those of rows left out. No source where every
    /// row is left out.
    Vectors(Option<Source>, u16, Widths),
    /// The indexes of the collections kept, of which there are so many.
    Index(Source, u16, u32, Arc<BTreeSet<CollectionId>>),
    /// The log, of so many operations.
    Log(Source, u16, u32, Arc<BTreeSet<CollectionId>>),
    /// An index with nothing in it, for a segment.
    NoIndex(String),
}

impl Copy {
    fn segment(mut source: Source, out: Arc<BTreeSet<CollectionId>>) -> Result<Self> {
        let version = source.checked()?;
        Ok(Self::Segment(source, version, out))
    }

    /// Of the vectors in `source`, of the rows of `segment`.
    fn vectors(
        mut segment: Source,
        mut source: Source,
        out: Arc<BTreeSet<CollectionId>>,
    ) -> Result<Self> {
        // Which rows are left out.
        segment.checked()?;
        let (rows, segment_version) = segment.read(|input, version| {
            let mut rows = Vec::new();
            for _ in 0..input.map()? {
                if input.value::<String>()? != "rows" {
                    input.skip_value()?;
                    continue;
                }
                for _ in 0..input.array()? {
                    let row: Of = input.value()?;
                    rows.push(out.contains(&row.collection));
                }
            }
            Ok((rows, version))
        })?;
        let count = rows.len() as u64;
        // With every row left out the file is not read: it is what costs.
        if rows.iter().all(|&out| out) {
            let mut none = Widths::default();
            rows.iter().for_each(|_| {
                none.add((0, false));
            });
            return Ok(Self::Vectors(None, segment_version, none));
        }
        let (widths, version) = source.read(|input, version| {
            // The values, then where each row's start and one past the
            // last, then how many rows there are.
            let table = count.saturating_add(2).saturating_mul(8);
            let values = input
                .body_length()
                .checked_sub(table.saturating_add(PADDING as u64))
                .filter(|values| values % 4 == 0)
                .ok_or_else(|| input.said("it is of other rows"))?;
            input.pass(PADDING as u64 + values, &mut std::io::sink())?;
            let mut widths = Widths::default();
            let mut start = u64::from_le_bytes(input.next_bytes()?);
            let first = start;
            for &out in &rows {
                let end = u64::from_le_bytes(input.next_bytes()?);
                let width = end.checked_sub(start);
                if !width.is_some_and(|width| widths.add((width, !out))) {
                    return Err(input.said("offsets do not fit the values"));
                }
                start = end;
            }
            if first != 0 || start != values / 4 {
                return Err(input.said("offsets do not fit the values"));
            }
            if u64::from_le_bytes(input.next_bytes()?) != count {
                return Err(input.said("it is of other rows"));
            }
            Ok((widths, version))
        })?;
        Ok(Self::Vectors(Some(source), version, widths))
    }

    /// Of the index in `source`, of the segment under `segment`. One that
    /// cannot be read is passed over, as a load passes over it, and an empty
    /// one kept: its bytes may be of what is left out.
    fn index(
        mut source: Source,
        segment: String,
        out: Arc<BTreeSet<CollectionId>>,
    ) -> Result<Self> {
        let read = source.checked().and_then(|_| {
            source.read(|input, version| {
                let mut kept = 0;
                for _ in 0..input.map()? {
                    if input.value::<String>()? != "vectors" {
                        input.skip_value()?;
                        continue;
                    }
                    for _ in 0..input.array()? {
                        if input.array()? != 2 {
                            return Err(input.said("not an index"));
                        }
                        kept += u32::from(!out.contains(&input.value()?));
                        input.skip_value()?;
                    }
                }
                Ok((version, kept))
            })
        });
        match read {
            Ok((version, kept)) => Ok(Self::Index(source, version, kept, out)),
            Err(
                error @ (StorageError::Corrupt { .. } | StorageError::UnsupportedVersion { .. }),
            ) if !source.local_at_fault() => {
                tracing::warn!(key = source.key, %error, "a segment's index file is not backed up");
                Ok(Self::NoIndex(segment))
            }
            Err(error) => Err(error),
        }
    }

    fn log(mut source: Source, out: Arc<BTreeSet<CollectionId>>) -> Result<Self> {
        source.checked()?;
        let (version, ops) = source.read(|input, version| {
            let mut ops = 0;
            for _ in 0..input.map()? {
                if input.value::<String>()? != "ops" {
                    input.skip_value()?;
                    continue;
                }
                for _ in 0..input.array()? {
                    ops += kept(input.value()?, &out).count() as u32;
                }
            }
            Ok((version, ops))
        })?;
        Ok(Self::Log(source, version, ops, out))
    }
}

impl Body for Copy {
    fn framed_as(&self) -> (Kind, u16) {
        match self {
            Self::Segment(_, version, _) => (Kind::Segment, *version),
            Self::Vectors(_, version, _) => (Kind::Vectors, *version),
            Self::Index(_, version, ..) => (Kind::Index, *version),
            Self::Log(_, version, ..) => (Kind::Log, *version),
            // The oldest format: it holds nothing a later one added, and a
            // restore refuses a file stamped newer than its cluster writes.
            Self::NoIndex(_) => (Kind::Index, 1),
        }
    }

    fn write(&mut self, to: &mut dyn Write) -> Result<()> {
        match self {
            Self::Segment(source, _, out) => source.read(|input, _| write_segment(input, out, to)),
            Self::Vectors(source, _, widths) => write_vectors(source.as_mut(), widths, to),
            Self::Index(source, _, kept, out) => {
                source.read(|input, _| write_index(input, out, *kept, to))
            }
            Self::Log(source, _, count, out) => {
                source.read(|input, _| write_log(input, out, *count, to))
            }
            Self::NoIndex(segment) => {
                let index = SegmentIndex {
                    segment: segment.clone(),
                    vectors: Vec::new(),
                };
                put_value(to, &index)
            }
        }
    }
}

fn write_segment(
    input: &mut Input<'_>,
    out: &BTreeSet<CollectionId>,
    to: &mut dyn Write,
) -> Result<()> {
    let fields = input.map()?;
    put_map(to, 3)?;
    let mut written = 0;
    for _ in 0..fields {
        let field: String = input.value()?;
        match field.as_str() {
            "rows" => {
                put_value(to, &field)?;
                let rows = input.array()?;
                put_array(to, rows)?;
                for _ in 0..rows {
                    let mut row: Row = input.value()?;
                    if out.contains(&row.collection) {
                        row.object = Object {
                            id: row.object.id,
                            properties: Default::default(),
                            vector: None,
                        };
                    }
                    put_value(to, &row)?;
                }
            }
            "position" | "tombstones" => {
                put_value(to, &field)?;
                input.pass_value(to)?;
            }
            _ => {
                input.skip_value()?;
                continue;
            }
        }
        written += 1;
    }
    match written {
        3 => Ok(()),
        _ => Err(input.said("not a segment")),
    }
}

fn write_vectors(source: Option<&mut Source>, widths: &Widths, to: &mut dyn Write) -> Result<()> {
    to.write_all(&[0; PADDING]).map_err(unwritten)?;
    if let Some(source) = source {
        source.read(|input, _| {
            input.pass(PADDING as u64, &mut std::io::sink())?;
            for (width, kept, rows) in widths.runs() {
                let bytes = width * rows * 4;
                match kept {
                    true => input.pass(bytes, to)?,
                    false => input.pass(bytes, &mut std::io::sink())?,
                }
            }
            input.skip_rest().map(|_| ())
        })?;
    }
    let (mut at, mut count) = (0u64, 0u64);
    to.write_all(&at.to_le_bytes()).map_err(unwritten)?;
    for (width, kept, rows) in widths.runs() {
        for _ in 0..rows {
            at += if kept { width } else { 0 };
            to.write_all(&at.to_le_bytes()).map_err(unwritten)?;
        }
        count += rows;
    }
    to.write_all(&count.to_le_bytes()).map_err(unwritten)
}

fn write_index(
    input: &mut Input<'_>,
    out: &BTreeSet<CollectionId>,
    kept: u32,
    to: &mut dyn Write,
) -> Result<()> {
    let fields = input.map()?;
    put_map(to, 2)?;
    let mut written = 0;
    for _ in 0..fields {
        let field: String = input.value()?;
        match field.as_str() {
            "segment" => {
                put_value(to, &field)?;
                input.pass_value(to)?;
            }
            "vectors" => {
                put_value(to, &field)?;
                put_array(to, kept)?;
                for _ in 0..input.array()? {
                    input.array()?;
                    let id: CollectionId = input.value()?;
                    if out.contains(&id) {
                        input.skip_value()?;
                        continue;
                    }
                    put_array(to, 2)?;
                    put_value(to, &id)?;
                    input.pass_value(to)?;
                }
            }
            _ => {
                input.skip_value()?;
                continue;
            }
        }
        written += 1;
    }
    match written {
        2 => Ok(()),
        _ => Err(input.said("not an index")),
    }
}

fn write_log(
    input: &mut Input<'_>,
    out: &BTreeSet<CollectionId>,
    count: u32,
    to: &mut dyn Write,
) -> Result<()> {
    put_map(to, 4)?;
    let mut written = 0;
    for _ in 0..input.map()? {
        let field: String = input.value()?;
        match field.as_str() {
            "ops" => {
                put_value(to, &field)?;
                put_array(to, count)?;
                for _ in 0..input.array()? {
                    for op in kept(input.value()?, out) {
                        put_value(to, &op)?;
                    }
                }
            }
            "position" | "prev" => {
                put_value(to, &field)?;
                input.pass_value(to)?;
            }
            _ => {
                input.skip_value()?;
                continue;
            }
        }
        written += 1;
    }
    // Its position, what it was made on and its operations.
    if written != 3 {
        return Err(input.said("not a log"));
    }
    put_value(to, "answered")?;
    put_array(to, 0)
}

/// What a log keeps of `op`, leaving `out` out.
fn kept(op: Op, out: &BTreeSet<CollectionId>) -> impl Iterator<Item = Op> {
    let ops = match op {
        Op::CreateCollection { id, schema } if out.contains(&id) => [
            Some(Op::CreateCollection { id, schema }),
            Some(Op::DropCollection { collection: id }),
        ],
        Op::AddProperty { collection, .. }
        | Op::DropCollection { collection }
        | Op::Upsert { collection, .. }
        | Op::Delete { collection, .. }
            if out.contains(&collection) =>
        {
            [None, None]
        }
        op => [Some(op), None],
    };
    ops.into_iter().flatten()
}
