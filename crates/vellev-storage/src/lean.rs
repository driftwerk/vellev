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

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use sha2::{Digest, Sha256};
use vellev_core::Object;

use crate::blobs::Blobs;
use crate::column::Column;
use crate::format::{
    decode, encode_as, stamp, CollectionId, Kind, LogSegment, Manifest, Op, SegmentFile,
    SegmentIndex, SegmentMeta, FORMAT_VERSION, LEFT_OUT_FORMAT,
};
use crate::{Result, StorageError};

/// What marks the key of a copy. No key of a partition's file holds it.
const MARK: &str = ".lean";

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
    out: BTreeSet<CollectionId>,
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
            out: out.iter().copied().collect(),
            checkpoint,
        })
    }

    /// The copy of the file under `key`; [`StorageError::Missing`] if the
    /// primary no longer has what it is made from.
    pub async fn copy_of(&self, key: &str) -> Result<Bytes> {
        if let Some((checkpoint, manifest)) = &self.checkpoint {
            if checkpoint == key {
                return self.manifest(key, manifest.clone()).await;
            }
            for meta in &manifest.segments {
                if meta.key == key {
                    let (file, version) = self.segment(meta).await?;
                    return blocking(move || encode_as(Kind::Segment, version, &file)).await;
                }
                if meta.index.as_deref() == Some(key) {
                    return self.index(meta, key).await;
                }
                if meta.vectors.as_deref() == Some(key) {
                    return self.vectors(meta, key).await;
                }
            }
        }
        if !key.ends_with(".log") {
            return Err(StorageError::Missing { key: key.into() });
        }
        self.log(key).await
    }

    /// The segment `meta` names with its rows left out emptied, and the
    /// format it is stamped as.
    async fn segment(&self, meta: &SegmentMeta) -> Result<(SegmentFile, u16)> {
        let bytes = self.primary.get(&meta.key).await?;
        let (key, out) = (meta.key.clone(), self.out.clone());
        blocking(move || {
            let mut file: SegmentFile = decode(&key, Kind::Segment, &bytes)?;
            for row in file.rows.iter_mut().filter(|r| out.contains(&r.collection)) {
                row.object = Object {
                    id: row.object.id,
                    properties: Default::default(),
                    vector: None,
                };
            }
            Ok((file, stamped(&bytes)))
        })
        .await
    }

    async fn vectors(&self, meta: &SegmentMeta, key: &str) -> Result<Bytes> {
        let (mut file, version) = self.segment(meta).await?;
        // With every row left out the file is not read: it is what costs.
        let all_out = file.rows.iter().all(|r| self.out.contains(&r.collection));
        let bytes = match all_out {
            true => None,
            false => Some(self.primary.get(key).await?),
        };
        let (key, out) = (key.to_string(), self.out.clone());
        blocking(move || {
            let mut version = version;
            if let Some(bytes) = bytes {
                let column = Column::decode(&key, &bytes)?;
                if column.len() != file.rows.len() {
                    return Err(StorageError::corrupt(&key, "it is of other rows"));
                }
                version = stamped(&bytes);
                for (at, row) in file.rows.iter_mut().enumerate() {
                    if !out.contains(&row.collection) {
                        row.object.vector = column.get(at).map(<[f32]>::to_vec);
                    }
                }
            }
            Ok(Column::taken_from(&mut file.rows).encode_as(version))
        })
        .await
    }

    /// One that cannot be read is passed over, as a load passes over it, and
    /// an empty one kept: its bytes may be of what is left out.
    async fn index(&self, meta: &SegmentMeta, key: &str) -> Result<Bytes> {
        let bytes = self.primary.get(key).await?;
        let (key, out) = (key.to_string(), self.out.clone());
        let segment = meta.key.clone();
        blocking(move || {
            let (mut index, version) = match decode::<SegmentIndex>(&key, Kind::Index, &bytes) {
                Ok(index) => (index, stamped(&bytes)),
                Err(error) => {
                    tracing::warn!(key, %error, "a segment's index file is not backed up");
                    let vectors = Vec::new();
                    (SegmentIndex { segment, vectors }, LEFT_OUT_FORMAT)
                }
            };
            index.vectors.retain(|(id, _)| !out.contains(id));
            encode_as(Kind::Index, version, &index)
        })
        .await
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

    async fn log(&self, key: &str) -> Result<Bytes> {
        let bytes = self.primary.get(key).await?;
        let (key, out) = (key.to_string(), self.out.clone());
        blocking(move || {
            let mut log: LogSegment = decode(&key, Kind::Log, &bytes)?;
            let mut ops = Vec::with_capacity(log.ops.len());
            for op in log.ops {
                match op {
                    Op::CreateCollection { id, schema } if out.contains(&id) => {
                        ops.push(Op::CreateCollection { id, schema });
                        ops.push(Op::DropCollection { collection: id });
                    }
                    Op::AddProperty { collection, .. }
                    | Op::DropCollection { collection }
                    | Op::Upsert { collection, .. }
                    | Op::Delete { collection, .. }
                        if out.contains(&collection) => {}
                    op => ops.push(op),
                }
            }
            log.ops = ops;
            log.answered.clear();
            encode_as(Kind::Log, stamped(&bytes), &log)
        })
        .await
    }
}

fn stamped(frame: &[u8]) -> u16 {
    stamp(frame).unwrap_or(FORMAT_VERSION)
}

/// Run `work` off the async threads.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(crate::account::carried(work))
        .await
        .map_err(|error| StorageError::Background(error.to_string()))?
}
