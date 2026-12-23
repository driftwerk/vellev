//! Restoring a point of a partition's history from what was shipped to the
//! backup store (DW-668): the links of one timeline, walked and verified by
//! `chain`, read back as a source `Writer::restore_from` takes files from.
//! It needs nothing of the cluster that shipped them but the backup store.

use std::sync::Arc;

use chrono::{DateTime, Utc};

use crate::blobs::Blobs;
use crate::coordinator::{LogPosition, ManifestRef};
use crate::link::Timeline;
use crate::{Result, StorageError};

/// Which point of the history to restore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Point {
    /// The newest the links shipped reach unbroken.
    Latest,
    /// This position.
    Position(LogPosition),
    /// The last commit made at or before this moment, by the database's
    /// clock.
    At(DateTime<Utc>),
}

/// A point resolved and its files found and verified.
#[derive(Debug)]
pub struct Assembled {
    pub position: LogPosition,
    pub committed_at: DateTime<Utc>,
    pub head: ManifestRef,
    pub checkpoint: Option<LogPosition>,
    pub newest_shipped: LogPosition,
    pub source: Arc<dyn Blobs>,
}

pub async fn assemble(
    _store: &Arc<dyn Blobs>,
    _timeline: &Timeline,
    _point: Point,
) -> Result<Assembled> {
    Err(StorageError::corrupt("", "not built"))
}
