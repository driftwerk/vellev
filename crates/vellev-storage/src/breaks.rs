//! Where a timeline's history parted from the database's (DW-1139): the
//! database was restored to an earlier time, and shipping was started again
//! at `before`. The links of positions between `after`, the last both
//! histories share, and `before` are of the history the database lost, and
//! no restore answers for them.
//!
//! One file for each, `breaks/{before:020}` beside the links, put once and
//! never changed. A release before this one does not read them. A position
//! is covered by a timeline only if no break has it.

use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::blobs::{Blobs, Created};
use crate::coordinator::LogPosition;
use crate::link::Timeline;
use crate::{Result, StorageError};

/// One break.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Break {
    /// The last position both histories share.
    pub after: LogPosition,
    /// The position shipping was started again at.
    pub before: LogPosition,
}

/// As a break is written.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Written {
    after: u64,
    before: u64,
}

impl Break {
    /// Whether `position` is one this break leaves uncovered.
    pub fn has(&self, position: LogPosition) -> bool {
        position > self.after && position < self.before
    }

    /// The refusal of a restore of `what`, which this break does not cover.
    pub(crate) fn refusal(&self, what: &str) -> StorageError {
        StorageError::NotShipped {
            reason: format!(
                "{what} is not covered: the database was restored to an earlier time, and \
                 positions {} to {} are not of one history with what was shipped. Position {} \
                 and earlier, and {} and later, can be restored",
                self.after.0.saturating_add(1),
                self.before.0.saturating_sub(1),
                self.after.0,
                self.before.0
            ),
        }
    }
}

fn prefix(timeline: &Timeline) -> String {
    format!("{}breaks/", timeline.prefix())
}

fn key(timeline: &Timeline, before: LogPosition) -> String {
    format!("{}{:020}", prefix(timeline), before.0)
}

async fn at(store: &Arc<dyn Blobs>, timeline: &Timeline, name: &str) -> Result<Break> {
    let written: Written = serde_json::from_slice(&store.get(name).await?)
        .map_err(|error| StorageError::corrupt(name, format!("not a break: {error}")))?;
    let found = Break {
        after: LogPosition(written.after),
        before: LogPosition(written.before),
    };
    if found.after >= found.before || key(timeline, found.before) != name {
        return Err(StorageError::corrupt(name, "not the break its name says"));
    }
    Ok(found)
}

/// The breaks of `timeline`, oldest `before` first. A listing that fails,
/// or a file there that cannot be read as one, is an error: never taken as
/// there being no break.
pub async fn read(store: &Arc<dyn Blobs>, timeline: &Timeline) -> Result<Vec<Break>> {
    let mut breaks = Vec::new();
    for listed in store.list(&prefix(timeline)).await? {
        breaks.push(at(store, timeline, &listed.key).await?);
    }
    breaks.sort_unstable_by_key(|found| found.before);
    Ok(breaks)
}

/// Put `made`, once. The same break already there is left as it is; another
/// under its name is an error.
pub async fn put(store: &Arc<dyn Blobs>, timeline: &Timeline, made: Break) -> Result<()> {
    let name = key(timeline, made.before);
    let written = Written {
        after: made.after.0,
        before: made.before.0,
    };
    let bytes = serde_json::to_vec(&written).expect("two numbers encode");
    if let Created::AlreadyThere = store.put_new(&name, Bytes::from(bytes)).await? {
        if at(store, timeline, &name).await? != made {
            return Err(StorageError::corrupt(&name, "another break is there"));
        }
    }
    Ok(())
}
