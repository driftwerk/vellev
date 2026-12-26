//! Where a timeline's history parted from the database's (DW-1139): the
//! database was restored to an earlier time, and shipping was started again
//! at `before`. The links of positions between `after`, the last both
//! histories share, and `before` are of the history the database lost, and
//! no restore answers for them.
//!
//! One file for each, `breaks/{before:020}` beside the links, put once and
//! never changed. A release before this one does not read them. A position
//! is covered by a timeline only if no break has it. An empty `broken`
//! beside them says that there is a break to read, so that a shipper finds
//! that out in one read and lists nothing where there is none.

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

    /// The run of positions refused that holds this break's: breaks of
    /// `breaks` that overlap it, and those that overlap them, are one.
    fn joined(&self, breaks: &[Break]) -> Break {
        let mut run = *self;
        while let Some(found) = breaks.iter().find(|found| {
            found.after < run.before
                && run.after < found.before
                && (found.after < run.after || found.before > run.before)
        }) {
            run.after = run.after.min(found.after);
            run.before = run.before.max(found.before);
        }
        run
    }

    /// The refusal of a restore of `what`, which this break does not cover,
    /// `breaks` being all of the timeline's: what it names as restorable is
    /// inside none of them.
    pub(crate) fn refusal(&self, what: &str, breaks: &[Break]) -> StorageError {
        let run = self.joined(breaks);
        let earlier = breaks.iter().map(|found| found.before);
        let earlier = earlier.filter(|before| *before <= run.after).max();
        let earlier = match earlier {
            Some(from) if from == run.after => format!("position {}", from.0),
            Some(from) => format!("positions {} to {}", from.0, run.after.0),
            // After 0: no position is shared.
            None if run.after.0 == 0 => "nothing earlier".into(),
            None => format!("position {} and earlier", run.after.0),
        };
        let later = breaks.iter().map(|found| found.after);
        let later = later.filter(|after| *after >= run.before).min();
        let later = match later {
            Some(to) if to == run.before => format!("position {}", to.0),
            Some(to) => format!("positions {} to {}", run.before.0, to.0),
            None => format!("position {} and later", run.before.0),
        };
        StorageError::NotShipped {
            reason: format!(
                "{what} is not covered: the database was restored to an earlier time, and \
                 positions {} to {} are not of one history with what was shipped. Can be \
                 restored: {earlier}, and {later}",
                run.after.0.saturating_add(1),
                run.before.0.saturating_sub(1),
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

fn mark(timeline: &Timeline) -> String {
    format!("{}broken", timeline.prefix())
}

/// The breaks of `timeline`, as [`read`], for a shipper: nothing is listed
/// unless [`put`] has marked the timeline.
pub(crate) async fn marked(store: &Arc<dyn Blobs>, timeline: &Timeline) -> Result<Vec<Break>> {
    match store.get(&mark(timeline)).await {
        Ok(_) => read(store, timeline).await,
        Err(StorageError::Missing { .. }) => Ok(Vec::new()),
        Err(error) => Err(error),
    }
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
/// under its name is an error, as is one whose `after` is not below its
/// `before`: [`read`] would refuse the whole timeline for it.
pub async fn put(store: &Arc<dyn Blobs>, timeline: &Timeline, made: Break) -> Result<()> {
    let name = key(timeline, made.before);
    if made.after >= made.before {
        return Err(StorageError::corrupt(&name, "a break that ends before it"));
    }
    let written = Written {
        after: made.after.0,
        before: made.before.0,
    };
    let bytes = serde_json::to_vec(&written).expect("two numbers encode");
    // Before the break: no break is ever there unmarked.
    store.put_new(&mark(timeline), Bytes::new()).await?;
    if let Created::AlreadyThere = store.put_new(&name, Bytes::from(bytes)).await? {
        if at(store, timeline, &name).await? != made {
            return Err(StorageError::corrupt(&name, "another break is there"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn made(after: u64, before: u64) -> Break {
        Break {
            after: LogPosition(after),
            before: LogPosition(before),
        }
    }

    /// What a refusal of `found` says can be restored.
    fn restorable(found: Break, breaks: &[Break]) -> String {
        let said = found.refusal("that", breaks).to_string();
        said.split("Can be restored: ").nth(1).unwrap().to_string()
    }

    #[test]
    fn a_refusal_names_no_position_another_break_refuses() {
        // Overlapping, as after a second restore to the same point or one
        // inside the first: one run, whichever of them is asked about.
        for breaks in [[made(3, 8), made(3, 12)], [made(3, 8), made(7, 12)]] {
            for found in breaks {
                let said = restorable(found, &breaks);
                assert_eq!(said, "position 3 and earlier, and position 12 and later");
            }
        }
        // Apart: what lies between is named as it is, and no more.
        let apart = [made(3, 8), made(10, 15)];
        let said = restorable(apart[0], &apart);
        assert_eq!(said, "position 3 and earlier, and positions 8 to 10");
        let said = restorable(apart[1], &apart);
        assert_eq!(said, "positions 8 to 10, and position 15 and later");
        // Meeting at a position both histories have: it can be restored.
        let meeting = [made(3, 8), made(8, 12)];
        let said = restorable(meeting[0], &meeting);
        assert_eq!(said, "position 3 and earlier, and position 8");
    }
}
