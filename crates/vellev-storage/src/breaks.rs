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
    /// `breaks` being all of the timeline's and `shipped` the positions that
    /// have a link, in order: what it names as restorable is inside none of
    /// the breaks, and the positions it names after them have a link. Before
    /// shipping has started again, none do, and it says that nothing after
    /// the break can be restored yet. Between two breaks with no link from
    /// the one's `before` to the other's `after`, it says that nothing is
    /// there, and names no position of the links beyond the later one's
    /// `after`, which are of its lost run or past it.
    pub(crate) fn refusal(
        &self,
        what: &str,
        breaks: &[Break],
        shipped: &[LogPosition],
    ) -> StorageError {
        let run = self.joined(breaks);
        let earlier = breaks.iter().map(|found| found.before);
        let earlier = earlier.filter(|before| *before <= run.after).max();
        // Only positions with a link: the newest at or below where the
        // histories parted, and, after an earlier break, the first at or
        // above where shipping started again after it.
        let last = shipped
            .partition_point(|position| *position <= run.after)
            .checked_sub(1)
            .map(|at| shipped[at]);
        let earlier = match (earlier, last) {
            (Some(from), Some(last)) => {
                match shipped.get(shipped.partition_point(|position| *position < from)) {
                    Some(&first) if first == last => format!("position {}", first.0),
                    Some(&first) if first < last => format!("positions {} to {}", first.0, last.0),
                    // Links below the earlier break are not named here, and
                    // none is between it and this one.
                    _ => format!("nothing from position {} to {}", from.0, run.after.0),
                }
            }
            // After 0, or with no link at or below: nothing is shared.
            (None, Some(last)) => format!("position {} and earlier", last.0),
            (_, None) => "nothing earlier".into(),
        };
        let later = breaks.iter().map(|found| found.after);
        let later = later.filter(|after| *after >= run.before).min();
        // From the first position with a link at or above where shipping was
        // to start again: the base may never have been shipped, and a step
        // cut before it was shipped leaves none there yet.
        let first = shipped
            .get(shipped.partition_point(|position| *position < run.before))
            .copied();
        let later = match (first, later) {
            (Some(from), Some(to)) if from == to => format!("position {}", to.0),
            (Some(from), Some(to)) if from < to => format!("positions {} to {}", from.0, to.0),
            (Some(from), None) => format!("position {} and later", from.0),
            // A later break, and no link from where shipping started again
            // up to its `after`: what is shipped beyond is of its lost run or
            // past it.
            (_, Some(to)) => format!("nothing from position {} to {}", run.before.0, to.0),
            (None, None) => format!(
                "nothing after that yet: nothing is shipped from position {} on",
                run.before.0
            ),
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

pub(crate) fn prefix(timeline: &Timeline) -> String {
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

    /// What a refusal of `found` says can be restored, every position up to
    /// 30 having a link.
    fn restorable(found: Break, breaks: &[Break]) -> String {
        let shipped: Vec<LogPosition> = (1..=30).map(LogPosition).collect();
        restorable_of(found, breaks, &shipped)
    }

    /// The same, with only `shipped` having a link.
    fn restorable_of(found: Break, breaks: &[Break], shipped: &[LogPosition]) -> String {
        let said = found.refusal("that", breaks, shipped).to_string();
        said.split("Can be restored: ").nth(1).unwrap().to_string()
    }

    #[test]
    fn a_refusal_names_no_position_that_has_no_link() {
        let positions = |list: &[u64]| list.iter().copied().map(LogPosition).collect::<Vec<_>>();
        let broken = made(3, 8);
        // Shipping has not started again: nothing after the break can be
        // restored yet, and 8 is not named as if it could.
        let said = restorable_of(broken, &[broken], &positions(&[1, 2, 3, 4, 5, 6, 7]));
        assert_eq!(
            said,
            "position 3 and earlier, and nothing after that yet: nothing is shipped from \
             position 8 on"
        );
        // The base was never shipped, and the run goes on from 9: 9 is named.
        let said = restorable_of(broken, &[broken], &positions(&[1, 2, 3, 4, 5, 6, 7, 9, 10]));
        assert_eq!(said, "position 3 and earlier, and position 9 and later");
        // With a later break whose `after` is 10, 9 to 10.
        let both = [made(3, 8), made(10, 15)];
        let said = restorable_of(
            both[0],
            &both,
            &positions(&[1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 15]),
        );
        assert_eq!(said, "position 3 and earlier, and positions 9 to 10");
        // The earlier half too: the first break's base, 8, was never shipped,
        // and 9 is the first link after it.
        let said = restorable_of(
            both[1],
            &both,
            &positions(&[1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 15]),
        );
        assert_eq!(said, "positions 9 to 10, and position 15 and later");
        // Nothing shipped between the first break and the second's `after`:
        // no position is named there.
        let said = restorable_of(both[1], &both, &positions(&[1, 2, 3, 4, 5, 6, 7, 11, 15]));
        assert_eq!(
            said,
            "nothing from position 8 to 10, and position 15 and later"
        );
        // The same from the first break: 11 and 15 are shipped, but they are
        // of the second break's lost run or past it, and no link is from 8 to
        // 10.
        let said = restorable_of(both[0], &both, &positions(&[1, 2, 3, 4, 5, 6, 7, 11, 15]));
        assert_eq!(
            said,
            "position 3 and earlier, and nothing from position 8 to 10"
        );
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
