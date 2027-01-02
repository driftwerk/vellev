//! Restoring a point of a partition's history from what was shipped to the
//! backup store (DW-668): the links of one timeline, walked and verified by
//! [`crate::chain`], read back as a source `Writer::restore_from` takes
//! files from. It needs nothing of the cluster that shipped them but the
//! backup store.
//!
//! A point is resolved to a position among the links listed. From the link
//! there, the links are fetched down by `before` to the checkpoint, and
//! down from it to where its restore starts; [`chain::needed`] says whether
//! they are the whole and unbroken history that point needs. Every frame is
//! read against the sum its link says, and every checkpoint file is read
//! against the size and sum its checkpoint's link lists, as it is read.
//!
//! Two limits, said plainly. `Point::At` takes commit times to rise with
//! position, as the shipper keeps them (a run whose time went back is
//! stalled), and finds the last by halving; where they do not it may give
//! an earlier commit than the last at or before the moment. **Times are not
//! checked across a break** (DW-1139): a run's first link is never compared
//! in time with older links, and the clock of a database restored to an
//! earlier time can be behind the commits it lost. A moment after the commit
//! at a break's `after` that the halving settles at or below `after` is
//! therefore refused (DW-1285), not answered with the shared history. So is
//! a moment at or before that commit if the first link at or above the
//! break's `before` (the new history's base) is dated at or before it and the
//! halving settles at or below `after`: which history the moment is in cannot
//! be told, and a clear refusal is safer than the older state. Where the
//! halving settles above `after` the moment may be answered from the new
//! history, as the right answer. With a clock far behind, the moments from
//! the base's time up to the commit at `after` that settle at or below it
//! can then be asked for only by position, which the refusal names. A link
//! missing at `after` refuses likewise. Limits: commits the restored database
//! took before shipping started again have no link, so a moment between such
//! a commit and the base can still be given the shared history (the store
//! cannot show it); a moment before the oldest link may find nothing and is
//! then refused without naming a position; and a base link that cannot be
//! read fails a restore by moment from before the break, loudly. `Latest`
//! proves the chain of headers and the checkpoint's manifest, not that each
//! checkpoint file is there and whole: that is found as each is read, which
//! fails the restore and goes on to no older point.
//!
//! A hole, told as cleared or lost (DW-668). Where a link or the spilled
//! frame of a log a point rests on is gone, the links listed below its
//! position are read, newest first, 32 at most. If one is a log, what is
//! gone was lost, and the store's own `Missing` is returned, naming the link
//! or the frame. If none is, a loss cannot be told from the clean-up of old
//! logs that is planned and not built (it is to keep every link of a
//! checkpoint, delete the lowest logs first, and a log's frame before its
//! link), and the point is refused as not shipped, "cleared or lost". The
//! position asked for is not told this way where its own link is gone: that
//! is refused as "no link of position N was shipped", or as committed and
//! lost where a gap declares it. A moment is told the same where the link
//! just before the first above it is
//! not there, so that an older commit is never given for it; but a break is
//! settled first, in its own words, and only a moment that `unbroken` and
//! the checks of every break let through is looked at for a hole. The frame
//! of a checkpoint that is gone stays `Missing`: the clean-up is never to
//! clear one. `Latest` is not told this way, and reads no link more.
//! Limits: a commit that is gone, cleared or lost, and has the very same
//! time as the link just below it cannot be seen: a moment at exactly that
//! time is answered with the link below; only 32 links are read, so a
//! log further below a hole than that is not found, and the hole is told as
//! cleared or lost; and where the newest link is itself gone, no link above
//! says what came before it, so a moment after the newest link still there
//! is answered with that link.
//!
//! `Latest` is the newest position whose history is unbroken, which is the
//! newest shipped if all is there, and otherwise the last that is: the
//! caller is told both.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream};
use futures::StreamExt;
use sha2::{Digest, Sha256};

use crate::blobs::{Blobs, Listed};
use crate::breaks::{self, Break};
use crate::chain;
use crate::coordinator::{LogPosition, ManifestRef};
use crate::format::{decode_head, Head as Stored, Manifest};
use crate::link::{self, Body, Head, Header, Link, Needed, Sum, Timeline};
use crate::{Result, StorageError};

/// Where a restore of `manifest` starts: its own position, or the first log
/// it replays.
fn replay_start(manifest: &crate::format::Manifest) -> LogPosition {
    match manifest.replay.is_empty() {
        true => manifest.position,
        false => LogPosition(manifest.replay_after.0.saturating_add(1)),
    }
}

/// How many positions `Latest` goes down through, looking for the newest
/// whose history is unbroken.
const LATEST_TRIES: usize = 32;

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

/// A point resolved, and its files found and verified.
#[derive(Debug)]
pub struct Assembled {
    /// The position restored.
    pub position: LogPosition,
    /// When it was committed, by the database's clock.
    pub committed_at: DateTime<Utc>,
    /// The head there, by its key in the primary: what the restore loads.
    pub head: ManifestRef,
    /// The checkpoint it is loaded from, if any.
    pub checkpoint: Option<LogPosition>,
    /// The newest position any link of the timeline is of, which is above
    /// `position` where the history above it is broken or not asked for.
    pub newest_shipped: LogPosition,
    /// Every file the restore reads, by its key in the primary, verified as
    /// it is read.
    pub source: Arc<dyn Blobs>,
}

/// The positions the timeline has links for, oldest first.
pub(crate) async fn positions(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
) -> Result<Vec<LogPosition>> {
    let prefix = format!("{}links/", timeline.prefix());
    let mut positions: Vec<LogPosition> = store
        .list(&prefix)
        .await?
        .iter()
        .filter_map(|listed| {
            let name = listed.key.strip_prefix(&prefix)?.strip_suffix(".link")?;
            // Only a key a link is put under: no other file is a position.
            let position = LogPosition(name.parse().ok()?);
            (timeline.link(position) == listed.key).then_some(position)
        })
        .collect();
    positions.sort_unstable();
    Ok(positions)
}

pub(crate) async fn link_at(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    position: LogPosition,
) -> Result<Link> {
    let key = timeline.link(position);
    link::decode(&key, &store.get(&key).await?)
}

/// `link`'s frame, whole and as its header sums it.
pub(crate) async fn frame_of(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    link: &Link,
) -> Result<Bytes> {
    let header = &link.header;
    let frame = match (&link.frame, header.body) {
        (Some(frame), Body::Inline) => frame.clone(),
        _ => store.get(&timeline.frame(&header.key)).await?,
    };
    match frame.len() as u64 == header.size && Sum::of(&frame) == header.sum {
        true => Ok(frame),
        false => Err(StorageError::corrupt(
            &header.key,
            "its shipped frame is not the one its link sums",
        )),
    }
}

/// The last position at or below `newest`'s share that no break has.
fn covered_below(breaks: &[Break], newest: Break) -> LogPosition {
    let mut position = newest.after;
    while let Some(found) = breaks.iter().find(|found| found.has(position)) {
        position = found.after;
    }
    position
}

/// Refuse `point` where a break of the timeline has it (DW-1139), before
/// anything else is made of it: the link a break's history starts again
/// with declares a gap of its own, which is not what is to be said.
async fn unbroken(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    positions: &[LogPosition],
    breaks: &[Break],
    point: Point,
) -> Result<()> {
    for found in breaks {
        match point {
            Point::Position(wanted) if found.has(wanted) => {
                return Err(found.refusal(&format!("position {}", wanted.0), breaks, positions))
            }
            // Which history was current cannot be told between the commit
            // both share and the first shipped from where shipping started
            // again.
            Point::At(moment) => {
                let made = |position: LogPosition| async move {
                    let link = link_at(store, timeline, position).await?;
                    Ok::<_, StorageError>(link.header.committed_at)
                };
                // No link is at `after` where nothing is shared, which is
                // position 0, or where one has gone from the store: no moment
                // is then known to be before the histories parted.
                if positions.binary_search(&found.after).is_ok()
                    && moment <= made(found.after).await?
                {
                    continue;
                }
                // Not the link at `before` itself: a step cut before its link
                // was shipped, and another made past it, leaves none there
                // for ever.
                let from = positions.partition_point(|position| *position < found.before);
                let before_again = match positions.get(from) {
                    Some(&first) => moment < made(first).await?,
                    None => true,
                };
                if before_again {
                    return Err(found.refusal("that moment", breaks, positions));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// How many of the links below a hole are read to tell whether it was
/// cleared or lost.
const HOLE_LOOKS: usize = 32;

/// The position a link `key` is of, if it is a link of `timeline`.
fn link_position(timeline: &Timeline, key: &str) -> Option<LogPosition> {
    let prefix = format!("{}links/", timeline.prefix());
    let name = key.strip_prefix(&prefix)?.strip_suffix(".link")?;
    let position = LogPosition(name.parse().ok()?);
    (timeline.link(position) == key).then_some(position)
}

/// What to say of `asked` (a position or a moment) when the link at `p`, or
/// the frame beside it, is gone, and `missing` says so. Whether it was lost
/// or cleared is told by the links listed below `p`, newest first, up to
/// [`HOLE_LOOKS`] of them: the clean-up of old logs that is planned (DW-668)
/// is to keep every link of a checkpoint and to leave no log below one it has
/// deleted, so a log present below a hole means what was gone was lost, and
/// `missing` is returned as it is. If none is a log, it cannot be said which,
/// and the point is refused as not shipped, "cleared or lost". A link that
/// has gone since the listing is passed over; any other error is returned as
/// it is.
async fn told_hole(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    positions: &[LogPosition],
    asked: &str,
    p: LogPosition,
    missing: StorageError,
) -> StorageError {
    let below = positions.partition_point(|position| *position < p);
    for position in positions[..below].iter().rev().take(HOLE_LOOKS) {
        match link_at(store, timeline, *position).await {
            Ok(link) if link.header.head == Head::Log => return missing,
            Ok(_) | Err(StorageError::Missing { .. }) => {}
            Err(error) => return error,
        }
    }
    StorageError::NotShipped {
        reason: format!(
            "{asked} cannot be restored from the history shipped: it needs position {}, \
             which was cleared or lost",
            p.0
        ),
    }
}

/// A moment that the halving settled on `reached`, with a commit between it
/// and the next link that has no link (DW-668): the commit the next link says
/// came just before it is the gap's `after` where a gap is declared, else the
/// one it names, else its own position less one. If that is above `reached`
/// and the moment is after `reached`'s commit, a commit at or before the
/// moment may be the one that is gone, and the moment is told by [`told_hole`]
/// and not answered with `reached`. A moment exactly at `reached`'s commit
/// is left alone: nothing after it is at or before it.
///
/// Called by [`assemble`] after `unbroken` and the check of every break have
/// let the moment through, and so, for a moment after `reached`'s commit, no
/// break lies between `reached` and the next link: one whose `after` is at or
/// above `reached` and below the next link has refused the moment already. A
/// break further up may have let it through, and the rule here then applies
/// as it does without one. A declared gap at `reached` is `resolved`'s, and
/// is not told here.
async fn moment_hole(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    positions: &[LogPosition],
    reached: LogPosition,
    moment: DateTime<Utc>,
) -> Result<()> {
    let from = positions.partition_point(|position| *position <= reached);
    let Some(&next) = positions.get(from) else {
        return Ok(());
    };
    let at = link_at(store, timeline, reached).await?.header.committed_at;
    if at >= moment {
        return Ok(());
    }
    let header = link_at(store, timeline, next).await?.header;
    let previous = match (&header.gap, &header.before) {
        (Some(gap), _) => gap.after,
        (None, Some(before)) => before.position,
        (None, None) => LogPosition(next.0.saturating_sub(1)),
    };
    if previous > reached && previous < next {
        let missing = StorageError::Missing {
            key: timeline.link(previous),
        };
        return Err(told_hole(store, timeline, positions, "that moment", previous, missing).await);
    }
    Ok(())
}

/// Resolve `point` among `positions`, which are not empty.
async fn resolved(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    positions: &[LogPosition],
    point: Point,
) -> Result<Vec<LogPosition>> {
    match point {
        Point::Latest => Ok(positions.iter().rev().take(LATEST_TRIES).copied().collect()),
        Point::Position(wanted) => match positions.binary_search(&wanted) {
            Ok(_) => Ok(vec![wanted]),
            Err(above) => {
                // A position that was committed and lost is told as that:
                // the link that starts the run again says so.
                let lost = match positions.get(above) {
                    Some(next) => lost_before(store, timeline, *next).await?,
                    None => None,
                };
                Err(StorageError::NotShipped {
                    reason: match lost {
                        Some((first, last)) if (first..=last).contains(&wanted) => format!(
                            "position {} was committed and lost: positions {} to {} are in no link",
                            wanted.0, first.0, last.0
                        ),
                        _ => format!("no link of position {} was shipped", wanted.0),
                    },
                })
            }
        },
        Point::At(moment) => {
            // Commit times do not fall as positions rise, so the last
            // commit at or before the moment is found by halving.
            let (mut low, mut high) = (0, positions.len());
            while low < high {
                let middle = low + (high - low) / 2;
                let link = link_at(store, timeline, positions[middle]).await?;
                match link.header.committed_at <= moment {
                    true => low = middle + 1,
                    false => high = middle,
                }
            }
            match low {
                0 => Err(StorageError::NotShipped {
                    reason: "that moment is before the commit of the oldest link shipped; a \
                             position can be asked for instead"
                        .into(),
                }),
                low => {
                    // Commits were lost between this one and the next, and
                    // one of them may be at or before the moment: it is not
                    // told which, so the nearest earlier is not the answer.
                    let reached = positions[low - 1];
                    if let Some(next) = positions.get(low) {
                        let at = link_at(store, timeline, reached).await?.header.committed_at;
                        if let Some((first, last)) = lost_before(store, timeline, *next).await? {
                            if first.0 == reached.0 + 1 && at < moment {
                                return Err(StorageError::NotShipped {
                                    reason: format!(
                                        "a commit at or before that moment may be among positions {} to {}, which were committed and lost",
                                        first.0, last.0
                                    ),
                                });
                            }
                        }
                    }
                    Ok(vec![reached])
                }
            }
        }
    }
}

/// The positions the link at `position` declares committed and lost before
/// it, if it declares any.
async fn lost_before(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    position: LogPosition,
) -> Result<Option<(LogPosition, LogPosition)>> {
    let header = link_at(store, timeline, position).await?.header;
    Ok(header.gap.and_then(|gap| gap.lost(position)))
}

/// Resolve `point`, fetch what it needs and verify it.
pub async fn assemble(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    point: Point,
) -> Result<Assembled> {
    let positions = positions(store, timeline).await?;
    let Some(newest_shipped) = positions.last().copied() else {
        return Err(StorageError::NotShipped {
            reason: "no link was shipped of this tenant".into(),
        });
    };
    let breaks = breaks::read(store, timeline).await?;
    unbroken(store, timeline, &positions, &breaks, point).await?;
    let mut candidates = positions.as_slice();
    if let (Point::Latest, Some(newest)) = (point, breaks.last()) {
        // Never below where shipping started again: that would give an
        // older state as the latest without saying so.
        let from = positions.partition_point(|position| *position < newest.before);
        candidates = &positions[from..];
        if candidates.is_empty() {
            let earlier = match covered_below(&breaks, *newest).0 {
                0 => "no earlier position can be asked for".to_string(),
                position => format!("position {position} can be asked for"),
            };
            return Err(StorageError::NotShipped {
                reason: format!(
                    "the latest is not covered yet: nothing is shipped from position {} on, \
                     where shipping started again after the database was restored; {earlier}",
                    newest.before.0,
                ),
            });
        }
    }
    let mut broken = None;
    // What a hole in the walk is told as, for every point but `Latest`, which
    // looks past what is broken to the newest that is not.
    let asked = match point {
        Point::Latest => None,
        Point::Position(wanted) => Some(format!("position {}", wanted.0)),
        Point::At(_) => Some("that moment".to_string()),
    };
    for target in resolved(store, timeline, candidates, point).await? {
        if let Some(found) = breaks.iter().find(|found| found.has(target)) {
            return Err(found.refusal(&format!("position {}", target.0), &breaks, &positions));
        }
        // Times are not checked across a break, and the clock of a database
        // restored to an earlier time can be behind the commits it lost: the
        // new history's links can then be older than the lost ones, and the
        // halving above lands at or below the break for a moment that is
        // after the commit at its `after`. And a clock so far behind that the
        // new base is older than the last shared commit puts a moment between
        // them: the search, taking times to rise, settles on a shared commit
        // before the moment while a commit of the new history is at or
        // before it too. Either way that is an older state than the moment
        // asked for, and it is refused, not given.
        if let Point::At(moment) = point {
            for found in &breaks {
                if target > found.after {
                    continue;
                }
                // `unbroken` has refused, for every break, a moment after the
                // commit at `after` (or with no link there to say) unless the
                // first link at or above `before` is dated at or before it. So
                // a moment that is here and was not at or before the commit at
                // `after` has `newer <= moment` already, and the one check
                // below holds for both: do not drop the check in `unbroken`.
                let from = positions.partition_point(|position| *position < found.before);
                let newer = match positions.get(from) {
                    Some(&first) => {
                        Some(link_at(store, timeline, first).await?.header.committed_at)
                    }
                    None => None,
                };
                if newer.is_some_and(|at| at <= moment) {
                    return Err(found.refusal("that moment", &breaks, &positions));
                }
            }
            // After the breaks have had the moment: see `moment_hole`.
            moment_hole(store, timeline, &positions, target, moment).await?;
        }
        match assembled(
            store,
            timeline,
            &positions,
            target,
            newest_shipped,
            asked.as_deref(),
        )
        .await
        {
            Ok(assembled) => return Ok(assembled),
            // Only the newest, by `Latest`, is looked past.
            // Only a history that is broken is looked past, never a store
            // that did not answer: that would understate the point.
            Err(error) if point == Point::Latest && is_broken(&error) => {
                broken = broken.or(Some(error))
            }
            Err(error) => return Err(error),
        }
    }
    Err(broken.unwrap_or_else(|| StorageError::corrupt(&timeline.prefix(), "nothing to restore")))
}

/// Whether `error` says what was shipped is lost or damaged, as opposed to
/// the store not answering.
///
/// A point that rests on positions that were lost is not usable but is not
/// damage, and so is looked past too. A link of a version this release does
/// not read is neither: it is not looked past, as an older point would be
/// told as the newest (DW-1031).
fn is_broken(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::Missing { .. }
            | StorageError::Corrupt { .. }
            | StorageError::NotShipped { .. }
    )
}

/// `header`, the link a walk stopped at for having nothing before it,
/// declares a gap that holds: `after` is the newest position shipped
/// below it, or nothing is. A gap that said another would name positions
/// that were shipped as lost, or leave lost ones unnamed.
pub(crate) fn gap_holds(header: &Header, positions: &[LogPosition]) -> Result<()> {
    let Some(gap) = header.gap else {
        return Ok(());
    };
    let below = positions.partition_point(|position| *position < header.position);
    match below.checked_sub(1).map(|newest| positions[newest]) {
        Some(newest) if newest != gap.after => Err(StorageError::corrupt(
            &header.key,
            format!(
                "it declares positions lost after {}, and {} was shipped below it",
                gap.after.0, newest.0
            ),
        )),
        _ => Ok(()),
    }
}

/// The links a target rests on, fetched down to where its restore starts:
/// what [`down`] walks, before it is checked.
#[derive(Debug)]
pub(crate) struct Down {
    /// Every link fetched, by position, the target's included.
    pub(crate) links: BTreeMap<LogPosition, Link>,
    /// The checkpoint the walk came to, if any.
    pub(crate) manifest: Option<Manifest>,
    /// The lowest link fetched: the one the walk stopped at, whose gap, if
    /// it declares one, is [`gap_holds`]' to check.
    pub(crate) lowest: Header,
}

/// Fetch what `target` rests on: down by `before` to the checkpoint, and from
/// it to where its restore starts. Reads links and frames, never a file, and
/// does not list the timeline. Taken out of `assembled` so that whoever must
/// know what a point needs without the whole listing (a prune, DW-668) walks
/// by the same rule.
pub(crate) async fn down(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    target: LogPosition,
) -> Result<Down> {
    let mut links: BTreeMap<LogPosition, Link> = BTreeMap::new();
    let first = link_at(store, timeline, target).await?;
    let mut current = first.header.clone();
    links.insert(target, first);

    // Down by `before` to the checkpoint: the newest manifest at or below
    // the target, or the first commit.
    let mut manifest = None;
    loop {
        if current.head == Head::Manifest {
            let link = &links[&current.position];
            let frame = frame_of(store, timeline, link).await?;
            match decode_head(&current.key, &frame)? {
                Stored::Manifest(found) => manifest = Some(found),
                Stored::Log(_) => {
                    return Err(StorageError::corrupt(
                        &current.key,
                        "a log where a checkpoint is",
                    ))
                }
            }
            break;
        }
        let Some(before) = current.before.clone() else {
            break;
        };
        let earlier = fetch_before(store, timeline, &current, &before.position).await?;
        current = earlier.header.clone();
        links.insert(current.position, earlier);
    }
    // Down from the checkpoint to where its restore starts.
    if let Some(manifest) = &manifest {
        // Before it is walked down to: a checkpoint's say-so of where its
        // replay starts is not trusted to be anywhere, as the walk is a
        // fetch for each position.
        let replayed = u64::try_from(manifest.replay.len()).unwrap_or(u64::MAX);
        if replayed > 0
            && manifest.replay_after.0.checked_add(replayed + 1) != Some(manifest.position.0)
        {
            return Err(StorageError::corrupt(
                &current.key,
                "the logs it replays are not those just before it",
            ));
        }
        let start = replay_start(manifest);
        while current.position > start {
            let Some(before) = current.before.clone() else {
                break;
            };
            let earlier = fetch_before(store, timeline, &current, &before.position).await?;
            current = earlier.header.clone();
            links.insert(current.position, earlier);
        }
    }
    Ok(Down {
        links,
        manifest,
        lowest: current,
    })
}

/// What `target` needs of the links [`down`] fetched, by the chain's walk:
/// the links it replays and the files it reads, or why it cannot be had.
pub(crate) fn restorable(
    timeline: &Timeline,
    target: LogPosition,
    down: &Down,
) -> Result<chain::Restorable> {
    let headers: BTreeMap<LogPosition, Header> = down
        .links
        .iter()
        .map(|(position, link)| (*position, link.header.clone()))
        .collect();
    chain::needed(&headers, target, down.manifest.as_ref()).map_err(|broken| {
        match broken {
            // Not damage: the positions below it were committed, and are in
            // no link, and nothing is replayed across them.
            chain::Broken::CrossesGap { position, after } => {
                let lost = headers
                    .get(&position)
                    .and_then(|header| header.gap)
                    .and_then(|gap| gap.lost(position));
                StorageError::NotShipped {
                    reason: format!(
                        "position {} cannot be restored from the history shipped: it rests on \
                         what came before position {}, the last shipped before it being {}, and {} \
                         was committed and lost",
                        target.0,
                        position.0,
                        after.0,
                        lost.map_or("what lies between".to_string(), |(first, last)| format!(
                            "positions {} to {}",
                            first.0, last.0
                        ))
                    ),
                }
            }
            broken => StorageError::corrupt(
                &timeline.link(target),
                format!("its history is broken: {broken:?}"),
            ),
        }
    })
}

/// The position a gap declared by `lowest` follows, if no link is there and
/// the newest link below `lowest` is lower: what was committed at it is gone,
/// cleared or lost. Where the newest below is higher, the gap names a position
/// that was shipped, and [`gap_holds`] says so.
fn gap_hole(lowest: &Header, positions: &[LogPosition]) -> Option<LogPosition> {
    let gap = lowest.gap?;
    let below = positions.partition_point(|position| *position < lowest.position);
    let newest = positions[below.checked_sub(1)?];
    (newest < gap.after).then_some(gap.after)
}

/// `target` fetched and verified. `asked` says what was asked for where a hole
/// in the history it rests on is told as cleared or lost (see [`told_hole`]):
/// every point but `Latest`, for which it is `None` and nothing is told.
async fn assembled(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    positions: &[LogPosition],
    target: LogPosition,
    newest_shipped: LogPosition,
    asked: Option<&str>,
) -> Result<Assembled> {
    let walked = match down(store, timeline, target).await {
        Ok(walked) => walked,
        // A link the walk needs is gone. A checkpoint's frame that is gone
        // is not a link's key, and stays as it is.
        Err(StorageError::Missing { key }) => {
            let p = link_position(timeline, &key);
            let missing = StorageError::Missing { key };
            return Err(match (asked, p) {
                (Some(asked), Some(p)) => {
                    told_hole(store, timeline, positions, asked, p, missing).await
                }
                _ => missing,
            });
        }
        Err(error) => return Err(error),
    };
    if let Some(asked) = asked {
        if let Some(after) = gap_hole(&walked.lowest, positions) {
            let missing = StorageError::Missing {
                key: timeline.link(after),
            };
            return Err(told_hole(store, timeline, positions, asked, after, missing).await);
        }
    }
    gap_holds(&walked.lowest, positions)?;
    let needed = restorable(timeline, target, &walked)?;
    let links = walked.links;

    let mut kept: HashMap<String, Kept> = HashMap::new();
    for position in &needed.links {
        let link = &links[position];
        let frame = match frame_of(store, timeline, link).await {
            Ok(frame) => frame,
            // The spilled frame of a log is gone, and its link is there: as
            // a clean-up cut between its two deletes leaves it, or as a loss.
            // A checkpoint's frame is never cleared, and stays as it is.
            Err(missing @ StorageError::Missing { .. }) if link.header.head == Head::Log => {
                return Err(match asked {
                    Some(asked) => {
                        told_hole(store, timeline, positions, asked, *position, missing).await
                    }
                    None => missing,
                })
            }
            Err(error) => return Err(error),
        };
        kept.insert(link.header.key.clone(), Kept::Frame(frame));
    }
    for file in &needed.files {
        kept.insert(
            file.key.clone(),
            Kept::File {
                at: timeline.file(&file.key),
                needed: file.clone(),
            },
        );
    }
    let header = &links[&target].header;
    Ok(Assembled {
        position: target,
        committed_at: header.committed_at,
        head: ManifestRef(header.key.clone()),
        checkpoint: needed.checkpoint,
        newest_shipped,
        source: Arc::new(Shipped {
            store: store.clone(),
            kept,
        }),
    })
}

/// The link `current` says is before it, at `position`.
async fn fetch_before(
    store: &Arc<dyn Blobs>,
    timeline: &Timeline,
    current: &Header,
    position: &LogPosition,
) -> Result<Link> {
    if *position >= current.position {
        return Err(StorageError::corrupt(
            &current.key,
            "it names a commit before it that is not earlier",
        ));
    }
    link_at(store, timeline, *position).await
}

/// What a restore may read, and where it is.
#[derive(Debug)]
enum Kept {
    /// A head's frame, verified.
    Frame(Bytes),
    /// A checkpoint's file, in the backup store, to be verified as read.
    File { at: String, needed: Needed },
}

/// The files of a history assembled, by the keys they had in the primary,
/// and only read: a file is checked against the size and sum its link says
/// as it is read, one not listed is not there, and nothing is written.
#[derive(Debug)]
struct Shipped {
    store: Arc<dyn Blobs>,
    kept: HashMap<String, Kept>,
}

impl Shipped {
    fn of(&self, key: &str) -> Result<&Kept> {
        self.kept
            .get(key)
            .ok_or_else(|| StorageError::corrupt(key, "the restored history does not list it"))
    }

    fn only_read(&self, key: &str) -> StorageError {
        StorageError::Blob {
            key: key.to_string(),
            source: "shipped history is only read from".into(),
        }
    }
}

fn damaged(key: &str) -> StorageError {
    StorageError::corrupt(key, "the shipped file is not the one its link lists")
}

#[async_trait]
impl Blobs for Shipped {
    async fn put(&self, key: &str, _bytes: Bytes) -> Result<()> {
        Err(self.only_read(key))
    }

    async fn put_parts(&self, key: &str, _parts: BoxStream<'_, Result<Bytes>>) -> Result<()> {
        Err(self.only_read(key))
    }

    async fn get(&self, key: &str) -> Result<Bytes> {
        match self.of(key)? {
            Kept::Frame(frame) => Ok(frame.clone()),
            Kept::File { at, needed } => {
                let bytes = self.store.get(at).await?;
                match bytes.len() as u64 == needed.size && Sum::of(&bytes) == needed.sum {
                    true => Ok(bytes),
                    false => Err(damaged(key)),
                }
            }
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
        Err(self.only_read(prefix))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        Err(self.only_read(key))
    }

    /// As the backup store gives the file, hashed as it goes, so that one
    /// larger than memory is restored and one that is damaged fails at its
    /// end, before the restore can commit.
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, Result<Bytes>> {
        let (at, needed) = match self.of(key) {
            Ok(Kept::File { at, needed }) => (at, needed),
            Ok(Kept::Frame(frame)) => return stream::once(async { Ok(frame.clone()) }).boxed(),
            Err(error) => return stream::once(async { Err(error) }).boxed(),
        };
        struct Reading<'a> {
            parts: BoxStream<'a, Result<Bytes>>,
            hasher: Sha256,
            size: u64,
            done: bool,
        }
        let reading = Reading {
            parts: self.store.parts(at),
            hasher: Sha256::new(),
            size: 0,
            done: false,
        };
        stream::unfold(reading, move |mut reading| async move {
            if reading.done {
                return None;
            }
            match reading.parts.next().await {
                Some(Ok(part)) => {
                    reading.hasher.update(&part);
                    reading.size += part.len() as u64;
                    Some((Ok(part), reading))
                }
                Some(Err(error)) => {
                    reading.done = true;
                    Some((Err(error), reading))
                }
                None => {
                    reading.done = true;
                    let digest = std::mem::take(&mut reading.hasher).finalize();
                    let sum: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
                    match reading.size == needed.size && sum == needed.sum.0 {
                        true => None,
                        false => Some((Err(damaged(key)), reading)),
                    }
                }
            }
        })
        .boxed()
    }
}
