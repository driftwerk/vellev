//! What a clean-up of one tenant's shipped log could delete, worked out and
//! reported, and nothing more (DW-668, step 1).
//!
//! [`plan`] reads one timeline through a [`ReadOnly`] view of the backup
//! store, which cannot write or delete, and says which log links, and which
//! spilled log frames, lie strictly below what the oldest point worth
//! keeping restores from. **Nothing in this module deletes, and no function
//! in it takes a store it could delete from.** It takes no claim: it writes
//! nothing, so a read that races a restore or a rebase can only come back
//! missing or stale, and that stops the plan; it never makes a list that is
//! acted on, as whatever acts on it works it out again under a claim.
//!
//! The rule, in order:
//!
//! 1. The cutoff is the newer of nothing: `min(now, committed_at of the
//!    newest link) - keep - keep / 10`.
//! 2. `L` is the newest link committed at or before it, found by halving.
//! 3. The floor `F` is the newest checkpoint at or below `L` whose history
//!    is whole: [`down`], [`restorable`] and every needed frame read and
//!    summed by [`frame_of`], the same functions a restore uses. Up to
//!    [`OLDER_FLOORS`] older checkpoints are tried. The files of `F` are not
//!    read: `Blobs` has no existence check cheaper than a part (16 MiB by
//!    default), so [`Plan::files_checked`] says so.
//! 4. The start `S` is the first link `F` replays from (`F` itself if it
//!    replays none). Only links strictly below `S` are candidates, and only
//!    those read as logs, committed no later than the cutoff and `F`.
//!    Checkpoints, their files and their markers are never candidates.
//! 5. The link `S` declares a gap after is not a candidate: a restore
//!    refuses to cross a gap, and says which positions were lost, from it.
//!
//! A kept backup holds its files in its own copy, so none is under the
//! shipped prefix; if a record says otherwise, or names a key a candidate
//! has, the plan stops and lists nothing ([`Stopped::BackupNeeds`]).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use uuid::Uuid;

use crate::blobs::{Blobs, Listed};
use crate::coordinator::LogPosition;
use crate::format::{decode_head, Head as Stored};
use crate::link::{Body, Head, Link, Timeline};
use crate::restore_shipped::{down, frame_of, gap_holds, link_at, restorable};
use crate::shipper::link_after;
use crate::{Result, StorageError};

/// How many checkpoints older than the first are tried when one does not
/// hold.
pub const OLDER_FLOORS: usize = 3;

/// How many link keys are asked for in one listing.
const PAGE: usize = 1000;

/// The most one plan reads, as bytes and as requests, and the most
/// candidates it counts before it says it is not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub bytes: u64,
    pub requests: usize,
    pub candidates: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            bytes: 256 * 1024 * 1024,
            requests: 2_000,
            candidates: 100_000,
        }
    }
}

/// A backup store that is read and never written: `get`, the listings and
/// `parts` reach the store, and every write and delete is refused, or is
/// the trait's own refusal, before it can.
#[derive(Debug, Clone)]
pub struct ReadOnly {
    blobs: Arc<dyn Blobs>,
}

impl ReadOnly {
    /// A read-only view of `store`, which is the backup store itself, not
    /// one wrapped to bound its listings: a wrapper that does not say the
    /// store lists out of order would say the store of a local disk lists in
    /// order.
    pub fn new(store: Arc<dyn Blobs>) -> Self {
        Self {
            blobs: Arc::new(Reading { store }),
        }
    }

    /// The view, to read from.
    pub fn blobs(&self) -> &Arc<dyn Blobs> {
        &self.blobs
    }
}

#[derive(Debug)]
struct Reading {
    store: Arc<dyn Blobs>,
}

impl Reading {
    fn refused(&self, key: &str) -> StorageError {
        StorageError::Blob {
            key: key.to_string(),
            source: "this view of the store is only read from".into(),
        }
    }
}

#[async_trait]
impl Blobs for Reading {
    fn as_written(&self, key: &str) -> bool {
        self.store.as_written(key)
    }

    async fn put(&self, key: &str, _bytes: Bytes) -> Result<()> {
        Err(self.refused(key))
    }

    async fn get(&self, key: &str) -> Result<Bytes> {
        self.store.get(key).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
        self.store.list(prefix).await
    }

    async fn list_within(&self, prefix: &str, each: Duration) -> Result<Vec<Listed>> {
        self.store.list_within(prefix, each).await
    }

    async fn list_from(&self, prefix: &str, after: &str, limit: usize) -> Result<Vec<Listed>> {
        self.store.list_from(prefix, after, limit).await
    }

    fn lists_from_in_key_order(&self) -> bool {
        self.store.lists_from_in_key_order()
    }

    async fn delete(&self, key: &str) -> Result<()> {
        Err(self.refused(key))
    }

    fn lands_within(&self) -> Duration {
        self.store.lands_within()
    }

    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, Result<Bytes>> {
        self.store.parts(key)
    }
}

/// A kept backup of the tenant, as far as the plan needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    pub id: Uuid,
    /// Where the default partition was when it was taken.
    pub position: LogPosition,
    /// Every key it lists, by the key it has in the tenant's store and by
    /// the key it is kept under in the backup store.
    pub files: Vec<String>,
}

/// The kept backups of the tenant, and the records that could not be read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Records {
    pub usable: Vec<Kept>,
    pub unusable: Vec<String>,
}

/// Why a plan lists nothing. The names are a closed set, for a metric.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stopped {
    /// The store does not list in key order (local disk).
    Unsupported,
    /// No link is shipped.
    NothingShipped,
    /// No link is old enough to be below the cutoff.
    NothingOldEnough,
    /// A link below the cutoff was committed after it, or after `F`: the
    /// database's clock went back across a restore.
    TimeWentBack { position: LogPosition },
    /// The budget was spent before a floor was found.
    Budget,
    /// A link could not be read as one of the timeline, and was not missing;
    /// or a key under `links/` is not one a link is put under.
    Unreadable { position: Option<LogPosition> },
    /// No checkpoint within reach has its whole history.
    NoVerifiedFloor,
    /// The floor is below where an earlier plan started: more is kept than
    /// before.
    LogKeptRaised,
    /// The link at the start declares a gap that the links listed do not
    /// bear out.
    GapBroken,
    /// A kept backup lists a key the shipped timeline holds.
    BackupNeeds { backup: Uuid, key: String },
    /// A backup record could not be read.
    BackupUnreadable { key: String },
}

impl Stopped {
    /// Every name [`Self::name`] gives.
    pub const NAMES: [&'static str; 11] = [
        "unsupported",
        "nothing_shipped",
        "nothing_old_enough",
        "time_went_back",
        "budget",
        "unreadable",
        "no_verified_floor",
        "log_kept_raised",
        "gap_broken",
        "backup_needs",
        "backup_unreadable",
    ];

    /// The reason, as a name that carries no position or key.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Unsupported => Self::NAMES[0],
            Self::NothingShipped => Self::NAMES[1],
            Self::NothingOldEnough => Self::NAMES[2],
            Self::TimeWentBack { .. } => Self::NAMES[3],
            Self::Budget => Self::NAMES[4],
            Self::Unreadable { .. } => Self::NAMES[5],
            Self::NoVerifiedFloor => Self::NAMES[6],
            Self::LogKeptRaised => Self::NAMES[7],
            Self::GapBroken => Self::NAMES[8],
            Self::BackupNeeds { .. } => Self::NAMES[9],
            Self::BackupUnreadable { .. } => Self::NAMES[10],
        }
    }
}

/// A log link, and its frame if spilled, that a clean-up could delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub position: LogPosition,
    /// The head's key in the primary, which names a spilled frame.
    pub key: String,
    pub spilled: bool,
    /// The size of the frame, which is what a clean-up frees beside the
    /// link's own few hundred bytes.
    pub size: u64,
}

/// What a kept backup holds, and that none of it is a candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptReport {
    pub id: Uuid,
    pub position: LogPosition,
    pub files: usize,
    /// How many of its files lie under the shipped prefix: none, for any
    /// record this release writes.
    pub shipped_keys: usize,
}

/// What a clean-up could delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub floor: LogPosition,
    pub start: LogPosition,
    pub cutoff: DateTime<Utc>,
    pub candidates: Vec<Candidate>,
    /// Link keys listed below `start`, which includes the candidates, the
    /// checkpoints and what was not read.
    pub links_below_start: u64,
    /// The size of the candidates' frames.
    pub bytes: u64,
    /// Whether every link below `start` was looked at. Not so where the
    /// budget ran out, or there were more candidates than are counted: what
    /// is listed is then a part of what there is, and the next plan goes
    /// on from it.
    pub complete: bool,
    /// Whether the link at `start` declares a gap that the links listed
    /// bear out. Said only of a complete plan.
    pub gap_checked: bool,
    /// Whether the files of the floor were found. They are not looked for.
    pub files_checked: bool,
    /// Requests made, the listing's included.
    pub reads: usize,
    pub kept: Vec<KeptReport>,
}

impl Plan {
    /// How many log links are candidates.
    pub fn links(&self) -> usize {
        self.candidates.len()
    }

    /// How many of them have a spilled frame.
    pub fn frames(&self) -> usize {
        self.candidates.iter().filter(|c| c.spilled).count()
    }
}

/// What came of a plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Plan(Plan),
    Stopped(Stopped),
}

/// What an earlier plan of the same timeline got through, which the next
/// goes on from, in memory only: a restart begins again. Reset by the
/// caller when the timeline changes.
#[derive(Debug, Clone, Default)]
pub struct Resume {
    floor: Option<LogPosition>,
    start: Option<LogPosition>,
    /// Links known to be checkpoints, which never become anything else.
    checkpoints: BTreeSet<LogPosition>,
    after: Option<String>,
    candidates: Vec<Candidate>,
    bytes: u64,
    below: u64,
    newest_below: Option<LogPosition>,
}

impl Resume {
    /// The start of the last plan that found one.
    pub fn start(&self) -> Option<LogPosition> {
        self.start
    }

    /// How many links are known to be checkpoints.
    pub fn known_checkpoints(&self) -> usize {
        self.checkpoints.len()
    }
}

/// What a plan is asked.
#[derive(Debug, Clone, Copy)]
pub struct Ask<'a> {
    pub timeline: &'a Timeline,
    /// The newest position shipped, per the coordinator; none if nothing is.
    pub shipped: Option<LogPosition>,
    pub now: DateTime<Utc>,
    /// How far back points are kept restorable.
    pub keep: Duration,
    pub backups: &'a Records,
    pub limits: Limits,
}

#[derive(Default)]
struct Spent {
    requests: usize,
    bytes: u64,
}

impl Spent {
    fn out(&self, limits: &Limits) -> bool {
        self.requests >= limits.requests || self.bytes >= limits.bytes
    }

    fn link(&mut self, link: &Link) {
        self.requests += 1;
        self.bytes += link.header.size + 512 + 200 * link.header.files.len() as u64;
    }
}

/// Whether `error` says this history is not whole, as against the store not
/// answering.
fn is_broken(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::Missing { .. }
            | StorageError::Corrupt { .. }
            | StorageError::NotShipped { .. }
    )
}

/// `keys` of the candidates, as the shipped timeline names them and as the
/// primary does, and whether any is among the files a kept backup lists, or
/// is under the shipped prefix at all.
fn needed_by(
    timeline: &Timeline,
    candidates: &[Candidate],
    backups: &[Kept],
) -> Option<(Uuid, String)> {
    let shipped = format!("_backups/{}/ship/", timeline.tenant);
    for backup in backups {
        for file in &backup.files {
            if file.starts_with(&shipped) {
                return Some((backup.id, file.clone()));
            }
            for candidate in candidates {
                let held = *file == timeline.link(candidate.position)
                    || *file == candidate.key
                    || (candidate.spilled && *file == timeline.frame(&candidate.key));
                if held {
                    return Some((backup.id, file.clone()));
                }
            }
        }
    }
    None
}

/// The candidates no kept backup lists, and the first that one did.
pub fn without_needed(
    timeline: &Timeline,
    candidates: Vec<Candidate>,
    backups: &[Kept],
) -> (Vec<Candidate>, Option<(Uuid, String)>) {
    let hit = needed_by(timeline, &candidates, backups);
    let listed: BTreeSet<&String> = backups.iter().flat_map(|b| &b.files).collect();
    let kept = candidates
        .into_iter()
        .filter(|c| {
            !(listed.contains(&timeline.link(c.position))
                || listed.contains(&c.key)
                || (c.spilled && listed.contains(&timeline.frame(&c.key))))
        })
        .collect();
    (kept, hit)
}

/// The position a link key under `links` is of, if it is a key a link is
/// put under.
fn position_of(timeline: &Timeline, links: &str, key: &str) -> Option<LogPosition> {
    let digits = key.strip_prefix(links)?.strip_suffix(".link")?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let position = LogPosition(digits.parse().ok()?);
    (timeline.link(position) == key).then_some(position)
}

/// What a clean-up of the timeline could delete.
pub async fn plan(_store: &ReadOnly, _ask: &Ask<'_>, _resume: &mut Resume) -> Result<Outcome> {
    // A stub: the tests are pushed first and seen to fail.
    Ok(Outcome::Stopped(Stopped::Unsupported))
}

/// What reading the link at a position found.
enum Read {
    Found(Link),
    /// Not there.
    Missing,
    /// There, and not a link of this timeline at that position, or not one
    /// this release can read.
    Unreadable,
}

/// The link at `position`. Any failure of the read that is not the link's
/// own is the caller's.
async fn read_link(
    blobs: &Arc<dyn Blobs>,
    timeline: &Timeline,
    position: LogPosition,
    spent: &mut Spent,
) -> Result<Read> {
    match link_at(blobs, timeline, position).await {
        Ok(link) if link.header.position == position && Timeline::of(&link.header) == *timeline => {
            spent.link(&link);
            Ok(Read::Found(link))
        }
        Ok(_) => Ok(Read::Unreadable),
        Err(StorageError::Missing { .. }) => Ok(Read::Missing),
        Err(error)
            if is_broken(&error) || matches!(error, StorageError::UnsupportedVersion { .. }) =>
        {
            Ok(Read::Unreadable)
        }
        Err(error) => Err(error),
    }
}

/// The checkpoint at `floor` with the whole of its history: the links it
/// rests on, each needed frame read and summed.
async fn verified(
    blobs: &Arc<dyn Blobs>,
    timeline: &Timeline,
    floor: LogPosition,
    spent: &mut Spent,
) -> Result<(crate::restore_shipped::Down, crate::chain::Restorable)> {
    let walked = down(blobs, timeline, floor).await?;
    let needed = restorable(timeline, floor, &walked)?;
    for position in &needed.links {
        let link = &walked.links[position];
        let frame = frame_of(blobs, timeline, link).await?;
        spent.requests += 1;
        spent.bytes += frame.len() as u64;
    }
    Ok((walked, needed))
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use proptest::prelude::*;
    use uuid::Uuid;
    use vellev_core::{Partition as PartitionNumber, TenantId};

    use super::*;
    use crate::coordinator::{ClusterId, Generation, Incarnation, Lineage};
    use crate::link::{Gap, Header, Sum};

    fn header(position: u64, gap: Option<u64>) -> Header {
        Header {
            tenant: TenantId::new("tenant-a").unwrap(),
            lineage: Lineage(Uuid::from_u128(1)),
            cluster: ClusterId(Uuid::from_u128(2)),
            incarnation: Incarnation(3),
            partition: PartitionNumber(0),
            position: LogPosition(position),
            key: format!("tenant-a/0/manifest/{position:020}.manifest"),
            head: Head::Manifest,
            generation: Generation(2),
            committed_at: chrono::Utc.with_ymd_and_hms(2026, 10, 12, 9, 0, 0).unwrap(),
            sum: Sum::of(b"a frame"),
            size: 7,
            before: None,
            files: Vec::new(),
            body: Body::Inline,
            gap: gap.map(|after| Gap {
                after: LogPosition(after),
            }),
        }
    }

    proptest! {
        /// The plan gives `gap_holds` the one position it looks at, the
        /// newest listed below the link, in place of the whole listing: the
        /// same answer, for any listing and any gap.
        #[test]
        fn the_one_position_below_gives_gap_holds_the_answer_of_the_whole_listing(
            listed in prop::collection::btree_set(1u64..60, 0..20),
            at in 1u64..60,
            gap in proptest::option::of(0u64..60),
        ) {
            let header = header(at, gap);
            let whole: Vec<LogPosition> = listed.iter().copied().map(LogPosition).collect();
            let newest_below: Vec<LogPosition> = whole
                .iter()
                .copied()
                .filter(|position| position.0 < at)
                .next_back()
                .into_iter()
                .collect();
            prop_assert_eq!(
                gap_holds(&header, &whole).is_ok(),
                gap_holds(&header, &newest_below).is_ok()
            );
        }
    }
}
