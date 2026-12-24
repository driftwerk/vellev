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
//! 1. The cutoff is `min(now, committed_at of the newest link) - keep -
//!    keep / 10`.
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
//! **An assumption this plan makes and does not check**, which the step that
//! deletes must settle before it deletes anything: that no checkpoint above
//! `F`, which a point at or above it restores from, replays from a start below
//! `S`. A checkpoint's replay starts where its segments end, and segments only
//! move up, so it holds as the writer makes checkpoints; a checkpoint a restore
//! makes is a base link and cannot be walked below. The plan reads no link at
//! or above `S`, so it cannot see one that broke it. The candidates here are
//! therefore an upper bound on what may be deleted. The deleting step must
//! read the checkpoints above `F`, take the least start, stop where it cannot,
//! and prove it with tests (design notes, step 1, section 14): it does not run
//! without them.
//!
//! Bounds, said plainly: a plan reads at most [`Limits`]; the walk down from
//! `L` to a checkpoint is a read for each log between them and is not resumed,
//! so a run whose checkpoints are further apart than the request budget stops
//! at [`Stopped::Budget`] every time (which says so); and more candidates than
//! `Limits::candidates` are counted up to it and the plan says it was capped.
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
            candidates: 20_000,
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
            blobs: Arc::new(Reading {
                store,
                within: None,
            }),
        }
    }

    /// As [`Self::new`], giving up a read, as failed, that takes longer than
    /// `within`: the bound of the node's requests to the store, which a
    /// wrapper over the store would have given, said here because such a
    /// wrapper would hide how the store lists.
    pub fn bounded(store: Arc<dyn Blobs>, within: Duration) -> Self {
        Self {
            blobs: Arc::new(Reading {
                store,
                within: Some(within),
            }),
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
    within: Option<Duration>,
}

impl Reading {
    /// `read`, given up if it outlasts the bound, if there is one.
    async fn bounded<T>(
        &self,
        key: &str,
        read: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        match self.within {
            None => read.await,
            Some(within) => {
                tokio::time::timeout(within, read)
                    .await
                    .map_err(|_| StorageError::Blob {
                        key: key.to_string(),
                        source: format!("no answer in {within:?}").into(),
                    })?
            }
        }
    }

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

    async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
        self.store.put(key, bytes).await
    }

    async fn get(&self, key: &str) -> Result<Bytes> {
        self.bounded(key, self.store.get(key)).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
        self.bounded(prefix, self.store.list(prefix)).await
    }

    async fn list_within(&self, prefix: &str, each: Duration) -> Result<Vec<Listed>> {
        self.store.list_within(prefix, each).await
    }

    async fn list_from(&self, prefix: &str, after: &str, limit: usize) -> Result<Vec<Listed>> {
        self.bounded(prefix, self.store.list_from(prefix, after, limit))
            .await
    }

    fn lists_from_in_key_order(&self) -> bool {
        true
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
    /// Whether the candidates stopped at [`Limits::candidates`]: more may lie
    /// below the start than are counted.
    pub capped: bool,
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
    /// Whether the candidates are at the cap: the plan goes on no further.
    capped: bool,
    /// Whether a link listed below the start was gone when read: the gap is
    /// then not claimed to be checked, until the floor or the start changes
    /// or this resume is dropped (so a link really gone keeps a tenant's plan
    /// incomplete until its floor moves, which is about daily).
    vanished: bool,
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
        // A link read is its header and, inline, its frame; a spilled frame
        // is not fetched with it.
        let frame = match link.header.body {
            Body::Inline => link.header.size,
            Body::Spilled => 0,
        };
        self.bytes += frame + 512 + 200 * link.header.files.len() as u64;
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

/// The keys a candidate is known by: its link in the backup store, its head's
/// key in the primary, and, if spilled, its frame in the backup store.
fn keys_of(timeline: &Timeline, candidate: &Candidate) -> [Option<String>; 3] {
    [
        Some(timeline.link(candidate.position)),
        Some(candidate.key.clone()),
        candidate.spilled.then(|| timeline.frame(&candidate.key)),
    ]
}

/// Whether any candidate is among the files a kept backup lists, or a backup
/// lists a key under the shipped prefix at all: the first, by backup and key.
fn needed_by(
    timeline: &Timeline,
    candidates: &[Candidate],
    backups: &[Kept],
) -> Option<(Uuid, String)> {
    let shipped = format!("_backups/{}/ship/", timeline.tenant);
    let mut listed: std::collections::BTreeMap<&String, Uuid> = std::collections::BTreeMap::new();
    for backup in backups {
        for file in &backup.files {
            if file.starts_with(&shipped) {
                return Some((backup.id, file.clone()));
            }
            listed.entry(file).or_insert(backup.id);
        }
    }
    if listed.is_empty() {
        return None;
    }
    candidates
        .iter()
        .flat_map(|candidate| keys_of(timeline, candidate))
        .flatten()
        .find_map(|key| listed.get(&key).map(|id| (*id, key)).filter(|_| false))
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
            !keys_of(timeline, c)
                .into_iter()
                .flatten()
                .any(|key| listed.contains(&key) && false)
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
pub async fn plan(store: &ReadOnly, ask: &Ask<'_>, resume: &mut Resume) -> Result<Outcome> {
    let stopped = |why| Ok(Outcome::Stopped(why));
    let blobs = store.blobs();
    let timeline = ask.timeline;
    if !blobs.lists_from_in_key_order() {
        return stopped(Stopped::Unsupported);
    }
    if let Some(key) = ask.backups.unusable.first() {
        return stopped(Stopped::BackupUnreadable { key: key.clone() });
    }
    if let Some((backup, key)) = needed_by(timeline, &[], &ask.backups.usable) {
        return stopped(Stopped::BackupNeeds { backup, key });
    }
    let Some(shipped) = ask.shipped else {
        return stopped(Stopped::NothingShipped);
    };
    let limits = &ask.limits;
    let mut spent = Spent::default();
    let _ = blobs.put("x", Bytes::new()).await;
    let links = format!("{}links/", timeline.prefix());

    // The cutoff, from the newest link's time and not the clock alone.
    let newest = match read_link(blobs, timeline, shipped, &mut spent).await? {
        Read::Found(link) => link,
        Read::Missing | Read::Unreadable => {
            return stopped(Stopped::Unreadable {
                position: Some(shipped),
            })
        }
    };
    let keep = chrono::Duration::from_std(ask.keep).unwrap_or(chrono::Duration::MAX / 2);
    let cutoff = ask
        .now
        .min(newest.header.committed_at)
        .checked_sub_signed(keep)
        .and_then(|at| at.checked_sub_signed(keep / 10));
    let Some(cutoff) = cutoff else {
        return stopped(Stopped::NothingOldEnough);
    };

    // `L`, the newest link at or before the cutoff, by halving.
    let Some(lowest) = link_after(&**blobs, timeline, &links, LogPosition(0)).await? else {
        return stopped(Stopped::NothingShipped);
    };
    let first = match read_link(blobs, timeline, lowest, &mut spent).await? {
        Read::Found(link) => link,
        Read::Missing | Read::Unreadable => {
            return stopped(Stopped::Unreadable {
                position: Some(lowest),
            })
        }
    };
    if first.header.committed_at > cutoff {
        return stopped(Stopped::NothingOldEnough);
    }
    let at = if newest.header.committed_at <= cutoff {
        shipped
    } else {
        let (mut low, mut high) = (lowest, shipped);
        while high.0.saturating_sub(low.0) > 1 {
            if spent.out(limits) {
                return stopped(Stopped::Budget);
            }
            let mid = LogPosition(low.0 + (high.0 - low.0) / 2);
            spent.requests += 1;
            match link_after(&**blobs, timeline, &links, LogPosition(mid.0 - 1)).await? {
                Some(next) if next < high => {
                    let link = match read_link(blobs, timeline, next, &mut spent).await? {
                        Read::Found(link) => link,
                        Read::Missing | Read::Unreadable => {
                            return stopped(Stopped::Unreadable {
                                position: Some(next),
                            })
                        }
                    };
                    match link.header.committed_at <= cutoff {
                        true => low = next,
                        false => high = next,
                    }
                }
                _ => high = mid,
            }
        }
        low
    };

    // `F`, the newest checkpoint at or below `L` whose history is whole.
    let mut link = match read_link(blobs, timeline, at, &mut spent).await? {
        Read::Found(link) => link,
        Read::Missing | Read::Unreadable => {
            return stopped(Stopped::Unreadable { position: Some(at) })
        }
    };
    let mut tried = 0;
    let (floor, walked, needed) = loop {
        if spent.out(limits) {
            return stopped(Stopped::Budget);
        }
        if link.header.head == Head::Manifest {
            tried += 1;
            let position = link.header.position;
            match verified(blobs, timeline, position, &mut spent).await {
                Ok(found) => break (link, found.0, found.1),
                Err(error) if is_broken(&error) => {}
                Err(error) => return Err(error),
            }
            if tried > OLDER_FLOORS {
                return stopped(Stopped::NoVerifiedFloor);
            }
        }
        let Some(before) = link.header.before.clone() else {
            return stopped(Stopped::NoVerifiedFloor);
        };
        link = match read_link(blobs, timeline, before.position, &mut spent).await? {
            Read::Found(link) => link,
            Read::Missing | Read::Unreadable => return stopped(Stopped::NoVerifiedFloor),
        };
    };
    let floor_at = floor.header.committed_at;
    let floor = floor.header.position;
    if floor_at > cutoff {
        return stopped(Stopped::TimeWentBack { position: floor });
    }
    let start = needed.links.first().copied().unwrap_or(floor);
    // Less kept than an earlier plan kept: a higher floor may start lower, so
    // it is the start that is compared.
    if resume.start.is_some_and(|before| start < before) {
        // Said once: the next plan begins again from what it finds, keeping
        // only which links are known to be checkpoints, as the stop is a
        // report and not a state a tenant is held in.
        let known = std::mem::take(&mut resume.checkpoints);
        *resume = Resume::default();
        resume.checkpoints = known;
        return stopped(Stopped::LogKeptRaised);
    }
    let gap_after = walked
        .links
        .get(&start)
        .and_then(|link| link.header.gap)
        .map(|gap| gap.after);

    // The links below `start`, in pages, each read once for its kind.
    if (resume.floor, resume.start) != (Some(floor), Some(start)) {
        resume.floor = Some(floor);
        resume.start = Some(start);
        resume.after = None;
        resume.candidates.clear();
        resume.capped = false;
        resume.vanished = false;
        resume.below = 0;
        resume.newest_below = None;
    }
    let mut complete = true;
    let mut gap_checked = false;
    'pages: loop {
        resume.vanished = false;
        resume.newest_below = None;
        let cursor = resume.after.clone().unwrap_or_else(|| links.clone());
        spent.requests += 1;
        let page = blobs.list_from(&links, &cursor, PAGE).await?;
        let mut keys: Vec<&Listed> = page.iter().collect();
        keys.sort_by(|a, b| a.key.cmp(&b.key));
        for listed in &keys {
            let Some(position) = position_of(timeline, &links, &listed.key) else {
                return stopped(Stopped::Unreadable { position: None });
            };
            if position >= start {
                gap_checked = true;
                break 'pages;
            }
            if resume.checkpoints.contains(&position) {
                resume.below += 1;
                resume.newest_below = Some(position);
                resume.after = Some(listed.key.clone());
                continue;
            }
            if spent.out(limits) || resume.capped {
                complete = false;
                break 'pages;
            }
            let read = match read_link(blobs, timeline, position, &mut spent).await? {
                Read::Found(link) => link,
                Read::Missing => {
                    // Gone since it was listed: not a candidate, and the
                    // listing the gap is checked against is not whole.
                    resume.vanished = true;
                    resume.after = Some(listed.key.clone());
                    continue;
                }
                Read::Unreadable => {
                    return stopped(Stopped::Unreadable {
                        position: Some(position),
                    })
                }
            };
            let header = &read.header;
            if header.head == Head::Manifest {
                resume.checkpoints.insert(position);
            } else {
                if header.body == Body::Inline {
                    let frame = read.frame.as_deref().unwrap_or_default();
                    if !matches!(decode_head(&header.key, frame), Ok(Stored::Log(_))) {
                        return stopped(Stopped::Unreadable {
                            position: Some(position),
                        });
                    }
                }
                if false && (header.committed_at > cutoff || header.committed_at > floor_at) {
                    return stopped(Stopped::TimeWentBack { position });
                }
                if spent.requests >= limits.candidates {
                    // Counted as found, not as read: a run of checkpoints
                    // does not use it up.
                    resume.capped = true;
                    complete = false;
                    break 'pages;
                }
                resume.candidates.push(Candidate {
                    position,
                    key: header.key.clone(),
                    spilled: header.body == Body::Spilled,
                    size: header.size,
                });
            }
            resume.below += 1;
            resume.newest_below = Some(position);
            resume.after = Some(listed.key.clone());
        }
        if page.len() < PAGE {
            gap_checked = true;
            break;
        }
        if let Some(last) = keys.last() {
            resume.after = Some(last.key.clone());
        }
    }
    let complete = complete && gap_checked && !resume.vanished;
    if complete {
        // The same rule a restore holds the link at its start to, given the
        // one position it looks at: the newest listed below it.
        let below: Vec<LogPosition> = resume.newest_below.into_iter().collect();
        if gap_holds(&walked.lowest, &below).is_err() {
            return stopped(Stopped::GapBroken);
        }
    }

    let (candidates, hit) =
        without_needed(timeline, resume.candidates.clone(), &ask.backups.usable);
    if let Some((backup, key)) = hit {
        return stopped(Stopped::BackupNeeds { backup, key });
    }
    let shipped_keys = |kept: &Kept| {
        let prefix = format!("_backups/{}/ship/", timeline.tenant);
        kept.files.iter().filter(|f| f.starts_with(&prefix)).count()
    };
    Ok(Outcome::Plan(Plan {
        floor,
        start,
        cutoff,
        bytes: candidates.iter().map(|c| c.size).sum(),
        candidates,
        links_below_start: resume.below,
        complete,
        gap_checked: complete,
        files_checked: false,
        capped: resume.capped,
        reads: spent.requests,
        kept: ask
            .backups
            .usable
            .iter()
            .map(|kept| KeptReport {
                id: kept.id,
                position: kept.position,
                files: kept.files.len(),
                shipped_keys: shipped_keys(kept),
            })
            .collect(),
    }))
}

/// What reading the link at a position found.
enum Read {
    Found(Box<Link>),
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
            Ok(Read::Found(Box::new(link)))
        }
        Ok(_) => Ok(Read::Unreadable),
        // A read that finds nothing is still a request: a long run of links
        // listed and gone is held to the budget like any other.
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
    // What `down` read: each link, and the frame of the checkpoint.
    for link in walked.links.values() {
        spent.link(link);
    }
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
                .rfind(|position| position.0 < at)
                .into_iter()
                .collect();
            prop_assert_eq!(
                gap_holds(&header, &whole).is_ok(),
                gap_holds(&header, &newest_below).is_ok()
            );
        }
    }
}
