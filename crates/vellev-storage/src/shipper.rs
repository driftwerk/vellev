//! Continuous backup's shipper (DW-668): what has been committed to a
//! partition, shipped to the backup store a batch at a time, from the rows
//! of `vellev.commits`, never from a listing.
//!
//! A batch, for the partition's incarnation:
//!
//! 1. reads the partition's shipping afresh (amendment 1, A8), and ships
//!    nothing unless it is of that incarnation, has a base, and has not
//!    stalled: so a stale shipper, of a run since re-based or of an
//!    incarnation since removed, stops;
//! 2. on the first batch of a run this shipper ships (its start, a
//!    re-base, or a handover to it), asks the backup store in one request
//!    whether it holds a link past the committed position, and stalls the
//!    run naming T8 if it does (bootstrap note C). It is once a run for
//!    each shipper: the node keeps one for each partition it holds, and
//!    makes a new one on a handover or a restart, which checks again; a
//!    check that fails for the store or the coordinator is made again on
//!    the next batch. The shipper never lists the store;
//! 3. takes the commits after what the run has shipped (or from its base)
//!    in order, positions skipping where they do (a restore commits past
//!    the current position), read in one step with the run and only if it
//!    has shipped no further than the batch read and is of the same base
//!    (`Coordinator::commits_to_ship`): rows a stale shipper reads after
//!    what it saw may since be forgotten, below the floor of a run that
//!    has shipped past them, and over the gap it would link a checkpoint
//!    on a commit that is not the one before it;
//! 4. ships each as a link: its frame read from the primary under the
//!    row's head, checked by its CRC and decoded to the row's position
//!    (and, for a log, made on the row before), its header made from the
//!    row (its time, by the database's clock) and the key (its
//!    generation); a checkpoint's files first, each copied to the backup
//!    store and summed on the way, and only then its link (I3);
//! 5. creates each link once (`put_new`): a link already there of the same
//!    commit, every field but `body` equal, is shipped; at the run's own
//!    base, one that differs only in `before`, its own `None`, is too
//!    (bootstrap note C); anything else is a fork, and stalls the run
//!    naming the fields that differ;
//! 6. notes the watermark at the last position it shipped, and raises the
//!    cap the partition's cleans are held to, to it (DW-668 PR 6), so
//!    that what is shipped is cleaned.
//!
//! A frame too large to go inline, with its link's header, is spilled
//! (amendment 1, A2): put first under `frames/{key}` beside the links, and
//! only then linked, the link carrying no frame. A log is spilled as it
//! comes from the primary, a part at a time and never held whole, in one
//! pass that sums it, checks its CRC and reads its start for its position
//! and `prev` (A3); the upload is given up, and the run stalls, unless all
//! of them hold. A checkpoint, read whole for its files, is spilled from
//! what is held of it. A link whose header alone is larger than the store
//! creates stalls the run.
//!
//! Every other failure of the stores or the coordinator ends the
//! batch, after noting what it shipped, and is the caller's: the node's
//! scheduler (review 6.2 item 7) decides when to try again, when to
//! alarm, and whether a failure that persists stalls the run. The core
//! only retries by being called again.

use std::fmt;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::StreamExt;
use sha2::{Digest, Sha256};

use crate::blobs::{Blobs, Created, Layout};
use crate::breaks::{self, Break};
use crate::coordinator::{
    ClusterId, Coordinator, CoordinatorError, Incarnation, Lineage, LogPosition, PartitionKey,
    RestorePoint, ShipBase,
};
use crate::format::{decode_head, Framed, Head as Stored, Kind, Manifest};
use crate::link::{self, Before, Body, Gap, Head, Header, Needed, Sum, Timeline, Unlinkable};
use crate::prefix::{Found, Prefix};
use crate::restore_shipped::{link_at, positions};
use crate::{Result, StorageError};

/// How many times the backup store is asked what is past the committed
/// position while links keep being made up to it as it is read.
const PAST_TRIES: usize = 3;

/// How many times a link the store said was there, and was not when read
/// back, is created again: another create of it was under way and failed.
const CREATE_TRIES: usize = 3;

/// Why a run of shipping stopped: none passes by being asked again. Each
/// is written as the run's stall, for an operator, but for the node's own
/// verdicts ([`Stall::is_local`]: `NotCreated`, `NotListed`,
/// `NewerVersion`), which stop
/// this node shipping the run and leave the run for another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stall {
    /// A link at `position` is of another commit than this one: the
    /// header fields named differ.
    Fork {
        position: LogPosition,
        fields: Vec<&'static str>,
    },
    /// No commit row is at the run's base, where a run's first link is.
    BaseRowMissing { position: LogPosition },
    /// The link at `position` cannot be created in this node's backup
    /// store: a verdict of the node's own ([`Self::is_local`]).
    NotCreated { position: LogPosition, why: String },
    /// A committed head, or a file a checkpoint lists, is not in the
    /// primary. The run's stall, not the node's: a cache of the primary
    /// reads through to the store when it has no copy of its own, so this
    /// is the store's answer, and a file lost to every node is seen as
    /// such. (A node with a copy cached of a file a clean took ships it
    /// where one without stalls; the clean floor of PR 6 ends that.)
    PrimaryMissing { key: String },
    /// A committed head's frame, or a link, does not hold together.
    Corrupt { key: String, why: String },
    /// The row at `position` names no head of this partition laid out as
    /// one, or its frame is of another position or made on another head.
    NotTheRowsHead { position: LogPosition },
    /// The commit at `position` was made before the one before it, by the
    /// database's clock (review R9).
    TimeWentBack { position: LogPosition },
    /// The link of what the run has shipped up to is not in the backup
    /// store.
    LinkMissing { position: LogPosition },
    /// `key`, a head or a link, is of a format version past any this
    /// release reads: a verdict of the node's own ([`Self::is_local`]),
    /// as a newer node can read it.
    NewerVersion {
        key: String,
        found: u16,
        supported: u16,
    },
    /// The backup store holds `key`, past the position committed: the
    /// coordinator may have been put back to an older state of its own
    /// (threat T8), and what it now commits would fork what was shipped.
    StoreAhead { key: String, committed: LogPosition },
    /// This node's backup store cannot say in one request whether anything
    /// is past the position committed: a verdict of the node's own
    /// ([`Self::is_local`]).
    NotListed { why: String },
    /// The commit at `position` is inside a break: a position the
    /// database's history and what was shipped are not one at (DW-1139),
    /// so no restore would answer for its link. A run of a database
    /// restored once more. Starting shipping again takes it past.
    InBreak {
        position: LogPosition,
        after: LogPosition,
        before: LogPosition,
    },
    /// The link of the commit the run says it has shipped last, at
    /// `position`, is not of a commit this database has (DW-1350): a
    /// checkpoint is not linked on it. The database was restored to an
    /// earlier time and written on from there while a shipper noted what it
    /// shipped of the history lost; or, where [`Lost::NoCommit`], its row
    /// was forgotten by a node of a release before the row was kept.
    LostHistory { position: LogPosition, lost: Lost },
}

/// How a shipped commit is not of the database's history: see
/// [`Stall::LostHistory`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lost {
    /// The database has a commit at the position, of another head than the
    /// link's: another history.
    OtherHead,
    /// The database has no commit at the position: its history was restored
    /// past it, or its row was forgotten by a node of an earlier release.
    NoCommit,
}

/// Every [`Stall::reason`], in the order [`stalls_taken`] counts them.
pub const STALL_REASONS: [&str; 13] = [
    "fork",
    "base_row_missing",
    "not_created",
    "primary_missing",
    "corrupt",
    "not_the_rows_head",
    "time_went_back",
    "link_missing",
    "newer_version",
    "store_ahead",
    "not_listed",
    "in_break",
    "lost_history",
];

static STALLS: [std::sync::atomic::AtomicU64; STALL_REASONS.len()] =
    [const { std::sync::atomic::AtomicU64::new(0) }; STALL_REASONS.len()];

/// How many stalls the shippers of this process have taken, by
/// [`Stall::reason`], in the order of [`STALL_REASONS`].
pub fn stalls_taken() -> [u64; STALL_REASONS.len()] {
    std::array::from_fn(|at| STALLS[at].load(std::sync::atomic::Ordering::Relaxed))
}

impl Stall {
    /// What kind of stall this is, as a label.
    pub fn reason(&self) -> &'static str {
        STALL_REASONS[match self {
            Stall::Fork { .. } => 0,
            Stall::BaseRowMissing { .. } => 1,
            Stall::NotCreated { .. } => 2,
            Stall::PrimaryMissing { .. } => 3,
            Stall::Corrupt { .. } => 4,
            Stall::NotTheRowsHead { .. } => 5,
            Stall::TimeWentBack { .. } => 6,
            Stall::LinkMissing { .. } => 7,
            Stall::NewerVersion { .. } => 8,
            Stall::StoreAhead { .. } => 9,
            Stall::NotListed { .. } => 10,
            Stall::InBreak { .. } => 11,
            Stall::LostHistory { .. } => 12,
        }]
    }

    fn counted(&self) {
        let at = STALL_REASONS
            .iter()
            .position(|reason| *reason == self.reason())
            .expect("every reason is listed");
        STALLS[at].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether this is a verdict of the node's own, on its own backup
    /// store or how it is set up, and not on what the run holds: the
    /// largest file its store creates, which follows its part size, or
    /// whether its store lists from a key. Another node, set up otherwise,
    /// may ship the run, so such a verdict is never written as the run's
    /// stall (bootstrap note, section M): the batch says
    /// [`Batch::Stopped`], and the node stops shipping the run itself.
    pub fn is_local(&self) -> bool {
        matches!(
            self,
            Stall::NotCreated { .. } | Stall::NotListed { .. } | Stall::NewerVersion { .. }
        )
    }
}

/// A run as [`Shipper::ship_batch`] checked it on its first batch.
#[derive(Debug)]
struct RunChecked {
    run: (Incarnation, LogPosition),
    breaks: Arc<[Break]>,
}

/// What a checkpoint's row comes to as a base.
enum Checked {
    /// Its file is not in the primary store.
    Gone,
    /// Its restore starts below what the run keeps rows for.
    Below,
    Base(ShipBase),
}

/// How [`Stall::Fork`] and [`Stall::StoreAhead`] begin, as the coordinator
/// holds them.
const FORK: &str = "fork: the link at position ";
const STORE_AHEAD: &str = "T8: ";

/// How [`Stall::InBreak`] begins, as the coordinator holds it.
const IN_BREAK: &str = "break: ";

/// How [`Stall::LostHistory`] begins, as the coordinator holds it: of
/// [`Lost::OtherHead`], and of [`Lost::NoCommit`].
const LOST_HEAD: &str = "lost: the link at position ";
const LOST_NONE: &str = "lost: no commit at position ";

/// Where a run's history parted from the database's: see
/// [`Shipper::parting`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Parting {
    /// The last position both share.
    pub shared: LogPosition,
    /// The newest position any link is of.
    pub newest: LogPosition,
}

/// What [`Stall::PrimaryMissing`] says after the key.
const PRIMARY_MISSING: &str = " is committed and not in the primary store";

impl fmt::Display for Stall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Stall::Fork { position, fields } => write!(
                f,
                "{FORK}{} is of another commit, differing in {}",
                position.0,
                fields.join(", ")
            ),
            Stall::BaseRowMissing { position } => write!(
                f,
                "no commit row is at the run's base, position {}",
                position.0
            ),
            Stall::NotCreated { position, why } => write!(
                f,
                "the link at position {} cannot be created in the backup store: {why}",
                position.0
            ),
            Stall::PrimaryMissing { key } => write!(f, "{key}{PRIMARY_MISSING}"),
            Stall::InBreak {
                position,
                after,
                before,
            } => write!(
                f,
                "{IN_BREAK}the commit at position {} is between positions {} and {}, where the \
                 database's history and what was shipped are not one: start shipping again",
                position.0, after.0, before.0
            ),
            Stall::LostHistory {
                position,
                lost: Lost::OtherHead,
            } => write!(
                f,
                "{LOST_HEAD}{}, which the run says is shipped, is of another commit than this \
                 database's there: the database was restored to an earlier time and written on \
                 from there. A checkpoint is not linked on it. Start shipping again; that is \
                 refused as trimmed where the commit rows at which the histories parted are \
                 forgotten",
                position.0
            ),
            Stall::LostHistory {
                position,
                lost: Lost::NoCommit,
            } => write!(
                f,
                "{LOST_NONE}{}, which the run says is shipped: this database has none, its \
                 history restored past it, or its row was forgotten by a node of a release that \
                 kept rows only from the commit after what was shipped. A checkpoint is not \
                 linked on it. Start shipping again; that is refused as trimmed where the \
                 commit rows at which the histories parted are forgotten, as they are for a \
                 run the earlier release trimmed",
                position.0
            ),
            Stall::Corrupt { key, why } => write!(f, "{key} is corrupt: {why}"),
            Stall::NotTheRowsHead { position } => write!(
                f,
                "the commit at position {} names no head of it made on the commit before",
                position.0
            ),
            Stall::TimeWentBack { position } => write!(
                f,
                "the commit at position {} was made before the commit before it",
                position.0
            ),
            Stall::StoreAhead { key, committed } => write!(
                f,
                "{STORE_AHEAD}the backup store holds {key}, past the committed position {}: \
                 the coordinator may have been restored to an older state of its own",
                committed.0
            ),
            Stall::NotListed { why } => write!(
                f,
                "the backup store cannot say what is past the committed position: {why}"
            ),
            Stall::NewerVersion {
                key,
                found,
                supported,
            } => write!(
                f,
                "{key} is of version {found}; this release reads {supported} at most"
            ),
            Stall::LinkMissing { position } => write!(
                f,
                "the link at position {}, shipped, is not in the backup store",
                position.0
            ),
        }
    }
}

/// Why a batch shipped nothing without trying.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Idle {
    /// No base is recorded: shipping has not begun.
    NotShipping,
    /// The partition is of another incarnation now.
    OtherIncarnation,
    /// The run has stalled, for this reason.
    Stalled(String),
}

/// What a batch did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Batch {
    /// Shipped nothing, without trying.
    Idle(Idle),
    /// Shipped up to `through`, if anything, and stalled the run if it
    /// says why.
    Shipped {
        through: Option<LogPosition>,
        stalled: Option<Stall>,
    },
    /// Shipped up to `through`, if anything, and found it cannot ship on,
    /// for a reason of its own node's: its backup store or how it is set
    /// up ([`Stall::is_local`]). The run is not stalled, as another node
    /// may ship it: this node stops shipping it, raises an alarm and says
    /// so in its status, until it is set up otherwise.
    Stopped {
        through: Option<LogPosition>,
        why: Stall,
    },
}

/// What beginning shipping a partition came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Begin {
    /// Nothing was done, and why.
    Idle(Idle),
    /// A base was already recorded: ship from it.
    Already(ShipBase),
    /// The base now recorded, held and chosen by this call.
    Based(ShipBase),
    /// No checkpoint can start a run: the rows are held, and the tenant
    /// is to be flushed once, by whoever holds it, and shipping begun
    /// again.
    NeedsFlush,
}

/// How many times beginning is tried again when the coordinator says what
/// it named is stale.
const BEGIN_TRIES: usize = 3;

/// How many commit rows are read at a time to find the checkpoints.
const BEGIN_ROWS: usize = 1_000;

/// The position a run based on `manifest` starts at: the first log it
/// replays, or itself if it replays none.
pub fn replay_start(manifest: &Manifest) -> LogPosition {
    match manifest.replay.is_empty() {
        true => manifest.position,
        false => LogPosition(manifest.replay_after.0.saturating_add(1)),
    }
}

/// Whether `manifest`'s replay is where a restore from it expects it: the
/// logs it names are the ones just after `replay_after`, up to just before
/// itself (see `chain::needed`).
pub fn replay_in_place(manifest: &Manifest) -> bool {
    manifest.replay.is_empty()
        || (manifest.replay_after.0)
            .checked_add(manifest.replay.len() as u64)
            .and_then(|last| last.checked_add(1))
            == Some(manifest.position.0)
}

/// Ships one partition's history to the backup store.
#[derive(Debug, Clone)]
pub struct Shipper {
    primary: Arc<dyn Blobs>,
    backup: Arc<dyn Blobs>,
    coordinator: Arc<dyn Coordinator>,
    key: PartitionKey,
    lineage: Lineage,
    cluster: ClusterId,
    /// The run whose backup store this shipper has found nothing past the
    /// committed position in, by its incarnation and base, and the breaks
    /// its timeline had then. A step puts its break before it bases the
    /// run anew, which is checked anew. A node that keeps running through a
    /// database restore back to the same base keeps its old list until it
    /// exits.
    checked: Arc<Mutex<Option<RunChecked>>>,
    /// The checkpoint files this shipper has copied, by where they are in
    /// the backup store, with the size and sum they were copied with: a
    /// checkpoint lists every segment there is, and a file is immutable
    /// under its key, so each is copied once and not at every checkpoint
    /// after (DW-692). Only the files of the newest checkpoint shipped are
    /// kept, a merged-away file being in no later one. A new shipper, from
    /// a restart or a handover, copies each once more. A copy is not
    /// looked for again, so the backup store's pruning must stay below the
    /// files of the newest checkpoint shipped.
    copied: Arc<Mutex<std::collections::HashMap<String, Needed>>>,
    /// The most a link with its frame inline may be: see
    /// [`Self::inlining_at_most`].
    inline_most: usize,
}

/// The position of the least link of `timeline` after `after`, if any, as
/// `backup` lists from there: a file that is not a link's key is passed over.
/// A store that lists in key order is read a page at a time from the last
/// key; one that does not, in one request for all after `after`, whose least
/// is taken. The shipper's lookup of what is past a position, as a function
/// so that whoever else must find the links of a timeline (a prune, DW-668)
/// finds them by the same rule.
pub(crate) async fn link_after(
    backup: &dyn Blobs,
    timeline: &Timeline,
    links: &str,
    after: LogPosition,
) -> Result<Option<LogPosition>> {
    const PAGE: usize = 16;
    let ordered = backup.lists_from_in_key_order();
    let limit = if ordered { PAGE } else { usize::MAX };
    let mut cursor = timeline.link(after);
    loop {
        let listed = backup.list_from(links, &cursor, limit).await?;
        let least = listed
            .iter()
            .filter_map(|file| {
                let position = file
                    .key
                    .strip_prefix(links)
                    .and_then(|name| name.strip_suffix(".link"))
                    .filter(|digits| {
                        digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit())
                    })
                    .and_then(|digits| digits.parse().ok())
                    .map(LogPosition)?;
                (timeline.link(position) == file.key).then_some(position)
            })
            .min();
        if least.is_some() {
            return Ok(least);
        }
        match listed.last() {
            Some(last) if ordered && listed.len() == PAGE => cursor = last.key.clone(),
            _ => return Ok(None),
        }
    }
}

impl Shipper {
    /// The shipper of the partition `key`, of the tenant of `lineage`, in
    /// the cluster `cluster`, from `primary` to `backup`.
    pub fn new(
        primary: Arc<dyn Blobs>,
        backup: Arc<dyn Blobs>,
        coordinator: Arc<dyn Coordinator>,
        key: PartitionKey,
        lineage: Lineage,
        cluster: ClusterId,
    ) -> Self {
        Self {
            primary,
            backup,
            coordinator,
            key,
            lineage,
            cluster,
            checked: Arc::new(Mutex::new(None)),
            copied: Arc::new(Mutex::new(Default::default())),
            inline_most: link::INLINE_MOST,
        }
    }

    /// As this shipper, its links' frames inline up to `bytes` with their
    /// header, and spilled beside them past that. The threshold is at most
    /// [`link::INLINE_MOST`] and what the backup store creates, so this can
    /// only lower the default, never raise it; it is apart from what the
    /// store creates, which bounds a link's header too. Only tests set it
    /// today, to make frames spill in a store that creates far more.
    pub fn inlining_at_most(self, bytes: usize) -> Self {
        Self {
            inline_most: bytes,
            ..self
        }
    }

    /// The timeline of the partition's incarnation `incarnation`.
    pub fn timeline(&self, incarnation: Incarnation) -> Timeline {
        Timeline {
            tenant: self.key.tenant.clone(),
            lineage: self.lineage,
            cluster: self.cluster,
            incarnation,
            partition: self.key.partition,
        }
    }

    /// Begin shipping the partition's incarnation `incarnation`: hold its
    /// rows, then choose and record the base a run ships from (bootstrap
    /// note A, and L). Safe to call again and from several nodes: a base
    /// already recorded is returned, whoever recorded it, and that is the
    /// one to ship from.
    ///
    /// The hold is taken first, at the newest checkpoint found by walking
    /// the committed head in the primary, or at none if there is none. A
    /// base is then the replay start of the newest checkpoint at or above
    /// the hold's floor whose manifest is there: one whose manifest is
    /// missing is skipped for the one before (a clean deleted it); any
    /// other failure to read one ends the attempt, with no base recorded.
    /// With no checkpoint to base on, [`Begin::NeedsFlush`]: the holder
    /// flushes once, and begins again.
    pub async fn begin(&self, incarnation: Incarnation) -> Result<Begin> {
        let mut refused = None;
        for _ in 0..BEGIN_TRIES {
            let shipping = self.coordinator.shipping(&self.key).await?;
            if shipping.incarnation != incarnation {
                return Ok(Begin::Idle(Idle::OtherIncarnation));
            }
            if let Some(base) = shipping.base {
                return Ok(Begin::Already(base));
            }
            let (floor, cap) = match shipping.hold_from.zip(shipping.cap) {
                Some(held) => held,
                None => {
                    let cap = self.newest_checkpoint(incarnation).await?;
                    let cap = cap.unwrap_or(LogPosition(0));
                    match self
                        .coordinator
                        .hold_for_shipping(&self.key, incarnation, cap)
                        .await
                    {
                        Ok(held) => match held.hold_from.zip(held.cap) {
                            Some(held) => held,
                            None => continue,
                        },
                        Err(error @ CoordinatorError::StaleShipping { .. }) => {
                            refused = Some(error);
                            continue;
                        }
                        Err(CoordinatorError::OtherIncarnation { .. }) => {
                            return Ok(Begin::Idle(Idle::OtherIncarnation))
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
            };
            let Some(base) = self.choose_base(incarnation, floor, cap).await? else {
                return Ok(Begin::NeedsFlush);
            };
            // Another node may have based the run while this one chose: a base
            // is raised only when the run's rows can no longer be shipped, not
            // to a newer checkpoint, which would start the run over.
            if let Some(base) = self.coordinator.shipping(&self.key).await?.base {
                return Ok(Begin::Already(base));
            }
            match self
                .coordinator
                .record_base(&self.key, incarnation, &base)
                .await
            {
                Ok(recorded) => return Ok(Begin::Based(recorded.base.unwrap_or(base))),
                Err(error @ CoordinatorError::StaleShipping { .. }) => refused = Some(error),
                Err(CoordinatorError::OtherIncarnation { .. }) => {
                    return Ok(Begin::Idle(Idle::OtherIncarnation))
                }
                Err(error) => return Err(error.into()),
            }
        }
        Err(refused.map(StorageError::from).unwrap_or_else(|| {
            StorageError::corrupt(&self.key.to_string(), "shipping was not begun")
        }))
    }

    /// Start the run over at `checkpoint`, a restore's own checkpoint, if
    /// it is above the run's base: for a partition put back from the
    /// shipped log or a backup after its primary files were lost (DW-668).
    /// The commits between what the run shipped and the checkpoint were
    /// committed and are lost, their files with the store, so they are not
    /// shipped: the run's base is the checkpoint the restore made, and the
    /// first link of the run declares the positions between the last link
    /// shipped and it as committed and lost (link version 2). A restore
    /// walks back from a base and no further, and nothing is restored
    /// across the gap.
    ///
    /// The base is `checkpoint` itself, and no newer one, however many
    /// commits and checkpoints have come since: the commits after it are
    /// in the primary and are shipped. With no base yet this is
    /// [`Self::begin`]. Safe to call again: a base at or above
    /// `checkpoint` is returned as it is.
    pub async fn rebase(&self, incarnation: Incarnation, checkpoint: LogPosition) -> Result<Begin> {
        let shipping = self.coordinator.shipping(&self.key).await?;
        if shipping.incarnation != incarnation {
            return Ok(Begin::Idle(Idle::OtherIncarnation));
        }
        let Some(current) = shipping.base.clone() else {
            return self.begin(incarnation).await;
        };
        if checkpoint <= current.checkpoint_at {
            return Ok(Begin::Already(current));
        }
        let Some(floor) = shipping.hold_from else {
            return Ok(Begin::Already(current));
        };
        let Some(base) = self.base_at(incarnation, floor, checkpoint).await? else {
            return Ok(Begin::Already(current));
        };
        if base.position <= current.position {
            return Ok(Begin::Already(current));
        }
        match self
            .coordinator
            .record_base(&self.key, incarnation, &base)
            .await
        {
            Ok(recorded) => Ok(Begin::Based(recorded.base.unwrap_or(base))),
            Err(CoordinatorError::OtherIncarnation { .. }) => {
                Ok(Begin::Idle(Idle::OtherIncarnation))
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Where the run stalled as `why` says, at the committed position
    /// `committed`, parted from the database's history (DW-1139): none, and
    /// why, where the stall is not of a database restored, or it cannot be
    /// told where the two parted.
    ///
    /// `shipped` is what the run has shipped, as the database has it. Its
    /// links up to there are of the database's own history, and
    /// `forget_history` keeps rows from it up (its own row too, DW-1350,
    /// but a node of an earlier release kept them only from the one after):
    /// where the walk down finds the rows trimmed, `shipped` is shared, if
    /// a link is there, no row is kept at or below it, and the database's
    /// history is built on the commit the link is of ([`Self::built_on`]).
    pub async fn parting(
        &self,
        incarnation: Incarnation,
        committed: LogPosition,
        shipped: Option<LogPosition>,
        why: &str,
    ) -> Result<std::result::Result<Parting, String>> {
        let timeline = self.timeline(incarnation);
        // The position of a commit shipped that is not the database's: not
        // the last both share, whatever a walk down finds there.
        let mut lost_at = None;
        let row_at = |position: LogPosition| async move {
            let before = LogPosition(position.0.saturating_sub(1));
            let rows = self
                .coordinator
                .commits_after(&self.key, incarnation, before, 1)
                .await?;
            Ok::<_, StorageError>(rows.into_iter().next())
        };
        if let Some(rest) = why.strip_prefix(FORK) {
            let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
            let Ok(position) = digits.parse().map(LogPosition) else {
                return Ok(Err(format!("the stall names no position: {why}")));
            };
            // The same head under other fields is damage, not two histories.
            let link = link_at(&self.backup, &timeline, position).await?;
            let row = row_at(position)
                .await?
                .filter(|row| row.position == position);
            if row.is_none_or(|row| row.head.0 == link.header.key) {
                return Ok(Err(format!(
                    "the link at position {} and the commit there do not name two heads: \
                     this is damage, not a database restored",
                    position.0
                )));
            }
            if let Some(shipped) = shipped.filter(|shipped| position <= *shipped) {
                return Ok(Err(format!(
                    "the run stalled at position {} though it says position {} is shipped: \
                     it cannot be told where the histories parted",
                    position.0, shipped.0
                )));
            }
        } else if let Some((rest, other)) = why
            .strip_prefix(LOST_HEAD)
            .map(|rest| (rest, true))
            .or_else(|| why.strip_prefix(LOST_NONE).map(|rest| (rest, false)))
        {
            // A shipped position that is not of the database's history: the
            // run says it is shipped, which is what is wrong, so `shipped` is
            // not held against it as it is for a fork. The two heads are
            // shown, as for a fork, or the absence of a commit; and the walk
            // down does not end on it.
            let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
            let Ok(position) = digits.parse().map(LogPosition) else {
                return Ok(Err(format!("the stall names no position: {why}")));
            };
            let link = link_at(&self.backup, &timeline, position).await?;
            let row = row_at(position)
                .await?
                .filter(|row| row.position == position);
            match (other, row) {
                (true, Some(row)) if row.head.0 != link.header.key => {}
                (true, _) => {
                    return Ok(Err(format!(
                        "the link at position {} and the commit there do not name two heads: \
                         this is damage, not a database restored",
                        position.0
                    )))
                }
                (false, None) => {}
                (false, Some(_)) => {
                    return Ok(Err(format!(
                        "the database has a commit at position {}, which the stall says it has \
                         none at: ask again",
                        position.0
                    )))
                }
            }
            lost_at = Some(position);
        } else if !why.starts_with(STORE_AHEAD) && !why.starts_with(IN_BREAK) {
            return Ok(Err(format!(
                "the run stalled for another reason than a database restored: {why}"
            )));
        }
        let links = positions(&self.backup, &timeline).await?;
        let (Some(lowest), Some(newest)) = (links.first().copied(), links.last().copied()) else {
            return Ok(Err("no link is shipped".into()));
        };
        let oldest = row_at(LogPosition(1)).await?.map(|row| row.position);
        // What was shipped, where its row is no longer kept.
        let unrowed = shipped.filter(|at| oldest.is_none_or(|oldest| *at < oldest));
        let by_shipped = unrowed
            .filter(|at| *at <= committed && links.binary_search(at).is_ok())
            .filter(|at| Some(*at) != lost_at);
        let trimmed = || match oldest {
            Some(oldest) => format!(
                "the commit rows needed to tell where the histories parted are trimmed: \
                 the oldest kept is at position {}",
                oldest.0
            ),
            None => "no commit row is kept".into(),
        };
        // Why `shipped` does not say where they parted, its row not kept.
        let unsaid = || match unrowed.filter(|at| links.binary_search(at).is_err()) {
            Some(at) => format!(
                "no link is at position {}, which is said to be shipped",
                at.0
            ),
            None => trimmed(),
        };
        for position in links
            .iter()
            .copied()
            .rev()
            .filter(|at| *at <= committed && Some(*at) != lost_at)
        {
            if oldest.is_none_or(|oldest| position < oldest) {
                let Some(shared) = by_shipped else {
                    return Ok(Err(unsaid()));
                };
                // Read, not only listed, before it is trusted.
                let link = link_at(&self.backup, &timeline, shared).await?;
                let built = self.built_on(incarnation, shared, &link.header.key);
                return Ok(built.await?.map(|()| Parting { shared, newest }));
            }
            let Some(row) = row_at(position).await? else {
                continue;
            };
            if row.position == position
                && link_at(&self.backup, &timeline, position).await?.header.key == row.head.0
            {
                return Ok(Ok(Parting {
                    shared: position,
                    newest,
                }));
            }
        }
        // No row at all, or shipped, its row not kept, and no link of it:
        // nothing below is guessed.
        if oldest.is_none() || (unrowed.is_some() && by_shipped.is_none()) {
            return Ok(Err(unsaid()));
        }
        // `forget_history` may have taken rows since `oldest` was read, a
        // matching one among them: nothing was then found because it is gone.
        if row_at(LogPosition(1)).await?.map(|row| row.position) != oldest {
            return Ok(Err(
                "commit rows were trimmed while they were read: ask again".into(),
            ));
        }
        // What is shipped is of this database's history, so a row should
        // have matched a link at or below it.
        if let Some(shipped) = shipped.filter(|shipped| lowest <= *shipped) {
            return Ok(Err(format!(
                "no commit row names the commit of any link up to position {}, which is said \
                 to be shipped: it cannot be told where the histories parted",
                shipped.0
            )));
        }
        // The database went back to before the first link: none is shared.
        Ok(Ok(Parting {
            shared: LogPosition(0),
            newest,
        }))
    }

    /// Whether the database's history is built on the commit whose head is
    /// `head`, at `position`, a commit whose row is not kept: by the head
    /// committed, if that is the position, else by the `prev` of the log
    /// committed next. `shipped` alone does not say so: it is noted without
    /// asking whether this database has the commit, so a shipper caught by a
    /// database restore may have noted one of the history lost. Why not, if
    /// it is not or cannot be told.
    async fn built_on(
        &self,
        incarnation: Incarnation,
        position: LogPosition,
        head: &str,
    ) -> Result<std::result::Result<(), String>> {
        let refused = |why: &str| {
            Ok(Err(format!(
                "it cannot be told that the commit shipped at position {} is of the database's \
                 history: {why}",
                position.0
            )))
        };
        let other = || {
            Ok(Err(format!(
                "the commit shipped at position {} is not of the database's history",
                position.0
            )))
        };
        let Some(committed) = self.coordinator.committed(&self.key).await? else {
            return refused("nothing is committed");
        };
        if committed.incarnation == incarnation && committed.log_position == position {
            return match committed.manifest {
                Some(at) if at.0 == head => Ok(Ok(())),
                _ => other(),
            };
        }
        let rows = self
            .coordinator
            .commits_after(&self.key, incarnation, position, 1)
            .await?;
        let next = LogPosition(position.0.saturating_add(1));
        let Some(row) = rows.into_iter().next().filter(|row| row.position == next) else {
            return refused("no commit row is kept for the position after it");
        };
        let key = &row.head.0;
        match Layout(&self.key).named_by(key).map(|named| named.kind) {
            Some("log") => {}
            Some("manifest") => {
                return refused(
                    "the commit after it is a checkpoint, which does not name the commit before it",
                )
            }
            _ => return refused("the commit after it names no log"),
        }
        // All of it is read, a part at a time and not held, as it may be
        // large: what its start says is used only once its checksum holds.
        let mut parts = self.primary.parts(key);
        let mut prefix = Prefix::new(key);
        let mut framed = Framed::default();
        while let Some(part) = parts.next().await {
            let part = match part {
                Ok(part) => part,
                Err(StorageError::Missing { .. }) => return refused("the log after it is missing"),
                Err(error) => return Err(error),
            };
            framed.update(&part);
            prefix.feed(&part)?;
        }
        framed.came(key, Kind::Log)?;
        let found = prefix.finish()?;
        if found.position != next {
            return refused("the log after it says it is of another position");
        }
        match found.prev.as_deref() == Some(head) {
            true => Ok(Ok(())),
            false => other(),
        }
    }

    /// The newest position a link of `incarnation`'s timeline is of.
    pub async fn newest_linked(&self, incarnation: Incarnation) -> Result<Option<LogPosition>> {
        let links = positions(&self.backup, &self.timeline(incarnation)).await?;
        Ok(links.last().copied())
    }

    /// The position of the head `why` says is missing from the primary
    /// store, if `why` is the stall of a run that met one
    /// ([`Stall::PrimaryMissing`], as the coordinator holds it as text).
    pub fn missing_head_in(&self, why: &str) -> Option<LogPosition> {
        let key = why.strip_suffix(PRIMARY_MISSING)?;
        // A head, a log or a checkpoint: not a segment, index or vectors
        // file, which are missing for other reasons.
        Layout(&self.key)
            .named_by(key)
            .filter(|named| matches!(named.kind, "log" | "manifest"))
            .map(|named| named.position)
    }

    /// The position of the newest checkpoint at or below the committed
    /// head, found by walking back from the head in the primary, a log at
    /// a time; none if there is none.
    async fn newest_checkpoint(&self, incarnation: Incarnation) -> Result<Option<LogPosition>> {
        let Some(committed) = self.coordinator.committed(&self.key).await? else {
            return Ok(None);
        };
        if committed.incarnation != incarnation {
            return Ok(None);
        }
        let mut cursor = committed.manifest.map(|head| head.0);
        let mut expected = committed.log_position;
        while let Some(key) = cursor {
            match decode_head(&key, &self.primary.get(&key).await?)? {
                Stored::Manifest(manifest) => return Ok(Some(manifest.position)),
                Stored::Log(log) => {
                    if log.position != expected || expected.0 == 0 {
                        return Err(StorageError::corrupt(&key, "not at the position committed"));
                    }
                    expected = LogPosition(expected.0 - 1);
                    cursor = log.prev;
                }
            }
        }
        Ok(None)
    }

    /// The base of the checkpoint the run starts from at `checkpoint`, if
    /// it is a checkpoint the run can start from, as its own row is read.
    async fn base_at(
        &self,
        incarnation: Incarnation,
        floor: LogPosition,
        checkpoint: LogPosition,
    ) -> Result<Option<ShipBase>> {
        let rows = self
            .coordinator
            .commits_after(
                &self.key,
                incarnation,
                LogPosition(checkpoint.0.saturating_sub(1)),
                1,
            )
            .await?;
        let row = rows
            .into_iter()
            .next()
            .filter(|row| row.position == checkpoint && row.head.0.contains("/manifest/"));
        match row {
            Some(row) => Ok(match self.checkpoint_base(&row, floor).await? {
                Checked::Base(base) => Some(base),
                Checked::Gone | Checked::Below => None,
            }),
            None => Ok(None),
        }
    }

    /// What the checkpoint of `row` makes of a base, its file read and
    /// verified.
    async fn checkpoint_base(&self, row: &RestorePoint, floor: LogPosition) -> Result<Checked> {
        let bytes = match self.primary.get(&row.head.0).await {
            Ok(bytes) => bytes,
            Err(StorageError::Missing { .. }) => return Ok(Checked::Gone),
            Err(error) => return Err(error),
        };
        let Stored::Manifest(manifest) = decode_head(&row.head.0, &bytes)? else {
            return Err(StorageError::corrupt(
                &row.head.0,
                "a log where a checkpoint was",
            ));
        };
        if manifest.position != row.position {
            return Err(StorageError::corrupt(
                &row.head.0,
                "not at the position committed",
            ));
        }
        if !replay_in_place(&manifest) {
            return Err(StorageError::corrupt(
                &row.head.0,
                "the logs it replays are not those just before it",
            ));
        }
        let start = replay_start(&manifest);
        if start < floor {
            // Nothing older starts higher: the rows from here are gone.
            return Ok(Checked::Below);
        }
        Ok(Checked::Base(ShipBase {
            position: start,
            checkpoint: row.head.clone(),
            checkpoint_at: row.position,
        }))
    }

    /// The base of the newest checkpoint at or above `cap` the run can
    /// start from, if any.
    async fn choose_base(
        &self,
        incarnation: Incarnation,
        floor: LogPosition,
        cap: LogPosition,
    ) -> Result<Option<ShipBase>> {
        // The checkpoints among the rows kept, oldest first as the rows
        // come; the key's own directory says which are manifests, and each
        // is decoded before it is used.
        let mut checkpoints = Vec::new();
        let mut after = LogPosition(floor.max(cap).0.saturating_sub(1));
        loop {
            let rows = self
                .coordinator
                .commits_after(&self.key, incarnation, after, BEGIN_ROWS)
                .await?;
            let Some(last) = rows.last().map(|row| row.position) else {
                break;
            };
            // None below the cap, which a base may not be below.
            checkpoints.extend(
                rows.into_iter()
                    .filter(|row| row.position >= cap && row.head.0.contains("/manifest/")),
            );
            after = last;
        }
        for row in checkpoints.into_iter().rev() {
            match self.checkpoint_base(&row, floor).await? {
                Checked::Gone => continue,
                Checked::Below => return Ok(None),
                Checked::Base(base) => return Ok(Some(base)),
            }
        }
        Ok(None)
    }

    /// Ship up to `limit` commits of the partition's incarnation
    /// `incarnation`: see the module's doc. An error is a failure of the
    /// stores or the coordinator, after what was shipped is noted; the
    /// run is left to be shipped on by the next batch.
    pub async fn ship_batch(&self, incarnation: Incarnation, limit: usize) -> Result<Batch> {
        let shipping = self.coordinator.shipping(&self.key).await?;
        if shipping.incarnation != incarnation {
            return Ok(Batch::Idle(Idle::OtherIncarnation));
        }
        let Some(base) = shipping.base else {
            return Ok(Batch::Idle(Idle::NotShipping));
        };
        if let Some(why) = shipping.stalled {
            return Ok(Batch::Idle(Idle::Stalled(why)));
        }
        let timeline = self.timeline(incarnation);
        // What the run had shipped as this batch began: its stall is taken
        // only if it still has (`Coordinator::stall_shipping`).
        let seen = shipping.shipped;
        // Once a run, on its first batch here: on a run's start, a re-base
        // or a handover to this shipper (bootstrap note C).
        let run = (incarnation, base.position);
        let checked = self
            .checked
            .lock()
            .expect("never poisoned")
            .as_ref()
            .filter(|checked| checked.run == run)
            .map(|checked| checked.breaks.clone());
        let breaks = match checked {
            Some(breaks) => breaks,
            None => match self.past_committed(&timeline).await? {
                Past::Nothing => match self.breaks_of(&timeline).await? {
                    Ok(read) => {
                        let breaks: Arc<[Break]> = read.into();
                        *self.checked.lock().expect("never poisoned") = Some(RunChecked {
                            run,
                            breaks: breaks.clone(),
                        });
                        breaks
                    }
                    Err(stall) => return self.stall(incarnation, &base, seen, None, stall).await,
                },
                Past::OtherIncarnation => return Ok(Batch::Idle(Idle::OtherIncarnation)),
                Past::Stall(stall) => {
                    return self.stall(incarnation, &base, seen, None, stall).await
                }
            },
        };
        // A cap left behind what was shipped, by a batch that noted and
        // then failed before raising it, is raised first.
        if let Some(shipped) = shipping
            .shipped
            .filter(|shipped| shipping.cap < Some(*shipped))
        {
            self.coordinator
                .raise_ship_cap(&self.key, incarnation, base.position, shipped)
                .await?;
        }
        let mut last = match shipping.shipped {
            None => None,
            Some(shipped) => match self.shipped(&timeline, shipped).await? {
                Ok(made) => Some(made),
                Err(stall) => return self.stall(incarnation, &base, seen, None, stall).await,
            },
        };
        // After what the run had shipped as this batch read it, in one step
        // with the run: refused if it has shipped since, or been re-based,
        // as rows after `seen` may be forgotten since (a stale shipper,
        // given what is left, would link a checkpoint over the gap, on a
        // commit that is not the one before it, and fork the run).
        let rows = self
            .coordinator
            .commits_to_ship(&self.key, incarnation, base.position, seen, limit)
            .await?;
        // A checkpoint carries no word of the commit before it, so it is
        // linked on the link of what was shipped only if that is this
        // database's commit (DW-1350). Only the first row of a batch can be
        // made on a link read from the store: the others are made on a row
        // this database has just given, which is its own.
        if let (Some(made), Some(first)) = (last.as_ref().filter(|_| seen.is_some()), rows.first())
        {
            if let Some(stall) = self.shipped_is_of_history(incarnation, made, first).await? {
                return self.stall(incarnation, &base, seen, None, stall).await;
            }
        }
        // The commit last shipped: its row says the head to note.
        let mut through: Option<&RestorePoint> = None;
        for row in &rows {
            // Its link would read as shipped, and every restore of it be
            // refused.
            if let Some(found) = breaks.iter().find(|found| found.has(row.position)) {
                let stall = Stall::InBreak {
                    position: row.position,
                    after: found.after,
                    before: found.before,
                };
                return self.stall(incarnation, &base, seen, through, stall).await;
            }
            let made = match self.ship(&timeline, &base, last.as_ref(), row).await {
                Ok(made) => made,
                Err(error) => {
                    if let Err(unnoted) = self.note(incarnation, &base, through).await {
                        tracing::warn!(
                            partition = %self.key,
                            error = %unnoted,
                            "what a failed batch shipped was not noted"
                        );
                    }
                    return Err(error);
                }
            };
            match made {
                Ok(made) => {
                    through = Some(row);
                    last = Some(made);
                }
                Err(stall) => return self.stall(incarnation, &base, seen, through, stall).await,
            }
        }
        self.note(incarnation, &base, through).await?;
        Ok(Batch::Shipped {
            through: through.map(|row| row.position),
            stalled: None,
        })
    }

    /// Whether `first`, the next commit to ship, may be made on `last`, the
    /// commit the run has shipped, as its link in the store says: none
    /// unless `first` is a checkpoint, which does not name the commit before
    /// it, and then only if this database's row at `last`'s position is of
    /// `last`'s head. Else the stall, and why: the row is of another head,
    /// or there is none. The row is kept from what was shipped up
    /// (`forget_history`); a node of an earlier release forgot it.
    async fn shipped_is_of_history(
        &self,
        incarnation: Incarnation,
        last: &Made,
        first: &RestorePoint,
    ) -> Result<Option<Stall>> {
        let named = Layout(&self.key)
            .named_by(&first.head.0)
            .map(|named| named.kind);
        if named != Some("manifest") {
            return Ok(None);
        }
        let before = LogPosition(last.position.0.saturating_sub(1));
        let rows = self
            .coordinator
            .commits_after(&self.key, incarnation, before, 1)
            .await?;
        let lost = |lost| {
            Some(Stall::LostHistory {
                position: last.position,
                lost,
            })
        };
        Ok(
            match rows
                .into_iter()
                .next()
                .filter(|row| row.position == last.position)
            {
                None => lost(Lost::NoCommit),
                Some(row) if row.head.0 != last.key => lost(Lost::OtherHead),
                Some(_) => None,
            },
        )
    }

    /// The breaks of `timeline`, read only where a first file is listed
    /// under them: one short request where there is none. A listing that
    /// fails is never read as there being no break.
    async fn breaks_of(
        &self,
        timeline: &Timeline,
    ) -> Result<std::result::Result<Vec<Break>, Stall>> {
        let under = breaks::prefix(timeline);
        match self.backup.list_from(&under, &under, 1).await {
            Ok(listed) if listed.is_empty() => Ok(Ok(Vec::new())),
            Ok(_) => Ok(Ok(breaks::read(&self.backup, timeline).await?)),
            Err(StorageError::NotListed { reason, .. }) => {
                Ok(Err(Stall::NotListed { why: reason }))
            }
            Err(error) => Err(error),
        }
    }

    /// Whether the backup store holds anything of `timeline` past the
    /// position committed, in one request each time: the committed
    /// position read, the store asked for the first link past it, and, if
    /// it has one, the committed position read again. A link is made only
    /// of a commit made before it, so one past what is committed after the
    /// store was asked is past anything committed then: the store is ahead
    /// of the coordinator (T8). One at or below it was made since the
    /// first reading, and the store is asked again from there, a few times
    /// at most while commits keep pace.
    async fn past_committed(&self, timeline: &Timeline) -> Result<Past> {
        let links = format!("{}links/", timeline.prefix());
        let Some(mut committed) = self.committed(timeline.incarnation).await? else {
            return Ok(Past::OtherIncarnation);
        };
        for _ in 0..PAST_TRIES {
            let after = timeline.link(committed);
            let listed = match self.backup.list_from(&links, &after, 1).await {
                Ok(listed) => listed,
                Err(StorageError::NotListed { reason, .. }) => {
                    return Ok(Past::Stall(Stall::NotListed { why: reason }))
                }
                Err(error) => return Err(error),
            };
            let Some(past) = listed.into_iter().next() else {
                return Ok(Past::Nothing);
            };
            let Some(now) = self.committed(timeline.incarnation).await? else {
                return Ok(Past::OtherIncarnation);
            };
            let position = past
                .key
                .strip_prefix(&links)
                .and_then(|name| name.strip_suffix(".link"))
                .filter(|digits| digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|digits| digits.parse().ok())
                .map(LogPosition);
            match position {
                Some(position) if position <= now => committed = now,
                _ => {
                    return Ok(Past::Stall(Stall::StoreAhead {
                        key: past.key,
                        committed: now,
                    }))
                }
            }
        }
        Err(StorageError::Blob {
            key: links,
            source: "links kept being made past the committed position as it was read; \
                     checked again on the next batch"
                .into(),
        })
    }

    /// The position committed to the partition's incarnation
    /// `incarnation`, or none if it is of another now.
    async fn committed(&self, incarnation: Incarnation) -> Result<Option<LogPosition>> {
        let committed = self.coordinator.committed(&self.key).await?;
        Ok(committed
            .filter(|committed| committed.incarnation == incarnation)
            .map(|committed| committed.log_position))
    }

    /// Note the run shipped up to `through`, if anything: by the commit's
    /// head, which the coordinator takes only if this database has the commit
    /// (DW-1350): a shipper that shipped rows it read before the database was
    /// restored to an earlier time notes nothing of the history lost.
    async fn note(
        &self,
        incarnation: Incarnation,
        base: &ShipBase,
        through: Option<&RestorePoint>,
    ) -> Result<()> {
        if let Some(row) = through {
            let position = row.position;
            self.coordinator
                .note_shipped_commit(&self.key, incarnation, base.position, position, &row.head.0)
                .await?;
            // The cap follows (PR 6), so that what is shipped is cleaned.
            self.coordinator
                .raise_ship_cap(&self.key, incarnation, base.position, position)
                .await?;
        }
        Ok(())
    }

    /// Note the run shipped up to `through`, if anything, and stalled, in
    /// one step, if it has shipped no further than `seen` since the batch
    /// began: a stale shipper's stall is refused, and the error is its.
    async fn stall(
        &self,
        incarnation: Incarnation,
        base: &ShipBase,
        seen: Option<LogPosition>,
        through: Option<&RestorePoint>,
        stall: Stall,
    ) -> Result<Batch> {
        stall.counted();
        let shipped = through.map(|row| row.position);
        if stall.is_local() {
            // This node's verdict, not the run's: what it shipped noted,
            // and the run left for a node that can ship it.
            self.note(incarnation, base, through).await?;
            return Ok(Batch::Stopped {
                through: shipped,
                why: stall,
            });
        }
        let why = stall.to_string();
        let through = through.map(|row| (row.position, row.head.0.as_str()));
        self.coordinator
            .stall_shipping_commit(&self.key, incarnation, base.position, seen, through, &why)
            .await?;
        Ok(Batch::Shipped {
            through: shipped,
            stalled: Some(stall),
        })
    }

    /// The commit the run has shipped up to, at `position`, as its link in
    /// the backup store says.
    async fn shipped(
        &self,
        timeline: &Timeline,
        position: LogPosition,
    ) -> Result<std::result::Result<Made, Stall>> {
        let at = timeline.link(position);
        let bytes = match self.backup.get(&at).await {
            Ok(bytes) => bytes,
            Err(StorageError::Missing { .. }) => return Ok(Err(Stall::LinkMissing { position })),
            Err(error) => return Err(error),
        };
        Ok(match link::decode(&at, &bytes) {
            Ok(link) => Ok(Made::of(&link.header)),
            Err(error) => Err(unreadable(at, error)),
        })
    }

    /// The gap the link at `position`, a run's first, declares: the
    /// positions after the newest link below it, if any is and any
    /// position lies between. The same however often it is asked, as it
    /// looks only below `position`, where nothing is written after.
    ///
    /// A listing that fails is the batch's error, to be shipped on from by
    /// the next, and a store that cannot list is a stall: neither is read
    /// as there being nothing below.
    async fn gap_below(
        &self,
        timeline: &Timeline,
        position: LogPosition,
    ) -> Result<std::result::Result<Option<Gap>, Stall>> {
        let newest = match self.newest_link_below(timeline, position).await {
            Ok(newest) => newest,
            Err(StorageError::NotListed { reason, .. }) => {
                return Ok(Err(Stall::NotListed { why: reason }))
            }
            Err(error) => return Err(error),
        };
        Ok(Ok(newest
            .map(|after| Gap { after })
            .filter(|gap| gap.lost(position).is_some())))
    }

    /// The position of the newest link of `timeline` below `position`, if
    /// there is one. The store is asked for the first link after a position,
    /// never for all of them (a store that does not list in key order is
    /// asked for all those after a position, by its own nature): first
    /// whether there is any below, then by doubling steps down from
    /// `position`, and halving, so that it costs a few asks that grow with
    /// how many positions lie between, not with how many links there are.
    /// What is returned is a link that was read, and the one just below
    /// the asks' answer: if the links changed meanwhile so that they do
    /// not agree, it is an error, asked again by the next batch. An ask
    /// that fails is the error; none is read as there being no link.
    pub async fn newest_link_below(
        &self,
        timeline: &Timeline,
        position: LogPosition,
    ) -> Result<Option<LogPosition>> {
        let links = format!("{}links/", timeline.prefix());
        // The first link after `at`, if it is below `position`.
        let first_below = |at: u64| {
            let links = links.clone();
            async move {
                let first = self.link_after(timeline, &links, LogPosition(at)).await?;
                Ok::<Option<LogPosition>, StorageError>(first.filter(|first| *first < position))
            }
        };
        if position.0 <= 1 {
            return Ok(None);
        }
        let Some(mut found) = first_below(0).await? else {
            return Ok(None);
        };
        // `at` is the greatest known to have a link above it and below
        // `position`, `found` the first of them; `not_below` the least
        // known to have none.
        let (mut at, mut not_below) = (0u64, position.0 - 1);
        let mut step = 1u64;
        while not_below.saturating_sub(at) > 1 {
            let probe = not_below.saturating_sub(step).max(at + 1);
            match first_below(probe).await? {
                Some(first) => {
                    (at, found) = (probe, first);
                    break;
                }
                None => {
                    not_below = probe;
                    step = step.saturating_mul(2);
                }
            }
        }
        while not_below - at > 1 {
            let middle = at + (not_below - at) / 2;
            match first_below(middle).await? {
                Some(first) => (at, found) = (middle, first),
                None => not_below = middle,
            }
        }
        // The first link after `at` is the newest below, if nothing lies
        // between `not_below` and `position`, which is what `at + 1` is.
        match found.0 == not_below {
            true => Ok(Some(found)),
            false => Err(StorageError::Blob {
                key: links,
                source: "the links changed while the newest below a position was looked for; \
                         asked again on the next batch"
                    .into(),
            }),
        }
    }

    /// The position of the least link of `timeline` after `after`, if any,
    /// as the store lists from there: a file that is not a link's key is
    /// passed over. A store that lists in key order is read a page at a
    /// time from the last key; one that does not, in one request for all
    /// after `after`, whose least is taken.
    async fn link_after(
        &self,
        timeline: &Timeline,
        links: &str,
        after: LogPosition,
    ) -> Result<Option<LogPosition>> {
        link_after(&*self.backup, timeline, links, after).await
    }

    /// Ship the commit of `row`, made on `last`, or at the run's base if
    /// there is none.
    async fn ship(
        &self,
        timeline: &Timeline,
        base: &ShipBase,
        last: Option<&Made>,
        row: &RestorePoint,
    ) -> Result<std::result::Result<Made, Stall>> {
        let position = row.position;
        let key = &row.head.0;
        let not_the_rows = Ok(Err(Stall::NotTheRowsHead { position }));
        if last.is_none() && position != base.position {
            return Ok(Err(Stall::BaseRowMissing {
                position: base.position,
            }));
        }
        let layout = Layout(&self.key);
        let Some(named) = layout.named_by(key) else {
            return not_the_rows;
        };
        let head = match named.kind {
            "log" => Head::Log,
            "manifest" => Head::Manifest,
            _ => return not_the_rows,
        };
        if named.position != position {
            return not_the_rows;
        }
        if last.is_some_and(|last| row.at < last.at) {
            return Ok(Err(Stall::TimeWentBack { position }));
        }
        let made_on = last.map(|last| Before {
            position: last.position,
            sum: last.sum.clone(),
        });
        // The first link of a run says so if positions between it and the
        // newest link below it are in no link: a run started again over
        // commits that were lost (DW-1031).
        let gap = match last {
            None => match self.gap_below(timeline, position).await? {
                Ok(gap) => gap,
                // Not carried on as if there were none: nothing is shipped
                // until the store says what is below.
                Err(stall) => return Ok(Err(stall)),
            },
            Some(_) => None,
        };
        let header = |sum: Sum, size: u64, files: Vec<Needed>, body: Body| Header {
            tenant: timeline.tenant.clone(),
            lineage: timeline.lineage,
            cluster: timeline.cluster,
            incarnation: timeline.incarnation,
            partition: timeline.partition,
            position,
            key: key.clone(),
            head,
            generation: named.generation,
            committed_at: row.at,
            sum,
            size,
            before: made_on.clone(),
            files,
            body,
            gap,
        };
        // A log is read a part at a time, and spilled as it comes if it is
        // too large to go inline (amendment 1, A2); a checkpoint, which is
        // decoded for its files, and a log that goes inline, are read whole.
        let frame = match head {
            Head::Manifest => match self.primary.get(key).await {
                Ok(frame) => frame,
                Err(StorageError::Missing { .. }) => {
                    return Ok(Err(Stall::PrimaryMissing { key: key.clone() }))
                }
                Err(error) => return Err(error),
            },
            Head::Log => {
                let mut parts = self.primary.parts(key);
                let mut come = Vec::new();
                let mut framed = Framed::default();
                // As much as says how long the frame is.
                while framed.declared().is_none() {
                    match parts.next().await {
                        None => break,
                        Some(Ok(part)) => {
                            framed.update(&part);
                            come.push(part);
                        }
                        Some(Err(StorageError::Missing { .. })) => {
                            return Ok(Err(Stall::PrimaryMissing { key: key.clone() }))
                        }
                        Some(Err(error)) => return Err(error),
                    }
                }
                let declared = framed.declared();
                // Its sum unknown yet, but of the length it will have.
                let unsummed = Sum("0".repeat(64));
                let shape = declared.map(|size| {
                    let unsummed = header(unsummed, size, Vec::new(), Body::Inline);
                    link::shape(&unsummed, self.backup.creates_at_most(), self.inline_most)
                });
                match shape {
                    Some(Err(unlinkable)) => {
                        return Ok(Err(not_linkable(position, unlinkable, "")))
                    }
                    Some(Ok(Body::Spilled)) => {
                        let expected = Expected {
                            key: key.clone(),
                            position,
                            last: last.map(|last| (last.position, last.key.clone())),
                        };
                        let rest = stream::iter(come.into_iter().map(Ok)).chain(parts).boxed();
                        let (sum, size) =
                            match self.spill_streamed(timeline, expected, rest).await? {
                                Ok(spilled) => spilled,
                                Err(stall) => return Ok(Err(stall)),
                            };
                        let header = header(sum, size, Vec::new(), Body::Spilled);
                        let made = Made::of(&header);
                        return self
                            .create(timeline, base, header, None)
                            .await
                            .map(|created| created.map(|()| made));
                    }
                    Some(Ok(Body::Inline)) | None => {}
                }
                // Whole, and no longer than it says it is.
                let most = declared.unwrap_or(u64::MAX);
                let mut length: u64 = come.iter().map(|part| part.len() as u64).sum();
                while length <= most {
                    match parts.next().await {
                        None => break,
                        Some(Ok(part)) => {
                            length += part.len() as u64;
                            come.push(part);
                        }
                        Some(Err(StorageError::Missing { .. })) => {
                            return Ok(Err(Stall::PrimaryMissing { key: key.clone() }))
                        }
                        Some(Err(error)) => return Err(error),
                    }
                }
                if length > most {
                    return Ok(Err(Stall::Corrupt {
                        key: key.clone(),
                        why: "longer than its header says".into(),
                    }));
                }
                Bytes::from(come.concat())
            }
        };
        let stored = match decode_head(key, &frame) {
            Ok(stored) => stored,
            Err(error) => return Ok(Err(unreadable(key.clone(), error))),
        };
        let manifest = match &stored {
            Stored::Log(log) => {
                let found = Found {
                    position: log.position,
                    prev: log.prev.clone(),
                };
                if !follows(&found, position, last) {
                    return not_the_rows;
                }
                None
            }
            Stored::Manifest(manifest) if manifest.position == position => Some(manifest),
            Stored::Manifest(_) => return not_the_rows,
        };
        // A checkpoint whose header cannot fit what the store creates even
        // with its files' sizes at their smallest is not linked, and none
        // of its files is copied for nothing: its run stalls here.
        let keys = manifest.map(checkpoint_files).unwrap_or_default();
        let least = keys.iter().map(|(key, _)| Needed {
            key: key.to_string(),
            size: 0,
            sum: Sum("0".repeat(64)),
        });
        let least = header(
            Sum::of(&frame),
            frame.len() as u64,
            least.collect(),
            Body::Inline,
        );
        if let Err(unlinkable) =
            link::shape(&least, self.backup.creates_at_most(), self.inline_most)
        {
            return Ok(Err(not_linkable(position, unlinkable, "at least ")));
        }
        let mut files = Vec::new();
        for (file, kind) in &keys {
            match self.copy(timeline, file, *kind).await? {
                Ok(needed) => files.push(needed),
                Err(stall) => return Ok(Err(stall)),
            }
        }
        if manifest.is_some() {
            let held: std::collections::HashSet<_> =
                keys.iter().map(|(key, _)| timeline.file(key)).collect();
            self.copied
                .lock()
                .expect("the copied files are never held across a panic")
                .retain(|key, _| held.contains(key));
        }
        let mut header = header(Sum::of(&frame), frame.len() as u64, files, Body::Inline);
        header.body = match link::shape(&header, self.backup.creates_at_most(), self.inline_most) {
            Ok(body) => body,
            Err(unlinkable) => return Ok(Err(not_linkable(position, unlinkable, ""))),
        };
        let made = Made::of(&header);
        let inline = match header.body {
            Body::Inline => Some(&frame[..]),
            // Its frame first, from what is held of it, then its link.
            Body::Spilled => {
                let whole = stream::once(std::future::ready(Ok(frame.clone()))).boxed();
                self.backup.put_parts(&timeline.frame(key), whole).await?;
                None
            }
        };
        self.create(timeline, base, header, inline)
            .await
            .map(|created| created.map(|()| made))
    }

    /// Spill the log `expected` names, coming a part at a time in `parts`,
    /// to its frame's place in the backup store, in one pass: summed by
    /// SHA-256 as it goes, its CRC checked and its start read for its
    /// position and `prev` (amendment 1, A2 and A3). The upload is given
    /// up, and nothing put, unless all of them hold. Its sum and size, or
    /// why the run stalls.
    async fn spill_streamed(
        &self,
        timeline: &Timeline,
        expected: Expected,
        parts: BoxStream<'_, Result<Bytes>>,
    ) -> Result<std::result::Result<(Sum, u64), Stall>> {
        let key = expected.key.clone();
        let spilling = Arc::new(Mutex::new(Spilling {
            hasher: Sha256::new(),
            size: 0,
            framed: Framed::default(),
            prefix: Some(Prefix::new(&key)),
            missing: false,
            stall: None,
            checked: false,
        }));
        let given_up = |key: &str| StorageError::corrupt(key, "the spill was given up");
        let tapped = {
            let (spilling, expected) = (spilling.clone(), expected.clone());
            parts.map(move |part| {
                let mut spilling = spilling.lock().expect("spilling never panics");
                let part = match part {
                    Ok(part) => part,
                    Err(error) => {
                        spilling.missing |= matches!(error, StorageError::Missing { .. });
                        return Err(error);
                    }
                };
                spilling.hasher.update(&part);
                spilling.size += part.len() as u64;
                spilling.framed.update(&part);
                if let Some(prefix) = spilling.prefix.as_mut() {
                    match prefix.feed(&part) {
                        Ok(None) => {}
                        read => {
                            if let Some(stall) = expected.stall(read) {
                                spilling.stall = Some(stall);
                                return Err(given_up(&expected.key));
                            }
                            // Found, and right: nothing more of it is read.
                            spilling.prefix = None;
                        }
                    }
                }
                Ok(part)
            })
        };
        // Once all of it has come: its CRC, and its start if not yet read.
        let checked = {
            let (spilling, expected) = (spilling.clone(), expected.clone());
            stream::once(async move {
                let mut spilling = spilling.lock().expect("spilling never panics");
                let framed = std::mem::take(&mut spilling.framed);
                if let Err(error) = framed.came(&expected.key, Kind::Log) {
                    spilling.stall = Some(unreadable(expected.key.clone(), error));
                    return Some(Err(given_up(&expected.key)));
                }
                if let Some(prefix) = spilling.prefix.take() {
                    if let Some(stall) = expected.stall(prefix.finish().map(Some)) {
                        spilling.stall = Some(stall);
                        return Some(Err(given_up(&expected.key)));
                    }
                }
                spilling.checked = true;
                None
            })
            .filter_map(std::future::ready)
        };
        let put = self
            .backup
            .put_parts(&timeline.frame(&key), tapped.chain(checked).boxed())
            .await;
        let spilling = std::mem::replace(
            &mut *spilling.lock().expect("spilling never panics"),
            Spilling::spent(),
        );
        if spilling.missing {
            return Ok(Err(Stall::PrimaryMissing { key }));
        }
        if let Some(stall) = spilling.stall {
            return Ok(Err(stall));
        }
        put?;
        if !spilling.checked {
            return Err(StorageError::Blob {
                key: timeline.frame(&key),
                source: "the spill was put before all of its frame had come".into(),
            });
        }
        Ok(Ok((Sum(hex(&spilling.hasher.finalize())), spilling.size)))
    }

    /// Create the link of `header`, with `frame` if it is inline, once: a link
    /// already there passes only if it is of the same commit.
    async fn create(
        &self,
        timeline: &Timeline,
        base: &ShipBase,
        header: Header,
        frame: Option<&[u8]>,
    ) -> Result<std::result::Result<(), Stall>> {
        let position = header.position;
        let at = timeline.link(position);
        let encoded = link::encode(&header, frame)?;
        for _ in 0..CREATE_TRIES {
            match self.backup.put_new(&at, encoded.clone()).await {
                Ok(Created::Written) => return Ok(Ok(())),
                Ok(Created::AlreadyThere) => {}
                Err(StorageError::NotCreated { reason, .. }) => {
                    return Ok(Err(Stall::NotCreated {
                        position,
                        why: reason,
                    }))
                }
                Err(error) => return Err(error),
            }
            let there = match self.backup.get(&at).await {
                Ok(there) => there,
                // Another create of it was under way, and failed.
                Err(StorageError::Missing { .. }) => continue,
                Err(error) => return Err(error),
            };
            let theirs = match link::decode(&at, &there) {
                Ok(theirs) => theirs.header,
                Err(error) => return Ok(Err(unreadable(at, error))),
            };
            let fields = header.differs(&theirs);
            let at_base = position == base.position;
            // Every field but `before` comes from the commit itself, so any
            // other difference, at the base or not, is another commit.
            return Ok(match (fields.as_slice(), at_base) {
                ([], _) => Ok(()),
                // An older run's link of the same commit, which knew the
                // commit before it (bootstrap note C).
                (["before"], true) if header.before.is_none() => Ok(()),
                _ => Err(Stall::Fork { position, fields }),
            });
        }
        Err(StorageError::Blob {
            key: at,
            source: format!(
                "said to be there {CREATE_TRIES} times, and each time not there when read"
            )
            .into(),
        })
    }

    /// Copy the checkpoint file under `key`, of `kind`, from the primary to
    /// the backup store, a part at a time, summing it on the way and reading
    /// it as a frame: one that is not a whole frame of its kind ends the
    /// stream in a failure, so the upload is aborted and nothing of it
    /// lands, and is the run's stall.
    async fn copy(
        &self,
        timeline: &Timeline,
        key: &str,
        kind: Kind,
    ) -> Result<std::result::Result<Needed, Stall>> {
        let there = timeline.file(key);
        if let Some(copied) = self
            .copied
            .lock()
            .expect("the copied files are never held across a panic")
            .get(&there)
        {
            return Ok(Ok(copied.clone()));
        }
        let summed = Arc::new(Mutex::new(Summed::default()));
        let parts = {
            let (summing, finishing) = (summed.clone(), summed.clone());
            let named = key.to_string();
            let going = self.primary.parts(key).map(move |part| {
                let mut summed = summing.lock().expect("summing never panics");
                match &part {
                    Ok(bytes) => {
                        summed.hasher.update(bytes);
                        summed.framed.update(bytes);
                        summed.size += bytes.len() as u64;
                    }
                    Err(StorageError::Missing { .. }) => summed.missing = true,
                    Err(_) => {}
                }
                part
            });
            // Once every part has gone by, whether they were one frame: a
            // failure here is the last thing the upload is given.
            let checked = stream::once(async move {
                let mut summed = finishing.lock().expect("summing never panics");
                let framed = std::mem::take(&mut summed.framed);
                match framed.came(&named, kind) {
                    Ok(_) => None,
                    Err(error) => {
                        let stopped = StorageError::corrupt(&named, "not a whole frame");
                        summed.corrupt = Some(unreadable(named, error));
                        Some(Err(stopped))
                    }
                }
            })
            .filter_map(|ended| async move { ended });
            going.chain(checked).boxed()
        };
        let put = self.backup.put_parts(&timeline.file(key), parts).await;
        let summed = std::mem::take(&mut *summed.lock().expect("summing never panics"));
        match put {
            Ok(()) => {
                let needed = Needed {
                    key: key.to_string(),
                    size: summed.size,
                    sum: Sum(hex(&summed.hasher.finalize())),
                };
                self.copied
                    .lock()
                    .expect("the copied files are never held across a panic")
                    .insert(there, needed.clone());
                Ok(Ok(needed))
            }
            Err(_) if summed.missing => Ok(Err(Stall::PrimaryMissing {
                key: key.to_string(),
            })),
            Err(_) if summed.corrupt.is_some() => {
                let stall = summed.corrupt.expect("just checked");
                tracing::error!(
                    partition = %self.key,
                    %stall,
                    "a checkpoint file is not a whole frame: nothing is linked over it"
                );
                Ok(Err(stall))
            }
            Err(error) => Err(error),
        }
    }
}

/// A commit shipped, as the next is made on it.
#[derive(Debug, Clone)]
struct Made {
    position: LogPosition,
    key: String,
    sum: Sum,
    at: chrono::DateTime<chrono::Utc>,
}

impl Made {
    fn of(header: &Header) -> Self {
        Self {
            position: header.position,
            key: header.key.clone(),
            sum: header.sum.clone(),
            at: header.committed_at,
        }
    }
}

/// A file summed as it goes by.
#[derive(Default)]
struct Summed {
    hasher: Sha256,
    framed: Framed,
    size: u64,
    missing: bool,
    /// Why the file is not one whole frame of its kind, once it has gone by.
    corrupt: Option<Stall>,
}

/// Every checkpoint file `manifest` names: each segment, its index and its
/// vectors file, as [`crate::chain::needed`] requires its link to list.
fn checkpoint_files(manifest: &Manifest) -> Vec<(&str, Kind)> {
    manifest
        .segments
        .iter()
        .flat_map(|segment| {
            [
                Some((&segment.key, Kind::Segment)),
                segment.index.as_ref().map(|key| (key, Kind::Index)),
                segment.vectors.as_ref().map(|key| (key, Kind::Vectors)),
            ]
        })
        .flatten()
        .map(|(key, kind)| (key.as_str(), kind))
        .collect()
}

/// Bytes as lowercase hex, as [`Sum`] holds a SHA-256.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Why the run stops over `key`, which could not be read as it should:
/// a version past this release's is this node's own verdict, a newer
/// node reading it; anything else is the file's, and the run's.
fn unreadable(key: String, error: StorageError) -> Stall {
    match error {
        StorageError::UnsupportedVersion {
            found, supported, ..
        } => Stall::NewerVersion {
            key,
            found,
            supported,
        },
        error => Stall::Corrupt {
            key,
            why: why(error),
        },
    }
}

/// What makes a file corrupt, without the key a stall names already.
fn why(error: StorageError) -> String {
    match error {
        StorageError::Corrupt { reason, .. } => reason,
        other => other.to_string(),
    }
}

/// What a log being spilled must say of itself: it is the head of the row
/// at `position`, made on `last`, the commit shipped just before it, if
/// the run has shipped one.
#[derive(Debug, Clone)]
struct Expected {
    key: String,
    position: LogPosition,
    last: Option<(LogPosition, String)>,
}

impl Expected {
    /// Why the run stalls, given what reading the log's start came to, if
    /// it does: none while more of it is needed.
    fn stall(&self, read: Result<Option<Found>>) -> Option<Stall> {
        match read {
            Ok(None) => None,
            Ok(Some(found)) => {
                let follows = match &self.last {
                    None => true,
                    Some((at, key)) => {
                        at.next() == Some(self.position) && found.prev.as_deref() == Some(key)
                    }
                };
                (found.position != self.position || !follows).then_some(Stall::NotTheRowsHead {
                    position: self.position,
                })
            }
            Err(error) => Some(unreadable(self.key.clone(), error)),
        }
    }
}

/// A log's frame as it is spilled: what it has come to so far.
struct Spilling {
    hasher: Sha256,
    size: u64,
    framed: Framed,
    /// Its start, until what it says is found and seen to be right.
    prefix: Option<Prefix>,
    /// The primary said it was not there.
    missing: bool,
    /// Why the run stalls, the upload given up for it.
    stall: Option<Stall>,
    /// All of it came, and every check held.
    checked: bool,
}

impl Spilling {
    fn spent() -> Self {
        Self {
            hasher: Sha256::new(),
            size: 0,
            framed: Framed::default(),
            prefix: None,
            missing: false,
            stall: None,
            checked: false,
        }
    }
}

/// Whether a log that says `found` of itself is the head of the row at
/// `position`, made on `last`, the commit shipped just before it: one
/// position past it, naming it as `prev`.
fn follows(found: &Found, position: LogPosition, last: Option<&Made>) -> bool {
    let made_on = last.is_none_or(|last| {
        last.position.next() == Some(position) && found.prev.as_deref() == Some(last.key.as_str())
    });
    found.position == position && made_on
}

/// The stall of a link the backup store cannot take, its header's size
/// said to be `bounded` ("at least " where its files' sizes are not yet
/// known, and taken at their least).
fn not_linkable(position: LogPosition, unlinkable: Unlinkable, bounded: &str) -> Stall {
    let why = match unlinkable {
        Unlinkable::NoCreate => {
            "the backup store does not create a file only if none is there".into()
        }
        Unlinkable::HeaderTooLarge { bytes, most } => {
            format!("its header is {bounded}{bytes} bytes; the store creates {most} at most")
        }
    };
    Stall::NotCreated { position, why }
}

/// What the backup store holds past the committed position.
enum Past {
    Nothing,
    /// The partition is of another incarnation now.
    OtherIncarnation,
    Stall(Stall),
}
