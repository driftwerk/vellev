//! One node's part in the database: the tenants it writes for, each opened
//! when first asked for and written to through one shared queue.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use tokio::time::Instant;

use async_trait::async_trait;
use chrono::{DateTime, SubsecRound, Utc};
use futures::future::join_all;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, watch, Notify, OnceCell, Semaphore};
use tokio::task::{AbortHandle, JoinHandle};
use vellev_core::{Embedding, ModelFault, NodeId, Partition, RequestId, TenantId};
use vellev_embed::{EmbedError, Embedders};
use vellev_storage::account::{Account, Loads};
use vellev_storage::blobs::{Blobs, SpillFigures};
use vellev_storage::coordinator::{
    Acquired, Clock, Coordinator, CoordinatorError, Lease, Lineage, LogPosition, ManifestRef,
    PartitionKey, Point, Restore, RestorePoint, Restored, SystemClock, TenantKey, Versions,
    MAX_RESTORE_WINDOW,
};
use vellev_storage::format::{DEFAULT_MAX_FORMAT, FORMAT_VERSION, LEFT_OUT_FORMAT};
use vellev_storage::timings::{Event, KeptFor, MergeAt, OpenKind, Record, Timed, Timings};
use vellev_storage::{
    merge_builds_for, Batch, BuildingHeld, Embedded, FlushFirst, GroupCommitter, MergeBuilds,
    MergeOutcome, MergesEnded, Merging, Mutation, Receipt, State, Stop, StorageError, Transfers,
    Unembedded, Vectorize, Writer, CLUSTERED_ABOVE, MERGE_BUILDS, MERGE_ROW_BYTES, PLANNED_FACTOR,
};

mod backing;
mod log_plan;
mod shipping;
pub use backing::{
    BackupReport, BackupStage, ShippedPoint, ShippedRestored, WithoutOpening, LANDED_AFTER,
    WORST_BACKUPS,
};
pub use log_plan::LogPlanReport;
pub use shipping::{Restarted, ShippingReport, ShippingState, ShippingStatus};
mod claim_clock;
mod embed_waits;
mod hard_line;
mod keys;
mod limits;
mod mark;
mod opens;
mod panicked;
mod purging;
mod reading;
#[cfg(test)]
mod record_rules;
mod unflushed;
mod waiting;
pub use waiting::{BeingRead, Ledger, Permit, Refused};

use unflushed::{Refusal, Share};
mod warm;

use keys::Keys;
use limits::Asked;
use limits::Limits;
use panicked::{Panicked, Standing};

pub use claim_clock::{BootClock, ClaimClock};
pub use embed_waits::WaitingForVectors;
pub use hard_line::{AnonBytes, HardLine};
pub use keys::{Issued, KeyLookups, REMEMBERED_FOR as KEYS_REMEMBERED_FOR};
pub use mark::{End, Marked, Step, Steps, MARKED_EVERY};
pub use purging::{LOOKED_FOR_EVERY as PURGES_LOOKED_FOR_EVERY, LOOKED_OVER_EVERY, REMEMBERED};
pub use reading::{
    Freshness, QueryEmbedding, Reader, Sighting, COPY_LET_GO_WITHIN, READS_HELD_OFF_AT_MOST,
    READS_HELD_OFF_FOR,
};

/// The node-to-node protocol this release speaks: what a request one node
/// sends on to another may hold. A release that lets requests hold
/// something new raises it, and a node only sends that on once every node
/// announces the new one.
///
/// 2: a restore is counted by the coordinator, so that what a collection
/// holds is told from what it held before one (DW-672). A node of a
/// release that speaks 1 does not count the restores it makes, so none is
/// made while one runs (see `NodeError::OlderNode`); the protocol is what
/// a node announces anew each time it does, which a rollback to the
/// release before restores to 1 as at the first.
///
/// 3: a node reads links of version 2, which declare commits that were
/// lost (DW-1031). Shipping is paused while a node that speaks less is
/// registered, so that a link of version 2 is written only while every
/// node registered reads it. A restore is made while no node of a lower
/// protocol has been heard from within a lease, as for 2: a deploy that
/// adds 3 is finished before one is asked for.
///
/// 4: a node reads the breaks of a shipped timeline, which say what no
/// restore from it answers for (DW-1139). Shipping, and so starting it again,
/// is paused while a node that speaks less is registered, and no restore is
/// made while one has been heard from within a lease.
pub const PROTOCOL: u16 = 4;

/// A key nothing is kept under, asked for to tell that object storage
/// answers: that it is missing is the answer.
const READINESS: &str = "vellev-readiness";

/// How often at the most writes refused for dead rows wake the round that
/// merges them away, once one has been woken.
const WOKEN_EVERY: Duration = Duration::from_secs(5);

/// How many commits and restores of a removed tenant are forgotten at once.
const FORGOTTEN_AT_ONCE: usize = 10_000;

/// The least [`Settings::grace`] a node runs with, however quick its store:
/// [`Settings::check`] refuses less, and less than three requests to object
/// storage ([`RequestBounds::least_grace`]).
///
/// The grace is all that stands between cleaning up and a restore to a
/// point of the window: nothing else keeps a file such a restore names
/// from being deleted. This floor is a stop-gap under that margin, not a
/// proof of it. As a node is set up by default, and with every clock
/// right, the grace must cover
///
/// - the time a head file is in the store before its commit: the tries to
///   put it while the store fails it, which begin within half
///   [`Settings::lease`] or 15 seconds if that is shorter, its upload, one
///   request to the store while the file is of one part, plus its copy to
///   local disk, which is made once the store has it, plus three tries to
///   commit, each a quarter of the lease or the coordinator's bound if that
///   is shorter, and the waits between them. Just over four minutes by
///   default, 4 minutes 6 seconds for a file of a whole part: 15 seconds
///   for the earlier tries to put it, 3 minutes 7 seconds for the request,
///   21.6 seconds for the disk, 22.5 for the tries to commit and 150 ms
///   between them;
/// - the time a restore that has found its target waits for a clean-up
///   under way to settle what it deletes: a minute at most, in which the
///   clean-up reads the clock and makes its list. The clean-up may keep
///   the restore waiting for a good deal longer than that, as it deletes
///   for a minute more and waits before each lot behind any publish of
///   the log under way, but it deletes nothing that was not on the list;
/// - what the node's clock, the store's and the database's differ by,
///   seconds on machines that keep time.
///
/// That is about five minutes by default, and this about three times it.
/// A reader that took a committed position and has yet to fetch its files
/// has the tenant's window to do so in as well as the grace, and each
/// file is given two requests a part before it is given up
/// ([`vellev_storage::Transfers::read_within`]): 6 minutes 14 seconds for
/// a file of one part by default, and as much again for each part more,
/// so that under a short window of the tenant's own a segment of several
/// parts may take longer to fetch than this floor keeps it.
///
/// The floor follows the store's bound and nothing else, so it does
/// **not** cover:
///
/// - a long lease with a long bound on the coordinator: an hour's lease
///   and fifteen minutes for the database let a head file wait through
///   forty-five minutes of tries for its commit, after its upload, and a
///   grace of fifteen is still taken;
/// - a head file of more than one part (16 MiB by default), whose upload
///   may take as many requests as it has parts and three more: one write
///   of that size is past fifteen minutes on its own, by default;
/// - a clock wrong by more than the grace;
/// - a flush or a merge that keeps a restore waiting for longer than the
///   grace.
///
/// Until cleaning up is fenced by the coordinator's rows instead of by
/// time (DW-681, with the clean floor of DW-668), raise the grace with the
/// lease and the coordinator's bound, and with both, as raising one alone
/// may change nothing where the other is the lesser: it should exceed one
/// request to object storage plus three times the lesser of a quarter of
/// the lease and the coordinator's bound, plus the lesser of fifteen
/// seconds and half the lease, in which a failed upload is tried again, and
/// some twenty seconds for the file's copy to local disk, with room to
/// spare.
pub const LEAST_GRACE: Duration = Duration::from_secs(15 * 60);

/// How long object storage having answered counts for readiness, so that
/// health checks do not ask it every few seconds.
const STORE_ANSWERED: Duration = Duration::from_secs(30);

/// The most merge builds a node may be set to run at once.
const MOST_MERGE_BUILDS: usize = 1_024;

/// The merge builds of a node set as `settings` say.
fn merge_builds(settings: &Settings) -> Arc<MergeBuilds> {
    let at_once = settings.builds_at_once();
    let builds = match settings.merge_pool {
        MergePool::Global => MergeBuilds::new(at_once),
        MergePool::Own { threads, nice } => {
            let slots = vellev_storage::merge_slots(at_once, threads, nice);
            MergeBuilds::building_on(slots.into_iter().map(Arc::new).collect())
        }
    };
    if let Some(allowance) = settings.merge_build_bytes {
        builds.allow(allowance);
    }
    if let Some(line) = &settings.hard_line {
        builds.fitting_in(Arc::new(hard_line::UnderTheLine(line.clone())));
    }
    builds
}

#[derive(Debug, Clone)]
pub struct Settings {
    pub node: NodeId,
    /// How long the node's hold on a tenant lasts without being renewed.
    /// It is renewed every third of this while the tenant is open.
    pub lease: Duration,
    /// The most callers' writes that share one commit.
    pub group: usize,
    /// The most writes that wait for a commit before callers are held back.
    pub queue: usize,
    /// A tenant with this many rows written since its last checkpoint is
    /// flushed.
    pub flush_rows: usize,
    /// The bytes every merge build of the node may hold between them,
    /// `None` for no limit: each is planned to come to no more than its
    /// share, halved, as the reckoning's bounds have it.
    pub merge_build_bytes: Option<usize>,
    /// How many merge builds at once. `None` is derived from
    /// `merge_build_bytes`, or [`MERGE_BUILDS`] without one.
    pub merge_builds: Option<usize>,
    /// How many rows a segment has before it is given a clustered index:
    /// for tests that need one of few rows.
    #[doc(hidden)]
    pub clustered_above: usize,
    /// The most rows a tenant holds in memory unflushed: once it holds
    /// them, a write is refused, [`NodeError::Backlogged`], until a flush
    /// goes through. They pile up while flushes fail, as one does whose
    /// segment's vectors cannot be kept on local disk, or while writes come
    /// faster than flushes keep up with. The bound is checked as a write
    /// arrives, so the writes let through at once, each up to a whole
    /// batch, may each add to what is held: it is passed by at most what
    /// those carry. `None` is four times `flush_rows`; one below
    /// `flush_rows` is refused by [`Settings::check`], as no flush would
    /// ever be asked for and every write would be refused.
    pub backlog_rows: Option<usize>,
    /// The bytes of unflushed rows the node holds across its tenants: past
    /// half of them the tenants holding the most are flushed early, and at
    /// all of them writes are refused, [`NodeError::Full`]. `None` for no
    /// bound.
    pub unflushed_bytes: Option<usize>,
    /// The most that writes waiting for their commit may hold on the node,
    /// from before their bodies are read: see [`Ledger`]. `None` for no
    /// bound.
    pub waiting_bytes: Option<usize>,
    /// The least speed, in bytes a second, at which the body of any
    /// request but a query that holds a permit must arrive: it is cut off
    /// once reading it has taken longer than ten seconds and what has
    /// arrived at this speed.
    /// 0 for none.
    pub least_body_speed: usize,
    /// How long after a failed flush the tenant's next is tried, at the
    /// least: twice as long after each that fails in a row, up to 64 times
    /// this, and from this again once one goes through.
    pub flush_backoff: Duration,
    /// How far back a tenant may be restored, unless it says otherwise; at
    /// most [`MAX_RESTORE_WINDOW`]. What a restore that far back needs is
    /// kept, every log among it. A tenant open here is looked after every
    /// 24th of this, at least hourly and at most once a minute.
    pub restore_window: Duration,
    /// How much longer than its restore window a file nothing reaches any
    /// more is kept: files are written a little before they are committed,
    /// and a reader that took a committed position still finds its files.
    /// At least [`LEAST_GRACE`] and three requests to object storage, as
    /// [`Settings::check`] makes sure: it is the whole margin between
    /// cleaning up and a restore to a point of the window. That floor does
    /// not follow the lease or the coordinator's bound: see
    /// [`LEAST_GRACE`] for what it leaves to whoever sets this.
    pub grace: Duration,
    /// How often a copy of a tenant kept for reads looks for new commits.
    pub follow_every: Duration,
    /// How long a copy of a tenant kept for reads is kept unused.
    pub follow_idle: Duration,
    /// The most copies of tenants kept for reads at once; the least
    /// recently used go first.
    pub followers: usize,
    /// Where the node keeps the tenants it has lately served, to open
    /// copies of them as it starts, before anyone reads them (burst plan
    /// F7); none, to keep no such list.
    pub warm: Option<std::path::PathBuf>,
    /// The most tenants the node keeps in that list, and opens as it
    /// starts.
    pub warm_most: usize,
    /// The newest file format this node raises the cluster's to, whatever
    /// every node reads. A release that adds a format keeps this at the one
    /// before, so that rolling back stays possible until an operator raises
    /// it. Once the cluster writes a format, raised by any node, this node
    /// writes it too, as far as it reads it.
    pub max_format: u16,
    /// How long a tenant this node writes for is kept unused before it is
    /// let go, its memory given back and its lease left for any node.
    pub tenant_idle: Duration,
    /// How long a tenant used is kept from being let go for what loads under
    /// way and tenants' charges add to what is held (node memory note, M6b):
    /// they cannot be let go themselves, and counted in full they would push
    /// out tenants in use.
    pub churn_window: Duration,
    /// How long a tenant a sweep would let go is kept for a merge that has
    /// planned, or for a busy building lock, at the most: past it the tenant
    /// is taken, and its merge stopped or cut off.
    pub spared_at_most: Duration,
    /// How long a tenant's maintenance goes, at most, without cleaning up
    /// and making the curves of its segments' rows, once a round is under
    /// way, though its merges wait for a turn or build for far longer: both
    /// go on beside them, this long from the round's start and then this
    /// far apart. So the longest gap, a round following one that left its
    /// clean for a flush, is about twice this; and a merge may see more
    /// than one clean.
    pub clean_at_least_every: Duration,
    /// The most queries a second one tenant may ask of this node, if any.
    pub queries_per_second: Option<f64>,
    /// The most objects a second one tenant may write through this node,
    /// if any.
    pub writes_per_second: Option<f64>,
    /// About how many bytes the tenants this node holds, written for or
    /// copied for reads, may take in memory together, if there is a bound.
    /// Past it the least recently used that nobody is using go first. What
    /// only tenants' loads and the loads under way put over it lets go none
    /// used within [`Settings::churn_window`] (longer for one slow to open),
    /// nor the one used last (a copy warming opened that nobody has read is
    /// not kept so); what is kept can leave the node over.
    pub memory: Option<usize>,
    /// Where tenants are backed up to, if anywhere.
    pub backups: Option<Arc<dyn Blobs>>,
    /// The primary store, past any cache, where the marks that tell a
    /// restored database are put (DW-997). With none, the node keeps no
    /// mark and checks none.
    pub marks: Option<Arc<dyn Blobs>>,
    /// The aborts of uploads cut off that a stop waits for: those of the
    /// stores of the process, unless the backup store was given others
    /// ([`vellev_storage::blobs::ObjectBlobs::aborting`]), when it is those.
    pub aborts: vellev_storage::blobs::Aborts,
    /// How often each tenant is backed up.
    pub backup_every: Duration,
    /// Whether the node looks for tenants due a backup of its own accord
    /// (see [`Node::backing_up`]). Without it a tenant is backed up when
    /// that is asked for and not otherwise, by [`Node::back_up`] or
    /// [`Node::back_up_due`]: for whoever times backups itself, as a test
    /// does that counts them.
    pub backups_scheduled: bool,
    /// Whether the node ships what it serves to the backup store as it is
    /// committed (DW-668), where every node registered may be shipped
    /// beside. Off unless set.
    pub shipping: bool,
    /// Whether the node works out what a clean-up of the shipped log could
    /// delete, and reports it, and how far back points are kept restorable
    /// at least (DW-668, step 1). **It deletes nothing**: this is not the
    /// clean-up and never becomes it. Absent, the node makes no request
    /// for it. The larger of this and the tenant's restore window is what
    /// the plan keeps. Needs shipping and a backup store, and at least
    /// twice [`Settings::backup_every`].
    pub log_plan: Option<Duration>,
    /// How often one tenant is planned.
    pub log_plan_every: Duration,
    /// How often the runs with commits to ship are shipped.
    pub ship_every: Duration,
    /// How often every partition is looked at, to begin shipping those that
    /// have not.
    pub ship_begin_every: Duration,
    /// How long a backup is kept; the newest of a tenant always is.
    pub backups_kept: Duration,
    /// How backups are thinned as they age, if they are; with none, every
    /// backup is kept for `backups_kept`.
    pub backup_tiers: Vec<vellev_storage::backups::Tier>,
    /// How long a claim to back a tenant up or restore it lasts unless it
    /// is renewed, as it is every third of that while the work runs: a node
    /// gone, or a claim it never heard it took, blocks the tenant for no
    /// longer. The node takes it for lost a third of it before it runs out,
    /// a margin that must cover a request to object storage already sent,
    /// as [`Settings::check`] makes sure.
    pub backup_claim: Duration,
    /// How long one request to object storage, retries and all, and one
    /// request to the coordinator, may take to land or fail.
    pub request_bounds: RequestBounds,
    /// The clock backup claims are measured on, which counts the time the
    /// machine was suspended, as the coordinator's does.
    pub claim_clock: Arc<dyn ClaimClock>,
    /// What tells the time of day: when a backup is taken, how old one is
    /// when backups are pruned, and how old a tenant's file is when what
    /// nothing needs any more is cleaned up. The machine's, unless told
    /// otherwise.
    pub clock: Arc<dyn Clock>,
    /// The most that goes between looks for tenants due a backup. It looks
    /// more often where tenants are backed up more often: see
    /// [`Settings::looked_for_every`], which is what the node goes by. The
    /// first look is at a moment of its own within as long, so that nodes
    /// started together look at different times.
    pub backups_looked_for_every: Duration,
    /// How often the node looks for removed tenants to purge, and for
    /// those purged lately to look over again.
    pub purges_looked_for_every: Duration,
    /// How long after a tenant is removed everything kept of it is
    /// deleted: long enough for any node that held it to notice and stop
    /// committing. Where tenants are backed up it is no sooner than
    /// [`Settings::backup_claim`], so that no backup of the tenant still
    /// holds its claim. A file written for the tenant later still is
    /// deleted when a node next looks the tenant over, for a day after.
    pub purge_after: Duration,
    /// How files go to and come from object storage, and when a request is
    /// given up.
    pub transfers: Transfers,
    /// The tenants this node serves. A request for any other is refused
    /// as [`NodeError::NotServedHere`], read or write, and is sent on to
    /// no other node: the node never holds, follows or backs up a tenant
    /// it does not serve. Every tenant, unless told otherwise.
    pub served: Served,
    /// Where merges are built: on rayon's global pool, with flushes and
    /// loads, unless told otherwise (merge note, §3).
    pub merge_pool: MergePool,
    /// How long a sweep gives the flushes of all the tenants it lets go:
    /// [`LET_GO_FLUSH_WITHIN`] unless told otherwise.
    pub let_go_flush_within: Duration,
    /// How many tenants a sweep flushes at once as it lets them go, at
    /// least one: [`LET_GO_FLUSHES_AT_ONCE`] unless told otherwise.
    pub let_go_flushes_at_once: usize,
    /// How long giving a lease up early is waited for, and how long a
    /// sweep's releases go on past its flushes: [`RELEASE_WITHIN`] unless
    /// told otherwise.
    pub release_within: Duration,
    /// How many leases a sweep gives up at once, at least one:
    /// [`RELEASES_AT_ONCE`] unless told otherwise.
    pub releases_at_once: usize,
    /// The line on the process's measured memory past which merges are
    /// stopped, if there is one.
    pub hard_line: Option<HardLine>,
    /// How long a writer's opening waits for the node's copy of the tenant
    /// to go before it is given up: [`COPY_LET_GO_WITHIN`] unless told
    /// otherwise.
    pub copy_let_go_within: Duration,
    /// A copy of fewer bytes than this, with all that is committed, is not
    /// waited for. `None`, as nodes run: an eighth of
    /// [`Self::unflushed_bytes`], or 32 MiB with no bound.
    pub copy_waited_for_from: Option<usize>,
    /// How long new reads wait, and take no copy, after a writer's opening
    /// gave up on the node's copy: [`READS_HELD_OFF_FOR`] unless told
    /// otherwise.
    pub reads_held_off_for: Duration,
    /// The longest reads are held off from when an opening first gave up:
    /// [`READS_HELD_OFF_AT_MOST`] unless told otherwise.
    pub reads_held_off_at_most: Duration,
    /// The most bytes of memory one tenant's data may take on this node,
    /// loaded and unflushed: a write that would take it past is refused for
    /// good, [`NodeError::OverCapacity`]. None for no such line.
    pub tenant_capacity: Option<usize>,
    /// The most bytes one write may hold in memory, however much room
    /// [`Self::unflushed_bytes`] has: it is kept in one log, which a restart
    /// reads and builds whole. A larger one is refused for good,
    /// [`NodeError::TooLarge`]. None for no such line.
    pub write_bytes: Option<usize>,
    /// How long one asking for a tenant waits for its open before it is told
    /// to ask again, the open going on (DW-1052).
    pub open_answer_within: Duration,
    /// How long an open may get no further before it is given up. `None` for
    /// as long as a turn at a large file on local disk is waited for while
    /// nothing moves, and a minute more.
    pub open_stall: Option<Duration>,
    /// How long after an open with a backlog was given up, its work still
    /// running, before the next is let in.
    pub open_passed_after: Duration,
}

/// The threads a node builds its merges on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MergePool {
    /// Rayon's global pool, which builds flushes and loads too, at the
    /// process's priority.
    #[default]
    Global,
    /// Pools of their own among `threads` threads, one pool for each
    /// merge built at once and an equal share to each, any left over
    /// unused, each thread run `nice` lower than the rest of the process,
    /// on Linux, from 0, which runs them as it does, to 19, as
    /// [`Settings::check`] makes sure. A build's clustered indexes tune on
    /// the one tuning thread whatever this says.
    Own { threads: usize, nice: i32 },
}

impl MergePool {
    /// Why a node that builds `builds` merges at once cannot build them on
    /// this, if it cannot: each build has its share of the threads, so
    /// fewer than that leaves one with none; a nice below 0 would raise a
    /// merge above the process's priority, which it never needs and the
    /// image's user may not take; and one past 19 is lower than any there
    /// is. [`Settings::check`] asks it, and so does whoever makes a node
    /// without that check.
    pub fn problem(&self, builds: usize) -> Option<String> {
        let MergePool::Own { threads, nice } = *self else {
            return None;
        };
        if threads < builds {
            return Some(format!(
                "a merge pool of {threads} threads cannot give each of {builds} builds at \
                 once a thread"
            ));
        }
        match nice {
            0..=19 => None,
            ..0 => Some(format!(
                "a nice of {nice} for the merge pool would run merges above the process's \
                 priority"
            )),
            _ => Some(format!(
                "a nice of {nice} for the merge pool is past 19, the lowest there is"
            )),
        }
    }
}

/// The tenants a node serves.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Served {
    /// Every tenant, as a node did before it could be told otherwise.
    #[default]
    Every,
    /// These tenants and no other.
    Only(BTreeSet<TenantId>),
}

impl Served {
    /// Whether `tenant` is one of these.
    pub fn serves(&self, tenant: &TenantId) -> bool {
        match self {
            Served::Every => true,
            Served::Only(listed) => listed.contains(tenant),
        }
    }
}

/// The least that goes between looks for tenants due a backup, however
/// often tenants are backed up.
const LOOKED_FOR_AT_LEAST: Duration = Duration::from_secs(30);

impl Settings {
    /// How often the node looks for tenants due a backup: a tenth of how
    /// often tenants are backed up, so that one is made no more than about
    /// a tenth late; at least 30 seconds, and at most
    /// [`Settings::backups_looked_for_every`], 10 minutes unless set. A
    /// backup every 15 minutes is looked for every 90 seconds, and one a
    /// day as it always was, every 10 minutes.
    pub fn looked_for_every(&self) -> Duration {
        (self.backup_every / 10)
            .max(LOOKED_FOR_AT_LEAST)
            .min(self.backups_looked_for_every)
    }

    pub fn new(node: NodeId) -> Self {
        Self {
            node,
            lease: Duration::from_secs(30),
            group: 64,
            queue: 1_024,
            flush_rows: 50_000,
            merge_build_bytes: None,
            merge_builds: None,
            clustered_above: CLUSTERED_ABOVE,
            backlog_rows: None,
            unflushed_bytes: None,
            waiting_bytes: None,
            least_body_speed: 256 * 1024,
            flush_backoff: Duration::from_secs(1),
            restore_window: Duration::from_secs(14 * 24 * 60 * 60),
            grace: Duration::from_secs(60 * 60),
            follow_every: Duration::from_secs(1),
            follow_idle: Duration::from_secs(5 * 60),
            followers: 64,
            warm: None,
            warm_most: 16,
            max_format: DEFAULT_MAX_FORMAT,
            tenant_idle: Duration::from_secs(15 * 60),
            churn_window: Duration::from_secs(30),
            spared_at_most: SPARED_AT_MOST,
            clean_at_least_every: Duration::from_secs(10 * 60),
            queries_per_second: None,
            writes_per_second: None,
            memory: None,
            backups: None,
            marks: None,
            aborts: vellev_storage::blobs::Aborts::process(),
            backup_every: Duration::from_secs(24 * 60 * 60),
            backups_scheduled: true,
            shipping: false,
            log_plan: None,
            log_plan_every: Duration::from_secs(3600),
            ship_every: Duration::from_secs(2),
            ship_begin_every: Duration::from_secs(60),
            backups_kept: Duration::from_secs(35 * 24 * 60 * 60),
            backup_tiers: Vec::new(),
            backup_claim: Duration::from_secs(15 * 60),
            request_bounds: RequestBounds::default(),
            claim_clock: Arc::new(BootClock),
            clock: Arc::new(SystemClock),
            backups_looked_for_every: Duration::from_secs(10 * 60),
            purges_looked_for_every: PURGES_LOOKED_FOR_EVERY,
            purge_after: Duration::from_secs(10 * 60),
            transfers: Transfers::default(),
            served: Served::Every,
            merge_pool: MergePool::Global,
            let_go_flush_within: LET_GO_FLUSH_WITHIN,
            let_go_flushes_at_once: LET_GO_FLUSHES_AT_ONCE,
            release_within: RELEASE_WITHIN,
            releases_at_once: RELEASES_AT_ONCE,
            hard_line: None,
            copy_let_go_within: COPY_LET_GO_WITHIN,
            copy_waited_for_from: None,
            reads_held_off_for: READS_HELD_OFF_FOR,
            reads_held_off_at_most: READS_HELD_OFF_AT_MOST,
            tenant_capacity: None,
            write_bytes: None,
            open_answer_within: OPEN_ANSWER_WITHIN,
            open_stall: None,
            open_passed_after: OPEN_PASSED_AFTER,
        }
    }

    /// How many merge builds at once.
    pub fn builds_at_once(&self) -> usize {
        let derived = self.merge_build_bytes.map(merge_builds_for);
        self.merge_builds.or(derived).unwrap_or(MERGE_BUILDS)
    }

    /// The most a merge's plan may come to, in reckoned bytes.
    pub fn build_at_most(&self) -> usize {
        let share = |allowance| allowance / self.builds_at_once().max(1) / PLANNED_FACTOR;
        self.merge_build_bytes.map_or(usize::MAX, share)
    }

    /// Whether the cap is too small for a merge to come to a clustered
    /// index's worth of rows twice over.
    pub fn merge_cap_short(&self) -> bool {
        self.build_at_most() / MERGE_ROW_BYTES < 2 * CLUSTERED_ABOVE
    }

    /// Why merges could not be built by these settings, if they could not.
    fn merge_builds_problem(&self) -> Option<String> {
        let builds = self.builds_at_once();
        if builds == 0 || builds > MOST_MERGE_BUILDS {
            return Some(format!(
                "{builds} merge builds at once: it is from 1 to {MOST_MERGE_BUILDS}"
            ));
        }
        self.merge_pool.problem(builds)
    }

    /// Refuse settings a node cannot run by, saying why: the grace first,
    /// if more than one thing is wrong. [`Node::new`] does not ask this:
    /// whoever makes a node from settings of their own calls it, or runs
    /// without the floor under the grace and the check of the backup
    /// claim.
    pub fn check(&self) -> Result<()> {
        self.request_bounds
            .grace_problem(self.grace)
            .or_else(|| self.request_bounds.claim_problem(self.backup_claim))
            .or_else(|| self.backlog_problem())
            .or_else(|| self.merge_builds_problem())
            .or_else(|| self.let_go_problem())
            .or_else(|| self.log_plan_problem())
            .or_else(|| self.hard_line.as_ref().and_then(HardLine::problem))
            .map_or(Ok(()), |problem| Err(NodeError::Settings(problem)))
    }

    /// Why the plan of the log clean-up cannot be on by these settings, if
    /// it cannot: it reads what shipping wrote, so shipping and a backup
    /// store are needed; a plan for less than two backups' time is not a
    /// meaningful retention; and a tenant is planned no more often than
    /// every five minutes, a plan being many reads.
    pub fn log_plan_problem(&self) -> Option<String> {
        let keep = self.log_plan?;
        if !self.shipping || self.backups.is_none() {
            return Some("a log plan needs shipping and a backup store".into());
        }
        if keep < self.backup_every.saturating_mul(2) {
            return Some("a log plan keeps at least twice the time between backups".into());
        }
        if self.log_plan_every < Duration::from_secs(300) {
            return Some("a tenant is planned at most every five minutes".into());
        }
        None
    }

    /// Why a sweep could not let tenants go by these settings, if it could
    /// not: with no flush at once, or no time for them, it would skip every
    /// one; with no release at once, or no time for them, it would give up
    /// no lease; and more at once than a semaphore holds, or more time
    /// than a deadline can be set by, would panic.
    pub fn let_go_problem(&self) -> Option<String> {
        let most = Semaphore::MAX_PERMITS;
        let longest = LET_GO_TIME_AT_MOST;
        if self.let_go_flush_within > longest || self.release_within > longest {
            return Some(format!(
                "a sweep gives its flushes and its releases at most {longest:?} each"
            ));
        }
        if self.let_go_flushes_at_once == 0 || self.let_go_flush_within.is_zero() {
            return Some(
                "a sweep that flushes no tenant at once, or gives its flushes no time, \
                 would skip every let-go flush"
                    .into(),
            );
        }
        if self.releases_at_once == 0 || self.release_within.is_zero() {
            return Some(
                "a sweep that releases no lease at once, or gives its releases no time, \
                 would give up no lease"
                    .into(),
            );
        }
        (self.let_go_flushes_at_once > most || self.releases_at_once > most)
            .then(|| format!("a sweep can flush or release at most {most} at once"))
    }

    /// The most rows a tenant holds unflushed, as these settings say.
    pub fn backlog(&self) -> usize {
        self.backlog_rows
            .unwrap_or(self.flush_rows.saturating_mul(4))
    }

    /// Why a tenant could not be written to with these settings' backlog,
    /// if it could not: one below `flush_rows` refuses every write before
    /// a flush is ever asked for, and one of no time at all between
    /// flushes tried after a failure tries them back to back.
    pub fn backlog_problem(&self) -> Option<String> {
        if self.backlog() < self.flush_rows.max(1) {
            return Some(format!(
                "a backlog of {} rows is below the {} a tenant is flushed at, so no flush \
                 would be asked for and every write would be refused",
                self.backlog(),
                self.flush_rows
            ));
        }
        (self.flush_backoff.is_zero())
            .then(|| "a flush backoff of no time would try failed flushes back to back".into())
    }
}

/// How long one request may take to land or fail: to object storage,
/// retries and all, so that a delete already sent lands within it; and to
/// the coordinator, each attempt of which the node gives up on after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestBounds {
    pub store: Duration,
    pub coordinator: Duration,
}

impl RequestBounds {
    /// The least [`Settings::grace`] a node runs with as these bounds say:
    /// [`LEAST_GRACE`], or three requests to object storage if those take
    /// longer.
    pub fn least_grace(&self) -> Duration {
        LEAST_GRACE.max(self.store * 3)
    }

    /// Why a node cannot run with a grace of `grace` and requests that
    /// take as long as these bounds say, if it cannot: it is below
    /// [`Self::least_grace`].
    pub fn grace_problem(&self, grace: Duration) -> Option<String> {
        let least = self.least_grace();
        (grace < least).then(|| {
            format!(
                "a grace of {grace:?} is too short to keep the files a restore within a \
                 tenant's window needs from being cleaned up: it must be at least {least:?}, \
                 the longer of {LEAST_GRACE:?} and three requests to object storage, {:?} each",
                self.store
            )
        })
    }
}

impl Default for RequestBounds {
    /// What one request to object storage may take as the store client is
    /// set up unless told otherwise ([`vellev_storage::Transfers`]), and a
    /// coordinator request of ten seconds.
    fn default() -> Self {
        Self {
            store: vellev_storage::Transfers::default().request_within,
            coordinator: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    #[error("the node's settings cannot be run by: {0}")]
    Settings(String),
    #[error("tenant {0} does not exist")]
    UnknownTenant(TenantId),
    #[error("tenant {tenant} is written by {holder}")]
    Elsewhere { tenant: TenantId, holder: NodeId },
    #[error(
        "no restore is made while node {node}, of an older release, \
         runs: it was last heard from at {seen_at}; stop it or upgrade it, and ask again"
    )]
    OlderNode {
        node: NodeId,
        seen_at: chrono::DateTime<chrono::Utc>,
    },
    #[error("shipping is not started again: {0}")]
    NotRestartable(String),
    #[error("the node is stopping")]
    Stopped,
    #[error(
        "the coordinator's database is behind the store: it was restored to an earlier time, \
         or has lost commits. Nothing is served until `vellev coordinator renew-era` is run. \
         See the runbook."
    )]
    DatabaseBehind,
    #[error("the coordinator's database was renewed and this node is restarting; ask again")]
    DatabaseRenewed,
    #[error("could not check the coordinator's database against the store; ask again")]
    DatabaseUnchecked(String),
    #[error("the node is looking up too many keys at once")]
    Busy,
    /// Looking a key up failed; each ask waiting on the lookup is told.
    #[error("looking the key up failed: {0}")]
    KeyLookup(Arc<StorageError>),
    /// A copy's load failed with other reads waiting on it: each is given
    /// its error, the read that did the load too.
    #[error(transparent)]
    LoadFailed(Arc<StorageError>),
    /// Looking a key up panicked; each ask waiting on the lookup is told,
    /// and the key is looked up again on the next ask.
    #[error("looking the key up failed in the node")]
    KeyLookupPanicked,
    #[error("tenant {tenant} is asking too much of this node; try again in {wait:?}")]
    Limited { tenant: TenantId, wait: Duration },
    /// The tenant holds as many rows unflushed as it may
    /// ([`Settings::backlog_rows`]), as its flushes fail or fall behind,
    /// and takes no more until one goes through.
    #[error(
        "tenant {tenant} holds as many rows unflushed as it may, and takes no more \
         until a flush goes through; try again in {wait:?}"
    )]
    Backlogged { tenant: TenantId, wait: Duration },
    #[error("tenant {tenant}: {why}; try again in {wait:?}")]
    Full {
        tenant: TenantId,
        wait: Duration,
        /// What there is no room for.
        why: &'static str,
    },
    /// There is no room for this write in the tenant's share beside its
    /// writes not yet flushed or still being made: the node itself is not
    /// short.
    #[error(
        "tenant {tenant}: its writes not yet flushed or still being made take the rest \
         of its share of the node; try again in {wait:?}"
    )]
    OwnWrites { tenant: TenantId, wait: Duration },
    /// This tenant alone would not fit: sending the write again changes
    /// nothing until rows are deleted or the node has more memory.
    #[error(
        "tenant {tenant}: its data takes about {held} bytes of the {capacity} \
         a tenant may on this node, and this write would not fit; {advice}"
    )]
    OverCapacity {
        tenant: TenantId,
        held: usize,
        capacity: usize,
        /// What would make room.
        advice: &'static str,
    },
    #[error("tenant {tenant}: it is still being opened; try again in {wait:?}")]
    Opening { tenant: TenantId, wait: Duration },
    /// The tenant's openings have ended in a panic more than once lately,
    /// and it is not opened here for a while.
    #[error(
        "tenant {tenant}: this node failed on it more than once lately, and does not open it \
         again yet; try again in {}s",
        .wait.as_nanos().div_ceil(1_000_000_000).max(1)
    )]
    WaitingToReopen { tenant: TenantId, wait: Duration },
    #[error("tenant {0}: its opening got no further and was given up; try again")]
    OpenStalled(TenantId),
    #[error(
        "tenant {0}: openings given up hold the memory this one needs; it is not opened here \
         until their work ends"
    )]
    OpenRefused(TenantId),
    #[error(
        "tenant {tenant}: this write would hold about {reckoned} bytes in memory, and the node \
         takes {limit} at most in one write; send it in smaller batches (one object over it by \
         itself needs a node with more memory)"
    )]
    TooLarge {
        tenant: TenantId,
        reckoned: usize,
        limit: usize,
    },
    /// There is no room for this write among those waiting for their
    /// commit ([`Settings::waiting_bytes`]).
    #[error("tenant {tenant}: {why}")]
    WaitingFull {
        tenant: TenantId,
        wait: Duration,
        why: String,
    },
    /// This write holds more than all the writes waiting for their commit
    /// may ([`Settings::waiting_bytes`]).
    #[error(
        "tenant {tenant}: the write is reckoned to hold {reckoned} bytes as it waits, and all \
         of this node's waiting writes may hold {limit}; send it in smaller batches"
    )]
    WriteTooLarge {
        tenant: TenantId,
        reckoned: usize,
        limit: usize,
    },
    #[error("this node's hold on tenant {0} was lost; ask again")]
    Lost(TenantId),
    /// A writer's opening waited [`Settings::copy_let_go_within`] for the
    /// node's copy of the tenant to go, and replayed nothing.
    #[error(
        "tenant {tenant} was not opened to be written: a copy of it on this node was still \
         in use; try again in {wait:?}"
    )]
    CopyHeld { tenant: TenantId, wait: Duration },
    /// A merge asked for was stopped before it was made, as at the
    /// memory line, with the tenant still held: nothing was merged by it.
    #[error("a merge of tenant {0} was stopped before it was made; ask again")]
    MergeStopped(TenantId),
    #[error("this node has not caught up with tenant {0} as far as asked")]
    Behind(TenantId),
    #[error("the point asked for is past anything committed to tenant {0}")]
    Ahead(TenantId),
    #[error("tenant {0} has no state to go back to at that point")]
    NoRestorePoint(TenantId),
    #[error("no backup store is configured")]
    NoBackups,
    #[error(
        "a backup leaves a collection out only once the cluster writes format 3, \
         and it writes format {0}"
    )]
    CannotLeaveOut(u16),
    #[error("tenant {0} is being backed up or restored from a backup already")]
    BackingUp(TenantId),
    /// As [`Self::BackingUp`], for a backup asked for under a name, which
    /// its caller is to ask for again under the same name: the backup that
    /// is made may be its own.
    #[error(
        "tenant {tenant} is being backed up or restored from a backup already; ask again \
         under request {request}"
    )]
    BackingUpAgain {
        tenant: TenantId,
        request: RequestId,
    },
    #[error("tenant {0} is being restored already, as another request asked")]
    Restoring(TenantId),
    #[error("request {request} asked for another backup of tenant {tenant} before")]
    ReusedBackup {
        tenant: TenantId,
        request: RequestId,
    },
    #[error(
        "restoring tenant {tenant} without opening it sets aside positions {} to {}: \
         ask again naming them",
        .first.0,
        .last.0
    )]
    SetAsideUnnamed {
        tenant: TenantId,
        first: LogPosition,
        last: LogPosition,
    },
    #[error("request {request} asked for another restore of tenant {tenant} before")]
    Reused {
        tenant: TenantId,
        request: RequestId,
    },
    #[error("tenant {0} has nothing committed to back up")]
    Empty(TenantId),
    #[error(
        "tenant {tenant} was removed and what was kept of it is being deleted; it can be \
         made again, empty, once that is done: ask again in {wait:?}"
    )]
    Purging { tenant: TenantId, wait: Duration },
    #[error(
        "tenant {0} has keys, issued for whatever was to be put in it; revoke them before \
         it takes up a backup"
    )]
    Keyed(TenantId),
    #[error(
        "tenant {0} has been written to here, and is not the tenant that backup is of; \
         only a tenant this cluster has lost is taken up again from a backup"
    )]
    NotLost(TenantId),
    #[error("the claim to back tenant {0} up or restore it was lost before the work was done")]
    ClaimLost(TenantId),
    #[error("tenant {0} has no backup {1}")]
    UnknownBackup(TenantId, uuid::Uuid),
    /// The node is not one that serves the tenant: see
    /// [`Settings::served`]. Nothing was done, and nothing is sent on.
    #[error("tenant {tenant} is not served by this node; ask a node that serves it")]
    NotServedHere { tenant: TenantId },
    #[error("the cluster writes file format {cluster}, and this release reads only up to {reads}")]
    Outdated { cluster: u16, reads: u16 },
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// An opening that others waited for failed to load, its storage failure
    /// shared between them all. Not [`StorageError::Shared`], which says that
    /// a commit failed as a whole: an opening begins no caller's write, so it
    /// is answered as the failure itself is.
    #[error("{0}")]
    OpenFailed(Arc<StorageError>),
    #[error(transparent)]
    Embed(#[from] EmbedError),
    /// A collection was to be made with a model no build of this release
    /// runs.
    #[error("{0}")]
    NoSuchModel(String),
}

impl From<CoordinatorError> for NodeError {
    fn from(error: CoordinatorError) -> Self {
        Self::Storage(error.into())
    }
}

pub type Result<T> = std::result::Result<T, NodeError>;

fn key(tenant: &TenantId) -> PartitionKey {
    PartitionKey {
        tenant: tenant.clone(),
        partition: Partition::DEFAULT,
    }
}

/// How far back `tenant` may be restored: `default` unless it says
/// otherwise.
async fn restore_window(
    coordinator: &dyn Coordinator,
    tenant: &TenantId,
    default: Duration,
) -> Result<Duration> {
    Ok(coordinator
        .restore_window(tenant)
        .await?
        .unwrap_or(default)
        .min(MAX_RESTORE_WINDOW))
}

/// How long a node that gave a tenant up for a model it cannot run keeps
/// it, should it come to hold it again: so that where no node can run the
/// model, or the tenant's other writes bring it back, the lease does not
/// move at each write that needs the model.
const GIVEN_UP_AGAIN_AFTER: Duration = Duration::from_secs(60);

/// A tenant given up for a model: when, and the fault.
#[derive(Debug)]
struct GivenUp {
    at: Instant,
    error: EmbedError,
}

/// The node's embedders, as a writer asks for vectors.
#[derive(Debug)]
struct Documents(Arc<Embedders>);

#[async_trait]
impl Vectorize for Documents {
    async fn vectors(
        &self,
        embedding: &Embedding,
        texts: Vec<String>,
    ) -> std::result::Result<Vec<Vec<f32>>, Unembedded> {
        let embedder = self
            .0
            .embedder(embedding)
            .map_err(unembedded)?
            .ok_or_else(|| {
                Unembedded::for_good(
                    ModelFault::Setup,
                    "its collection's clients supply the vectors",
                )
            })?;
        let vectors = embedder.documents(&texts).await.map_err(unembedded)?;
        vectors
            .into_iter()
            .collect::<Option<_>>()
            .ok_or_else(|| Unembedded::for_now("no vector for a text that is not blank"))
    }
}

/// An embedding failure as a writer is told it.
fn unembedded(error: EmbedError) -> Unembedded {
    Unembedded {
        reason: error.to_string(),
        lasting: error.lasting(),
    }
}

/// A tenant this node writes for, as requests and restores hold it: a sweep
/// lets a tenant go only if nothing but the node and the sweep holds this.
/// Its tasks hold what they work on instead, its `TenantWork`.
#[derive(Debug)]
pub struct Tenant {
    ledger: Option<Arc<Ledger>>,
    work: Arc<TenantWork>,
    commits: GroupCommitter,
    embedders: Arc<Embedders>,
    /// See [`Settings::backlog_rows`].
    backlog_rows: usize,
    /// See [`Settings::unflushed_bytes`].
    unflushed: Arc<unflushed::Unflushed>,
    /// The node's writes waiting for their vectors.
    embed_waits: Arc<embed_waits::EmbedWaits>,
    /// See [`Settings::tenant_capacity`].
    capacity: Option<usize>,
    /// See [`Settings::write_bytes`].
    write_bytes: Option<usize>,
    /// When the tenant was last asked for.
    used: Mutex<Instant>,
    /// How long it took to open.
    opened_in: Duration,
    /// Its load's account, held until the node has it among its tenants.
    handover: Mutex<Option<Arc<Account>>>,
    limits: Arc<Limits>,
    /// The restore running here, if any.
    running: Mutex<Option<Running>>,
}

/// What a tenant's tasks work on. Its flush task and its maintenance each
/// upgrade a `Weak` of this for a flush or a round and hold no [`Tenant`], so
/// that dropping the tenant ends them, wherever they are.
#[derive(Debug)]
struct TenantWork {
    id: TenantId,
    writer: Arc<Writer>,
    /// How a flush is asked for of its flush task.
    flushes: mpsc::Sender<()>,
    flush_rows: usize,
    /// See [`Settings::flush_backoff`].
    flush_backoff: Duration,
    /// Set while the node holds too much unflushed and wants this tenant
    /// flushed, short of its rows or not.
    pressed: AtomicBool,
    /// What the writes to this tenant let through and not yet committed are
    /// reckoned at.
    coming: AtomicUsize,
    /// What the node's totals of unflushed bytes have it at, and whether
    /// among the stuck: kept by [`unflushed::Unflushed`], under its lock.
    counted: AtomicUsize,
    counted_stuck: AtomicBool,
    counted_coming: AtomicUsize,
    /// Whether the node's walks see this tenant.
    registered: AtomicBool,
    /// What the writes to this tenant waiting for their vectors are reckoned
    /// at.
    waiting: AtomicUsize,
    /// See [`Settings::clean_at_least_every`].
    clean_at_least_every: Duration,
    /// When it was last cleaned up all through, or opened.
    cleaned_at: Mutex<Instant>,
    /// Failed flushes in a row, and when the next may be tried.
    backoff: Mutex<(u32, Option<Instant>)>,
    /// When a write refused for dead rows last woke the maintenance round.
    woken: Mutex<Option<Instant>>,
    /// How many times one has. For tests.
    wakes: AtomicU64,
    /// [`WOKEN_EVERY`], but where a test sets it.
    woken_every: Mutex<Duration>,
    /// The node's counts of flushes failed and writes refused for them.
    flushing: Arc<FlushCounts>,
    /// Whether a flush or merge is due or under way: see [`Node::unsettled`].
    settling: Settling,
    /// Lost once the writer can no longer write or the node lets the tenant
    /// go, so that the node opens the tenant afresh for the next caller.
    hold: Arc<Hold>,
    /// When the hold on the tenant runs out unless renewed, by this node's
    /// own clock.
    deadline: Arc<Mutex<Instant>>,
    /// Set once its full segments with no clustered index have been logged.
    said_unclustered: AtomicBool,
    /// Since when sweeps have spared the tenant, if they do: set under the
    /// node's lock, cleared by a use and by a sweep within the budget.
    spared: Mutex<Option<Instant>>,
    /// Has the maintenance task run a round, as one ends at a merge refused.
    round_due: Arc<tokio::sync::Notify>,
    /// The node's counts of spares ended.
    spares: Arc<SpareCounts>,
}

/// See [`LetGoSpares`].
#[derive(Debug, Default)]
struct SpareCounts {
    merge_ended: AtomicU64,
    used: AtomicU64,
    bound: AtomicU64,
    line: AtomicU64,
}

impl TenantWork {
    /// Note that a sweep spares the tenant, from now if not already.
    fn spare(&self) {
        self.spared
            .lock()
            .expect("spared lock")
            .get_or_insert_with(Instant::now);
    }

    fn spared_since(&self) -> Option<Instant> {
        *self.spared.lock().expect("spared lock")
    }

    /// End the tenant's spare, if it is spared, as it is used or the node is
    /// within its budget: its merges may go on.
    fn end_spare(&self) {
        if self.spared.lock().expect("spared lock").take().is_none() {
            return;
        }
        self.spares.used.fetch_add(1, Ordering::Relaxed);
        self.writer.unspare_merges();
        self.round_due.notify_one();
    }

    /// Count how the spare of a tenant taken out ended, if it was spared.
    fn spare_taken(&self, how: impl Fn(&SpareCounts) -> &AtomicU64) {
        if self.spared_since().is_some() {
            how(&self.spares).fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// What a tenant's tasks have done, to tell whether a flush or merge is due
/// or under way.
#[derive(Debug, Default)]
struct Settling {
    /// Flushes under way: see [`FlushUnderWay`]. A flush takes its rows out of
    /// memory before it is counted in [`Self::flushed`].
    flushing: AtomicUsize,
    /// Flushes a round is to follow: those of the node's own that went
    /// through, and any given up on before they said.
    flushed: AtomicU64,
    /// [`Self::flushed`] as it stood at the start of the last round that
    /// went through. A round merges until a merge finds nothing to do, which
    /// may be for want of room: whether one is still due is read from the
    /// segments.
    maintained: AtomicU64,
    /// Passes over its segments' rows made.
    rows_passes: AtomicU64,
    /// Rounds asked for because a restore left an index file missing.
    index_rounds: AtomicU64,
    /// Maintenance rounds run to their end, however they ended.
    rounds_ended: AtomicU64,
}

/// A flush under way, from before it starts until it is counted. One
/// dropped with nothing said of how it went, as by a caller that stops
/// waiting, is counted as through and has a round asked for: its checkpoint
/// may have been adopted, and a round that finds nothing to merge costs
/// little.
struct FlushUnderWay<'a> {
    settling: &'a Settling,
    round_due: &'a tokio::sync::Notify,
    said: bool,
}

impl<'a> FlushUnderWay<'a> {
    fn new(settling: &'a Settling, round_due: &'a tokio::sync::Notify) -> Self {
        settling.flushing.fetch_add(1, Ordering::SeqCst);
        Self {
            settling,
            round_due,
            said: false,
        }
    }

    /// The flush ended, to be counted for a round to follow or not.
    fn ended(mut self, counted: bool) {
        self.said = true;
        if counted {
            self.settling.flushed.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl Drop for FlushUnderWay<'_> {
    fn drop(&mut self) {
        if !self.said {
            self.settling.flushed.fetch_add(1, Ordering::SeqCst);
            self.round_due.notify_one();
        }
        // After the count, so that whoever sees none under way sees it.
        self.settling.flushing.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A node's hold on a tenant, as everything that works on the tenant sees
/// it. Once it is lost, for whatever reason, the tasks working on the
/// tenant are stopped, so that none stuck on something that never answers
/// goes on holding the tenant's data in memory.
#[derive(Debug, Default)]
struct Hold {
    lost: AtomicBool,
    /// The node's counts of the merges stopped by losing a hold.
    stops: Arc<StopCounts>,
    /// The node's counts of leases, one of which losing the hold is.
    leases: Arc<LeaseCounts>,
    /// Whether the hold was lost with its lease: a lease counted as lost is
    /// not counted again as given back.
    lease_lost: AtomicBool,
    /// The tenant's queue of writes, once it is open.
    commits: OnceLock<GroupCommitter>,
    /// The tenant's writer, once it is open.
    writer: OnceLock<Weak<Writer>>,
    tasks: Mutex<Vec<AbortHandle>>,
    /// How the tenant stood as the first panic of its tasks or commits was
    /// counted: one opening counts once.
    panicked: OnceLock<Standing>,
    /// Whose hold it is, and the node's counts of panics.
    tenant: Option<TenantId>,
    counts: Arc<Panicked>,
}

impl Hold {
    fn is_lost(&self) -> bool {
        self.lost.load(Ordering::SeqCst)
    }

    /// Whether the lease was counted lost, so that giving it back is not
    /// counted as a lease given back too.
    fn lease_was_lost(&self) -> bool {
        self.lease_lost.load(Ordering::SeqCst)
    }

    /// Lose the hold, stopping every task working on the tenant: its
    /// writes, a commit under way being answered as unknown, and whatever
    /// maintains or restores it. A merge under way is stopped first: its
    /// build, which an aborted task would leave running, gives up and lets
    /// go of what it holds (merge note, step 3). All of it under the tasks'
    /// lock, which [`Self::opened`] takes too, so that writes and a writer
    /// set as the tenant opens are stopped whichever comes first. A merge
    /// this stops, or cuts off with its task past where a stop ends it, is
    /// counted for `why`; one stopped already is not, so what first stopped
    /// it is what it is counted as. A merge that no task of this hold runs,
    /// as a request's, past where a stop ends it, goes on: nothing here
    /// stopped it. Only the first call does anything, and says so by
    /// returning true.
    fn lose(&self, why: Lost) -> bool {
        self.lose_saying(why).0
    }

    /// As [`Self::lose`], saying too whether it stopped a merge.
    fn lose_saying(&self, why: Lost) -> (bool, bool) {
        let mut tasks = self.tasks.lock().expect("tasks lock");
        // Before the hold is lost, so that whoever finds it lost finds the
        // panic counted.
        self.count_commit_panic();
        if self.lost.swap(true, Ordering::SeqCst) {
            return (false, false);
        }
        if matches!(why, Lost::Lease) {
            self.lease_lost.store(true, Ordering::SeqCst);
            self.leases.lost.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(commits) = self.commits.get() {
            commits.stop();
        }
        let tasks = std::mem::take(&mut *tasks);
        let mut stopped = false;
        if let Some(writer) = self.writer.get().and_then(Weak::upgrade) {
            let aborting = |merging| tasks.iter().any(|task| task.id() == merging);
            if writer.stop_merges_aborting(aborting) {
                self.stops.count(why);
                stopped = true;
            }
        }
        tasks.iter().for_each(AbortHandle::abort);
        (true, stopped)
    }

    /// Count the panic of a commit that closed the writer, if one did.
    fn count_commit_panic(&self) {
        let writer = self.writer.get().and_then(Weak::upgrade);
        let closed = writer.is_some_and(|writer| writer.closed_by_panic());
        let Some(tenant) = self.tenant.as_ref().filter(|_| closed) else {
            return;
        };
        self.panicked.get_or_init(|| {
            let standing = self.counts.add(tenant);
            tracing::error!(
                %tenant,
                panics = standing.panics,
                wait = ?standing.wait,
                "a tenant's commit panicked; the tenant is given up"
            );
            standing
        });
    }

    /// Note the tenant's `writer` and queue of `commits` as it opens:
    /// stopped at once if the hold was lost meanwhile, as losing it would
    /// have stopped them.
    fn opened(&self, writer: &Arc<Writer>, commits: &GroupCommitter) {
        let _tasks = self.tasks.lock().expect("tasks lock");
        self.writer
            .set(Arc::downgrade(writer))
            .expect("a tenant's writer is opened once");
        self.commits
            .set(commits.clone())
            .expect("a tenant's writes are queued once");
        if self.lost.load(Ordering::SeqCst) {
            commits.stop();
            writer.stop_merges();
        }
    }

    /// Have `task` stopped when the hold is lost, at once if it is already.
    fn stops(&self, task: AbortHandle) {
        let mut tasks = self.tasks.lock().expect("tasks lock");
        match self.is_lost() {
            true => task.abort(),
            false => {
                tasks.retain(|task| !task.is_finished());
                tasks.push(task);
            }
        }
    }
}

impl Drop for Tenant {
    fn drop(&mut self) {
        self.work.hold.lose(Lost::Dropped);
    }
}

/// Gives a tenant's place among the early flushes to one that waits for it,
/// as the tenant's flush task ends.
struct FreesAPlace(Arc<unflushed::Unflushed>);

impl Drop for FreesAPlace {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.0.place_freed();
        }
    }
}

/// Why a hold on a tenant was lost, as a merge that stopped is counted.
#[derive(Debug, Clone, Copy)]
enum Lost {
    /// A sweep let the tenant go.
    LetGo,
    /// Its lease ran out or was lost, or its writer can write no more.
    Lease,
    /// It was dropped, by a request or as nothing held it any more.
    Dropped,
    /// The node gave up every tenant.
    Shutdown,
}

/// How many merges losing a hold has stopped or cut off, each once, by why
/// it was lost.
#[derive(Debug, Default)]
struct StopCounts {
    let_go: AtomicU64,
    lease: AtomicU64,
    dropped: AtomicU64,
    shutdown: AtomicU64,
}

impl StopCounts {
    fn count(&self, why: Lost) {
        let count = match why {
            Lost::LetGo => &self.let_go,
            Lost::Lease => &self.lease,
            Lost::Dropped => &self.dropped,
            Lost::Shutdown => &self.shutdown,
        };
        count.fetch_add(1, Ordering::Relaxed);
    }

    fn counted(&self) -> MergesStopped {
        MergesStopped {
            let_go: self.let_go.load(Ordering::Relaxed),
            lease: self.lease.load(Ordering::Relaxed),
            drop: self.dropped.load(Ordering::Relaxed),
            shutdown: self.shutdown.load(Ordering::Relaxed),
        }
    }
}

/// Held by a task whose end is the end of the hold, however it comes: every
/// way it means to end, the hold is lost or the tenant gone already, and a
/// panic is the one that would leave the tenant open with no such task. A
/// merge lost to a panic is in no count of merges stopped, and nothing else
/// names the tenant, so that a panic is logged here and counted. Each of a
/// tenant's two tasks holds one: should both panic at once, two are counted.
#[derive(Debug)]
struct GivesUp {
    hold: Arc<Hold>,
    tenant: TenantId,
    /// Which of the tenant's tasks it is.
    task: &'static str,
    /// The node's count of tenants given up for a panic.
    given_up: Arc<AtomicU64>,
    panicked: Arc<Panicked>,
}

impl Drop for GivesUp {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // Once for an opening, and before the hold is lost, so that
            // whoever finds it lost finds the panic counted.
            let standing = self
                .hold
                .panicked
                .get_or_init(|| self.panicked.add(&self.tenant));
            tracing::error!(
                tenant = %self.tenant,
                task = self.task,
                panics = standing.panics,
                wait = ?standing.wait,
                "a tenant's task panicked; the tenant is given up"
            );
            self.given_up.fetch_add(1, Ordering::Relaxed);
        }
        self.hold.lose(Lost::Lease);
    }
}

/// A restore running on a tenant: as it was asked for, and what ends as
/// the restore ends.
#[derive(Debug)]
struct Running {
    asking: Asking,
    ended: watch::Receiver<()>,
}

/// A restore as one request asks for it: the request, and a digest of the
/// state it asks to go back to, the same on every try of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Asking {
    request: RequestId,
    digest: [u8; 32],
}

/// Positions a restore sets aside, first to last, if any.
pub(crate) type SetAside = Option<(LogPosition, LogPosition)>;

/// Whether a restore from another store opens its tenant, which replays the
/// log.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Replay {
    Tried,
    /// Not, as an operator asks where replaying is what fails, accepting
    /// `accepting` set aside.
    Skipped {
        accepting: SetAside,
    },
}

/// How a tenant is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HowOpened {
    /// Loaded, its log replayed.
    Loaded,
    /// Its files lost: nothing loaded, to be put back from another store.
    Lost,
    /// Its log not to be replayed: nothing loaded, to be restored.
    Unreplayed,
}

/// Which state a restore goes back to.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Target {
    Point(Point),
    Backup(uuid::Uuid),
    /// A backup kept under the tenant's name, taken up by a tenant this
    /// cluster had lost, with the keys the backup kept or without.
    Adopt {
        backup: uuid::Uuid,
        with_keys: bool,
    },
    /// A point of what was shipped to the backup store.
    Shipped(backing::ShippedPoint),
}

impl Asking {
    fn of(request: RequestId, target: Target) -> Self {
        let mut digest = Sha256::new();
        match target {
            Target::Point(Point::At(at)) => {
                digest.update(b"at");
                digest.update(at.timestamp().to_be_bytes());
                digest.update(at.timestamp_subsec_nanos().to_be_bytes());
            }
            Target::Point(Point::Position(position)) => {
                digest.update(b"position");
                digest.update(position.0.to_be_bytes());
            }
            Target::Backup(id) => {
                digest.update(b"backup");
                digest.update(id.as_bytes());
            }
            Target::Shipped(backing::ShippedPoint::Latest) => digest.update(b"shipped-latest"),
            Target::Shipped(backing::ShippedPoint::Position(position)) => {
                digest.update(b"shipped-position");
                digest.update(position.0.to_be_bytes());
            }
            Target::Shipped(backing::ShippedPoint::At(at)) => {
                digest.update(b"shipped-at");
                digest.update(at.timestamp().to_be_bytes());
                digest.update(at.timestamp_subsec_nanos().to_be_bytes());
            }
            Target::Adopt { backup, with_keys } => {
                digest.update(b"adopt");
                digest.update(backup.as_bytes());
                digest.update([u8::from(with_keys)]);
            }
        }
        Self {
            request,
            digest: digest.finalize().into(),
        }
    }

    /// This request as `replay` has it asked: one that skips the replay asks
    /// for that too, and for what it accepts set aside.
    pub(crate) fn replaying(self, replay: Replay) -> Self {
        let Replay::Skipped { accepting } = replay else {
            return self;
        };
        let mut digest = Sha256::new();
        digest.update(self.digest);
        digest.update(b"without-opening");
        if let Some((first, last)) = accepting {
            digest.update(first.0.to_be_bytes());
            digest.update(last.0.to_be_bytes());
        }
        Self {
            digest: digest.finalize().into(),
            ..self
        }
    }

    /// The restore this asks for, going back to `from`, which was
    /// committed or backed up at `from_at`.
    pub(crate) fn to(self, from: LogPosition, from_at: DateTime<Utc>) -> Restore {
        Restore {
            request: self.request,
            asked: self.digest,
            from,
            // To the microsecond, as the coordinator records it: the
            // answer given now is the one given from the record later.
            from_at: from_at.trunc_subsecs(6),
        }
    }

    /// The restore of `tenant` this request made lately, here or on any
    /// node, if it made one; a refusal if what it made was another.
    async fn recorded(
        &self,
        coordinator: &dyn Coordinator,
        tenant: &TenantId,
    ) -> Result<Option<Restored>> {
        match coordinator.restored(&key(tenant), self.request).await? {
            Some(done) if done.restore.asked == self.digest => Ok(Some(done)),
            Some(_) => Err(self.reused(tenant)),
            None => Ok(None),
        }
    }

    /// The refusal of this request for asking another restore of `tenant`
    /// than it asked before.
    fn reused(&self, tenant: &TenantId) -> NodeError {
        NodeError::Reused {
            tenant: tenant.clone(),
            request: self.request,
        }
    }
}

/// The end of a restore, however it ends, even before it began: the tenant
/// is free to restore again, and then whatever waited for it learns that
/// it ended.
struct Ending {
    tenant: Arc<Tenant>,
    _ends: watch::Sender<()>,
}

impl Drop for Ending {
    fn drop(&mut self) {
        *self.tenant.running.lock().expect("running lock") = None;
    }
}

impl Tenant {
    pub fn id(&self) -> &TenantId {
        &self.work.id
    }

    /// Whether this node still holds the tenant: see [`TenantWork::held`].
    fn held(&self) -> bool {
        self.work.held()
    }

    /// Hold the tenant's merges, past loading back what they built, until
    /// let go. For tests.
    #[doc(hidden)]
    pub fn hold_merges_before_commit(&self) -> Arc<vellev_storage::MergeGate> {
        self.work.writer.hold_merges_before_commit()
    }

    /// Hold the tenant's merges as they have planned, with their turns and
    /// no lock, until let go. For tests.
    #[doc(hidden)]
    pub fn hold_merges_at_plan(&self) -> Arc<vellev_storage::MergeGate> {
        self.work.writer.hold_merges_at_plan()
    }

    /// Hold the tenant's merges as they are asked for, before they have
    /// looked for any stop, until let go. For tests.
    #[doc(hidden)]
    pub fn hold_merges_as_asked(&self) -> Arc<vellev_storage::MergeGate> {
        self.work.writer.hold_merges_as_asked()
    }

    /// Have the hold on the tenant run out as it stands, not lost, until a
    /// renewal moves it on, and its maintenance look at once. For tests.
    #[doc(hidden)]
    pub fn lapse_hold(&self) {
        *self.work.deadline() = Instant::now();
        self.work.round_due.notify_one();
    }

    /// How many maintenance rounds have run to their end. For tests.
    #[doc(hidden)]
    pub fn rounds_ended(&self) -> u64 {
        self.work.settling.rounds_ended.load(Ordering::SeqCst)
    }

    /// Lose the hold on the tenant with its lease left as it is, as a
    /// shutdown whose release hangs does. For tests.
    #[doc(hidden)]
    pub fn lose_hold(&self) {
        self.work.hold.lose(Lost::Shutdown);
    }

    /// Stop the tenant's merges, as a sweep does. For tests.
    #[doc(hidden)]
    pub fn stop_merges(&self) {
        self.work.writer.stop_merges();
    }

    /// How many flushes in a row have failed. For tests.
    #[doc(hidden)]
    pub fn flushes_failing(&self) -> u32 {
        self.work.backoff.lock().expect("backoff lock").0
    }

    /// How many passes over its segments' rows its maintenance has made.
    /// For tests.
    #[doc(hidden)]
    pub fn rows_passes(&self) -> u64 {
        self.work.settling.rows_passes.load(Ordering::SeqCst)
    }

    /// How many rounds restores have asked for because they left an index
    /// file missing. For tests.
    #[doc(hidden)]
    pub fn rounds_asked_for_indexes(&self) -> u64 {
        self.work.settling.index_rounds.load(Ordering::SeqCst)
    }

    /// How many times writes refused for dead rows have woken the round that
    /// merges them away. For tests.
    #[doc(hidden)]
    pub fn rounds_woken_for_dead(&self) -> u64 {
        self.work.wakes.load(Ordering::Relaxed)
    }

    /// Have refusals for dead rows wake that round only every `every`, so
    /// that a test does not depend on how fast it runs.
    #[doc(hidden)]
    pub fn wake_for_dead_every(&self, every: Duration) {
        *self.work.woken_every.lock().expect("woken lock") = every;
    }

    /// The tenant's writer. For tests.
    #[doc(hidden)]
    pub fn writer(&self) -> &Arc<Writer> {
        &self.work.writer
    }

    /// When the hold on the tenant runs out unless renewed: each renewal
    /// moves it on. For tests.
    #[doc(hidden)]
    pub fn held_until(&self) -> Instant {
        *self.work.deadline()
    }

    fn touch(&self) {
        *self.used.lock().expect("used lock") = Instant::now();
        self.work.end_spare();
    }

    fn idle(&self) -> Duration {
        self.used.lock().expect("used lock").elapsed()
    }

    /// When the tenant was last used.
    fn used_at(&self) -> Instant {
        *self.used.lock().expect("used lock")
    }

    /// The tenant's data as this node holds it in memory.
    pub fn partition(&self) -> &Arc<vellev_storage::Partition> {
        self.work.writer.partition()
    }

    /// Run `f` against the tenant's data as of its last commit.
    pub fn read<T>(&self, f: impl FnOnce(&State) -> T) -> T {
        self.work.read(f)
    }

    /// The vectors `mutations` will need made, for as many as can be made
    /// now. Callers embed side by side here; whatever is not made here,
    /// for any reason, is made or refused by the commit, one commit at a
    /// time.
    async fn embedded(&self, wanted: Vec<(Embedding, String)>) -> Embedded {
        let mut alike: HashMap<Embedding, Vec<String>> = HashMap::new();
        for (embedding, text) in wanted {
            alike.entry(embedding).or_default().push(text);
        }
        // Counted while it waits, and no longer once this is dropped.
        let _waiting = (!alike.is_empty()).then(|| self.embed_waits.begin());
        let made = alike.into_iter().map(|(embedding, texts)| async move {
            let embedder = self.embedders.embedder(&embedding).ok()??;
            let vectors = embedder.documents(&texts).await.ok()?;
            Some((embedding, texts, vectors))
        });
        join_all(made)
            .await
            .into_iter()
            .flatten()
            .flat_map(|(embedding, texts, vectors)| {
                texts
                    .into_iter()
                    .zip(vectors)
                    .filter_map(move |(text, vector)| Some(((embedding.clone(), text), vector?)))
            })
            .collect()
    }

    /// Refuse to make a collection that could not be embedded for, rather
    /// than make one every write to which would be refused. Only the
    /// collections the batch would in fact make are looked at, once the
    /// batch is known to be one that would be made: a batch that is
    /// invalid or clashes with what is stored is refused as that, and one
    /// that makes again a collection there exactly so changes nothing, as
    /// ever.
    ///
    /// A model this release does not run is the request's fault. That is
    /// this node's answer, the node that writes the tenant now: one of a
    /// release that knows other models may do so later and answer
    /// otherwise. Whatever only using the model would show, such as an
    /// endpoint that refuses the node, is not looked for.
    ///
    /// A refusal is given only once [`Self::confirmed`].
    async fn can_embed(&self, mutations: &[Mutation]) -> Result<()> {
        let makes = |mutation: &Mutation| matches!(mutation, Mutation::CreateCollection(_));
        if !mutations.iter().any(makes) {
            return Ok(());
        }
        let admitted = self
            .work
            .writer
            .creates(mutations)
            .iter()
            .try_for_each(|schema| {
                self.embedders
                    .admits(&schema.embedding)
                    .map_err(|refused| match refused {
                        EmbedError::NoSuchModel(reason) => NodeError::NoSuchModel(reason),
                        other => NodeError::Embed(other),
                    })
            });
        if admitted.is_err() {
            self.confirmed().await?;
        }
        admitted
    }

    /// Ask the coordinator whether the writer is still the tenant's: a
    /// refusal for good, worked out from the writer's state before this is
    /// asked, stands only if it is. One that was overtaken is closed, and
    /// the tenant is opened afresh.
    async fn confirmed(&self) -> Result<()> {
        let current = self.work.writer.confirm_current().await;
        current.map_err(|error| self.work.failed(error))
    }

    /// What `refusal` of room for `batch` comes to. Dead rows that take the
    /// tenant past its share are what the live rows alone do not show: they
    /// are had merged away sooner, and the write is to be tried again.
    async fn refused(&self, batch: &Batch, refusal: Refusal) -> NodeError {
        let alone = match refusal {
            Refusal::Unflushed => {
                self.unflushed.ask_flush(&self.work);
                self.unflushed.own_writes.fetch_add(1, Ordering::Relaxed);
                // What is left of the wait for a flush that failed, as a
                // backlog is told.
                let next = self.work.backoff.lock().expect("backoff lock").1;
                let left = next.map_or(Duration::ZERO, |next| {
                    next.saturating_duration_since(Instant::now())
                });
                return NodeError::OwnWrites {
                    tenant: self.work.id.clone(),
                    wait: left
                        .max(self.work.flush_backoff)
                        .max(Duration::from_secs(1)),
                };
            }
            Refusal::Refused(refused) => {
                if !matches!(refused, NodeError::OverCapacity { .. }) {
                    return refused;
                }
                let count = || {
                    self.unflushed.over_capacity.fetch_add(1, Ordering::Relaxed);
                };
                return self.for_good(batch, refused, count).await;
            }
            Refusal::Dead { alone } => alone,
            Refusal::LookUp => unreachable!("asked again with what was looked up"),
        };
        let capacity = self.capacity.unwrap_or(usize::MAX);
        // Those still unflushed go with a flush, and those in segments with
        // a merge. None of them unflushed, and no merge that could ever be
        // built: trying again would change nothing. Unless the write is over
        // only beside others under way, which may yet come to nothing, or be
        // this very write.
        if alone && self.read(State::unflushed) == 0 && self.work.writer.reclaim_never_fits() {
            // What the tenant holds, this write and those under way left out.
            let held = self.work.writer.partition().figures().resident;
            let refused = NodeError::OverCapacity {
                tenant: self.work.id.clone(),
                held,
                capacity,
                advice: "give the node more memory: rows already deleted or replaced take \
                         the room, and no merge it may build can give them back",
            };
            let count = || {
                self.unflushed.never_fits(&self.work, held, capacity);
            };
            return self.for_good(batch, refused, count).await;
        }
        self.work.writer.reclaim_dead();
        self.unflushed.ask_flush(&self.work);
        // A round for the first refusal, and then only so often: many writes
        // refused are not to run rounds back to back.
        // How long until a round may be woken again, if this write woke none.
        let next = {
            let mut woken = self.work.woken.lock().expect("woken lock");
            let every = *self.work.woken_every.lock().expect("woken lock");
            let left = woken.map_or(Duration::ZERO, |at| every.saturating_sub(at.elapsed()));
            if left.is_zero() {
                *woken = Some(Instant::now());
                self.work.wakes.fetch_add(1, Ordering::Relaxed);
                self.work.round_due.notify_one();
            }
            left
        };
        self.unflushed.full_of_dead.fetch_add(1, Ordering::Relaxed);
        NodeError::Full {
            tenant: self.work.id.clone(),
            wait: next.max(Duration::from_secs(1)),
            why: "rows deleted or replaced still take its share of the node until they \
                  are merged away",
        }
    }

    /// What `batch`, refused for good with `refused`, is told. One answered
    /// meanwhile keeps the refusal, to be answered as it was. One that
    /// cannot be made as things are is told why instead, where it would
    /// otherwise be sent away for want of room. Only what is left is counted.
    /// Neither is told until [`Self::confirmed`]: failing that, its failure
    /// is told.
    async fn for_good(&self, batch: &Batch, refused: NodeError, count: impl FnOnce()) -> NodeError {
        if self.answered_already(batch) {
            return refused;
        }
        let why = self.work.writer.cannot_be_made(&batch.mutations);
        // Asked after both are worked out, never before: still current now,
        // the writer had no successor as they were.
        let current = self.confirmed().await;
        // Looked at again: a first try of it may have been made between the
        // two looks, and be why it cannot be made now.
        if self.answered_already(batch) {
            return refused;
        }
        if let Err(unsure) = current {
            return unsure;
        }
        match why {
            Some(why) => self.work.told(why),
            None => {
                count();
                refused
            }
        }
    }

    /// Whether `batch` names a request answered lately.
    fn answered_already(&self, batch: &Batch) -> bool {
        batch
            .request
            .is_some_and(|request| self.read(|state| state.answered(request)))
    }

    /// Ask for room with `ask`, saying whether `batch` only corrects rows
    /// there are once that is what it turns on.
    async fn asked<T>(
        &self,
        batch: &Batch,
        reckoned: usize,
        share: &mut Option<Share>,
        mut ask: impl FnMut(Option<Share>) -> std::result::Result<T, Refusal>,
    ) -> Result<T> {
        let mut asked = ask(*share);
        if let (Err(Refusal::LookUp), Some(share)) = (&asked, share.as_mut()) {
            let replaced = self.work.writer.replaced(&batch.mutations);
            share.corrects = Some(replaced.is_some_and(|old| reckoned <= old));
            asked = ask(Some(*share));
        }
        match asked {
            Ok(admitted) => Ok(admitted),
            Err(refusal) => Err(self.refused(batch, refusal).await),
        }
    }

    /// Commit a batch as one atomic step, sharing the commit with whoever
    /// else is writing. A batch naming a request answered lately is
    /// answered as it was, and not made again.
    pub async fn write(&self, batch: impl Into<Batch>) -> Result<Receipt> {
        self.write_holding(batch.into(), None).await
    }

    /// As [`Self::write`], for a caller that holds the permit its body was
    /// read under, if it took one. With none, one is taken here.
    pub async fn write_holding(&self, batch: Batch, permit: Option<Permit>) -> Result<Receipt> {
        // Held from here, before anything waits, until no part of the batch
        // is held.
        let mut permit = match (permit, &self.ledger) {
            (Some(mut permit), _) => {
                permit
                    .parsed(&batch)
                    .map_err(|refused| refused.error(&self.work.id))?;
                Some(permit)
            }
            (None, Some(ledger)) => Some(
                ledger
                    .take(
                        &self.work.id,
                        batch.reckoned_bytes(),
                        unflushed::adds_rows(&batch),
                    )
                    .map_err(|refused| refused.error(&self.work.id))?,
            ),
            (None, None) => None,
        };
        // What is read of the tenant here is read on an async thread.
        self.partition().readable().await;
        // A request answered already is answered as it was: it costs
        // nothing, and needs no vectors made.
        let answered = batch
            .request
            .is_some_and(|request| self.read(|state| state.answered(request)));
        if !answered {
            // Refused for its backlog before it is counted against the
            // tenant's limits: a write turned away costs it nothing.
            self.not_backlogged()?;
            self.limits
                .admit(&self.work.id, Asked::Write, batch.mutations.len())?;
            self.can_embed(&batch.mutations).await?;
        }
        // A write turned away for want of memory costs its tenant nothing.
        let given_back = |refused| {
            let cost = batch.mutations.len();
            self.limits.give_back(&self.work.id, Asked::Write, cost);
            refused
        };
        // The vectors to be made, and what the rows will be held at.
        let (mut wanted, reckoned) = match answered {
            true => (Vec::new(), 0),
            false => self.work.writer.foreseen(&batch.mutations),
        };
        // Either limit of one write or one tenant is held to whether or not
        // the node has any other bound.
        let mut weighed = !answered
            && unflushed::adds_rows(&batch)
            && (self.unflushed.weighs(&batch)
                || self.write_bytes.is_some()
                || self.capacity.is_some());
        let reckoned = if weighed { reckoned } else { 0 };
        // One write over the whole bound is refused before any of its
        // vectors are made: what others hold, or none holding anything,
        // does not come into it. Only here, never as a log is replayed.
        let most = [self.unflushed.limit(), self.write_bytes]
            .into_iter()
            .flatten()
            .min();
        if let Some(limit) = most.filter(|limit| reckoned > *limit) {
            // A first try of it may have been answered since it was asked,
            // or be as it is looked over here: it then gets that answer, which
            // takes no room and no vectors.
            if !self.answered_already(&batch) {
                let refused = NodeError::TooLarge {
                    tenant: self.work.id.clone(),
                    reckoned,
                    limit,
                };
                let refused = self.for_good(&batch, refused, || ()).await;
                if !self.answered_already(&batch) {
                    return Err(given_back(refused));
                }
            }
            (wanted, weighed) = (Vec::new(), false);
        }
        // Kept with the batch until its rows are applied, and counted as
        // held by then. With vectors still to be made, only looked for now,
        // and taken once they are.
        let mut coming = None;
        let mut waiting = None;
        let mut share = self.capacity.map(|capacity| Share {
            capacity,
            corrects: None,
        });
        // A write refused for the capacity may have been answered since it
        // was asked: it is then answered as it was, and takes no room.
        let taken = |refused: NodeError| {
            let answered = matches!(refused, NodeError::OverCapacity { .. })
                && batch
                    .request
                    .is_some_and(|request| self.read(|state| state.answered(request)));
            match answered {
                true => Ok(()),
                false => Err(given_back(refused)),
            }
        };
        if weighed {
            if wanted.is_empty() {
                let admitted = self
                    .asked(&batch, reckoned, &mut share, |share| {
                        self.unflushed
                            .admit_within(&self.work, reckoned, share, &mut None)
                    })
                    .await;
                match admitted {
                    Ok(admitted) => coming = Some(admitted),
                    Err(refused) => taken(refused)?,
                }
            } else {
                let mut on: Vec<Embedding> = Vec::new();
                for (embedding, _) in &wanted {
                    if !on.contains(embedding) {
                        on.push(embedding.clone());
                    }
                }
                let admitted = self
                    .asked(&batch, reckoned, &mut share, |share| {
                        self.unflushed.wait(&self.work, reckoned, on.clone(), share)
                    })
                    .await;
                match admitted {
                    Ok(admitted) => waiting = Some(admitted),
                    // Answered meanwhile, it needs no vectors made.
                    Err(refused) => {
                        taken(refused)?;
                        wanted.clear();
                    }
                }
            }
        }
        // The vectors the node makes are held twice beside the batch: as
        // they are, and in the log.
        if let Some(permit) = permit.as_mut() {
            let made: usize = (wanted.iter())
                .map(|(embedding, _)| embedding.dimensions as usize * 4 * 2)
                .sum();
            if let Err(refused) = permit.add(made, unflushed::adds_rows(&batch)) {
                // This one is for good, so it is told only once confirmed.
                if matches!(refused, Refused::TooLarge { .. }) {
                    self.confirmed().await.map_err(given_back)?;
                }
                return Err(given_back(refused.error(&self.work.id)));
            }
        }
        let made = self.embedded(wanted).await;
        if waiting.is_some() {
            // Looked up again: the rows it corrected may have gone while its
            // vectors were made.
            if let Some(share) = share.as_mut() {
                share.corrects = None;
            }
            let admitted = self
                .asked(&batch, reckoned, &mut share, |share| {
                    self.unflushed
                        .admit_within(&self.work, reckoned, share, &mut waiting)
                })
                .await;
            match admitted {
                Ok(admitted) => coming = Some(admitted),
                Err(refused) => taken(refused)?,
            }
            // Given back already, unless the write was answered meanwhile.
            drop(waiting.take());
        }
        let receipt = self
            .commits
            .submit_keeping(
                batch,
                made,
                coming.map(|coming| Box::new(coming) as _),
                permit.map(|permit| Arc::new(permit) as _),
            )
            .await
            .map_err(|error| self.work.failed(error))?;
        // A delete by filter was let through as one write: every object
        // it deleted is one more, owed from now on.
        if !answered {
            let deleted = receipt.outcomes.iter().map(|outcome| match outcome {
                vellev_storage::Outcome::Deleted(deleted) => {
                    usize::try_from(*deleted).unwrap_or(usize::MAX)
                }
                _ => 0,
            });
            self.limits.owe(&self.work.id, Asked::Write, deleted.sum());
        }
        // Without the lock: a commit may be waiting for it again by now.
        if self.figures().unflushed >= self.work.flush_rows {
            let _ = self.work.flushes.try_send(());
        }
        Ok(receipt)
    }

    /// Whether no flush or merge is due or under way: fewer rows unflushed
    /// than a flush, no flush under way, no merge due of the segments held,
    /// whatever wrote them, and every flush the node counts followed by a
    /// maintenance round that went through. Rows fewer than a flush stay in
    /// memory, searched exactly, and leave the tenant settled. A merge made
    /// due by deletes alone shows at the next flush or round, not at once.
    fn settled(&self) -> bool {
        let settling = &self.work.settling;
        // In this order: what a flush or a merge leaves is published, and a
        // flush counted, before it is no longer under way, so the figures
        // read after one is seen to have ended are not from before it.
        let under_way =
            || settling.flushing.load(Ordering::SeqCst) != 0 || self.work.writer.merge_found();
        if under_way() {
            return false;
        }
        let figures = self.figures();
        figures.unflushed < self.work.flush_rows
            && !figures.merge_due
            // Looked at again, as one may have begun while the figures were
            // read, and before the counts, so that a flush the node counts
            // that has ended since is seen there. One asked for, or a merge,
            // adds to no count: if nearly the whole of one falls between
            // these reads and leaves a merge due, this reading can say
            // settled wrongly, and the next, reading it in the figures, is
            // right.
            && !under_way()
            && settling.maintained.load(Ordering::SeqCst) >= settling.flushed.load(Ordering::SeqCst)
    }

    /// What the tenant comes to, as it was last changed: read without the
    /// lock on its state, as a scrape and a sweep read it.
    fn figures(&self) -> vellev_storage::Figures {
        self.work.writer.partition().figures()
    }

    /// Refuse a write while the tenant holds [`Settings::backlog_rows`]
    /// rows unflushed, asking for a flush, and saying when one may next
    /// be tried.
    fn not_backlogged(&self) -> Result<()> {
        if self.figures().unflushed < self.backlog_rows {
            return Ok(());
        }
        let _ = self.work.flushes.try_send(());
        let work = &self.work;
        work.flushing.backlogged.fetch_add(1, Ordering::Relaxed);
        let next = work.backoff.lock().expect("backoff lock").1;
        let wait = next.map_or(Duration::ZERO, |next| {
            next.saturating_duration_since(Instant::now())
        });
        Err(NodeError::Backlogged {
            tenant: work.id.clone(),
            wait: wait.max(work.flush_backoff),
        })
    }

    /// Move what has been written since the last checkpoint out of memory.
    /// However it is asked for, one that fails puts the next the node
    /// tries off, as [`Settings::flush_backoff`] says, and is counted in
    /// [`Node::flushing`]; one that goes through ends that. Refused with
    /// [`StorageError::Closed`] once the hold on the tenant is lost: one
    /// already waiting or building then commits nothing.
    pub async fn flush(&self) -> Result<LogPosition> {
        self.work.flush().await
    }

    /// Merge segments until a merge finds nothing to do, and then delete
    /// the files nothing needs any more, as [`Writer::clean`] with `grace`,
    /// which deletes so many at once, until one finds fewer than that.
    /// Refused with [`StorageError::Closed`] once the hold on the tenant is
    /// lost, and with [`NodeError::MergeStopped`], with nothing cleaned up,
    /// if a merge is stopped before it is made, as at the memory line.
    ///
    /// `grace` is taken as it is given, and nothing here checks it. A node
    /// looking after its tenants gives the tenant's restore window and
    /// [`Settings::grace`] on top, which is at least
    /// [`RequestBounds::least_grace`] where [`Settings::check`] was asked;
    /// whoever calls this with less may delete files a restore to a point
    /// of that window names, and that is the caller's breach. What that
    /// floor does not cover is said at [`LEAST_GRACE`].
    pub async fn compact(&self, grace: Duration) -> Result<usize> {
        self.work.merged().await?;
        let cleaned = self.work.cleaned_unless(grace, &|| false).await?;
        Ok(cleaned.unwrap_or(0))
    }

    /// How long ago the tenant was last cleaned up all through, or opened.
    /// For tests.
    #[doc(hidden)]
    pub fn cleaned_ago(&self) -> Duration {
        self.work.cleaned_at().elapsed()
    }

    /// The lease this node writes the tenant under.
    pub(crate) fn lease(&self) -> Lease {
        self.work.writer.lease().clone()
    }

    /// What a restore to `from` sets aside of this tenant, opened as
    /// `replay` says: with the replay skipped, everything committed after
    /// `from`, refused unless what is accepted reaches back to it and ends
    /// at the last of them.
    pub(crate) fn set_aside(&self, from: LogPosition, replay: Replay) -> Result<SetAside> {
        let Replay::Skipped { accepting } = replay else {
            return Ok(None);
        };
        let last = self.work.writer.partition().read(State::position);
        if from >= last {
            return Ok(None);
        }
        let first = LogPosition(from.0 + 1);
        match accepting {
            Some((named, to)) if named <= first && to == last => Ok(Some((first, last))),
            _ => Err(NodeError::SetAsideUnnamed {
                tenant: self.work.id.clone(),
                first,
                last,
            }),
        }
    }

    /// Put the tenant back as it stood at `head`, as `restore` asks, and
    /// as [`Writer::restore_recorded`] does, `adopting` the lineage of the
    /// backup it takes up if it takes one up. A failure that closes the
    /// writer is only told here: the hold is lost by whoever runs this on
    /// a task (see [`Self::restoring`]), once the task has ended, since
    /// losing it stops that task wherever it is, with whatever it had
    /// still to say and to tidy up.
    async fn restored(
        &self,
        head: Option<ManifestRef>,
        restore: Restore,
        adopting: Option<Lineage>,
    ) -> Result<Restored> {
        let position = self
            .work
            .writer
            .restore_recorded(head.as_ref(), restore.clone(), adopting)
            .await
            .map_err(|error| self.work.told(error))?;
        self.work.round_for_missing_indexes();
        Ok(Restored {
            restore,
            incarnation: self.work.writer.partition().incarnation(),
            position,
        })
    }

    /// Restore the tenant as `work` does, as `asking` asks, on a task of
    /// its own that goes on whoever stops waiting, until it ends or this
    /// node's hold on the tenant is lost. A request whose restore was
    /// recorded lately, here or on any node, is answered as it was and not
    /// made again, or refused if it asked for another. While one restore
    /// runs here, another of the same request waits for it to end and
    /// returns `None`, to be asked again of the tenant as it is then; one
    /// of any other request is refused.
    ///
    /// A restore that fails or is stopped is not thereby one that was not
    /// made: see [`Self::unfinished`].
    async fn restoring<F>(
        self: &Arc<Self>,
        coordinator: &Arc<dyn Coordinator>,
        asking: Asking,
        work: F,
    ) -> Result<Option<Restored>>
    where
        F: Future<Output = Result<Restored>> + Send + 'static,
    {
        let started = {
            let mut running = self.running.lock().expect("running lock");
            match &*running {
                Some(same) if same.asking == asking => Err(same.ended.clone()),
                Some(other) if other.asking.request == asking.request => {
                    return Err(asking.reused(&self.work.id))
                }
                Some(_) => return Err(NodeError::Restoring(self.work.id.clone())),
                None => {
                    let (ends, ended) = watch::channel(());
                    *running = Some(Running { asking, ended });
                    Ok(ends)
                }
            }
        };
        let ending = match started {
            Ok(ends) => Ending {
                tenant: self.clone(),
                _ends: ends,
            },
            Err(mut ended) => {
                // Only its end is waited for: nothing is ever sent.
                let _ = ended.changed().await;
                return Ok(None);
            }
        };
        let asked = coordinator.clone();
        // The task hands the restore's end back with what it came to, so
        // that whoever waits for that end learns of it only once a writer
        // the restore closed has cost this node its hold: they then find
        // the tenant opened afresh, not this one again.
        let restoring = tokio::spawn(async move {
            let recorded = asking.recorded(asked.as_ref(), ending.tenant.id()).await;
            let restored = match recorded {
                Ok(Some(done)) => Ok(done),
                Ok(None) => work.await,
                Err(failure) => Err(failure),
            };
            (restored, ending)
        });
        self.work.hold.stops(restoring.abort_handle());
        // Whoever asked may stop waiting, and losing the hold stops the
        // task above wherever it is: so a task of its own, which neither
        // reaches, sees it end, and only then loses the hold if the
        // restore closed the writer, which is gone for good.
        let work = self.work.clone();
        let ended = tokio::spawn(async move {
            let ended = restoring.await;
            if work.writer.is_closed() {
                work.hold.lose(Lost::Lease);
            }
            ended.map(|(restored, _ending)| restored)
        });
        let failure = match ended.await {
            Ok(Ok(Ok(restored))) => return Ok(Some(restored)),
            Ok(Ok(Err(failure))) => failure,
            Ok(Err(stopped)) if stopped.is_cancelled() => NodeError::Lost(self.work.id.clone()),
            Ok(Err(stopped)) | Err(stopped) => StorageError::Background(stopped.to_string()).into(),
        };
        self.unfinished(coordinator.as_ref(), asking, failure).await
    }

    /// What a restore asked for as `asking` that ended in `failure`, or
    /// was stopped, came to. Its commit may have been made all the same:
    /// stopped while its answer was awaited, or failed in what follows it.
    /// So the coordinator is asked, and a restore it has recorded is
    /// answered as made. One it has not is told as it failed if no commit
    /// of it can yet be made: the writer is still open, or said it was
    /// closed before anything was tried, so none was begun; or the
    /// coordinator refused the commit outright, as it does one by a lease
    /// since taken. Otherwise a commit was begun whose answer never came,
    /// which may yet be made, and the caller is told that whether it was
    /// is unknown, to ask again by the same name.
    async fn unfinished(
        &self,
        coordinator: &dyn Coordinator,
        asking: Asking,
        failure: NodeError,
    ) -> Result<Option<Restored>> {
        let unmade = match &failure {
            NodeError::Storage(StorageError::Closed) => true,
            NodeError::UnknownTenant(_) => true,
            NodeError::Storage(failure) => matches!(
                failure.root(),
                StorageError::Coordinator(refused) if !refused.is_retryable()
            ),
            _ => false,
        };
        match asking.recorded(coordinator, &self.work.id).await {
            Ok(Some(done)) => Ok(Some(done)),
            Ok(None) if unmade || !self.work.writer.is_closed() => Err(failure),
            Err(reused @ NodeError::Reused { .. }) => Err(reused),
            Ok(None) | Err(_) => Err(NodeError::Storage(match failure {
                NodeError::Storage(shared @ StorageError::Shared(_)) => shared,
                NodeError::Storage(failure) => StorageError::Shared(Arc::new(failure)),
                _ => StorageError::Shared(Arc::new(StorageError::Closed)),
            })),
        }
    }
}

impl TenantWork {
    /// Whether this node still holds the tenant, as far as it can tell
    /// without asking: its hold has not run out and nothing has failed.
    fn held(&self) -> bool {
        !self.hold.is_lost() && Instant::now() < *self.deadline()
    }

    fn deadline(&self) -> std::sync::MutexGuard<'_, Instant> {
        self.deadline.lock().expect("deadline lock")
    }

    /// Run `f` against the tenant's data as of its last commit.
    fn read<T>(&self, f: impl FnOnce(&State) -> T) -> T {
        self.writer.partition().read(f)
    }

    /// The rows a flush is now worth making for: any at all while pressed.
    fn flush_at(&self) -> usize {
        match self.pressed.load(Ordering::SeqCst) {
            true => 1,
            false => self.flush_rows,
        }
    }

    /// Ask for an early flush of this tenant.
    fn press(&self) {
        self.pressed.store(true, Ordering::SeqCst);
        let _ = self.flushes.try_send(());
    }

    /// Whether the last flush tried failed.
    fn failing(&self) -> bool {
        self.backoff.lock().expect("backoff lock").0 > 0
    }

    /// About the bytes its unflushed rows take.
    fn held_bytes(&self) -> usize {
        self.writer.partition().figures().unflushed_bytes
    }

    /// Whether the tenant's flush task would flush it now: it holds a
    /// flush's worth of rows, any at all while pressed, and no failed flush
    /// puts the next off.
    fn flush_due(&self) -> bool {
        self.read(State::unflushed) >= self.flush_at() && self.flush_may_be_tried()
    }

    /// Whether a flush may be tried now, none having failed lately.
    fn flush_may_be_tried(&self) -> bool {
        let next = self.backoff.lock().expect("backoff lock").1;
        next.is_none_or(|next| Instant::now() >= next)
    }

    /// When the next flush may be tried, if the last one tried failed.
    fn flush_retried_at(&self) -> Option<Instant> {
        self.backoff.lock().expect("backoff lock").1
    }

    /// How long until the flush that failed is to be tried again, if it is
    /// to be: not with too few rows for its flush task to flush.
    fn flush_wait(&self) -> Option<Duration> {
        let at = self.flush_retried_at()?;
        (self.read(State::unflushed) >= self.flush_at())
            .then(|| at.saturating_duration_since(Instant::now()))
    }

    /// Log once that segments are full with no clustered index.
    fn say_unclustered(&self) {
        let figures = self.writer.partition().figures();
        if figures.full_unclustered > 0 && !self.said_unclustered.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                tenant = %self.id,
                segments = figures.full_unclustered,
                "segments are full with no clustered index"
            );
        }
    }

    /// Note how the flush tried went: one that failed puts the next off,
    /// twice as long as the one before, and one that went through ends that.
    fn flush_tried(&self, went_through: bool) {
        let mut backoff = self.backoff.lock().expect("backoff lock");
        if went_through {
            *backoff = (0, None);
            return;
        }
        self.flushing.failed.fetch_add(1, Ordering::Relaxed);
        let failed = backoff.0.saturating_add(1);
        let wait = self.flush_backoff * 2u32.pow((failed - 1).min(6));
        *backoff = (failed, Some(Instant::now() + wait));
    }

    /// As [`Tenant::flush`].
    async fn flush(&self) -> Result<LogPosition> {
        self.not_lost()?;
        let under_way = FlushUnderWay::new(&self.settling, &self.round_due);
        let flushed = self.writer.flush_giving_way(&|| self.hold.is_lost()).await;
        // One that gave way to the hold lost is no flush that failed. A writer
        // another commit closed answers the same, so that with the hold lost
        // too by now, that failure is not counted either.
        let gave_way = matches!(flushed, Err(StorageError::Closed)) && self.hold.is_lost();
        if !gave_way {
            self.flush_tried(flushed.is_ok());
        }
        // Not counted for a round to follow: none is asked for, and whether
        // it left a merge due is read from the segments.
        under_way.ended(false);
        flushed.map_err(|error| self.failed(error))
    }

    /// As [`Tenant::flush`], on the tenant's flush task, looking again once
    /// it has the building lock: `None` if a flush's worth of rows is not
    /// there by then, and nothing was tried.
    async fn flush_when_due(&self) -> Result<Option<LogPosition>> {
        let under_way = FlushUnderWay::new(&self.settling, &self.round_due);
        let flushed = self.writer.flush_if_holding(self.flush_at()).await;
        if matches!(flushed, Ok(None)) {
            under_way.ended(false);
            return Ok(None);
        }
        self.flush_tried(flushed.is_ok());
        under_way.ended(flushed.is_ok());
        flushed.map_err(|error| self.failed(error))
    }

    /// As [`Tenant::flush`], whatever the rows, under `building`, as the
    /// tenant is let go: once one of `flushes` is free, and until `deadline`.
    /// With nothing to flush it takes no slot. See [`LetGoFlush`] for what
    /// it comes to.
    async fn flush_to_let_go(
        &self,
        building: &mut BuildingHeld,
        flushes: &Semaphore,
        deadline: Instant,
    ) -> Result<LetGoFlush> {
        if !self.read(State::holds_unflushed) {
            return Ok(LetGoFlush::Done);
        }
        // A hold lost, as by a reopen here that fenced the lease, has
        // nothing to flush for; a writer closed can flush nothing.
        let unflushable = || match (self.hold.is_lost(), self.writer.is_closed()) {
            (true, _) => Some(LetGoFlush::Superseded),
            (false, true) => Some(LetGoFlush::Closed),
            (false, false) => None,
        };
        if let Some(ended) = unflushable() {
            return Ok(ended);
        }
        let timings = self.writer.timings();
        let partition = &self.writer.lease().key;
        let asked = Instant::now();
        let flush = before(deadline, flushes.acquire()).await;
        let waited = asked.elapsed();
        timings.record(Timed::LetGoFlushWait, partition, waited);
        let Some(Ok(_flush)) = flush else {
            timings.record(Timed::LetGoFlushNotReached, partition, waited);
            return Ok(LetGoFlush::Skipped);
        };
        timings.record(Timed::LetGoFlushQueued, partition, waited);
        if let Some(ended) = unflushable() {
            return Ok(ended);
        }
        let stop = StopOnDrop(Stop::new());
        let under_way = FlushUnderWay::new(&self.settling, &self.round_due);
        let Some(flushed) = before(deadline, building.flush(&stop.0)).await else {
            // Counted there, if it went through, and before it is no
            // longer under way.
            let cut = self.cut_short(building);
            under_way.ended(false);
            return Ok(cut);
        };
        self.flush_tried(flushed.is_ok());
        under_way.ended(flushed.is_ok());
        let held = flushed.map_err(|error| self.failed(error))?;
        if let Some(held) = held {
            timings.record(Timed::LetGoFlushHeld, partition, held);
        }
        Ok(LetGoFlush::Done)
    }

    /// What a let-go's flush the deadline cut under `building` came to: done,
    /// counted as any flush through, if its checkpoint was adopted;
    /// unknown, if the cut closed the writer in its commit; else skipped.
    /// Timed as no flush's hold either way.
    fn cut_short(&self, building: &BuildingHeld) -> LetGoFlush {
        if building.adopted() {
            self.flush_tried(true);
            self.settling.flushed.fetch_add(1, Ordering::SeqCst);
            LetGoFlush::Done
        } else if self.writer.is_closed() {
            LetGoFlush::Unknown
        } else {
            LetGoFlush::Skipped
        }
    }

    /// Merge segments until a merge finds nothing to do. Refused with
    /// [`NodeError::MergeStopped`] if one is stopped, or with
    /// [`StorageError::Closed`] if the hold is lost. Nothing waits for
    /// a merge, so none gives way, flushes being on a task of their own and
    /// what is left of a round going on beside it: giving way is left for
    /// the bench to show it is not missed (node memory note, D7).
    ///
    /// A merge's flush first is a flush as any other for the tenant's
    /// backoff, and leaves the flush task with one to follow, which it may
    /// be asleep through: rows replayed at an open ask for no flush. One that
    /// goes through adds to no flushes to be followed, as this goes on
    /// merging, and a merge dropped after one says so by a position.
    async fn merged(&self) -> Result<()> {
        let tried = |went_through| {
            self.flush_tried(went_through);
            if !went_through {
                let _ = self.flushes.try_send(());
            }
        };
        let flush_first = FlushFirst {
            may_be_tried: &|| self.flush_may_be_tried(),
            tried: &tried,
        };
        loop {
            self.not_lost()?;
            // So that one made due by deaths since reads as due, also if it
            // is not made this time; and one they have made no longer due
            // does not go on reading as due.
            self.writer.look_for_merge();
            let merged = self
                .writer
                .merge_giving_way(&|| self.hold.is_lost(), &|| false, flush_first)
                .await
                .map_err(|error| self.failed(error))?;
            match merged {
                MergeOutcome::Made(_) => {}
                MergeOutcome::Nothing => return self.not_lost(),
                MergeOutcome::Stopped => {
                    self.not_lost()?;
                    return Err(NodeError::MergeStopped(self.id.clone()));
                }
            }
        }
    }

    /// Refused once the hold is lost, as a write is.
    fn not_lost(&self) -> Result<()> {
        match self.hold.is_lost() {
            true => Err(StorageError::Closed.into()),
            false => Ok(()),
        }
    }

    /// Delete the files nothing needs any more, as [`Writer::clean`] with
    /// `grace`, which deletes so many at once, until one finds fewer than
    /// that. Returns how many files were deleted, or `None` if cleaning up
    /// was left for a later round, as a flush due goes first and cleaning
    /// up waits on the store, holding the lock a flush needs; but not for
    /// longer than [`Settings::clean_at_least_every`], or writes that never
    /// let up would leave it undone for good.
    async fn cleaned_unless(
        &self,
        grace: Duration,
        flush_due: &(dyn Fn() -> bool + Sync),
    ) -> Result<Option<usize>> {
        let cleaned_lately = self.cleaned_at().elapsed() < self.clean_at_least_every;
        if flush_due() && cleaned_lately {
            return Ok(None);
        }
        self.cleaned(grace).await.map(Some)
    }

    /// As [`Self::cleaned_unless`], whatever is due.
    async fn cleaned(&self, grace: Duration) -> Result<usize> {
        let mut deleted = 0;
        loop {
            self.not_lost()?;
            let cleaned = self
                .writer
                .clean_giving_way(grace, &|| self.hold.is_lost())
                .await;
            let more = cleaned.map_err(|error| self.failed(error))?;
            deleted += more;
            if more < Writer::CLEANED_AT_ONCE {
                // One that stopped with work left is not done with.
                if !self.writer.clean_unfinished() {
                    *self.cleaned_at() = Instant::now();
                }
                return Ok(deleted);
            }
        }
    }

    /// Make the curves of its segments' rows, if no other tenant is: one
    /// pass at a time on the node, another tenant's next round taking its
    /// turn. What is missing is worked out afresh each time, so a pass
    /// skipped or cut short is made at a later round.
    async fn rows_passed(&self) {
        if let Ok(_one) = ROWS_PASSES.try_acquire() {
            self.settling.rows_passes.fetch_add(1, Ordering::SeqCst);
            if let Err(error) = self.writer.curves_pass().await {
                tracing::warn!(tenant = %self.id, %error, "the curves of segments' rows were not made");
            }
        }
    }

    /// Ask for a round now if a segment lacks its index file, as after a
    /// restore that passed over a damaged one: the next timed round may be
    /// an hour off. A tenant with none missing is not woken.
    fn round_for_missing_indexes(&self) {
        if self.writer.partition().figures().index_missing > 0 {
            self.settling.index_rounds.fetch_add(1, Ordering::SeqCst);
            self.round_due.notify_one();
        }
    }

    /// Give a segment the index file it lacks, if no other tenant is being
    /// given one: once the round's merges are done, as the build takes a
    /// turn among the node's merge builds. A tenant that finds another's
    /// repair under way is woken when it ends. While others are missing
    /// still, one given asks for another round at once, and one that failed
    /// or was stopped does only if another segment can be tried now.
    async fn reindexed(&self) {
        let missing = || self.writer.partition().figures().index_missing;
        // The permit is for those with something to repair. A place kept in
        // the queue of merge builds is given up where none is made now, as a
        // turn granted it would sit idle.
        if missing() == 0 {
            self.writer.give_up_repair_place();
            return;
        }
        let Some(_turn) = RepairTurn::take(&self.writer, &self.round_due) else {
            self.writer.give_up_repair_place();
            return;
        };
        let flush_due = || self.flush_due();
        let (before, given_up) = (missing(), self.writer.index_repairs_given_up());
        let repaired = self.writer.indexes_pass(&flush_due).await;
        if let Err(error) = &repaired {
            tracing::warn!(tenant = %self.id, %error, "a segment was not given its index file");
        }
        // A file a read copy lacked alone is taken up with no commit.
        let after = missing();
        let went_on = after > 0 && (matches!(repaired, Ok(Some(_))) || after < before);
        // The one given up on waits now, so this comes to each in turn once
        // and then asks no more.
        let next =
            self.writer.index_repairs_given_up() > given_up && self.writer.index_repair_due();
        if went_on || next {
            self.round_due.notify_one();
        }
    }

    /// Clean up and pass over the rows as often as
    /// [`Settings::clean_at_least_every`] says, from the round's start,
    /// until `merges_ended` says the merges beside this are done. A merge
    /// may wait for its turn for as long as other tenants' merges take, and
    /// build for minutes, and neither is to hold these up. Timed from the
    /// round's start however overdue a clean is, so that a merge about to
    /// plan has the lock first; with `grace` as the round read it.
    ///
    /// Asked only between one clean and the next, so that no merge ending
    /// cuts a clean part way, nor does anything else but what ends the
    /// tenant's task with it. Nothing here runs on a hold that may be lost,
    /// any more than a round is begun on one. A clean holds the building
    /// lock, and so may hold its own tenant's merge up at its commit, which
    /// gives its turn back past [`vellev_storage::TURN_IDLE_AT_MOST`].
    async fn tidied_beside_merges(&self, merges_ended: &tokio::sync::Notify, grace: Duration) {
        let every = self.clean_at_least_every.max(TIDIED_AT_LEAST_APART);
        let mut tried = Instant::now();
        let mut lapsed = false;
        loop {
            let wait = match lapsed {
                true => TIDIED_AT_LEAST_APART,
                false => every.saturating_sub(tried.elapsed()),
            };
            tokio::select! {
                biased;
                () = merges_ended.notified() => return,
                () = tokio::time::sleep(wait) => {}
            }
            lapsed = !self.held();
            if lapsed {
                continue;
            }
            tried = Instant::now();
            // A clean would hold a spared tenant past its merge.
            if self.writer.merges_spared() {
                continue;
            }
            match self.cleaned(grace).await {
                Ok(_) => self.rows_passed().await,
                Err(error) => {
                    tracing::warn!(tenant = %self.id, %error, "cleaning up beside a merge failed");
                }
            }
        }
    }

    /// Clean again, between rounds, after a clean that ran out of time part
    /// way down a long chain: it goes on from what that one read. It gives
    /// way to anything else that waits for the building lock, and is left
    /// while a flush is due, so it holds up neither the tenant's flushes nor
    /// its merges; and it holds nothing that another tenant waits for.
    async fn cleaned_again(
        &self,
        coordinator: &dyn Coordinator,
        default_window: Duration,
        grace: Duration,
    ) -> Result<()> {
        if self.writer.merges_spared() || self.flush_due() {
            return Ok(());
        }
        let window = restore_window(coordinator, &self.id, default_window).await?;
        let grace = window.saturating_add(grace);
        loop {
            self.not_lost()?;
            let cleaned = self
                .writer
                .clean_yielding(grace, &|| self.hold.is_lost())
                .await;
            let deleted = cleaned.map_err(|error| self.failed(error))?;
            if deleted < Writer::CLEANED_AT_ONCE {
                if !self.writer.clean_unfinished() {
                    *self.cleaned_at() = Instant::now();
                }
                return Ok(());
            }
        }
    }

    /// When the tenant was last cleaned up all through, or opened.
    fn cleaned_at(&self) -> std::sync::MutexGuard<'_, Instant> {
        self.cleaned_at.lock().expect("cleaned lock")
    }

    /// Forget the commits the tenant can no longer go back to, then merge
    /// its segments and delete the files no restore within its window
    /// needs, kept `grace` longer; then give any segment from before
    /// curves the curve of its rows (recall note, R9.5). Cleaning up and
    /// the curves go on beside the merges, should those take long; what
    /// forgets commits comes first, and waits for the next round. Returns
    /// how many files were deleted at the round's end.
    async fn maintained(
        &self,
        coordinator: &dyn Coordinator,
        default_window: Duration,
        grace: Duration,
    ) -> Result<Option<usize>> {
        let window = restore_window(coordinator, &self.id, default_window).await?;
        coordinator.forget_history(&key(&self.id), window).await?;
        let grace = window.saturating_add(grace);
        let merges_ended = tokio::sync::Notify::new();
        let refused = self.writer.merges_refused();
        let merged = async {
            let merged = self.merged().await;
            self.say_unclustered();
            merges_ended.notify_one();
            merged
        };
        // Joined: each runs to its end, a clean under way as the merges end
        // included. Losing the hold aborts the task, and with it both.
        let tidied = self.tidied_beside_merges(&merges_ended, grace);
        let (merged, ()) = tokio::join!(merged, tidied);
        // A merge that fails, as on a disk that fills, may be over long
        // before a clean beside it was due, and cleaning up is what frees
        // that disk: so it comes all the same, and the failure is the
        // round's once it has. One that was skipped for want of room found
        // nothing to fail on, and comes here as any other.
        // A round whose merge was stopped does not count as made, with a
        // merge due still.
        let stopped = matches!(merged, Err(NodeError::MergeStopped(_)));
        if self.writer.is_closed() {
            // Not made, and no failure to warn of.
            if stopped {
                return Ok(None);
            }
            merged?;
            return Ok(Some(0));
        }
        // A spared tenant's round ends with its merge, with no clean or rows
        // pass to keep the tenant past it, and does not count as made; so
        // does one whose merge was refused. A merge that failed is cleaned
        // up after all the same, as that may free the disk it failed on.
        let spared = (merged.is_ok() || stopped) && self.writer.merges_spared();
        if spared || self.writer.merges_refused() != refused {
            if !stopped {
                merged?;
            }
            return Ok(None);
        }
        // A stopped one cleans up and passes over the rows only if overdue,
        // as the stop may be for memory; never doing so would leave a tenant
        // whose merges are all stopped uncleaned for good.
        if stopped {
            if self.cleaned_unless(grace, &|| true).await?.is_some() {
                self.rows_passed().await;
            }
            return Ok(None);
        }
        // The round ends here if cleaning up was left for a later round:
        // the flush due goes first, and the rest is done then.
        let flush_due = || self.flush_due();
        let cleaned = self.cleaned_unless(grace, &flush_due).await;
        merged?;
        let Some(deleted) = cleaned? else {
            return Ok(Some(0));
        };
        self.rows_passed().await;
        self.reindexed().await;
        Ok(Some(deleted))
    }

    /// A failure of the writer's, as its caller should see it, noting
    /// that the tenant must be opened afresh if the writer is closed now:
    /// whether it is, not how the failure reads, says so, as a refusal or
    /// a restore under way leave it open, and a commit that failed for
    /// any reason closes it. A writer, or the committer in front of it,
    /// that says it is closed is gone for good too.
    fn failed(&self, error: StorageError) -> NodeError {
        if self.writer.is_closed() || matches!(error.root(), StorageError::Closed) {
            self.hold.lose(Lost::Lease);
        }
        self.told(error)
    }

    /// A failure of the writer's as its caller should see it.
    fn told(&self, error: StorageError) -> NodeError {
        match error.root() {
            StorageError::Coordinator(CoordinatorError::UnknownPartition(_)) => {
                NodeError::UnknownTenant(self.id.clone())
            }
            _ => error.into(),
        }
    }
}

/// A let-go flush's [`Stop`], stopped as it is dropped: at the deadline's
/// cut, or with the sweep, so that the flush's build, off the async
/// threads and not dropped with it, gives up either way.
struct StopOnDrop(Stop);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// How the flush made before a tenant is let go ended, short of failing.
enum LetGoFlush {
    /// It went through, or there was nothing to flush.
    Done,
    /// Cut by the sweep's deadline before its commit, or never reached: its
    /// rows replay.
    Skipped,
    /// Cut in its commit, which closed the writer: its rows replay unless
    /// its commit landed.
    Unknown,
    /// Not made, as the hold on the tenant was lost before it began:
    /// superseded, as by the tenant opened here again.
    Superseded,
    /// Not made, as the writer had closed, its hold intact, as after a
    /// commit whose outcome is unknown: its rows replay unless that commit
    /// landed.
    Closed,
}

impl LetGoFlush {
    /// Why it counts as skipped, if it does: not made, or not known to have
    /// landed, while its tenant's hold was intact.
    fn skipped_because(&self) -> Option<&'static str> {
        match self {
            Self::Done | Self::Superseded => None,
            Self::Skipped => Some("flush before letting go skipped; the next opener replays its rows"),
            Self::Unknown => Some("flush before letting go cut in its commit; its rows replay unless its commit landed"),
            Self::Closed => Some("flush before letting go not made: the writer had closed; its rows replay unless its last commit landed"),
        }
    }
}

/// What `work` comes to, if it ends before `deadline`. Unlike
/// `tokio::time::timeout_at`, it never polls `work` once the deadline has
/// passed, so that work that has yet to begin does not.
async fn before<T>(deadline: Instant, work: impl Future<Output = T>) -> Option<T> {
    unless(tokio::time::sleep_until(deadline), work).await
}

/// What `work` comes to, if it ends before `over` does: never polled once
/// `over` has ended.
async fn unless<T>(over: impl Future<Output = ()>, work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        () = over => None,
        done = work => Some(done),
    }
}

/// The releases of a sweep's let-gos, or of shutdown: at most
/// [`Settings::releases_at_once`] at once, each as it is let go, and all of
/// them over [`Settings::release_within`] after the last of the sweep's
/// flushes ends, or after the flushes' deadline if that comes first.
struct Releases {
    at_once: Semaphore,
    within: Duration,
    flush_deadline: Instant,
    /// How many of the sweep's let-gos have yet to end their flush.
    flushing: AtomicUsize,
    /// When the last of them did.
    flushed: watch::Sender<Option<Instant>>,
}

impl Releases {
    fn new(settings: &Settings, flush_deadline: Instant, flushing: usize) -> Self {
        Self {
            at_once: Semaphore::new(settings.releases_at_once),
            within: settings.release_within,
            flush_deadline,
            flushing: AtomicUsize::new(flushing),
            flushed: watch::Sender::new(None),
        }
    }

    fn unflushed(settings: &Settings) -> Self {
        Self::new(settings, Instant::now(), 0)
    }

    /// One of the sweep's let-gos has ended its flush.
    fn flush_ended(&self) {
        if self.flushing.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.flushed.send_replace(Some(Instant::now()));
        }
    }

    /// Ends [`Settings::release_within`] after the flushes end, or after
    /// their deadline if that comes first.
    async fn over(&self) {
        let mut flushed = self.flushed.subscribe();
        let ended = tokio::select! {
            biased;
            at = flushed.wait_for(Option::is_some) => at.ok().and_then(|at| *at),
            () = tokio::time::sleep_until(self.flush_deadline) => None,
        };
        let ended = ended.map_or(self.flush_deadline, |at| at.min(self.flush_deadline));
        tokio::time::sleep_until(ended + self.within).await;
    }
}

type Opening = Arc<WriterOpening>;

/// How a writer's opening stands, as a read waiting for it is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Opening,
    Opened,
    Failed,
}

/// A writer being opened or open, and what a read waits on while it opens
/// (node memory note, M6a).
#[derive(Debug, Default)]
pub(crate) struct WriterOpening {
    cell: OnceCell<Arc<Tenant>>,
    /// Told by the task that announced the opening as it ends, and closed
    /// should that task end with nothing said, which reads as failed.
    outcome: Mutex<Option<watch::Receiver<Outcome>>>,
    /// Why the last opening that failed did, or that its writer was given up
    /// as it opened, for those that waited for it.
    failed: Mutex<Option<NodeError>>,
    /// The requests that wait for an opening, and would be told why it
    /// failed. Counted under the node's lock, while the entry is in its map.
    followers: AtomicUsize,
}

/// Who asks for a tenant: after panics a request waits before it is opened
/// again, and a restore does not.
#[derive(Debug, Clone, Copy)]
enum Opener {
    Request,
    Restore,
}

/// Held by an opening's task: takes out, as it is dropped, an entry that
/// never opened, however the task ends.
struct UnopenedEntry<'a> {
    node: &'a Inner,
    tenant: &'a TenantId,
    opening: &'a Opening,
}

impl Drop for UnopenedEntry<'_> {
    fn drop(&mut self) {
        // Counted before the entry leaves, so that whoever finds it gone
        // finds the panic counted.
        if std::thread::panicking() {
            self.node.open_panicked(self.tenant);
        }
        let mut open = self.node.opened();
        let unopened = open
            .tenants
            .get(self.tenant)
            .is_some_and(|held| Arc::ptr_eq(held, self.opening) && held.get().is_none());
        if unopened {
            open.tenants.remove(self.tenant);
        }
    }
}

impl std::ops::Deref for WriterOpening {
    type Target = OnceCell<Arc<Tenant>>;

    fn deref(&self) -> &Self::Target {
        &self.cell
    }
}

impl WriterOpening {
    /// Say the tenant is opening, unless it is open or said to be already:
    /// what to tell the outcome on. Under the node's lock, as the entry is
    /// made or found, so that no read finds an opening unannounced.
    fn announce(&self) -> Option<watch::Sender<Outcome>> {
        if self.cell.get().is_some() || self.waiting().is_some() {
            return None;
        }
        let (tell, outcome) = watch::channel(Outcome::Opening);
        *self.outcome.lock().expect("outcome lock") = Some(outcome);
        Some(tell)
    }

    /// What to wait on, if the tenant is opening now.
    pub(crate) fn waiting(&self) -> Option<watch::Receiver<Outcome>> {
        if self.cell.get().is_some() {
            return None;
        }
        let outcome = self.outcome.lock().expect("outcome lock");
        let outcome = outcome.as_ref()?;
        let open_still = *outcome.borrow() == Outcome::Opening && outcome.has_changed().is_ok();
        open_still.then(|| outcome.clone())
    }
}

impl NodeError {
    /// The storage failure this is, if it is one.
    fn storage(&self) -> Option<&StorageError> {
        match self {
            Self::Storage(error) => Some(error),
            Self::OpenFailed(error) => Some(error),
            _ => None,
        }
    }

    /// What an opening of `tenant` failed with, as told to its opener, and as
    /// kept for those that waited for it: a storage failure is shared
    /// between them.
    fn told_twice(self, tenant: &TenantId) -> (Self, Self) {
        match self {
            Self::Storage(failure) => {
                let shared = Arc::new(failure);
                (Self::OpenFailed(shared.clone()), Self::OpenFailed(shared))
            }
            other => {
                let again = other.again(tenant);
                (other, again)
            }
        }
    }

    /// The failure of an opening of `tenant`, again. One an opening is not
    /// known to end with is told as a lost hold is, to ask again: whoever
    /// waited has had no write begun, and the next to ask opens the tenant
    /// itself and is told what is wrong.
    fn again(&self, tenant: &TenantId) -> Self {
        match self {
            Self::OpenFailed(shared) => Self::OpenFailed(shared.clone()),
            Self::UnknownTenant(tenant) => Self::UnknownTenant(tenant.clone()),
            Self::Elsewhere { tenant, holder } => Self::Elsewhere {
                tenant: tenant.clone(),
                holder: holder.clone(),
            },
            Self::Stopped => Self::Stopped,
            Self::DatabaseBehind => Self::DatabaseBehind,
            Self::DatabaseRenewed => Self::DatabaseRenewed,
            Self::DatabaseUnchecked(why) => Self::DatabaseUnchecked(why.clone()),
            Self::OpenStalled(tenant) => Self::OpenStalled(tenant.clone()),
            Self::OpenRefused(tenant) => Self::OpenRefused(tenant.clone()),
            Self::CopyHeld { tenant, wait } => Self::CopyHeld {
                tenant: tenant.clone(),
                wait: *wait,
            },
            _ => Self::Lost(tenant.clone()),
        }
    }
}

/// Warn once, with their count, of the leases `by` releases did not send
/// in time.
fn warn_unsent(sent: impl IntoIterator<Item = bool>, by: &str) {
    let unsent = sent.into_iter().filter(|sent| !sent).count();
    if unsent > 0 {
        tracing::warn!(unsent, "leases not released: {by} releases ran out of time");
    }
}

/// How many of the tenants slowest to be handed over a node names in its
/// log as it shuts down.
const SLOWEST_LOGGED: usize = 3;

/// What became of a tenant's opening as its node shut down.
enum HandedOver {
    Released(Released),
    /// It had not opened: there was no lease, or its opening gave it up.
    Unopened,
    /// It was still opening when the releases were over.
    LeftOpening,
}

/// A tenant whose lease a node shutting down gave up, with how long after
/// the node began to give them up each step had ended.
struct Released {
    tenant: TenantId,
    /// Its opening, if one was under way.
    opened: Duration,
    /// Its release, its wait for a turn included.
    released: Duration,
    /// Whether the release was sent in time. One sent that failed or was
    /// not answered is warned of on its own.
    sent: bool,
}

/// Lose the hold of an opening shutdown did not wait for, once it opens,
/// on a task of its own: at once, not at its next renewal, so that no
/// flush commits in between.
fn lost_once_opened(opening: Opening) {
    tokio::spawn(async move {
        let unopened = || async { Err(NodeError::Stopped) };
        if let Ok(tenant) = opening.get_or_try_init(unopened).await {
            tenant.work.hold.lose(Lost::Shutdown);
        }
    });
}

/// How many tries of a restore by others one caller waits for before it is
/// told a restore is running, rather than making a try of its own.
const RESTORE_WAITS: usize = 3;

/// An open that replays much builds a segment whenever its unflushed rows
/// come to this part of the node's bound on them: 1/32 of the memory limit at
/// the default bound, 64 MiB at 2 GiB and 128 MiB at 4 GiB. Past it, the open
/// needs uploads to work. It bounds the rows not yet in a segment, not all an
/// open holds.
const LOTS_OF_THE_BOUND: usize = 4;

/// See [`Settings::open_answer_within`].
const OPEN_ANSWER_WITHIN: Duration = Duration::from_secs(25);

/// What one told that a tenant is still opening is told to wait.
const OPENING_ASKED_AGAIN: Duration = Duration::from_secs(15);

/// See [`Settings::open_passed_after`].
const OPEN_PASSED_AFTER: Duration = Duration::from_secs(60);

/// How long a tenant or copy is kept after it was last used, whatever the
/// memory budget.
const RESIDENT_AT_LEAST: Duration = Duration::from_secs(1);

/// The default [`Settings::spared_at_most`].
pub const SPARED_AT_MOST: Duration = Duration::from_secs(15 * 60);

/// The default [`Settings::let_go_flush_within`].
pub const LET_GO_FLUSH_WITHIN: Duration = Duration::from_secs(30);

/// The default [`Settings::let_go_flushes_at_once`].
pub const LET_GO_FLUSHES_AT_ONCE: usize = 2;

/// The default [`Settings::release_within`].
pub const RELEASE_WITHIN: Duration = Duration::from_secs(5);

/// The most [`Settings::let_go_flush_within`] and
/// [`Settings::release_within`] can each be: a day, far past any use, and
/// far short of what a deadline set by them would overflow.
pub const LET_GO_TIME_AT_MOST: Duration = Duration::from_secs(24 * 60 * 60);

/// The default [`Settings::releases_at_once`].
pub const RELEASES_AT_ONCE: usize = 4;

/// The least time from the start of one clean beside a tenant's merges to
/// the start of the next, whatever [`Settings::clean_at_least_every`] says,
/// and how often a lapsed hold is looked at meanwhile: of none at all, they
/// would run back to back. One longer than this is followed at once.
const TIDIED_AT_LEAST_APART: Duration = Duration::from_secs(1);
/// How long after a clean that ran out of time part way down a long chain it
/// is tried again, rather than at the next round.
const CLEAN_AGAIN_AFTER: Duration = Duration::from_secs(60);

/// The least time between sweeps that uses of tenants ask for (see
/// `Inner::sweep_soon`). Over the budget every use asks for one, and with
/// nothing to let go, coalesced, they would run back to back for as long
/// as uses come, each taking the node's lock twice. A quarter of
/// [`RESIDENT_AT_LEAST`]: a tenant used within that is kept whatever a
/// sweep finds, so sweeping more often lets nothing more go, and four
/// looks a second still answer an open that takes the node over its
/// budget long before what it holds grows much further. The node's own
/// sweeps, a second apart at the least, and [`Node::sweep_now`] are not
/// held to it.
pub const SWEEPS_SPACED: Duration = Duration::from_millis(250);

/// A tenant written for or copied, as a sweep finds it.
struct Held {
    id: TenantId,
    kind: Kind,
    unused: Duration,
    /// What it is held to the budget at: `reckoned` and its charge.
    size: usize,
    /// What it is reckoned to take, its charge left out.
    reckoned: usize,
    /// How long it must have gone unused before loads and charges may have it
    /// let go.
    keep_for: Duration,
    /// A copy warming opened that nobody has read.
    warmed: bool,
}

enum Kind {
    Writer(Opening, Arc<Tenant>),
    Copy(reading::Following, Arc<reading::Followed>),
}

/// A tenant taken out to be let go, and its building lock, taken with it:
/// held through the flush before it is let go, and until the hold on it is
/// lost. So nothing else has the lock in between, and what queues for it ends
/// with the hold.
struct Going {
    tenant: Arc<Tenant>,
    /// `None` for one taken at the end of its spare with its lock busy,
    /// which is not flushed.
    building: Option<BuildingHeld>,
    /// This and the two after it are only for what is recorded of the let-go,
    /// and kept only while a bench keeps records: that the tenant is closing,
    /// the merge under way as it was taken, and whether the take stopped one.
    closing: Option<Closing>,
    merge: Option<MergeAt>,
    stopped: bool,
}

/// What a sweep took out of what the node holds, and what it chose and
/// could not.
#[derive(Default)]
struct Taken {
    /// The tenants written for, taken out and still to be let go.
    going: Vec<Going>,
    /// The tenants written for that it kept, left as they are, in the
    /// order they were chosen.
    kept: Vec<Kept>,
    /// How many chosen, written for or copied, it kept, by why.
    kept_by: KeptBySweeps,
    /// About how many bytes what was taken out held.
    freed: usize,
    /// And as it was reckoned, its charges left out.
    freed_reckoned: usize,
    /// How many were taken out for being idle, and for the budget.
    idle: u64,
    for_budget: u64,
    /// [`Settings::spared_at_most`].
    spared_at_most: Duration,
    /// Whether a bench keeps records.
    keeping: bool,
}

impl Taken {
    /// Take `held` out of `open` if it is still the one held and nobody but
    /// the node and this sweep has it, nor is opening it, its building lock
    /// is free, no merge of its has planned and no rows pass of its holds
    /// its segments; else keep it, for a later sweep to look at, as a sweep
    /// waits on no lock of a tenant's. A tenant kept that nothing else holds
    /// is spared if its merge has planned or its building lock is busy, and
    /// one spared for [`Settings::spared_at_most`] is taken whatever it is
    /// at. A tenant taken has no merge or rows pass begin on it from then on,
    /// and the merge queued for a turn is stopped and counted here. Counted
    /// as taken out for the budget, or for being idle.
    fn take(&mut self, open: &mut Open, held: &Held, for_budget: bool) {
        if !self.taken(open, held, for_budget) {
            return;
        }
        match for_budget {
            true => self.for_budget += 1,
            false => self.idle += 1,
        }
    }

    /// Take the tenant `held` out of `open`, to be flushed under `building`
    /// if it has it, and let go.
    fn go(
        &mut self,
        open: &mut Open,
        held: &Held,
        tenant: &Arc<Tenant>,
        building: Option<BuildingHeld>,
        (merge, stopped): (Option<MergeAt>, bool),
    ) -> bool {
        open.tenants.remove(&held.id);
        let tenant = tenant.clone();
        let closing = self.keeping.then(|| open.closing.enter(held.id.clone()));
        self.going.push(Going {
            tenant,
            building,
            closing,
            merge,
            stopped,
        });
        self.freed += held.size;
        self.freed_reckoned += held.reckoned;
        true
    }

    /// As [`Self::take`], saying whether it was taken out.
    fn taken(&mut self, open: &mut Open, held: &Held, for_budget: bool) -> bool {
        match &held.kind {
            Kind::Writer(opening, tenant) => {
                let same = open
                    .tenants
                    .get(&held.id)
                    .is_some_and(|now| Arc::ptr_eq(now, opening));
                let unheld = Arc::strong_count(opening) == 2 && Arc::strong_count(tenant) == 2;
                let free_of_others = same && unheld;
                let spared_out = free_of_others
                    && (tenant.work.spared_since())
                        .is_some_and(|since| since.elapsed() >= self.spared_at_most);
                // The lock before what is asked of the merges, so that a
                // tenant whose lock is busy is kept and no merge is stopped
                // for nothing. The mark and the stop are ordered by the
                // merge's own lock, not by this one: a merge that has not
                // marked yet is stopped here, with its turn.
                let building = free_of_others
                    .then_some(tenant)
                    .and_then(|tenant| tenant.work.writer.building_if_free());
                // Read before the merges are asked anything, which may stop
                // the one under way.
                let merge = (self.keeping && free_of_others)
                    .then(|| tenant.work.writer.merge_at())
                    .flatten();
                let asked = building
                    .map(|building| (tenant.work.writer.end_merges_unless_held(), building));
                let mut worked_on = false;
                let building = match asked {
                    Some((MergesEnded::Ended { stopped }, building)) => {
                        if stopped {
                            tenant.work.hold.stops.count(Lost::LetGo);
                        }
                        tenant.work.spare_taken(|spares| &spares.merge_ended);
                        return self.go(open, held, tenant, Some(building), (merge, stopped));
                    }
                    Some((MergesEnded::Planned, building)) => {
                        worked_on = true;
                        if !spared_out {
                            tenant.work.spare();
                        }
                        Some(building)
                    }
                    // A pass is short, and no merge of it has planned.
                    Some((MergesEnded::RowsPassing, building)) => {
                        worked_on = true;
                        Some(building)
                    }
                    None => {
                        if free_of_others && !spared_out {
                            tenant.work.writer.spare_merges();
                            tenant.work.spare();
                        }
                        None
                    }
                };
                if spared_out {
                    // Stopped at the take, not when the hold is lost, so that
                    // it does not run on while this waits to flush.
                    let stopped = tenant.work.writer.close_merges();
                    if stopped {
                        tenant.work.hold.stops.count(Lost::LetGo);
                    }
                    tenant.work.spare_taken(|spares| &spares.bound);
                    return self.go(open, held, tenant, building, (merge, stopped));
                }
                if same {
                    let why = match free_of_others && !worked_on {
                        true => KeptFor::Building,
                        false => KeptFor::Held,
                    };
                    self.kept_by.count(why);
                    self.kept.push(Kept {
                        tenant: tenant.clone(),
                        why,
                        for_budget,
                    });
                }
                false
            }
            Kind::Copy(following, copy) => {
                let same = open
                    .followers
                    .get(&held.id)
                    .is_some_and(|now| Arc::ptr_eq(now, following));
                if same && Arc::strong_count(following) == 2 && Arc::strong_count(copy) == 2 {
                    open.drop_copy(&held.id);
                    self.freed += held.size;
                    self.freed_reckoned += held.reckoned;
                    return true;
                } else if same {
                    self.kept_by.count(KeptFor::Held);
                }
                false
            }
        }
    }
}

/// A spell of a tenant kept by sweeps over the budget, for one reason: from
/// the first sweep that kept it so to the last.
#[derive(Debug)]
struct KeptSpell {
    why: KeptFor,
    first: Instant,
    last: Instant,
    partition: String,
}

impl KeptSpell {
    /// How long it has run, to the last sweep that kept it.
    fn took(&self) -> Duration {
        self.last.saturating_duration_since(self.first)
    }

    /// Its events as it stands at `upper`, the first sweep that did not
    /// keep it, or the read of one still open: how long it ran, and its
    /// upper end.
    fn timed(&self, upper: Instant) -> [(Timed, Duration); 2] {
        let up_to = upper.saturating_duration_since(self.first);
        [
            (Timed::Kept(self.why), self.took()),
            (Timed::KeptUpTo(self.why), up_to),
        ]
    }
}

/// A tenant written for that a sweep kept: what it holds, why, and
/// whether it was chosen for the budget.
struct Kept {
    tenant: Arc<Tenant>,
    why: KeptFor,
    for_budget: bool,
}

/// What a test has writers' openings do before they begin: see
/// [`Node::hold_openings`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OpeningHeld {
    #[default]
    Not,
    Waiting,
    Dies,
}

/// The tenants a sweep has taken out and not yet let go of, each with how
/// many times: for what is recorded beside a copy's open, and nothing else.
/// Its lock is held for no other.
#[derive(Debug, Default, Clone)]
struct Closings(Arc<Mutex<HashMap<TenantId, usize>>>);

impl Closings {
    fn enter(&self, tenant: TenantId) -> Closing {
        let mut closing = self.0.lock().expect("closing lock");
        *closing.entry(tenant.clone()).or_default() += 1;
        Closing(self.clone(), tenant)
    }

    fn has(&self, tenant: &TenantId) -> bool {
        self.0.lock().expect("closing lock").contains_key(tenant)
    }
}

/// One such, until dropped.
#[derive(Debug)]
struct Closing(Closings, TenantId);

impl Drop for Closing {
    fn drop(&mut self) {
        let mut closing = self.0 .0.lock().expect("closing lock");
        if let Some(count) = closing.get_mut(&self.1) {
            *count -= 1;
            if *count == 0 {
                closing.remove(&self.1);
            }
        }
    }
}

#[derive(Debug, Default)]
struct Open {
    tenants: HashMap<TenantId, Opening>,
    closing: Closings,
    followers: reading::Followers,
    /// The copies taken out of `followers` that are not yet freed.
    dropped: HashMap<TenantId, Vec<reading::Gone>>,
    /// The tenants no new copy may be begun of, each with how many writer's
    /// opens say so and what closes as the last of them stops: see
    /// [`reading::NoNewCopy`].
    held_back: HashMap<TenantId, (usize, tokio::sync::watch::Sender<()>)>,
    /// The tenants whose copy was let go in the last minute as it was ahead
    /// of the committed state: see [`reading::Reopened`].
    reopened: HashMap<TenantId, reading::Reopened>,
    stopped: bool,
    /// The tenants a restore from another store has opened where their
    /// files in the primary store are lost, one at a time: such a tenant
    /// is never among `tenants`, and a read or write of it is told a
    /// restore is running (`Node::tenant`) until the restore lets go.
    lost: HashSet<TenantId>,
}

#[derive(Debug)]
struct Inner {
    ledger: Option<Arc<Ledger>>,
    /// Where the files of every backup of this node wait to be copied.
    copying: vellev_storage::backups::Places,
    /// What pruning backups remembers of their records.
    summaries: vellev_storage::summaries::Summaries,
    /// The tenants given up in the last [`GIVEN_UP_AGAIN_AFTER`] for a
    /// model this node cannot run.
    unable: Mutex<HashMap<TenantId, GivenUp>>,
    coordinator: Arc<dyn Coordinator>,
    blobs: Arc<dyn Blobs>,
    embedders: Arc<Embedders>,
    settings: Settings,
    open: Mutex<Open>,
    marks: mark::Marks,
    /// When object storage last answered a readiness check.
    store_answered: Mutex<Option<Instant>>,
    keys: Keys,
    /// How many writers and copies for reads this node has opened.
    writers_opened: AtomicU64,
    copies_opened: AtomicU64,
    /// Copies let go as they were ahead of the committed state (DW-1190).
    copies_reopened: AtomicU64,
    /// Reads that waited for a writer's opening, by whether it opened.
    reads_waited: [AtomicU64; 2],
    /// The tenants no copy is opened of, as their writer replays.
    replays: Arc<reading::Replays>,
    /// Openings given up as the node's copy of the tenant did not go.
    opens_given_up: AtomicU64,
    /// See [`Node::hold_openings`].
    openings_held: watch::Sender<OpeningHeld>,
    limits: Arc<Limits>,
    /// The tenants purged lately whose cached files this node has dropped.
    dropped: Mutex<std::collections::HashSet<TenantId>>,
    /// The newest file format the cluster was seen to write; it never
    /// falls.
    cluster_format: AtomicU16,
    /// The format every writer this node opens writes: the cluster's, as
    /// far as this release reads it. 0 until the cluster's is first seen,
    /// which a writer takes as format 1. It never falls.
    ///
    /// `max_format` bounds how far this node raises the cluster's format,
    /// not what it writes once the cluster writes a format: that rose only
    /// as every node registered read it, so each can read what any writes,
    /// and a node that wrote older would fail to checkpoint a tenant
    /// another had given what only the newer format holds.
    writes_format: Arc<AtomicU16>,
    /// See [`Node::replays_without_lots`].
    replays_without_lots: Arc<AtomicU64>,
    /// Flushes failed and writes refused for them, on every tenant.
    flushing: Arc<FlushCounts>,
    /// The bytes of unflushed rows held across the tenants.
    unflushed: Arc<unflushed::Unflushed>,
    /// The writes waiting for their vectors, on every tenant.
    embed_waits: Arc<embed_waits::EmbedWaits>,
    /// Which opens run at once.
    opens: Arc<opens::Queue>,
    /// The warm list, and the warming that reads it.
    warm: warm::Warm,
    /// The merge builds of every tenant this node writes for, taken in
    /// turns, at most [`MERGE_BUILDS`] at once.
    merge_builds: Arc<MergeBuilds>,
    /// How far over the memory budget the last sweep left the node.
    over_budget: AtomicU64,
    /// The loads under way on this node, and what they hold.
    loads: Arc<Loads>,
    /// What the last sweep found the node holding: see [`Node::census`].
    census: Mutex<Census>,
    /// Held across a sweep, so that no two run at once: each would hold
    /// what the other must find held by nothing else, and keep it.
    sweeping: Arc<tokio::sync::Mutex<()>>,
    /// A sweep was asked for while one ran: the one running sweeps once
    /// more as it ends (see [`Inner::sweep_soon`]).
    sweep_again: AtomicBool,
    /// How many sweeps have begun.
    sweeps_begun: AtomicU64,
    /// When the last sweep began: those uses ask for are spaced from it.
    /// Tokio's time, so that spacing follows `tokio::time::pause()`.
    last_swept: Mutex<Option<Instant>>,
    /// One waits to sweep, spaced, not yet holding [`Inner::sweeping`].
    sweep_queued: AtomicBool,
    /// The node's own sweep was asked for, not held to [`SWEEPS_SPACED`].
    sweep_on_time: AtomicBool,
    /// Where a test holds each sweep as it is about to take tenants out.
    sweep_hold: Mutex<Option<Arc<SweepHold>>>,
    /// Where a test holds each opening once its load has ended.
    publish_hold: Mutex<Option<Arc<SweepHold>>>,
    /// Set as the node shuts down: from then on it renews no hold.
    renewals_stopped: Arc<AtomicBool>,
    /// The task that backs tenants up of the node's own accord, while there
    /// is one (DW-688).
    backing: Mutex<Option<JoinHandle<()>>>,
    /// Told as the node shuts down, to end the wait between that task's
    /// rounds.
    backing_stopped: Arc<Notify>,
    /// The tasks that let go claims on backups dropped unreleased.
    releasing: backing::Releasing,
    /// When the node was made: how old its census is until its first sweep.
    started: Instant,
    /// How many tenants sweeps chose to let go but kept, by why.
    kept_by_sweeps: Mutex<KeptBySweeps>,
    /// Why each tenant sweeps over the budget have kept has been kept so,
    /// when the first and the last sweep to keep it so ran, and its
    /// partition: see [`Self::kept_spells`].
    kept_since: Mutex<HashMap<TenantId, KeptSpell>>,
    /// How many merges sweeps have stopped so that a tenant over the
    /// budget could be let go.
    stopped_for_budget: AtomicU64,
    spares: Arc<SpareCounts>,
    /// How many merges losing a hold on a tenant has stopped.
    merges_stopped: Arc<StopCounts>,
    leases: Arc<LeaseCounts>,
    /// How many tenants, written for or copied, sweeps have let go: those
    /// idle, and those let go for the memory budget.
    let_go_idle: AtomicU64,
    let_go_for_budget: AtomicU64,
    let_go_flushes_skipped: AtomicU64,
    /// What the node has to report of backups: how they have gone, and how
    /// long tenants have gone without one.
    backup_stats: backing::Stats,
    shipping: shipping::Shipping,
    log_plans: log_plan::LogPlans,
    /// What the watch of the hard line remembers between its looks.
    hard_line: hard_line::Watch,
    /// How many tenants were given up as their maintenance panicked.
    given_up: Arc<AtomicU64>,
    /// The tenants whose openings ended in a panic lately.
    panicked: Arc<Panicked>,
    /// Where every writer this node opens times its background work.
    timings: Arc<Timings>,
}

/// Flushes that failed, and writes refused while they did.
#[derive(Debug, Default)]
struct FlushCounts {
    failed: AtomicU64,
    backlogged: AtomicU64,
}

/// One pass making the curves of segments' rows at a time on this node:
/// each is a pass over a segment's vectors, and after an upgrade every
/// clustered segment of every tenant needs one.
static ROWS_PASSES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

/// One index repair at a time on this node, apart from [`ROWS_PASSES`]: a
/// repair waits for its turn, builds and uploads, and no other tenant's
/// curves wait that out. A curve pass counts itself against the node's
/// merge memory, as the repair's build does.
static INDEX_REPAIRS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

/// The tenants that found [`INDEX_REPAIRS`] taken, first come first: the end
/// of each round that finds it free wakes the first that still lacks an index
/// file, the round that held it and one woken that did not come to take it
/// alike: see [`pass_on`].
static REPAIRS_WAITING: Mutex<VecDeque<Waiting>> = Mutex::new(VecDeque::new());

type Waiting = (Weak<Writer>, Weak<tokio::sync::Notify>);

fn repairs_waiting() -> std::sync::MutexGuard<'static, VecDeque<Waiting>> {
    REPAIRS_WAITING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The node's one index repair, held. Dropping it wakes nobody: the end of
/// the round that held it does, by [`pass_on`].
struct RepairTurn(#[allow(dead_code)] tokio::sync::SemaphorePermit<'static>);

impl RepairTurn {
    /// The turn for the tenant of `writer`, or `None`, the tenant noted to
    /// be woken through `round_due`, if another's repair has it. Both under
    /// the queue's lock, so that no [`pass_on`] comes between the two.
    fn take(writer: &Arc<Writer>, round_due: &Arc<tokio::sync::Notify>) -> Option<Self> {
        let mut waiting = repairs_waiting();
        let of_this = |(other, _): &Waiting| std::ptr::eq(other.as_ptr(), Arc::as_ptr(writer));
        match INDEX_REPAIRS.try_acquire() {
            Ok(permit) => {
                waiting.retain(|one| !of_this(one));
                Some(Self(permit))
            }
            Err(_) => {
                if !waiting.iter().any(of_this) {
                    waiting.push_back((Arc::downgrade(writer), Arc::downgrade(round_due)));
                }
                None
            }
        }
    }
}

/// Wake the first tenant waiting that still lacks an index file, taking it
/// and any before it off the queue.
fn wake_first(waiting: &mut VecDeque<Waiting>) {
    while let Some((writer, round_due)) = waiting.pop_front() {
        let (Some(writer), Some(round_due)) = (writer.upgrade(), round_due.upgrade()) else {
            continue;
        };
        if writer.partition().figures().index_missing > 0 {
            round_due.notify_one();
            break;
        }
    }
}

/// Wake the next tenant waiting for the repair, if nothing has it: one woken
/// before may not have come to take it.
fn pass_on() {
    let mut waiting = repairs_waiting();
    if INDEX_REPAIRS.available_permits() > 0 {
        wake_first(&mut waiting);
    }
}

/// [`pass_on`] as a round is left, however it ends, and count the round.
struct PassesOn<'a>(&'a AtomicU64);

impl Drop for PassesOn<'_> {
    fn drop(&mut self) {
        pass_on();
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Held by a tenant's maintenance task: as it ends, aborted or not, the
/// tenant waits for the repair no longer, and the next is woken.
struct LeavesRepairs(Weak<Writer>);

impl Drop for LeavesRepairs {
    fn drop(&mut self) {
        repairs_waiting().retain(|(writer, _)| !writer.ptr_eq(&self.0));
        pass_on();
    }
}

/// The node's one rows pass at a time, held: no tenant of this process
/// makes a rows pass, nor counts one, until it is dropped. Waits for a pass
/// under way to end first. Nothing in the node calls it. For tests that
/// show what a round does when another tenant's pass is under way.
#[doc(hidden)]
pub async fn hold_rows_passes() -> RowsPassesHeld {
    RowsPassesHeld(ROWS_PASSES.acquire().await.expect("never closed"))
}

/// The rows passes of this process held: see [`hold_rows_passes`].
#[doc(hidden)]
#[derive(Debug)]
pub struct RowsPassesHeld(#[allow(dead_code)] tokio::sync::SemaphorePermit<'static>);

/// The node's one index repair held: no tenant of this process is given an
/// index file until it is dropped. Waits for a repair under way to end
/// first. Nothing in the node calls it. For tests that show what a round
/// does when another tenant's repair is under way.
#[doc(hidden)]
pub async fn hold_index_repair_turn() -> IndexRepairHeld {
    IndexRepairHeld(INDEX_REPAIRS.acquire().await.expect("never closed"))
}

/// How many tenants of this process are waiting for the index repair. For
/// tests that order what they do on one being there.
#[doc(hidden)]
pub fn tenants_waiting_for_index_repair() -> usize {
    let waiting = repairs_waiting();
    let there = waiting
        .iter()
        .filter(|(writer, _)| writer.strong_count() > 0);
    there.count()
}

/// The index repair of this process held: see [`hold_index_repair_turn`].
#[doc(hidden)]
#[derive(Debug)]
pub struct IndexRepairHeld(#[allow(dead_code)] tokio::sync::SemaphorePermit<'static>);

/// The segments the tenants this node writes hold: those with an index file
/// (a clustered vector index for at least one of their collections) and the
/// rest, each with their rows as written: rows since replaced or deleted
/// are still counted, as are the rows of every collection a segment holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Segments {
    pub clustered: usize,
    pub clustered_rows: u64,
    pub plain: usize,
    pub plain_rows: u64,
    /// Segments as flushes and restores wrote them, which no merge has
    /// taken in yet, and their rows as written: the rows awaiting a merge.
    pub unmerged: usize,
    pub unmerged_rows: u64,
    /// Where the clustered indexes' probes come from.
    pub probes: Probes,
    /// Segments left as full, to be merged with no other, that have vectors
    /// with no clustered index.
    pub full_unclustered: usize,
    /// Segments with vectors due a clustered index that lack its file, as a
    /// restore that passed a damaged one over leaves them.
    pub index_missing: usize,
}

pub use vellev_storage::Probes;

impl Segments {
    fn add(&mut self, figures: &vellev_storage::Figures) {
        self.clustered += figures.clustered;
        self.clustered_rows += figures.clustered_rows;
        self.plain += figures.plain;
        self.plain_rows += figures.plain_rows;
        self.unmerged += figures.unmerged;
        self.unmerged_rows += figures.unmerged_rows;
        self.probes += figures.probes;
        self.full_unclustered += figures.full_unclustered;
        self.index_missing += figures.index_missing;
    }
}

/// How spells of tenants spared by sweeps have ended since the node
/// started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LetGoSpares {
    /// Let go once no merge held them.
    pub merge_ended: u64,
    /// Kept on: used again, or the node back within its budget.
    pub used: u64,
    /// Taken at [`Settings::spared_at_most`].
    pub bound: u64,
    /// Taken by the hard line on measured memory.
    pub line: u64,
}

/// The merges this node builds, as memory goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Merges {
    /// About how many bytes merges stopped and not yet ended hold, and
    /// what stores keep of those whose turns were let go, of which only the
    /// latter, [`Self::abandoned`], counts against the memory budget.
    pub draining: usize,
    /// About how many bytes stores keep of stopped or failed merges whose
    /// turns were let go for it, as the store held them too long.
    pub abandoned: usize,
    /// How many merge turns were let go so, since the node started.
    pub held_let_go: u64,
    /// How many merges sweeps have stopped for the memory budget: none, as
    /// a tenant is kept for its merge instead, and always 0.
    pub stopped_for_budget: u64,
    /// How many merges the hard line has stopped since the node started:
    /// each once, and counted in [`Self::stopped`] too, as `let_go`.
    pub hard_line_stops: u64,
    /// How many stale segments have been left as they were, their rewrite
    /// reckoned over the cap on a merge's build.
    pub over_cap: u64,
    /// How many merges gathered far more than was planned for them.
    pub over_plan: u64,
    /// How many merges losing a hold on a tenant has stopped or cut off
    /// since the node started, each once, by what first stopped it.
    pub stopped: MergesStopped,
    /// About how many bytes the largest merge build since the node started
    /// was reckoned to hold at its peak.
    pub largest: usize,
    /// About how many bytes merges hold now that gave their turns back to
    /// wait to commit: going on as any merge does, and so in no total a
    /// sweep answers.
    pub waiting_to_commit: usize,
}

/// How many merges losing a hold on a tenant has stopped, or cut off with
/// their task past where a stop ends them, since the node started, by why
/// the hold was lost, the hard line's stops among `let_go` whether or not the
/// tenant went: a sweep let the tenant go, its lease was lost or its
/// writer can write no more, it was dropped, or the node shut down. A merge
/// cut off in its commit may have landed all the same, and is counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MergesStopped {
    pub let_go: u64,
    pub lease: u64,
    pub drop: u64,
    pub shutdown: u64,
}

/// How many leases on tenants this node has taken, lost and given back,
/// each lease once, as [`Node::leases`] has them. Lost is a hold given up
/// because its lease ran out or was refused, or its writer could write no
/// more; a hold ended any other way (let go, dropped, shut down) is given
/// back, not lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LeaseChanges {
    pub acquired: u64,
    pub lost: u64,
    pub released: u64,
}

#[derive(Debug, Default)]
struct LeaseCounts {
    acquired: AtomicU64,
    lost: AtomicU64,
    released: AtomicU64,
}

/// How many tenants have been let go: by sweeps, those idle for
/// [`Settings::tenant_idle`] and those for the memory budget; and by the hard
/// line.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LetGo {
    pub idle: u64,
    pub for_budget: u64,
    /// Let-go flushes not made or not known to have landed: cut or not
    /// reached by the sweep's deadline, cut in the commit, or with the
    /// writer already closed; and those not made at the hard line, or at the
    /// end of a spare with the building lock busy. Their rows
    /// replay unless that commit landed.
    pub flushes_skipped: u64,
    /// How many tenants the hard line let go.
    pub for_hard_line: u64,
}

/// The tenants sweeps chose to let go but kept, by why: each counted once,
/// for the first reason found, in the order a sweep looks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KeptBySweeps {
    /// Held by something else, as a request or a restore is, or with a
    /// merge that has planned or a rows pass under way: looked at first.
    pub held: u64,
    /// With its building lock busy, nothing else holding it.
    pub building: u64,
}

impl KeptBySweeps {
    /// How many were kept for `why`.
    pub fn of(&self, why: KeptFor) -> u64 {
        match why {
            KeptFor::Held => self.held,
            KeptFor::Building => self.building,
        }
    }

    fn count(&mut self, why: KeptFor) {
        match why {
            KeptFor::Held => self.held += 1,
            KeptFor::Building => self.building += 1,
        }
    }

    fn add(&mut self, more: KeptBySweeps) {
        self.held += more.held;
        self.building += more.building;
    }
}

/// What this node holds open, and what it reckons that holds in memory:
/// the figures its memory budget is held to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Holding {
    /// Tenants it holds open as their writer.
    pub writers: usize,
    /// Tenants it holds open as a copy to read from.
    pub copies: usize,
    /// About how many bytes they take in memory together, as
    /// [`Node::resident`] reckons them.
    pub resident: usize,
    /// About how many bytes the one that takes the most takes.
    pub largest: usize,
}

/// Where a test holds each sweep as it is about to take tenants out (see
/// [`Node::holding_sweeps`]), or each opening as its load has ended (see
/// [`Node::holding_publishing`]).
#[derive(Debug, Default)]
#[doc(hidden)]
pub struct SweepHold {
    reached: AtomicU64,
    released: AtomicBool,
    release: tokio::sync::Notify,
}

impl SweepHold {
    /// How many sweeps, or openings, have reached the hold.
    pub fn reached(&self) -> u64 {
        self.reached.load(Ordering::SeqCst)
    }

    /// Let every sweep or opening held, and every one to come, go on.
    pub fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.release.notify_waiters();
    }

    async fn reached_here(&self) {
        self.reached.fetch_add(1, Ordering::SeqCst);
        loop {
            let released = self.release.notified();
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            released.await;
        }
    }
}

/// What a sweep found the node holding as it began, each tenant as it was
/// counted against the memory budget: published by every sweep, so that reading
/// it holds no tenant. A sweep lets a tenant go only if nothing else holds
/// it, so whatever held the tenants to read them would keep them. What is
/// not the sweep's own decision (what waits for a flush, the segments) is
/// read as it is instead, from each tenant's published figures.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Census {
    /// The tenants held, and what they are reckoned to take.
    pub holding: Holding,
    /// When the sweep that took it began; none before the first.
    pub swept_at: Option<Instant>,
}

impl Census {
    /// Of the tenants and copies in `held`, read one at a time.
    fn of(held: &[Held]) -> Self {
        let mut census = Self::default();
        for held in held {
            census.holding.resident += held.size;
            census.holding.largest = census.holding.largest.max(held.size);
            match &held.kind {
                Kind::Writer(..) => census.holding.writers += 1,
                Kind::Copy(..) => census.holding.copies += 1,
            }
        }
        census
    }
}

/// What this node's tenants hold unflushed, and how their flushes went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Flushing {
    /// Flushes that failed, since the node started.
    pub failed: u64,
    /// Writes refused as their tenant held its backlog, since it started.
    pub backlogged: u64,
    /// Writes refused as the node held as many bytes unflushed as it may,
    /// since it started.
    pub full: u64,
    /// Those of them refused as the process's measured memory was at the
    /// line, which its tenants share.
    pub full_at_line: u64,
    /// Writes refused while as many waited for their vectors as may.
    pub vectors_full: u64,
    /// Writes refused as rows that could not be flushed, their tenant's
    /// flushes failing or its hold out, held as much as they may.
    pub unflushable: u64,
    /// Writes refused for good, [`NodeError::OverCapacity`], as their
    /// tenant's data would not fit its share of the node.
    pub over_capacity: u64,
    /// Writes refused for now, [`NodeError::OwnWrites`], as they would fit
    /// their tenant's share but for its writes not yet flushed or still being
    /// made.
    pub own_writes: u64,
    /// Writes refused for now, to be tried again, while dead rows take their
    /// tenant past its share of the node.
    pub full_of_dead: u64,
    /// Writes refused for good, [`NodeError::OverCapacity`], for dead rows
    /// no merge of this node's can give back.
    pub never_fit: u64,
    /// Rows written to the tenants this node writes and not flushed yet.
    pub unflushed_rows: usize,
    /// About how many bytes those rows take in memory.
    pub unflushed_bytes: usize,
}

/// A tenant opened as lost, to be let go of whatever ends the restore of it
/// (see [`Node::guarding`]).
struct LostGuard {
    node: Node,
    opened: Option<Arc<Tenant>>,
}

impl LostGuard {
    /// The restore ended: let go of the tenant now. The guard stays armed
    /// until that is done, so that a caller stopped meanwhile still has it
    /// done, by the drop.
    async fn done(mut self) {
        if let Some(opened) = self.opened.clone() {
            self.node.lost_done(&opened).await;
        }
        self.opened = None;
    }
}

impl Drop for LostGuard {
    fn drop(&mut self) {
        let Some(opened) = self.opened.take() else {
            return;
        };
        let node = self.node.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move { node.lost_done(&opened).await });
            }
            // No runtime to give the lease back on: it runs out, as any
            // lease of a node that stopped does.
            Err(_) => {
                node.0.opened().lost.remove(&opened.work.id);
            }
        }
    }
}

/// Unmarks a tenant in [`Open::lost`] whose opening did not go through: one
/// that failed, or whose caller stopped waiting.
struct OpeningLost<'a> {
    node: &'a Node,
    tenant: Option<&'a TenantId>,
}

impl Drop for OpeningLost<'_> {
    fn drop(&mut self) {
        if let Some(tenant) = self.tenant {
            self.node.0.opened().lost.remove(tenant);
        }
    }
}

#[derive(Debug, Clone)]
pub struct Node(Arc<Inner>);

/// How many tenants a node has opened since it started. Each is a load of
/// the tenant's committed state, which reads that wait on it wait for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Opens {
    pub writers: u64,
    pub copies: u64,
}

impl Node {
    /// A node that runs as `settings` say, taken as they are: nothing here
    /// refuses them. Call [`Settings::check`] first, as the `vellev`
    /// binary does, or the node runs with whatever grace and backup claim
    /// it was given.
    pub fn new(
        coordinator: Arc<dyn Coordinator>,
        blobs: Arc<dyn Blobs>,
        embedders: Arc<Embedders>,
        settings: Settings,
    ) -> Self {
        if settings.merge_cap_short() {
            tracing::warn!(
                cap_rows = settings.build_at_most() / MERGE_ROW_BYTES,
                "the cap on a merge holds too few rows to merge two segments with clustered indexes"
            );
        }
        Self(Arc::new(Inner {
            copying: Default::default(),
            summaries: vellev_storage::summaries::Summaries::within(settings.memory),
            coordinator,
            blobs,
            unable: Mutex::default(),
            embedders,
            open: Mutex::default(),
            marks: Default::default(),
            store_answered: Mutex::default(),
            keys: Keys::default(),
            writers_opened: AtomicU64::new(0),
            copies_opened: AtomicU64::new(0),
            copies_reopened: AtomicU64::new(0),
            reads_waited: Default::default(),
            replays: Arc::default(),
            opens_given_up: AtomicU64::new(0),
            openings_held: watch::Sender::default(),
            dropped: Mutex::default(),
            cluster_format: AtomicU16::new(0),
            writes_format: Arc::new(AtomicU16::new(0)),
            replays_without_lots: Default::default(),
            flushing: Arc::default(),
            embed_waits: Arc::default(),
            opens: Arc::default(),
            ledger: settings.waiting_bytes.and_then(Ledger::new),
            unflushed: unflushed::Unflushed::new(
                settings.unflushed_bytes,
                settings.hard_line.clone(),
            ),
            warm: warm::Warm::default(),
            merge_builds: merge_builds(&settings),
            over_budget: AtomicU64::new(0),
            loads: Arc::default(),
            census: Mutex::default(),
            sweeping: Arc::new(tokio::sync::Mutex::new(())),
            sweep_again: AtomicBool::new(false),
            sweeps_begun: AtomicU64::new(0),
            last_swept: Mutex::new(None),
            sweep_queued: AtomicBool::new(false),
            sweep_on_time: AtomicBool::new(false),
            sweep_hold: Mutex::default(),
            publish_hold: Mutex::default(),
            renewals_stopped: Arc::default(),
            backing: Mutex::default(),
            backing_stopped: Arc::default(),
            releasing: Arc::default(),
            started: Instant::now(),
            kept_by_sweeps: Mutex::default(),
            kept_since: Mutex::default(),
            stopped_for_budget: AtomicU64::new(0),
            spares: Arc::default(),
            merges_stopped: Arc::default(),
            leases: Arc::default(),
            let_go_idle: AtomicU64::new(0),
            let_go_for_budget: AtomicU64::new(0),
            let_go_flushes_skipped: AtomicU64::new(0),
            backup_stats: backing::Stats::default(),
            shipping: shipping::Shipping::default(),
            log_plans: log_plan::LogPlans::default(),
            hard_line: hard_line::Watch::default(),
            given_up: Arc::default(),
            panicked: Arc::default(),
            timings: Arc::default(),
            limits: Arc::new(Limits::new(
                settings.queries_per_second,
                settings.writes_per_second,
            )),
            settings,
        }))
    }

    /// Whether the node can reach Postgres and object storage and can read
    /// what the cluster writes.
    pub async fn ready(&self) -> Result<()> {
        self.0.readable()?;
        self.store_answers().await?;
        self.0.saw_format(self.0.coordinator.format().await?);
        self.0.readable()
    }

    /// Whether object storage answered within [`STORE_ANSWERED`], asking
    /// it again if not.
    async fn store_answers(&self) -> Result<()> {
        let fresh = |at: &Option<Instant>| at.is_some_and(|at| at.elapsed() < STORE_ANSWERED);
        if fresh(&self.0.store_answered.lock().expect("readiness lock")) {
            return Ok(());
        }
        match self.0.blobs.get(READINESS).await {
            Ok(_) | Err(StorageError::Missing { .. }) => {
                *self.0.store_answered.lock().expect("readiness lock") = Some(Instant::now());
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Refuse while a node that announced an older protocol than this
    /// one's has been heard from within a few announces, as a restore
    /// must: it would not count a restore it made, and a collection would
    /// go back under an identity that says it did not. A node not heard
    /// from for that long has stopped, though its row stays a day: it
    /// blocks nothing. A restore asked of a node that does not hold the
    /// tenant is asked here too, before it is sent on: the holder may be
    /// the node of the release before, which would make it uncounted.
    pub async fn no_older_node_runs(&self) -> Result<()> {
        let heard_within = self.0.settings.lease.max(Duration::from_secs(10));
        match self
            .0
            .coordinator
            .older_node(PROTOCOL, heard_within)
            .await?
        {
            None => Ok(()),
            Some(older) => Err(NodeError::OlderNode {
                node: older.node,
                seen_at: older.seen_at,
            }),
        }
    }
}

impl Node {
    /// What this node reads.
    pub fn versions(&self) -> Versions {
        Versions {
            format: FORMAT_VERSION,
            protocol: PROTOCOL,
        }
    }

    /// Register this node as running and reading what it reads, now and
    /// every third of a lease until it stops, and each time raise the file
    /// format the cluster writes as far as this node may write, which only
    /// happens once every node registered reads it. A node that finds the
    /// cluster writing a format newer than it reads says so, and is no
    /// longer ready.
    pub fn announcing(&self) {
        let every = (self.0.settings.lease / 3).max(Duration::from_secs(1));
        let (inner, versions) = (Arc::downgrade(&self.0), self.versions());
        let writes = versions.format.min(self.0.settings.max_format);
        tokio::spawn(async move {
            loop {
                let Some(inner) = inner.upgrade() else { return };
                if inner.opened().stopped {
                    return;
                }
                let node = &inner.settings.node;
                let announced = async {
                    inner.saw_format(inner.coordinator.announce(node, versions).await?);
                    inner.saw_format(inner.coordinator.raise_format(writes).await?);
                    Ok::<_, CoordinatorError>(())
                };
                if let Err(error) = announced.await {
                    tracing::warn!(%error, "announcing the node failed");
                }
                drop(inner);
                tokio::time::sleep(every).await;
            }
        });
    }

    /// Let go, now and then, of each tenant unused for longer than
    /// [`Settings::tenant_idle`] that nobody is using now, and of the least
    /// recently used beyond [`Settings::memory`]: flush what it holds in
    /// memory, so that whoever opens it next need not read its log, and
    /// release its lease.
    /// Keep within the memory budget, if there is one, without waiting for
    /// the next sweep: called as each tenant or copy is opened.
    pub(crate) fn bound(&self) {
        if self.0.settings.memory.is_some() {
            self.0.sweep_soon();
        }
    }

    /// About how many bytes the tenants and copies this node holds, and what
    /// it keeps of backup records between passes (DW-1005), take in memory
    /// together, as of now. Read under the node's own lock and
    /// holding no tenant: a sweep lets go only what nothing else holds, so
    /// asking must never hold one. Each is a read of what its state counts as it changes.
    pub fn resident(&self) -> usize {
        self.0.resident()
    }

    /// How many bytes over its memory budget the last sweep left the node,
    /// with nothing more it would let go: 0 within it.
    pub fn over_budget(&self) -> u64 {
        self.0.over_budget.load(Ordering::Relaxed)
    }

    /// What the loads under way hold (node memory note, M6b). None where the
    /// process's allocator books nothing.
    pub fn loading(&self) -> Option<u64> {
        self.0.loads.loading()
    }

    /// How long ago the last sweep took its census, or since the node was
    /// made if none has: a sweep that has stopped, and with it the memory
    /// budget, shows as this grows.
    pub fn census_age(&self) -> Duration {
        let swept = self.census().swept_at.unwrap_or(self.0.started);
        swept.elapsed()
    }

    /// How many sweeps have begun since the node started.
    pub fn sweeps(&self) -> u64 {
        self.0.sweeps_begun.load(Ordering::Relaxed)
    }

    /// Hold each sweep from now on, as it is about to take tenants out,
    /// until what is given back is released: for tests that a sweep does
    /// not begin while another runs.
    #[doc(hidden)]
    pub fn holding_sweeps(&self) -> Arc<SweepHold> {
        let hold = Arc::new(SweepHold::default());
        *self.0.sweep_hold.lock().expect("sweep hold lock") = Some(hold.clone());
        hold
    }

    /// Hold each writer's opening from now on, its load ended and its tenant
    /// not yet published, until what is given back is released: for tests
    /// that the load is counted meanwhile.
    #[doc(hidden)]
    pub fn holding_publishing(&self) -> Arc<SweepHold> {
        let hold = Arc::new(SweepHold::default());
        *self.0.publish_hold.lock().expect("publish hold lock") = Some(hold.clone());
        hold
    }

    /// How many tenants were given up as their maintenance panicked.
    pub fn tenants_given_up(&self) -> u64 {
        self.0.given_up.load(Ordering::Relaxed)
    }

    /// How many tenants this node waits to open again, as their openings
    /// ended in a panic more than once lately.
    pub fn tenants_waiting_to_reopen(&self) -> usize {
        self.0.panicked.waiting()
    }

    /// How many tenants sweeps chose to let go, for being idle or for the
    /// memory budget, but found something else holding, as a request or a
    /// restore does, or a merge that has planned, or a rows pass, or with
    /// their building lock busy: let go at a later round.
    pub fn tenants_kept_by_sweeps(&self) -> u64 {
        let KeptBySweeps { held, building } = self.kept_by_sweeps();
        held + building
    }

    /// Each open keep spell as its two events: from the first sweep that
    /// kept it to the last, and to now. So a bench holds a tenant kept to
    /// the end of its run to the keep mark.
    pub fn kept_spells_open(&self) -> Vec<Event> {
        let (now, at) = (Instant::now(), std::time::Instant::now());
        let since = self.0.kept_since.lock().expect("kept since lock");
        let open = since.values().flat_map(|spell| {
            spell.timed(now).map(|(timed, took)| Event {
                timed,
                took,
                partition: spell.partition.clone(),
                at,
            })
        });
        open.collect()
    }

    /// [`Self::tenants_kept_by_sweeps`] by why each was kept.
    pub fn kept_by_sweeps(&self) -> KeptBySweeps {
        *self.0.kept_by_sweeps.lock().expect("kept by sweeps lock")
    }

    /// What the last sweep found this node holding, as it began: each tenant
    /// as the memory budget counts it, from its rows' sizes, put right by
    /// what its load took. The loads under way, abandoned merges and what is
    /// kept of backup records, which the budget is also held to, are not in
    /// it. Read without holding any tenant, so that reading it, as /metrics
    /// does, never keeps a tenant from being let go. All zero until the first
    /// sweep.
    pub fn census(&self) -> Census {
        *self.0.census.lock().expect("census lock")
    }

    /// Sweep now, as the node does every so often: for a test that reads
    /// what a sweep found.
    #[doc(hidden)]
    pub async fn sweep_now(&self) {
        let sweeping = self.0.sweeping.clone().lock_owned().await;
        self.0.sweep().await;
        drop(sweeping);
        // Any asked for meanwhile, as one that found it running would.
        if self.0.sweep_again.load(Ordering::SeqCst) {
            self.0.sweep_soon();
        }
    }

    /// The writes waiting for their vectors now, before they are committed.
    pub fn waiting_for_vectors(&self) -> WaitingForVectors {
        self.0.embed_waits.now()
    }

    /// How many local embedding models are loaded, or loading.
    /// How long calls to embedding models have taken, by who runs the model
    /// and what it was for.
    pub fn embed_timings(&self) -> Arc<vellev_embed::EmbedTimings> {
        self.0.embedders.timings().clone()
    }

    pub fn local_models_loaded(&self) -> usize {
        self.0.embedders.local_models_loaded()
    }

    /// What this node remembers of backup records, and could not.
    pub fn backup_summaries(&self) -> vellev_storage::summaries::Counts {
        self.0.summaries.counts()
    }

    /// The memory budget this node holds its tenants to, if it has one:
    /// see [`Settings::memory`].
    pub fn memory_budget(&self) -> Option<usize> {
        self.0.settings.memory
    }

    /// As [`Settings::merge_cap_short`].
    pub fn merge_cap_short(&self) -> bool {
        self.0.settings.merge_cap_short()
    }

    /// The leases this node has taken, lost and given back.
    pub fn leases(&self) -> LeaseChanges {
        let counts = &self.0.leases;
        LeaseChanges {
            acquired: counts.acquired.load(Ordering::Relaxed),
            lost: counts.lost.load(Ordering::Relaxed),
            released: counts.released.load(Ordering::Relaxed),
        }
    }

    /// How tenants spared by sweeps have fared.
    pub fn let_go_spares(&self) -> LetGoSpares {
        let spares = &self.0.spares;
        let read = |count: &AtomicU64| count.load(Ordering::Relaxed);
        LetGoSpares {
            merge_ended: read(&spares.merge_ended),
            used: read(&spares.used),
            bound: read(&spares.bound),
            line: read(&spares.line),
        }
    }

    /// About how many bytes the tenants spared by sweeps hold.
    pub fn tenants_spared_bytes(&self) -> usize {
        self.0.spared_bytes()
    }

    /// The merges this node builds, as memory goes.
    pub fn merges(&self) -> Merges {
        let builds = &self.0.merge_builds;
        Merges {
            draining: builds.draining(),
            abandoned: builds.abandoned(),
            held_let_go: builds.held_let_go(),
            stopped_for_budget: self.0.stopped_for_budget.load(Ordering::Relaxed),
            stopped: self.0.merges_stopped.counted(),
            hard_line_stops: self.0.hard_line.stops.load(Ordering::Relaxed),
            over_cap: builds.over_cap(),
            over_plan: builds.over_plan(),
            largest: builds.largest_reckoned(),
            waiting_to_commit: builds.waiting_to_commit(),
        }
    }

    /// What this node's merges have spilled to its store's local disk.
    pub fn spills(&self) -> SpillFigures {
        let spills = self.0.blobs.spills();
        spills.map_or_else(SpillFigures::default, |spills| spills.figures())
    }

    /// Where the writers this node opens time their background work: the
    /// building lock by holder, merges by phase and by how they ended,
    /// flushes from when they fell due, spells at the backlog, and the
    /// flush made before a tenant is let go.
    pub fn timings(&self) -> &Arc<Timings> {
        &self.0.timings
    }

    /// How many tenants, written for or copied, sweeps have let go since
    /// the node started.
    pub fn let_go(&self) -> LetGo {
        LetGo {
            idle: self.0.let_go_idle.load(Ordering::Relaxed),
            for_budget: self.0.let_go_for_budget.load(Ordering::Relaxed),
            flushes_skipped: self.0.let_go_flushes_skipped.load(Ordering::Relaxed),
            for_hard_line: self.0.hard_line.let_go.load(Ordering::Relaxed),
        }
    }

    /// Each tenant this node writes for, and what it comes to as it was
    /// last changed: read as [`Self::segments`] reads them, holding none.
    pub fn tenant_figures(&self) -> Vec<(TenantId, vellev_storage::Figures)> {
        let mut figures = Vec::new();
        self.0
            .each_writer(|tenant| figures.push((tenant.id().clone(), tenant.figures())));
        figures
    }

    /// The merge builds of the tenants this node writes for. For tests.
    #[doc(hidden)]
    pub fn merge_builds(&self) -> &Arc<MergeBuilds> {
        &self.0.merge_builds
    }

    /// The count of what writes waiting for their commit hold, unless
    /// [`Settings::waiting_bytes`] sets no bound.
    pub fn ledger(&self) -> Option<&Arc<Ledger>> {
        self.0.ledger.as_ref()
    }

    /// See [`Settings::least_body_speed`].
    pub fn least_body_speed(&self) -> usize {
        self.0.settings.least_body_speed
    }

    /// Whether this node serves `tenant`: see [`Settings::served`].
    pub fn serves(&self, tenant: &TenantId) -> bool {
        self.0.settings.served.serves(tenant)
    }

    pub fn sweeping(&self) {
        self.0.watching_hard_line();
        let every = self.0.sweep_every();
        let inner = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(inner) = inner.upgrade() else { return };
                if inner.opened().stopped {
                    return;
                }
                inner.limits.forget_idle();
                // Not held to the spacing of those uses ask for.
                inner.sweep_on_time.store(true, Ordering::SeqCst);
                inner.sweep_soon();
            }
        });
    }

    /// What the cluster reads and writes: the file format it writes, and
    /// the oldest protocol any node registered speaks.
    pub async fn cluster(&self) -> Result<Versions> {
        let format = self.0.coordinator.format().await?;
        let protocol = self
            .0
            .coordinator
            .oldest()
            .await?
            .map_or(PROTOCOL, |oldest| oldest.protocol.min(PROTOCOL));
        Ok(Versions { format, protocol })
    }

    /// Issue a key that reaches `tenant`; `None` if there is no such tenant.
    pub async fn issue_key(&self, tenant: &TenantId) -> Result<Option<Issued>> {
        self.0.keys.issue(self.0.coordinator.as_ref(), tenant).await
    }

    /// The keys that reach `tenant`, oldest first, without their secrets.
    pub async fn keys(&self, tenant: &TenantId) -> Result<Vec<TenantKey>> {
        Ok(self.0.coordinator.keys(tenant).await?)
    }

    /// Revoke one of `tenant`'s keys. Returns whether it was one.
    pub async fn revoke_key(&self, tenant: &TenantId, id: uuid::Uuid) -> Result<bool> {
        let revoked = self.0.coordinator.revoke_key(tenant, id).await?;
        self.0.keys.forget(tenant);
        Ok(revoked)
    }

    /// How the keys presented to this node have been answered since it
    /// started.
    pub fn key_lookups(&self) -> KeyLookups {
        self.0.keys.lookups()
    }

    /// What the tenants this node writes hold unflushed, and how many of
    /// their flushes failed: as they are now, from each tenant's published
    /// figures, holding none of them (see `Inner::each_writer`).
    pub fn flushing(&self) -> Flushing {
        let (mut rows, mut bytes) = (0, 0);
        self.0.each_writer(|tenant| {
            let figures = tenant.figures();
            rows += figures.unflushed;
            bytes += figures.unflushed_bytes;
        });
        Flushing {
            failed: self.0.flushing.failed.load(Ordering::Relaxed),
            backlogged: self.0.flushing.backlogged.load(Ordering::Relaxed),
            full: self.0.unflushed.refused.load(Ordering::Relaxed),
            full_at_line: self.0.unflushed.refused_at_line.load(Ordering::Relaxed),
            vectors_full: self.0.unflushed.vectors_full.load(Ordering::Relaxed),
            unflushable: self.0.unflushed.unflushable.load(Ordering::Relaxed),
            over_capacity: self.0.unflushed.over_capacity.load(Ordering::Relaxed),
            own_writes: self.0.unflushed.own_writes.load(Ordering::Relaxed),
            full_of_dead: self.0.unflushed.full_of_dead.load(Ordering::Relaxed),
            never_fit: self.0.unflushed.never_fit.load(Ordering::Relaxed),
            unflushed_rows: rows,
            unflushed_bytes: bytes,
        }
    }

    /// How many tenants this node writes for have a flush or merge due or
    /// under way, as they are now. A node with none has nothing left to do
    /// in the background but clean up files past their grace, and merges
    /// made due by deletes alone, which show at the next flush or round.
    pub fn unsettled(&self) -> usize {
        let mut unsettled = 0;
        self.0
            .each_writer(|tenant| unsettled += usize::from(!tenant.settled()));
        unsettled
    }

    /// About how many bytes the tenants this node writes, and any it has
    /// let go since, have taken out of their state and yet to free, as a
    /// merge's commit does what it replaced. A figure of its own, for the eye: it goes by itself, so
    /// neither a sweep nor warming acts on it, and [`Self::resident`] leaves
    /// it out.
    pub fn freeing(&self) -> usize {
        self.0.timings.freeing()
    }

    /// The waits of the tenants this node writes for that no checkpoint
    /// has ended. For a bench, as no event times them.
    #[doc(hidden)]
    pub fn waits_open(&self) -> Vec<vellev_storage::timings::OpenWaits> {
        let mut open = Vec::new();
        self.0
            .each_writer(|tenant| open.push(tenant.work.writer.waits_open()));
        open
    }

    /// The segments the tenants this node writes hold, by whether they
    /// have a clustered index, as they are now.
    pub fn segments(&self) -> Segments {
        let mut segments = Segments::default();
        self.0.each_writer(|tenant| segments.add(&tenant.figures()));
        segments
    }

    /// How many reads waited for a writer's opening since the node
    /// started: those whose opening opened, and those whose failed.
    pub fn reads_waited_for_writer(&self) -> (u64, u64) {
        let [opened, failed] = &self.0.reads_waited;
        (
            opened.load(Ordering::Relaxed),
            failed.load(Ordering::Relaxed),
        )
    }

    /// Openings of a writer given up since the node started, as its copy of
    /// the tenant was still in use after [`Settings::copy_let_go_within`].
    pub fn opens_given_up_for_a_copy(&self) -> u64 {
        self.0.opens_given_up.load(Ordering::Relaxed)
    }

    /// How many copies for reads this node has let go since it started as
    /// they were ahead of the committed state, as after the coordinator's
    /// database was restored to an earlier time (DW-1190). At most one for
    /// each tenant in a minute.
    pub fn copies_reopened(&self) -> u64 {
        self.0.copies_reopened.load(Ordering::Relaxed)
    }

    /// How many tenants this node has opened since it started: as their
    /// writer, and as copies to read from.
    pub fn opens(&self) -> Opens {
        Opens {
            writers: self.0.writers_opened.load(Ordering::Relaxed),
            copies: self.0.copies_opened.load(Ordering::Relaxed),
        }
    }

    /// The tenant the key `secret` reaches, if it is one.
    pub async fn key_tenant(&self, secret: &str) -> Result<Option<TenantId>> {
        self.0.keys.tenant(&self.0.coordinator, secret).await
    }

    /// Creating a tenant that exists changes nothing.
    pub async fn create_tenant(&self, tenant: &TenantId) -> Result<()> {
        self.0.register(tenant).await
    }

    /// Forget the tenant, and then its history, a batch at a time. Returns
    /// whether it existed. Its files stay in object storage, where nothing
    /// refers to them any more, until it is purged, which forgets whatever
    /// of its history is left. A node that holds the tenant notices at its
    /// next renewal, within a third of the lease.
    pub async fn drop_tenant(&self, tenant: &TenantId) -> Result<bool> {
        let existed = self.0.coordinator.remove(&key(tenant)).await?;
        self.0.keys.forget(tenant);
        self.0.panicked.forget(tenant);
        self.0.opened().drop_copy(tenant);
        let opening = self.0.opened().tenants.remove(tenant);
        if let Some(opened) = opening.as_ref().and_then(|opening| opening.get()) {
            opened.work.hold.lose(Lost::Dropped);
        }
        // What is left of its history is forgotten by its purge, under the
        // claim that purges it, a batch at a time.
        Ok(existed)
    }

    /// Put `tenant` back as it stood at `point`, which must lie within its
    /// restore window, as a new commit, for `request`. Returns what it went
    /// back to and the commit that put it back. The restore goes on even if
    /// the caller stops waiting for it, until it ends or this node's hold
    /// on the tenant is lost, and the request made again is answered as it
    /// was, here or on any node, not made twice; another restore of the
    /// tenant is refused while it runs. One that fails or is stopped once
    /// its commit was begun is answered as made if the coordinator has it,
    /// and otherwise as a failure shared, its outcome unknown.
    pub async fn restore(
        &self,
        tenant: &TenantId,
        point: Point,
        request: RequestId,
    ) -> Result<Restored> {
        let asking = Asking::of(request, Target::Point(point));
        let restored = self
            .restoring(tenant, asking, move |node, opened| async move {
                let id = opened.id();
                let window = node.0.restore_window(id).await?;
                let target = node
                    .0
                    .coordinator
                    .restore_point(&key(id), point, window)
                    .await?
                    .ok_or_else(|| NodeError::NoRestorePoint(id.clone()))?;
                let restore = asking.to(target.position, target.at);
                opened.restored(Some(target.head), restore, None).await
            })
            .await?;
        tracing::info!(%tenant, ?restored, "restored");
        Ok(restored)
    }

    /// Restore `tenant` as `work` does with the tenant as it is opened, as
    /// [`Tenant::restoring`] does, asking again of the tenant opened afresh
    /// whenever a try of the same request that ran meanwhile ended without
    /// being recorded, as one whose writer closed under it. Whoever asks
    /// makes the restore's work once at most: only a caller that waited for
    /// another's try asks again, and one that has waited for
    /// [`RESTORE_WAITS`] of them is told a restore is running instead, to
    /// ask again later.
    async fn restoring<F>(
        &self,
        tenant: &TenantId,
        asking: Asking,
        work: impl Fn(Node, Arc<Tenant>) -> F,
    ) -> Result<Restored>
    where
        F: Future<Output = Result<Restored>> + Send + 'static,
    {
        self.restoring_as(tenant, asking, None, work)
            .await
            .map(|(restored, _)| restored)
    }

    /// As [`Self::restoring`], for a restore from another store (a backup
    /// or what was shipped), which a tenant whose files in the primary
    /// store are lost may be put back by: where opening the tenant fails
    /// for a file missing or corrupt, it is opened as lost, which allows
    /// nothing but that restore (DW-668). With the replay skipped it is
    /// opened so from the start. Also says whether its files were found
    /// lost.
    async fn restoring_from_elsewhere<F>(
        &self,
        tenant: &TenantId,
        asking: Asking,
        replay: Replay,
        work: impl Fn(Node, Arc<Tenant>) -> F,
    ) -> Result<(Restored, bool)>
    where
        F: Future<Output = Result<Restored>> + Send + 'static,
    {
        self.restoring_as(tenant, asking, Some(replay), work).await
    }

    async fn restoring_as<F>(
        &self,
        tenant: &TenantId,
        asking: Asking,
        elsewhere: Option<Replay>,
        work: impl Fn(Node, Arc<Tenant>) -> F,
    ) -> Result<(Restored, bool)>
    where
        F: Future<Output = Result<Restored>> + Send + 'static,
    {
        for _ in 0..=RESTORE_WAITS {
            // A restore is how a tenant that panics may be put right, so it
            // does not wait.
            let skipped = matches!(elsewhere, Some(Replay::Skipped { .. }));
            let tried = match skipped {
                true => None,
                false => Some(self.tenant_for(tenant, Opener::Restore).await),
            };
            let (opened, lost) = match tried {
                None => (
                    Box::pin(self.lost_tenant(tenant, HowOpened::Unreplayed)).await?,
                    true,
                ),
                Some(Ok(opened)) => (opened, false),
                Some(Err(error))
                    if elsewhere.is_some()
                        && error.storage().is_some_and(|error| {
                            matches!(
                                error.root(),
                                StorageError::Missing { .. } | StorageError::Corrupt { .. }
                            )
                        }) =>
                {
                    tracing::warn!(%tenant, %error, "the tenant's files are lost: opening it to be put back from another store");
                    let lost = Box::pin(self.lost_tenant(tenant, HowOpened::Lost)).await?;
                    (lost, true)
                }
                Some(Err(error)) => return Err(error),
            };
            let made = work(self.clone(), opened.clone());
            let node = self.clone();
            let made = async move {
                node.no_older_node_runs().await?;
                made.await
            };
            let guard = lost.then(|| self.guarding(&opened));
            let done = opened.restoring(&self.0.coordinator, asking, made).await;
            if let Some(guard) = guard {
                Box::pin(guard.done()).await;
            }
            if let Some(restored) = done? {
                self.0.panicked.forget(tenant);
                return Ok((restored, lost && !skipped));
            }
        }
        Err(NodeError::Restoring(tenant.clone()))
    }

    /// `tenant` as this node holds it open, if it does.
    fn held_open(&self, tenant: &TenantId) -> Option<Arc<Tenant>> {
        let open = self.0.opened();
        open.tenants.get(tenant)?.get().cloned()
    }

    /// `tenant` opened with nothing loaded, as `opens` says, one restore at
    /// a time, and kept nowhere: see [`Inner::opening`]. To be opened
    /// unreplayed, any this node holds of it is let go first, unless a
    /// restore of it runs.
    async fn lost_tenant(&self, tenant: &TenantId, opens: HowOpened) -> Result<Arc<Tenant>> {
        self.0.served(tenant)?;
        let held = {
            let mut open = self.0.opened();
            if open.stopped {
                return Err(NodeError::Stopped);
            }
            let unreplayed = opens == HowOpened::Unreplayed;
            let restoring = unreplayed
                && open
                    .tenants
                    .get(tenant)
                    .and_then(|opening| opening.get())
                    .is_some_and(|held| held.running.lock().expect("running lock").is_some());
            if restoring || !open.lost.insert(tenant.clone()) {
                return Err(NodeError::Restoring(tenant.clone()));
            }
            unreplayed.then(|| open.tenants.remove(tenant)).flatten()
        };
        let mut marked = OpeningLost {
            node: self,
            tenant: Some(tenant),
        };
        if let Some(held) = held.as_ref().and_then(|opening| opening.get()) {
            held.work.hold.lose(Lost::LetGo);
        }
        // Opening with nothing loaded replays nothing, and marks nothing.
        let opened = self.0.opening(tenant, opens, &mut None).await?;
        // Never among the tenants: its account is let go of here.
        opened.handover.lock().expect("handover lock").take();
        marked.tenant = None;
        Ok(opened)
    }

    /// Let go of `opened`, a tenant opened as lost, when the guard is
    /// dropped without [`LostGuard::done`]: the caller stopped waiting, by
    /// a client that went or a timeout, and nothing else would give the
    /// lease back or clear the tenant from the set of those being put
    /// back.
    fn guarding(&self, opened: &Arc<Tenant>) -> LostGuard {
        LostGuard {
            node: self.clone(),
            opened: Some(opened.clone()),
        }
    }

    /// Let go of a tenant opened as lost, its restore made or failed: its
    /// lease is given back, so that the next to open it loads what the
    /// restore put in the primary store, as any node does.
    async fn lost_done(&self, opened: &Arc<Tenant>) {
        opened.work.hold.lose(Lost::LetGo);
        let lease = opened.work.writer.lease().clone();
        self.0.release(&lease, true).await;
        self.0.opened().lost.remove(&opened.work.id);
    }

    /// The earliest and the latest state `tenant` may be restored to, with
    /// how far back it may go; `None` if it does not exist.
    pub async fn restore_points(
        &self,
        tenant: &TenantId,
    ) -> Result<Option<(Duration, Option<(RestorePoint, RestorePoint)>)>> {
        if self.0.coordinator.committed(&key(tenant)).await?.is_none() {
            return Ok(None);
        }
        let window = self.0.restore_window(tenant).await?;
        let points = self
            .0
            .coordinator
            .restore_points(&key(tenant), window)
            .await?;
        Ok(Some((window, points)))
    }

    /// Set how far back `tenant` may be restored, or with `None` go back to
    /// the node's default. Returns whether there is such a tenant.
    pub async fn set_restore_window(
        &self,
        tenant: &TenantId,
        window: Option<Duration>,
    ) -> Result<bool> {
        Ok(self
            .0
            .coordinator
            .set_restore_window(tenant, window)
            .await?)
    }

    /// Up to `limit` tenants after `after`, in id order; fewer where a
    /// tenant has several partitions.
    pub async fn tenants(&self, after: Option<&TenantId>, limit: usize) -> Result<Vec<TenantId>> {
        let after = after.map(|tenant| PartitionKey {
            tenant: tenant.clone(),
            partition: Partition(u32::MAX),
        });
        let keys = self.0.coordinator.partitions(after.as_ref(), limit).await?;
        let mut tenants: Vec<TenantId> = keys.into_iter().map(|key| key.tenant).collect();
        tenants.dedup();
        Ok(tenants)
    }

    /// The tenant, opened if this is the first call for it or its writer
    /// was lost. Callers arriving together share one opening, which runs
    /// to its end even if they all stop waiting for it, and fails them all
    /// if it fails, or if the tenant is dropped as it opens: only a caller
    /// arriving after it ends, or after the drop, starts another. A tenant
    /// the node does not serve is refused before anything is kept for it or
    /// its lease is asked for.
    pub async fn tenant(&self, tenant: &TenantId) -> Result<Arc<Tenant>> {
        self.tenant_for(tenant, Opener::Request).await
    }

    async fn tenant_for(&self, tenant: &TenantId, opener: Opener) -> Result<Arc<Tenant>> {
        self.0.served(tenant)?;
        let found = {
            let mut open = self.0.opened();
            if open.stopped {
                return Err(NodeError::Stopped);
            }
            // Being put back from another store: opening it now would take
            // the lease from the restore that holds it.
            if open.lost.contains(tenant) {
                return Err(NodeError::Restoring(tenant.clone()));
            }
            let lost = open
                .tenants
                .get(tenant)
                .and_then(|opening| opening.get())
                .filter(|tenant| !tenant.held())
                .cloned();
            if let Some(lost) = lost {
                lost.work.hold.lose(Lost::Lease);
                open.tenants.remove(tenant);
            }
            // Only what would begin an opening waits: never a tenant open,
            // or opening already.
            let wait = match opener {
                Opener::Request if !open.tenants.contains_key(tenant) => {
                    self.0.panicked.wait(tenant)
                }
                _ => None,
            };
            match wait {
                Some(wait) => Err(wait),
                None => {
                    let opening = open.tenants.entry(tenant.clone()).or_default().clone();
                    let tell = opening.announce();
                    let followed = match tell {
                        Some(_) => None,
                        None => opening.waiting(),
                    };
                    if followed.is_some() {
                        opening.followers.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok((opening, tell, followed))
                }
            }
        };
        let (opening, tell, followed) = match found {
            Ok(found) => found,
            // One another node has taken is that node's to answer for.
            Err(wait) => {
                // Where it cannot be asked for, the wait is what is known.
                let holder = self.holder(tenant).await.unwrap_or_else(|error| {
                    tracing::warn!(%tenant, %error, "a waiting tenant's holder was not read");
                    None
                });
                let tenant = tenant.clone();
                return Err(match holder {
                    Some(holder) => NodeError::Elsewhere { tenant, holder },
                    None => NodeError::WaitingToReopen { tenant, wait },
                });
            }
        };
        if let Some(outcome) = followed {
            return self.followed(tenant, &opening, outcome).await;
        }
        let Some(tell) = tell else {
            // Open already. One that is not, with nothing to wait for, is
            // one whose opener ended just now.
            let held = opening.get().cloned();
            let held = held.ok_or_else(|| NodeError::Lost(tenant.clone()))?;
            held.touch();
            self.0.opened().drop_copy(tenant);
            self.bound();
            return Ok(held);
        };
        let (node, id, shared) = (self.clone(), tenant.clone(), opening);
        let mut held_by_test = self.0.openings_held.subscribe();
        // Everything an open's end calls for is done on its task: whoever
        // asked may stop waiting.
        let opened = tokio::spawn(async move {
            // Here, as the task goes on though its caller stops waiting.
            let _unopened = UnopenedEntry {
                node: &node.0,
                tenant: &id,
                opening: &shared,
            };
            let held = held_by_test.wait_for(|held| *held != OpeningHeld::Waiting);
            let dies = held.await.is_ok_and(|held| *held == OpeningHeld::Dies);
            assert!(!dies, "an opening's task ends, as a test asks");
            // The mark the opening makes is kept until the writer is set,
            // so that no read finds neither.
            let mut replaying = None;
            let (opener, of, at, mark) = (&node, &id, &shared, &mut replaying);
            let opened = shared
                .get_or_try_init(move || opener.opening_while_listed(of, at, mark))
                .await;
            let opened = match opened.cloned() {
                Ok(held) => node.listed_or_given_up(&id, &shared, held).await,
                Err(error) => {
                    // A panic off the async threads ends an open as an
                    // error; counted, as one of the task, before the entry
                    // leaves.
                    let failure = error.storage().map(StorageError::root);
                    if matches!(failure, Some(StorageError::Panicked(_))) {
                        node.0.open_panicked(&id);
                    }
                    let followed = {
                        let mut open = node.0.opened();
                        let unopened = open
                            .tenants
                            .get(&id)
                            .is_some_and(|held| Arc::ptr_eq(held, &shared) && held.get().is_none());
                        if unopened {
                            open.tenants.remove(&id);
                        }
                        // No more can come to wait: the entry is out of the map.
                        shared.followers.load(Ordering::SeqCst) > 0
                    };
                    Err(match followed {
                        true => {
                            let (error, kept) = error.told_twice(&id);
                            *shared.failed.lock().expect("failed lock") = Some(kept);
                            error
                        }
                        false => error,
                    })
                }
            };
            drop(replaying);
            tell.send_replace(match opened {
                Ok(_) => Outcome::Opened,
                Err(_) => Outcome::Failed,
            });
            opened
        });
        match tokio::time::timeout(self.0.settings.open_answer_within, opened).await {
            Ok(ended) => ended.unwrap_or_else(|stopped| match stopped.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(_) => Err(NodeError::Stopped),
            }),
            Err(_) => Err(NodeError::Opening {
                tenant: tenant.clone(),
                wait: OPENING_ASKED_AGAIN,
            }),
        }
    }

    /// Open `tenant` for the entry `shared`, unless it has left the map since
    /// it was made, as by a drop: what it opened would be given up, and its
    /// lease could fence a newer writer. One that leaves after this look,
    /// before the lease is taken, can still do that: the newer writer's next
    /// commit or renewal is refused, and the tenant is opened again.
    async fn opening_while_listed(
        &self,
        tenant: &TenantId,
        shared: &Opening,
        replaying: &mut Option<reading::Replaying>,
    ) -> Result<Arc<Tenant>> {
        {
            let open = self.0.opened();
            let listed = open.tenants.get(tenant);
            if !listed.is_some_and(|listed| Arc::ptr_eq(listed, shared)) {
                return Err(match open.stopped {
                    true => NodeError::Stopped,
                    false => NodeError::Lost(tenant.clone()),
                });
            }
        }
        self.0.opening(tenant, HowOpened::Loaded, replaying).await
    }

    /// `held`, which the opening of `shared` has just made, if the node still
    /// lists that entry. One that left the map meanwhile has a writer no call
    /// would find: it is given up, and all who asked are told so.
    async fn listed_or_given_up(
        &self,
        tenant: &TenantId,
        shared: &Opening,
        held: Arc<Tenant>,
    ) -> Result<Arc<Tenant>> {
        let given_up = {
            let open = self.0.opened();
            let listed = open.tenants.get(tenant);
            if listed.is_some_and(|listed| Arc::ptr_eq(listed, shared)) {
                None
            } else {
                // A node shutting down empties the map, and gives up itself
                // what it takes out of it. An entry that left the map before
                // that, as by a drop, it does not take: no release is sent
                // here for that lease, which runs out unless whatever took
                // the entry out released it.
                let (refused, kept, why) = match open.stopped {
                    true => (NodeError::Stopped, NodeError::Stopped, Lost::Shutdown),
                    false => (
                        NodeError::Lost(tenant.clone()),
                        NodeError::Lost(tenant.clone()),
                        Lost::Dropped,
                    ),
                };
                // Before those that wait are told, who would otherwise take
                // the writer from the entry.
                *shared.failed.lock().expect("failed lock") = Some(kept);
                // The lease is given back only by the call that ends the
                // hold: what ended it before saw to the lease, or left it to
                // run out.
                let ours = held.work.hold.lose(why);
                // Counted: the hold was ended here, and not as a lost lease.
                let released = (ours && !open.stopped).then(|| {
                    let lease = held.work.writer.lease().clone();
                    self.0.release_awaited(lease, true)
                });
                Some((refused, released))
            }
        };
        if let Some((refused, released)) = given_up {
            // The tenant stays in memory until the release is answered, or
            // given up on as any is.
            if let Some(released) = released {
                let _ = released.await;
            }
            return Err(refused);
        }
        // Among the tenants now, where a sweep counts it: its
        // load's account is let go of before a sweep is asked for.
        held.handover.lock().expect("handover lock").take();
        self.0.opened().drop_copy(tenant);
        held.touch();
        self.bound();
        Ok(held)
    }

    /// Wait, as long as an opener would, for the opening of `tenant` that
    /// another request started, and be told what it came to.
    async fn followed(
        &self,
        tenant: &TenantId,
        opening: &WriterOpening,
        mut outcome: watch::Receiver<Outcome>,
    ) -> Result<Arc<Tenant>> {
        let ended = outcome.wait_for(|outcome| *outcome != Outcome::Opening);
        let ended = tokio::time::timeout(self.0.settings.open_answer_within, ended).await;
        let Ok(ended) = ended else {
            return Err(NodeError::Opening {
                tenant: tenant.clone(),
                wait: OPENING_ASKED_AGAIN,
            });
        };
        // Closed with nothing said: the opener's task ended.
        if ended.is_err() {
            return Err(NodeError::Lost(tenant.clone()));
        }
        // Looked at first: a writer given up as it opened is in the entry.
        let failed = opening.failed.lock().expect("failed lock");
        if let Some(error) = failed.as_ref() {
            return Err(error.again(tenant));
        }
        let held = opening
            .get()
            .ok_or_else(|| NodeError::Lost(tenant.clone()))?;
        held.touch();
        Ok(held.clone())
    }

    /// How many replays built no lots, as nodes died building those of the
    /// same backlog within a day. The count goes with the process: the line
    /// logged is the sure sign.
    pub fn replays_without_lots(&self) -> u64 {
        self.0.replays_without_lots.load(Ordering::SeqCst)
    }

    /// The bytes held by openings given up whose work has not ended.
    pub fn opens_abandoned_bytes(&self) -> usize {
        self.0.opens.abandoned_bytes()
    }

    /// Test hook: from now on, have each writer's opening wait before it
    /// begins, its entry made, until told otherwise; or end its task there.
    #[doc(hidden)]
    pub fn hold_openings(&self, holding: OpeningHeld) {
        self.0.openings_held.send_replace(holding);
    }

    /// The other node that holds `tenant` now, if one does. Takes and
    /// opens nothing.
    pub async fn holder(&self, tenant: &TenantId) -> Result<Option<NodeId>> {
        self.0.served(tenant)?;
        let holder = self.0.coordinator.holder(&key(tenant)).await?;
        Ok(holder.filter(|holder| *holder != self.0.settings.node))
    }

    /// How many models this node's tenants have asked it for that it could
    /// not run: see [`vellev_embed::Embedders::unusable_models`].
    pub fn unusable_models(&self) -> usize {
        self.0.embedders.unusable_models()
    }

    /// Whether this node writes for `tenant` now.
    pub fn writes_for(&self, tenant: &TenantId) -> bool {
        self.0.held(tenant).is_some()
    }

    /// Refuse `batch` if this node does not hold `tenant`, nobody else
    /// does, and it is known that this node cannot make a vector the batch
    /// needs: the tenant is then not taken, and is left for a node that can.
    /// Looks at a copy of the tenant, and only on a node that has met a
    /// model it cannot run, for a batch that may need a vector made. A
    /// refusal is counted as the write it refuses.
    pub async fn refuse_unembeddable(&self, tenant: &TenantId, batch: &Batch) -> Result<()> {
        self.0.served(tenant)?;
        // All but what can never need a vector made.
        let may_embed = batch.mutations.iter().any(|mutation| {
            !matches!(
                mutation,
                Mutation::CreateCollection(_)
                    | Mutation::AddProperty { .. }
                    | Mutation::DropCollection(_)
                    | Mutation::Increment { .. }
                    | Mutation::Delete { .. }
                    | Mutation::DeleteWhere { .. }
                    | Mutation::Upsert {
                        vector: Some(_),
                        ..
                    }
                    | Mutation::Insert {
                        vector: Some(_),
                        ..
                    }
                    | Mutation::Patch {
                        vector: Some(_),
                        ..
                    }
            )
        });
        if !may_embed
            || self.unusable_models() == 0
            || self.writes_for(tenant)
            || self.holder(tenant).await?.is_some()
        {
            return Ok(());
        }
        // No copy is to be had while a writer's open is under way here, or
        // reads are held off after one gave up, or a copy found ahead of a
        // restored database was let go in the last minute (DW-1190). The
        // write goes on to it: if it then cannot embed, `give_up_if_unable`
        // gives the tenant up, unless it did so in the last 60 s.
        let reader = match self.current_copy(tenant).await {
            Err(NodeError::Opening { .. } | NodeError::Behind(_)) => return Ok(()),
            reader => reader?,
        };
        // A request answered already is answered as it was.
        let answered = batch
            .request
            .is_some_and(|request| reader.read(|state| state.answered(request)));
        if answered {
            return Ok(());
        }
        // A collection the batch makes with a model this node's build or
        // setup never runs is left to be refused as that.
        let there: Vec<Embedding> = reader.read(|state| {
            state
                .collections()
                .map(|schema| schema.embedding.clone())
                .collect()
        });
        let cannot = reader
            .wanted(&batch.mutations)
            .into_iter()
            .filter(|(embedding, _)| {
                there.contains(embedding) || self.0.embedders.admits(embedding).is_ok()
            })
            .find_map(|(embedding, _)| {
                self.0
                    .embedders
                    .cannot(&embedding)
                    .or_else(|| self.0.still_unable(tenant, &embedding))
            });
        match cannot {
            Some(error) => {
                self.0.admit(tenant, Asked::Write, batch.mutations.len())?;
                Err(error.into())
            }
            None => Ok(()),
        }
    }

    /// Give `tenant` up if `error`, met in writing for it, is that this
    /// node cannot run a model of its: so that the next write goes to a
    /// node that may. No more than once in [`GIVEN_UP_AGAIN_AFTER`], and
    /// not while a restore runs on it, which giving it up would stop.
    pub async fn give_up_if_unable(&self, tenant: &Arc<Tenant>, error: &NodeError) {
        let NodeError::Storage(error) = error else {
            return;
        };
        let StorageError::Embedding {
            model,
            lasting: Some(_),
            ..
        } = error.root()
        else {
            return;
        };
        tenant.partition().readable().await;
        let unable = tenant.read(|state| {
            state.collections().find_map(|schema| {
                let embedding = &schema.embedding;
                (embedding.model == *model)
                    .then(|| self.0.embedders.cannot(embedding))
                    .flatten()
            })
        });
        let Some(error) = unable else {
            return;
        };
        {
            // Held until the hold is lost, so that no restore begins
            // between the look and the loss.
            let running = tenant.running.lock().expect("running lock");
            if running.is_some() {
                return;
            }
            let mut open = self.0.opened();
            let same = open
                .tenants
                .get(tenant.id())
                .and_then(|opening| opening.get())
                .is_some_and(|held| Arc::ptr_eq(held, tenant));
            if !same {
                return;
            }
            let mut given_up = self.0.unable.lock().expect("unable lock");
            given_up.retain(|_, given| given.at.elapsed() < GIVEN_UP_AGAIN_AFTER);
            if given_up.contains_key(tenant.id()) {
                return;
            }
            let given = GivenUp {
                at: Instant::now(),
                error,
            };
            given_up.insert(tenant.id().clone(), given);
            open.tenants.remove(tenant.id());
            tenant.work.hold.lose(Lost::LetGo);
        }
        tracing::warn!(tenant = %tenant.id(), %model, "giving up a tenant whose model this node cannot run");
        let lease = tenant.work.writer.lease().clone();
        self.0
            .release(&lease, !tenant.work.hold.lease_was_lost())
            .await;
    }

    /// Give up every tenant, so that another node can write for them at
    /// once rather than when the leases run out, and open no more. Each
    /// lease is given up as its opening resolves, at most
    /// [`Settings::releases_at_once`] at once and all within
    /// [`Settings::release_within`]; one not given up by then runs out. An
    /// opening still running then is not waited for, and renews no hold.
    /// How long each part took is logged, and the tenants slowest to go.
    pub async fn shutdown(&self) {
        let began = Instant::now();
        // Warming stopped first, so that what was served until now, and
        // what it had yet to warm, is the last the list is written with.
        self.remember_warm_last().await;
        let warm_list = began.elapsed();
        let openings: Vec<Opening> = {
            let mut open = self.0.opened();
            open.stopped = true;
            self.0.opens.look_again();
            self.0.renewals_stopped.store(true, Ordering::SeqCst);
            open.followers.clear();
            open.tenants.drain().map(|(_, opening)| opening).collect()
        };
        let (tenants, handing) = (openings.len(), Instant::now());
        let releases = Releases::unflushed(&self.0.settings);
        let backing = self.0.backing_ended(releases.over());
        let releasing = openings.into_iter().map(|opening| {
            let releases = &releases;
            async move {
                let unopened = || async { Err(NodeError::Stopped) };
                let opened = opening.get_or_try_init(unopened);
                match unless(releases.over(), opened).await {
                    Some(Ok(tenant)) => {
                        let opened = handing.elapsed();
                        tenant.work.hold.lose(Lost::Shutdown);
                        let lease = tenant.work.writer.lease();
                        let counted = !tenant.work.hold.lease_was_lost();
                        let sent = self.0.released(lease, releases, counted).await;
                        HandedOver::Released(Released {
                            tenant: tenant.id().clone(),
                            opened,
                            released: handing.elapsed(),
                            sent,
                        })
                    }
                    // Not opened: no lease is held, or its opening gave it up.
                    Some(Err(_)) => HandedOver::Unopened,
                    None => {
                        lost_once_opened(opening);
                        HandedOver::LeftOpening
                    }
                }
            }
        });
        let ((handed, leases), backing) = tokio::join!(
            async { (join_all(releasing).await, handing.elapsed()) },
            async {
                backing.await;
                handing.elapsed()
            }
        );
        let (mut unopened, mut left_opening) = (0, 0);
        let mut released = Vec::new();
        for tenant in handed {
            match tenant {
                HandedOver::Released(tenant) => released.push(tenant),
                HandedOver::Unopened => unopened += 1,
                HandedOver::LeftOpening => left_opening += 1,
            }
        }
        warn_unsent(released.iter().map(|tenant| tenant.sent), "shutdown's");
        released.sort_by_key(|tenant| std::cmp::Reverse(tenant.released));
        for slow in released.iter().take(SLOWEST_LOGGED) {
            tracing::info!(
                tenant = %slow.tenant,
                opened_after = ?slow.opened,
                released_after = ?slow.released,
                sent = slow.sent,
                "stopping: one of the tenants slowest to be handed over"
            );
        }
        tracing::info!(
            tenants,
            sent = released.iter().filter(|tenant| tenant.sent).count(),
            unopened,
            left_opening,
            ?warm_list,
            // These two ran at the same time.
            ?leases,
            ?backing,
            "stopping: waited for the tenants to be handed over"
        );
        let ending = Instant::now();
        self.0.released_at_the_line().await;
        let at_the_line = ending.elapsed();
        if let Err(error) = self.0.coordinator.depart(&self.0.settings.node).await {
            tracing::warn!(%error, "the node could not take itself off the register");
        }
        let departing = ending.elapsed().saturating_sub(at_the_line);
        tracing::info!(
            ?at_the_line,
            ?departing,
            "stopping: waited to leave the register"
        );
    }
}

impl Inner {
    /// The fault `tenant` was given up for lately, if the model of
    /// `embedding` met one and has not answered since: whichever of the
    /// tenant's collections it was given up over.
    fn still_unable(&self, tenant: &TenantId, embedding: &Embedding) -> Option<EmbedError> {
        let given_up = self.unable.lock().expect("unable lock");
        let given = given_up.get(tenant)?;
        (given.at.elapsed() < GIVEN_UP_AGAIN_AFTER && self.embedders.lacking(embedding))
            .then(|| given.error.clone())
    }

    /// Count a panic that ended an open of `tenant`.
    fn open_panicked(&self, tenant: &TenantId) {
        let Standing { panics, wait } = self.panicked.add(tenant);
        tracing::error!(tenant = %tenant, panics, ?wait, "a tenant's open panicked");
    }

    /// Have `tenant` read as closing, for a test of what is recorded.
    #[cfg(test)]
    fn closing(&self, tenant: &TenantId) -> Closing {
        let closing = self.opened().closing.clone();
        closing.enter(tenant.clone())
    }

    fn opened(&self) -> std::sync::MutexGuard<'_, Open> {
        self.open.lock().expect("tenants lock")
    }

    /// Note that the cluster writes `format`, saying so plainly the first
    /// time it is newer than this release reads.
    fn saw_format(&self, format: u16) {
        let before = self.cluster_format.fetch_max(format, Ordering::SeqCst);
        self.writes_format
            .fetch_max(format.min(FORMAT_VERSION), Ordering::SeqCst);
        if format > FORMAT_VERSION && before <= FORMAT_VERSION {
            tracing::error!(
                cluster = format,
                reads = FORMAT_VERSION,
                "the cluster writes a file format newer than this release reads; \
                 this node is not ready, and is to be replaced by a newer release"
            );
        }
    }

    /// Refuse unless the cluster writes a format that can say a backup left
    /// something out, which every node then reads.
    fn can_leave_out(&self) -> Result<()> {
        match self.cluster_format.load(Ordering::SeqCst) {
            format if format < LEFT_OUT_FORMAT => Err(NodeError::CannotLeaveOut(format)),
            _ => Ok(()),
        }
    }

    /// Whether this release reads the newest format the cluster was seen
    /// to write.
    fn readable(&self) -> Result<()> {
        let cluster = self.cluster_format.load(Ordering::SeqCst);
        if cluster > FORMAT_VERSION {
            return Err(NodeError::Outdated {
                cluster,
                reads: FORMAT_VERSION,
            });
        }
        Ok(())
    }

    /// How often tenants are looked over for letting go.
    fn sweep_every(&self) -> Duration {
        (self.settings.tenant_idle / 4).clamp(Duration::from_secs(1), Duration::from_secs(10))
    }

    /// Let go of each tenant unused for longer than
    /// [`Settings::tenant_idle`], and of the least recently used beyond
    /// [`Settings::memory`]; for a tenant written for, flush what it holds
    /// in memory, so that whoever opens it next need not read its log, and
    /// release its lease. The budget is over by either of two figures: what
    /// the tenants' rows are reckoned at, and what their loads took with the
    /// loads under way, each with abandoned merges. What the rows alone put
    /// over lets go as above; what only the second does lets go none used
    /// within [`Settings::churn_window`] or ten times its open's time, nor
    /// the one used last, copies warming opened that nobody has read aside.
    /// None used within [`RESIDENT_AT_LEAST`] is let go,
    /// so that tenants in use are not opened over and over, and none a
    /// request holds or is opening.
    ///
    /// A sweep waits on no lock of a tenant's: one whose building lock is
    /// busy is kept for a later sweep. Those it takes out are flushed within
    /// [`Settings::let_go_flush_within`], each giving its lease up as it is
    /// let go, all within [`Settings::release_within`] of the flushes'
    /// end: what is left unflushed is in the log, and a lease not given up
    /// runs out.
    ///
    /// A tenant chosen whose merge has planned, or whose building lock is
    /// busy, is spared: kept, with no further merge, until the merge has
    /// ended, and at most [`Settings::spared_at_most`], past which it is
    /// taken whatever it is at (node memory note, §2.7). Its next use ends
    /// the spare, as does a sweep within the budget if it is not idle. No
    /// merge is stopped for the budget. What a store keeps of an abandoned merge
    /// counts against it.
    async fn sweep(&self) {
        self.sweeps_begun.fetch_add(1, Ordering::Relaxed);
        *self.last_swept.lock().expect("last swept lock") = Some(Instant::now());
        // Before what is held: a load ending meanwhile is then in both, and
        // counts twice for this sweep, which can then let go what one count
        // would have kept.
        let loading = self.loads.loading().unwrap_or(0);
        let held = self.held_now();
        *self.census.lock().expect("census lock") = Census {
            swept_at: Some(Instant::now()),
            ..Census::of(&held)
        };
        let (idle, recent) = (self.settings.tenant_idle, RESIDENT_AT_LEAST);
        let abandoned = self.merge_builds.abandoned();
        // What is reckoned to be held, and beyond it what the tenants' loads
        // took and what the loads under way hold (node memory note, M6b).
        let mut reckoned = held.iter().map(|held| held.reckoned).sum::<usize>() + abandoned;
        let loading = usize::try_from(loading).unwrap_or(usize::MAX);
        let total = held.iter().map(|held| held.size).sum::<usize>() + abandoned;
        let mut total = total.saturating_add(loading);
        // What is remembered of backup records counts too, in both, and goes
        // before any tenant does.
        let remembered = self.summaries.bytes();
        if self
            .settings
            .memory
            .is_some_and(|budget| total.max(reckoned).saturating_add(remembered) > budget)
        {
            self.summaries.drop_all();
        } else {
            total = total.saturating_add(remembered);
            reckoned += remembered;
        }
        // Within the budget, no tenant in use need be spared any longer.
        let within = |budget: usize| total <= budget && reckoned <= budget;
        if self.settings.memory.is_none_or(within) {
            for held in held.iter().filter(|held| held.unused < idle) {
                if let Kind::Writer(_, tenant) = &held.kind {
                    tenant.work.end_spare();
                }
            }
        }
        let mut idle: Vec<&Held> = held
            .iter()
            .filter(|held| matches!(held.kind, Kind::Writer(..)) && held.unused >= idle)
            .collect();
        // The least recently used first.
        idle.sort_by_key(|held| std::cmp::Reverse(held.unused));
        let mut older: Vec<&Held> = match self.settings.memory {
            Some(_) => held
                .iter()
                .filter(|held| {
                    held.unused >= recent && !idle.iter().any(|c| std::ptr::eq(*c, *held))
                })
                .collect(),
            None => Vec::new(),
        };
        // Copies warming opened that nobody has read go first.
        older.sort_by_key(|held| (!held.warmed, std::cmp::Reverse(held.unused)));
        let hold = self.sweep_hold.lock().expect("sweep hold lock").clone();
        if let Some(hold) = hold {
            hold.reached_here().await;
        }
        // A copy warming opened that nobody has read was not used.
        let used = held.iter().filter(|held| !held.warmed);
        let latest = used.map(|held| held.unused).min();
        let taken = self.taken_out(&idle, &older, total, reckoned, latest);
        self.kept_by_sweeps
            .lock()
            .expect("kept by sweeps lock")
            .add(taken.kept_by);
        self.kept_spells(&taken.kept);
        self.let_go_idle.fetch_add(taken.idle, Ordering::Relaxed);
        self.let_go_for_budget
            .fetch_add(taken.for_budget, Ordering::Relaxed);
        if let Some(budget) = self.settings.memory {
            // Only what was taken out comes off: what something else held
            // is held still. Over by either figure is over: what opening took
            // may have put the total under what is reckoned.
            let reckoned_left = reckoned.saturating_sub(taken.freed_reckoned);
            let left = total.saturating_sub(taken.freed).max(reckoned_left);
            let over = left.saturating_sub(budget);
            let before = self.over_budget.swap(over as u64, Ordering::Relaxed);
            // Over by charges and loads alone, tenants are kept on purpose,
            // and it is said once, not at every sweep.
            let by_reckoning = reckoned_left > budget;
            if left > budget && (by_reckoning || before == 0) {
                tracing::warn!(
                    budget,
                    held = left,
                    abandoned,
                    spared = self.spared_bytes(),
                    "over the memory budget with nothing more that will be let go now"
                );
            }
        }
        // Dropped before the flushes, so that the hard line finds these
        // tenants held by nothing else while this flushes.
        let going = taken.going;
        drop(taken.kept);
        drop((idle, older));
        drop(held);
        let deadline = Instant::now() + self.settings.let_go_flush_within;
        let flushes = Semaphore::new(self.settings.let_go_flushes_at_once);
        let releases = Releases::new(&self.settings, deadline, going.len());
        let letting_go = |going| self.let_go_of(going, &flushes, deadline, &releases);
        let sent = join_all(going.into_iter().map(letting_go)).await;
        warn_unsent(sent, "the sweep's");
    }

    /// Flush `going`, then lose the hold on it with its building lock still
    /// held, so that whatever queued for the lock is stopped before it has
    /// it; then give its lease up, as `releases` lets it. Says whether its
    /// release was sent.
    async fn let_go_of(
        &self,
        going: Going,
        flushes: &Semaphore,
        deadline: Instant,
        releases: &Releases,
    ) -> bool {
        let Going {
            tenant,
            mut building,
            closing: _closing,
            merge,
            stopped,
        } = going;
        let work = &tenant.work;
        match building.as_mut() {
            Some(building) => match work.flush_to_let_go(building, flushes, deadline).await {
                Ok(LetGoFlush::Done) => {}
                Ok(LetGoFlush::Superseded) => {
                    tracing::info!(tenant = %tenant.id(), "flush before letting go not made: the hold on the tenant was lost");
                }
                Ok(flush) => {
                    if let Some(why) = flush.skipped_because() {
                        self.let_go_flushes_skipped.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(tenant = %tenant.id(), "{why}");
                    }
                }
                Err(error) => {
                    tracing::warn!(tenant = %tenant.id(), %error, "flush before letting go failed");
                }
            },
            None if work.read(State::unflushed) > 0 => {
                self.let_go_flushes_skipped.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(tenant = %tenant.id(), "no flush before letting go: the building lock is busy");
            }
            None => {}
        }
        releases.flush_ended();
        // One begun since the take, if the take found none.
        let merge = merge.or_else(|| {
            let keeping = self.timings.keeps_records();
            keeping.then(|| work.writer.merge_at()).flatten()
        });
        let (_, stopped_now) = work.hold.lose_saying(Lost::LetGo);
        self.timings.note(|| Record::LetGo {
            partition: work.writer.lease().key.to_string(),
            merge,
            stopped: stopped || stopped_now,
            at: std::time::Instant::now(),
        });
        drop(building);
        tracing::info!(tenant = %tenant.id(), "let go of a tenant");
        // Only its lease is kept from here, not what the tenant holds.
        let lease = work.writer.lease().clone();
        let counted = !work.hold.lease_was_lost();
        drop(tenant);
        self.released(&lease, releases, counted).await
    }

    /// Give up `lease`, of a tenant let go, as `releases` lets it, saying
    /// whether it was sent: one not begun by the end of the releases is
    /// not, and runs out, as one that hangs does.
    async fn released(&self, lease: &Lease, releases: &Releases, counted: bool) -> bool {
        let release = async {
            let _turn = releases.at_once.acquire().await;
            let by = Instant::now() + self.settings.release_within;
            self.release_by(lease, by, counted).await;
        };
        unless(releases.over(), release).await.is_some()
    }

    /// Sweep soon, one at a time, so that each finds held only what
    /// something else holds and publishes its census in turn; and those
    /// asked for while one runs coalesced into one more, as it ends. Every
    /// use of a tenant over the budget asks for one, and a sweep can take
    /// as long as its flushes and its releases are given: queued, they would
    /// be one for each request, each holding the node. At most one runs and one
    /// waits to, spaced from the last (see [`Self::spaced`]) before it takes
    /// the lock, so that a sweep the lock is wanted for meanwhile, as
    /// [`Node::sweep_now`]'s, never waits on the spacing.
    ///
    /// The ask is marked before the lock is tried, and the sweep running
    /// looks for it again once it has let the lock go, so that none is
    /// lost between its last look and its letting go.
    fn sweep_soon(self: &Arc<Self>) {
        self.sweep_again.store(true, Ordering::SeqCst);
        // A sweep running looks for the ask once it has let the lock go.
        if self.sweeping.try_lock().is_err() {
            return;
        }
        // One waiting to sweep already, which will find the ask.
        if self.sweep_queued.swap(true, Ordering::SeqCst) {
            return;
        }
        let inner = self.clone();
        tokio::spawn(async move {
            inner.spaced().await;
            inner.sweep_queued.store(false, Ordering::SeqCst);
            // Taken by a sweep meanwhile, which looks for the ask as it
            // lets the lock go.
            if let Ok(sweeping) = inner.sweeping.clone().try_lock_owned() {
                inner.sweeping_while_asked(sweeping).await;
            }
        });
    }

    /// Sweep if a sweep is asked for, holding `sweeping`, and then let it
    /// go; and ask once more, spaced, if one was asked for as it ran or as
    /// it was let go.
    async fn sweeping_while_asked(self: Arc<Self>, sweeping: tokio::sync::OwnedMutexGuard<()>) {
        if self.sweep_again.swap(false, Ordering::SeqCst) {
            self.sweep().await;
        }
        drop(sweeping);
        if self.sweep_again.load(Ordering::SeqCst) {
            self.sweep_soon();
        }
    }

    /// Wait until [`SWEEPS_SPACED`] has passed since the last sweep began,
    /// unless the node's own sweep is asked for, and give the worker up
    /// either way, so that sweeps asked for without let-up never hold it.
    async fn spaced(&self) {
        let on_time = self.sweep_on_time.swap(false, Ordering::SeqCst);
        let last = *self.last_swept.lock().expect("last swept lock");
        if let Some(last) = last.filter(|_| !on_time) {
            tokio::time::sleep_until(last + SWEEPS_SPACED).await;
        }
        tokio::task::yield_now().await;
    }

    /// See [`Node::tenants_spared_bytes`].
    fn spared_bytes(&self) -> usize {
        (self.opened().tenants.values())
            .filter_map(|opening| opening.get())
            .filter(|tenant| tenant.work.spared_since().is_some())
            .map(|tenant| tenant.figures().counted())
            .sum()
    }

    /// What the tenants and copies held take, read under the node's lock
    /// from what each published as it last changed, holding none of them
    /// and waiting on no lock of theirs, and what is kept of backup records:
    /// see [`Node::resident`].
    fn resident(&self) -> usize {
        let open = self.opened();
        let writers: usize = (open.tenants.values())
            .filter_map(|opening| opening.get())
            .map(|tenant| tenant.figures().counted())
            .sum();
        let copies: usize = (open.followers.values())
            .filter_map(|following| following.get())
            .map(|copy| copy.resident())
            .sum();
        writers + copies + self.summaries.bytes()
    }

    /// The larger of the two figures a sweep lets go by, as they stand: what
    /// the tenants and copies held are counted at, with the loads under way,
    /// and what their rows are reckoned at, each with abandoned merges and
    /// what is kept of backup records. Warming stops by either.
    fn held_by_either(&self) -> usize {
        // Before what is held: a load ending meanwhile is then in both.
        let loading = self.loads.loading().unwrap_or(0);
        let open = self.opened();
        let writers = (open.tenants.values())
            .filter_map(|opening| opening.get())
            .map(|tenant| tenant.figures());
        let copies = (open.followers.values())
            .filter_map(|following| following.get())
            .map(|copy| copy.figures());
        let (counted, reckoned) = writers
            .chain(copies)
            .fold((0, 0), |(counted, reckoned), held| {
                (counted + held.counted(), reckoned + held.resident)
            });
        let loading = usize::try_from(loading).unwrap_or(usize::MAX);
        let abandoned = self.merge_builds.abandoned();
        counted
            .saturating_add(loading)
            .max(reckoned)
            .saturating_add(abandoned)
            .saturating_add(self.summaries.bytes())
    }

    /// Call `f` with each tenant written for, under the node's lock and
    /// holding none of them: a sweep lets a tenant go only if nothing but
    /// the node holds it, so reading one must never hold it. `f` reads
    /// what each published as it last changed, never waiting on its lock.
    fn each_writer(&self, mut f: impl FnMut(&Tenant)) {
        let open = self.opened();
        for tenant in open.tenants.values().filter_map(|opening| opening.get()) {
            f(tenant);
        }
    }

    /// What the node holds now, sized and aged without holding the lock.
    fn held_now(&self) -> Vec<Held> {
        let held: Vec<(TenantId, Kind)> = {
            let open = self.opened();
            let writers = open.tenants.iter().filter_map(|(id, opening)| {
                let tenant = opening.get()?.clone();
                Some((id.clone(), Kind::Writer(opening.clone(), tenant)))
            });
            let copies = open.followers.iter().filter_map(|(id, following)| {
                let copy = following.get()?.clone();
                Some((id.clone(), Kind::Copy(following.clone(), copy)))
            });
            writers.chain(copies).collect()
        };
        held.into_iter()
            .map(|(id, kind)| {
                let (unused, figures, opened_in, warmed) = match &kind {
                    Kind::Writer(_, tenant) => {
                        (tenant.idle(), tenant.figures(), tenant.opened_in, false)
                    }
                    Kind::Copy(_, copy) => (
                        copy.idle(),
                        copy.figures(),
                        copy.opened_in,
                        copy.warmed().is_some(),
                    ),
                };
                // Kept from what only loads and charges would push out, the
                // longer the dearer it is to open again.
                let keep_for = (self.settings.churn_window).max(opened_in.saturating_mul(10));
                Held {
                    id,
                    kind,
                    unused,
                    size: figures.counted(),
                    reckoned: figures.resident,
                    keep_for,
                    warmed,
                }
            })
            .collect()
    }

    /// Go on with the spell of each tenant of `kept` this sweep kept for the
    /// budget, for the same reason as the last, to now, or begin one; and
    /// end, timed, that of each not kept so now: taken out, kept for the
    /// other reason, or not over the budget any more.
    fn kept_spells(&self, kept: &[Kept]) {
        let now = Instant::now();
        let kept: HashMap<&TenantId, &Kept> = kept
            .iter()
            .filter(|kept| kept.for_budget)
            .map(|kept| (kept.tenant.id(), kept))
            .collect();
        let mut since = self.kept_since.lock().expect("kept since lock");
        since.retain(|tenant, spell| {
            let goes_on = kept.get(tenant).is_some_and(|kept| kept.why == spell.why);
            match goes_on {
                true => spell.last = now,
                false => {
                    for (timed, took) in spell.timed(now) {
                        self.timings.record(timed, &spell.partition, took);
                    }
                }
            }
            goes_on
        });
        for Kept { tenant, why, .. } in kept.into_values() {
            since
                .entry(tenant.id().clone())
                .or_insert_with(|| KeptSpell {
                    why: *why,
                    first: now,
                    last: now,
                    partition: tenant.work.writer.lease().key.to_string(),
                });
        }
    }

    /// Take out of what the node holds each of `idle`, and then, while what
    /// is left of `total` or of `reckoned` is over the budget, each of `older`
    /// in turn, passing over, where only `total` is, one used of late or
    /// `latest` unless it is a warmed copy nobody has read: each only if [`Taken::take`] finds it free to go. Those something else
    /// holds are kept, and the next is tried, so that what can go goes
    /// first.
    fn taken_out(
        &self,
        idle: &[&Held],
        older: &[&Held],
        total: usize,
        reckoned: usize,
        latest: Option<Duration>,
    ) -> Taken {
        let mut open = self.opened();
        let mut taken = Taken {
            spared_at_most: self.settings.spared_at_most,
            keeping: self.timings.keeps_records(),
            ..Taken::default()
        };
        for held in idle {
            taken.take(&mut open, held, false);
        }
        if let Some(budget) = self.settings.memory {
            for held in older {
                // What the reckoning alone would let go is let go. What only
                // charges and loads push over lets go no tenant used of late,
                // and never the one used last.
                if reckoned.saturating_sub(taken.freed_reckoned) <= budget {
                    if total.saturating_sub(taken.freed) <= budget {
                        break;
                    }
                    // A copy warming opened that nobody has read was not used.
                    let used_of_late = held.unused < held.keep_for || Some(held.unused) == latest;
                    if !held.warmed && used_of_late {
                        continue;
                    }
                }
                taken.take(&mut open, held, true);
            }
        }
        taken
    }

    /// Refuse `tenant` if this node does not serve it, before anything is
    /// done or counted for it.
    fn served(&self, tenant: &TenantId) -> Result<()> {
        match self.settings.served.serves(tenant) {
            true => Ok(()),
            false => Err(NodeError::NotServedHere {
                tenant: tenant.clone(),
            }),
        }
    }

    /// Take `cost` of what `tenant` may ask for now.
    fn admit(&self, tenant: &TenantId, asked: Asked, cost: usize) -> Result<()> {
        self.limits.admit(tenant, asked, cost)
    }

    /// Give `lease` up early, waiting at most [`Settings::release_within`]:
    /// left, it runs out.
    async fn release(&self, lease: &Lease, counted: bool) {
        let within = self.settings.release_within;
        self.release_by(lease, Instant::now() + within, counted)
            .await;
    }

    /// As [`Self::release`], given up by `by`, and not sent if it has
    /// passed.
    async fn release_by(&self, lease: &Lease, by: Instant, counted: bool) {
        match before(by, self.coordinator.release(lease)).await {
            Some(Ok(())) => {
                if counted {
                    self.leases.released.fetch_add(1, Ordering::Relaxed);
                }
            }
            Some(Err(error)) => {
                tracing::warn!(partition = %lease.key, %error, "lease not released");
            }
            None => tracing::warn!(partition = %lease.key, "releasing a lease took too long"),
        }
    }

    /// Open `tenant`, taking its lease and loading what is committed; or,
    /// with `lost`, taking the lease and loading nothing, for a partition
    /// whose files are lost and which only a restore from another store
    /// may be made of: it runs no flush or merge and is never kept among
    /// the tenants the node serves.
    ///
    /// The node's copy of the tenant is let go before anything is replayed,
    /// and `replaying` is left holding the mark that keeps another from being
    /// opened, for the caller to drop once it has set the writer.
    async fn opening(
        &self,
        tenant: &TenantId,
        opens: HowOpened,
        replaying: &mut Option<reading::Replaying>,
    ) -> Result<Arc<Tenant>> {
        let partition = || key(tenant).to_string();
        let span = self.timings.opening(partition, OpenKind::Writer, None);
        let opened = self.opening_unrecorded(tenant, opens, replaying).await;
        match &opened {
            Ok(tenant) => {
                let figures = tenant.figures();
                let rows = figures.clustered_rows + figures.plain_rows;
                span.opened(rows, figures.resident as u64);
            }
            Err(_) => span.failed(),
        }
        opened
    }

    async fn opening_unrecorded(
        &self,
        tenant: &TenantId,
        opens: HowOpened,
        replaying: &mut Option<reading::Replaying>,
    ) -> Result<Arc<Tenant>> {
        let lost = opens != HowOpened::Loaded;
        let Settings {
            node,
            lease,
            group,
            queue,
            flush_rows,
            flush_backoff,
            ..
        } = &self.settings;
        // Every write sent to a node that does not hold its tenant comes
        // here, and is answered with no listing of the store: only what may
        // take a tenant up is checked.
        if self.settings.marks.is_some() {
            let held = self.coordinator.holder(&key(tenant)).await?;
            if let Some(holder) = held.filter(|holder| holder != node) {
                return Err(NodeError::Elsewhere {
                    tenant: tenant.clone(),
                    holder,
                });
            }
        }
        self.database_sound().await?;
        let (lease, committed) = match self.coordinator.acquire(&key(tenant), node, *lease).await {
            Ok(Acquired::Lease { lease, committed }) => {
                self.leases.acquired.fetch_add(1, Ordering::Relaxed);
                (lease, committed)
            }
            Ok(Acquired::Held { holder, .. }) => {
                return Err(NodeError::Elsewhere {
                    tenant: tenant.clone(),
                    holder,
                })
            }
            Err(CoordinatorError::UnknownPartition(_)) => {
                return Err(NodeError::UnknownTenant(tenant.clone()))
            }
            Err(error) => return Err(error.into()),
        };
        let hold = Arc::new(Hold {
            stops: self.merges_stopped.clone(),
            leases: self.leases.clone(),
            tenant: Some(tenant.clone()),
            counts: self.panicked.clone(),
            ..Hold::default()
        });
        let deadline = Arc::new(Mutex::new(lease.deadline()));
        self.renewing(lease.clone(), hold.clone(), &deadline);
        // No new copy of the tenant is begun from here: one loaded while this
        // waits is memory the bound does not count (DW-1214).
        let no_new_copy = (!lost).then(|| self.no_new_copy(tenant));
        // A tenant with a backlog waits here for its turn, its lease taken
        // and renewed. One to be restored loads nothing.
        let admission = match lost {
            true => Ok(opens::Admission::default()),
            false => self.admitted(tenant, &committed, &hold).await,
        };
        let admission = match admission {
            Ok(admission) => admission,
            Err(error) => {
                self.release(&lease, !hold.lease_was_lost()).await;
                return Err(error);
            }
        };
        // Only with the lease: a tenant another node holds keeps its copy.
        if !lost {
            match self.let_copy_go(tenant, &committed).await {
                Ok(mark) => *replaying = Some(mark),
                Err(error) => {
                    self.release(&lease, !hold.lease_was_lost()).await;
                    return Err(error);
                }
            }
        }
        // The replay's own mark holds reads off from here.
        drop(no_new_copy);
        // What every writer of this node is set up with.
        let set = |writer: Writer| {
            let documents = Arc::new(Documents(self.embedders.clone()));
            writer
                .loading_into(self.loads.clone())
                .writing_format(self.writes_format.clone())
                .counting_lots_off(self.replays_without_lots.clone())
                .opening_until(self.renewals_stopped.clone())
                .merging_with(Merging {
                    flush_rows: *flush_rows,
                    build_at_most: self.settings.build_at_most(),
                    clustered_above: self.settings.clustered_above,
                    ..Merging::default()
                })
                .merging_among(self.merge_builds.clone())
                .measured_by(self.timings.clone())
                .flushing_due_at(*flush_rows, self.settings.backlog())
                .embedding_with(documents)
                .transferring(self.settings.transfers)
                .timed_by(self.settings.clock.clone())
        };
        // With a bound on unflushed rows, a long replay is flushed in lots
        // as it goes, rather than held whole.
        let lot_bytes = self.lot_bytes();
        let opening = async {
            let (blobs, coordinator) = (self.blobs.clone(), self.coordinator.clone());
            let lease = lease.clone();
            match (lost, lot_bytes) {
                (false, Some(lot_bytes)) => {
                    Writer::open_in_lots(blobs, coordinator, lease, &committed, lot_bytes, set)
                        .await
                }
                (false, None) => Writer::open(blobs, coordinator, lease, &committed)
                    .await
                    .map(set),
                (true, _) if opens == HowOpened::Unreplayed => {
                    let clock = self.settings.clock.clone();
                    Writer::open_unreplayed(blobs, coordinator, lease, &committed, clock)
                        .await
                        .map(set)
                }
                (true, _) => {
                    let clock = self.settings.clock.clone();
                    Writer::open_lost(blobs, coordinator, lease, &committed, clock)
                        .await
                        .map(set)
                }
            }
        };
        let begun = Instant::now();
        let load = self.loads.of(|| Box::pin(opening));
        let (opened, account) = match self.watched(tenant, &hold, &admission, load).await {
            Ok(ended) => ended,
            Err(error) => {
                self.release(&lease, !hold.lease_was_lost()).await;
                return Err(error);
            }
        };
        let opened_in = begun.elapsed();
        let hold_publishing = self.publish_hold.lock().expect("publish hold lock").clone();
        if let Some(hold) = hold_publishing {
            hold.reached_here().await;
        }
        let still_held =
            !hold.is_lost() && Instant::now() < *deadline.lock().expect("deadline lock");
        let writer = match opened {
            Ok(writer) if !self.opened().stopped && still_held => {
                self.writers_opened.fetch_add(1, Ordering::Relaxed);
                Arc::new(writer)
            }
            _ if self.opened().stopped => {
                if let Err(error) = &opened {
                    tracing::warn!(%tenant, %error, "a load failed as the node shut down");
                }
                self.release(&lease, !hold.lease_was_lost()).await;
                return Err(NodeError::Stopped);
            }
            Ok(_) => {
                self.release(&lease, !hold.lease_was_lost()).await;
                return Err(NodeError::Lost(tenant.clone()));
            }
            Err(error) => {
                self.release(&lease, !hold.lease_was_lost()).await;
                return Err(error.into());
            }
        };
        let (flushes, wanted) = mpsc::channel(1);
        let commits = GroupCommitter::spawn(writer.clone(), *group, *queue);
        hold.opened(&writer, &commits);
        let flushed = Arc::new(tokio::sync::Notify::new());
        let work = Arc::new(TenantWork {
            id: tenant.clone(),
            writer,
            flushes,
            flush_rows: *flush_rows,
            flush_backoff: *flush_backoff,
            pressed: AtomicBool::new(false),
            coming: AtomicUsize::new(0),
            counted: AtomicUsize::new(0),
            counted_stuck: AtomicBool::new(false),
            counted_coming: AtomicUsize::new(0),
            registered: AtomicBool::new(false),
            waiting: AtomicUsize::new(0),
            clean_at_least_every: self.settings.clean_at_least_every,
            cleaned_at: Mutex::new(Instant::now()),
            backoff: Mutex::new((0, None)),
            woken: Mutex::default(),
            wakes: AtomicU64::new(0),
            woken_every: Mutex::new(WOKEN_EVERY),
            said_unclustered: AtomicBool::new(false),
            spared: Mutex::new(None),
            round_due: flushed.clone(),
            spares: self.spares.clone(),
            flushing: self.flushing.clone(),
            settling: Settling::default(),
            hold,
            deadline,
        });
        if !lost {
            self.flushing(&work, wanted, flushed.clone());
            // An open that committed lots flushed as any flush does, and
            // may leave a merge due: a round is to follow it.
            if work.writer.committed_lots() {
                work.settling.flushed.fetch_add(1, Ordering::SeqCst);
                flushed.notify_one();
            }
            self.maintaining(&work, flushed);
            self.unflushed.opened(&work);
            // Rows replayed by the open ask for no flush of their own.
            self.unflushed.relieve();
        }
        Ok(Arc::new(Tenant {
            work,
            commits,
            embedders: self.embedders.clone(),
            backlog_rows: self.settings.backlog(),
            unflushed: self.unflushed.clone(),
            embed_waits: self.embed_waits.clone(),
            ledger: self.ledger.clone(),
            capacity: self.settings.tenant_capacity,
            write_bytes: self.settings.write_bytes,
            used: Mutex::new(Instant::now()),
            opened_in,
            handover: Mutex::new(account),
            limits: self.limits.clone(),
            running: Mutex::default(),
        }))
    }

    /// How often a tenant's tasks look at it unasked.
    fn rounds_every(&self) -> Duration {
        (self.settings.restore_window / 24)
            .clamp(Duration::from_secs(60), Duration::from_secs(60 * 60))
    }

    /// Flush the tenant when asked to and it is still due, for as long as
    /// the tenant is open and held, on a task of its own: so that no flush
    /// is held behind its tenant's merges, for as long as they build, nor
    /// by their turns (node memory note, M5). Each flush that goes through
    /// is told to the tenant's maintenance, by `flushed`.
    ///
    /// The task holds no [`Tenant`], and its work only for a flush, so
    /// dropping the tenant ends it, and losing the hold stops it wherever
    /// it is. A hold that has run out is not lost: renewing goes on trying,
    /// and may yet bring it back, so the task waits, looking as often as a
    /// hold is renewed, and does then what it was asked to meanwhile. However
    /// the task ends, as by a panic in a flush, the hold ends with it, so
    /// that no tenant is left open and unflushed.
    fn flushing(
        &self,
        work: &Arc<TenantWork>,
        mut wanted: mpsc::Receiver<()>,
        flushed: Arc<tokio::sync::Notify>,
    ) {
        let every = self.rounds_every();
        let lapsed_every = self.settings.lease / 3;
        let hold = work.hold.clone();
        let ends = GivesUp {
            hold: hold.clone(),
            tenant: work.id.clone(),
            task: "flush",
            given_up: self.given_up.clone(),
            panicked: self.panicked.clone(),
        };
        let work = Arc::downgrade(work);
        let unflushed = self.unflushed.clone();
        let flushing = tokio::spawn(async move {
            // Dropped after `ends` has lost the hold, so that a place among
            // the early flushes this task had goes to one that waits.
            let _frees = FreesAPlace(unflushed.clone());
            let _ends = ends;
            // A flush a write asked for, not yet looked at.
            let mut asked = false;
            // An early flush put off as the hold ran out.
            let mut put_off = false;
            // Whether the hold was out when last looked at.
            let mut lapsed = false;
            loop {
                // While flushes fail, the next is tried as soon as its
                // backoff lets it, whether or not a write asks for it. Only
                // while one is due: with too few rows to flush, nothing here
                // would try one, and the wait would be over for good.
                let wait = match work.upgrade() {
                    Some(work) if !work.held() => lapsed_every,
                    // Back since it was looked at: not slept on.
                    Some(_) if lapsed => Duration::ZERO,
                    Some(work) => work.flush_wait().map_or(every, |wait| every.min(wait)),
                    None => every,
                };
                let woken = match tokio::time::timeout(wait, wanted.recv()).await {
                    Ok(Some(())) => true,
                    Ok(None) => return,
                    Err(_) => false,
                };
                asked |= woken;
                let Some(work) = work.upgrade() else {
                    return;
                };
                if work.hold.is_lost() {
                    return;
                }
                if !work.held() {
                    lapsed = true;
                    // Its place among the early flushes is another's while
                    // the hold is out: left marked, it would flush beside
                    // those given places meanwhile once the hold is back.
                    if work.pressed.swap(false, Ordering::SeqCst) {
                        put_off = true;
                        unflushed.place_freed();
                    }
                    continue;
                }
                let back = std::mem::take(&mut lapsed);
                // Asked for again, to take a place or wait for one.
                if back && std::mem::take(&mut put_off) {
                    unflushed.ask_flush(&work);
                }
                // And one passed over while waiting is given a free one. Its
                // hold may have come back before this task saw it out, and
                // then only the wake-up it was sent tells.
                if back || woken {
                    unflushed.place_freed();
                }
                // Marked while its flushes failed, it has no place.
                if work.pressed.load(Ordering::SeqCst) && !work.failing() {
                    unflushed.take_place(&work);
                }
                // Asked for before this flush, which therefore answers it.
                // One asked for while it is under way stays asked for only if
                // this flush was not itself asked for: if it was, the mark
                // goes as it ends, and the write refused meanwhile asks again
                // as it is retried.
                let early = work.pressed.load(Ordering::SeqCst);
                // One that failed is tried again on its own, if no write
                // asks, but never sooner than its backoff lets it. One still
                // asked for is due on any wake: a flush made elsewhere may
                // have ended the backoff its wake-up was used up before, and
                // it may have a place no write will ask about again.
                let due = std::mem::take(&mut asked) || early || work.flush_retried_at().is_some();
                if due
                    && work.read(State::unflushed) >= work.flush_at()
                    && work.flush_may_be_tried()
                {
                    match work.flush_when_due().await {
                        Ok(went) => {
                            if early {
                                work.pressed.store(false, Ordering::SeqCst);
                            }
                            if went.is_some() {
                                flushed.notify_one();
                                // The next tenant due an early flush.
                                unflushed.relieve();
                            } else if early {
                                unflushed.place_freed();
                            }
                        }
                        // Still asked for: tried again as the backoff allows.
                        Err(error) => {
                            tracing::error!(tenant = %work.id, %error, "flush failed; rows wait in memory");
                            // Its place among the early flushes is another's.
                            unflushed.relieve();
                        }
                    }
                }
                let freed = match work.read(State::unflushed) {
                    0 => work.pressed.swap(false, Ordering::SeqCst),
                    // Failing as of a flush made elsewhere: no place is held
                    // for it.
                    _ => work.pressed.load(Ordering::SeqCst) && work.failing(),
                };
                if freed {
                    unflushed.place_freed();
                }
            }
        });
        hold.stops(flushing.abort_handle());
    }

    /// Merge and clean up the tenant's files after each flush that goes
    /// through, told by `flushed`, and now and then regardless, for as long
    /// as the tenant is open and held. A flush that lands during a round
    /// stays told, and has a round of its own. The task holds no [`Tenant`],
    /// and its work only for a round, so dropping the tenant ends it, and
    /// losing the hold stops it wherever it is. A hold that has run out is
    /// not lost: the task waits, looking as often as a hold is renewed, and
    /// runs a round once it is back. However the task ends, as by a panic in
    /// a round, the hold ends with it, so that no tenant is left open with
    /// nothing looking after it.
    fn maintaining(&self, work: &Arc<TenantWork>, flushed: Arc<tokio::sync::Notify>) {
        let Settings {
            restore_window,
            grace,
            ..
        } = self.settings;
        let every = self.rounds_every();
        let lapsed_every = self.settings.lease / 3;
        let coordinator = self.coordinator.clone();
        let hold = work.hold.clone();
        let ends = GivesUp {
            hold: hold.clone(),
            tenant: work.id.clone(),
            task: "maintenance",
            given_up: self.given_up.clone(),
            panicked: self.panicked.clone(),
        };
        let leaves = LeavesRepairs(Arc::downgrade(&work.writer));
        // When to try for a missing index file again: see
        // [`Writer::index_repair_due_in`]. Read at the opening and after each
        // round, so that one put off is tried with nothing written, and one
        // missing at the opening a wait after it, not at once.
        let repair_due = |work: &TenantWork| {
            let wait = work.writer.index_repair_due_in();
            wait.map(|wait| Instant::now() + wait)
        };
        let mut repair_at = repair_due(work);
        // How long until a repair is due, if one is: no longer than a round
        // is waited for.
        let repair_in = move |at: Option<Instant>| {
            at.map_or(every, |at| {
                every.min(at.saturating_duration_since(Instant::now()))
            })
        };
        let work = Arc::downgrade(work);
        let maintaining = tokio::spawn(async move {
            let (_ends, _leaves) = (ends, leaves);
            // A flush told of in a lapse, its round yet to run. A hold back
            // by the next look would otherwise wait for `every`.
            let mut told = false;
            // When a round was last run: cleans tried again between rounds
            // do not put the next one off.
            let mut rounded = Instant::now();
            loop {
                let mut again = false;
                let wait = match work.upgrade() {
                    Some(work) if !work.held() => lapsed_every,
                    _ if told => Duration::ZERO,
                    Some(work) if work.writer.clean_unfinished() => {
                        // A repair due sooner is waited for, and is not a
                        // clean's time to come again: a round runs it.
                        let due = every
                            .saturating_sub(rounded.elapsed())
                            .min(repair_in(repair_at));
                        again = CLEAN_AGAIN_AFTER < due;
                        due.min(CLEAN_AGAIN_AFTER)
                    }
                    _ => every
                        .saturating_sub(rounded.elapsed())
                        .min(repair_in(repair_at)),
                };
                // Told, or only time to look: either way a round is run.
                told |= tokio::time::timeout(wait, flushed.notified()).await.is_ok();
                let Some(work) = work.upgrade() else {
                    return;
                };
                if work.hold.is_lost() {
                    return;
                }
                if !work.held() {
                    // It may have been woken for the repair.
                    pass_on();
                    continue;
                }
                if again && !told {
                    let cleaned = work.cleaned_again(coordinator.as_ref(), restore_window, grace);
                    if let Err(error) = cleaned.await {
                        tracing::warn!(tenant = %work.id, %error, "cleaning up again failed");
                    }
                    continue;
                }
                told = false;
                let through = work.settling.flushed.load(Ordering::SeqCst);
                let _passes_on = PassesOn(&work.settling.rounds_ended);
                let maintained = work.maintained(coordinator.as_ref(), restore_window, grace);
                match maintained.await {
                    Ok(None) => {}
                    Ok(Some(deleted)) => {
                        work.settling
                            .maintained
                            .fetch_max(through, Ordering::SeqCst);
                        if deleted > 0 {
                            tracing::info!(tenant = %work.id, deleted, "cleaned up");
                        }
                    }
                    Err(error) => tracing::warn!(tenant = %work.id, %error, "compaction failed"),
                }
                repair_at = repair_due(&work);
                rounded = Instant::now();
            }
        });
        hold.stops(maintaining.abort_handle());
    }

    /// How far back `tenant` may be restored.
    async fn restore_window(&self, tenant: &TenantId) -> Result<Duration> {
        restore_window(
            self.coordinator.as_ref(),
            tenant,
            self.settings.restore_window,
        )
        .await
    }

    /// Keep the hold the tenant was taken with for as long as `deadline`
    /// is held, from the opening on, and note when the hold is lost. Each
    /// renewal is timed from when the one before was asked for, so a slow
    /// answer does not let the hold run out.
    ///
    /// The hold is given up once the node has shut down, and once its
    /// writer, when it is open, is closed, as by an attempt that failed or
    /// a caller that stopped waiting part way, or has been held for longer
    /// than its bounds allow ([`Writer::stalled`]): in publishing a commit,
    /// or in what it does in memory once one is made, which is allowed far
    /// less. A writer that can write no more would otherwise keep the
    /// tenant from every other node.
    fn renewing(&self, lease: Lease, hold: Arc<Hold>, deadline: &Arc<Mutex<Instant>>) {
        let coordinator = self.coordinator.clone();
        let ttl = self.settings.lease;
        let every = ttl / 3;
        let deadline = Arc::downgrade(deadline);
        let stopped = self.renewals_stopped.clone();
        tokio::spawn(async move {
            let mut next = lease.requested_at + every;
            loop {
                tokio::time::sleep_until(next).await;
                let Some(deadline) = deadline.upgrade() else {
                    return;
                };
                if stopped.load(Ordering::SeqCst) {
                    hold.lose(Lost::Shutdown);
                    return;
                }
                if hold.is_lost() {
                    return;
                }
                let unusable = hold
                    .writer
                    .get()
                    .and_then(Weak::upgrade)
                    .map(|writer| (writer.stuck(), writer.is_closed()))
                    .filter(|(stuck, closed)| stuck.is_some() || *closed);
                if let Some((stuck, closed)) = unusable {
                    match stuck {
                        Some(stuck) => tracing::warn!(
                            partition = %lease.key,
                            held = ?stuck.held,
                            allowed = ?stuck.allowed,
                            commit_made = stuck.commit_made,
                            closed,
                            "the writer is stuck; the hold on the tenant is given up"
                        ),
                        None => tracing::warn!(
                            partition = %lease.key,
                            "the writer is closed; the hold on the tenant is given up"
                        ),
                    }
                    hold.lose(Lost::Lease);
                    return;
                }
                let asked = Instant::now();
                match tokio::time::timeout(every, coordinator.renew(&lease, ttl)).await {
                    Ok(Ok(renewed)) => {
                        *deadline.lock().expect("deadline lock") = renewed.deadline();
                        next = renewed.requested_at + every;
                    }
                    Ok(Err(error)) if !error.is_retryable() => {
                        tracing::warn!(partition = %lease.key, %error, "hold on the tenant lost");
                        hold.lose(Lost::Lease);
                        return;
                    }
                    Ok(Err(error)) => {
                        tracing::warn!(partition = %lease.key, %error, "renewing the hold failed");
                        next = asked + (every / 4);
                    }
                    Err(_) => {
                        tracing::warn!(partition = %lease.key, "renewing the hold took too long");
                        next = asked + (every / 4);
                    }
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use vellev_core::EmbeddingProvider;

    use super::*;

    #[test]
    fn both_tasks_of_one_opening_panicking_count_once() {
        let acme = TenantId::new("acme").unwrap();
        let hold = Arc::new(Hold::default());
        let given_up = Arc::new(AtomicU64::new(0));
        let panicked = Arc::new(Panicked::default());
        for task in ["flush", "maintenance"] {
            let ends = GivesUp {
                hold: hold.clone(),
                tenant: acme.clone(),
                task,
                given_up: given_up.clone(),
                panicked: panicked.clone(),
            };
            let ended = std::thread::spawn(move || {
                let _ends = ends;
                panic!("a task panics, as a test asks");
            });
            assert!(ended.join().is_err());
        }

        assert_eq!(given_up.load(Ordering::Relaxed), 2);
        assert_eq!(panicked.wait(&acme), None, "counted as two panics");
    }

    #[test]
    fn a_restore_is_asked_for_to_the_microsecond_as_it_is_recorded() {
        let taken_at = DateTime::<Utc>::from_timestamp(1_760_000_000, 1_500).unwrap();
        let asking = Asking::of(RequestId::generate(), Target::Backup(uuid::Uuid::nil()));
        let restore = asking.to(LogPosition(1), taken_at);
        assert_eq!(restore.from_at.timestamp_subsec_nanos(), 1_000);
        assert_eq!(restore.from_at.timestamp(), 1_760_000_000);
    }

    /// A flush asked for early is due, however few its rows: the round's
    /// clean up makes way for it, or holds the lock it needs while writes
    /// wait for the room it is to make (DW-1052).
    #[tokio::test]
    async fn a_flush_asked_for_early_is_due_to_the_round_s_clean_up() {
        let store = object_store::memory::InMemory::new();
        let node = Node::new(
            Arc::new(vellev_storage::coordinator::MemoryCoordinator::default()),
            Arc::new(vellev_storage::blobs::ObjectBlobs::new(Arc::new(store))),
            Arc::new(Embedders::new(Default::default())),
            Settings {
                warm: None,
                ..Settings::new(NodeId::generate("node"))
            },
        );
        let id = TenantId::new("acme").unwrap();
        node.create_tenant(&id).await.unwrap();
        let tenant = node.tenant(&id).await.unwrap();
        let notes = vellev_core::Collection {
            name: vellev_core::CollectionName::new("notes").unwrap(),
            properties: vec![],
            embedding: Embedding {
                provider: EmbeddingProvider::None,
                model: "stand-in".into(),
                dimensions: 2,
                query_prefix: None,
                document_prefix: None,
                properties: vec![],
            },
            distance: vellev_core::Distance::Cosine,
            bm25: Default::default(),
            access_rule: None,
            backup: true,
        };
        let row = Mutation::Upsert {
            collection: notes.name.clone(),
            id: vellev_core::ObjectId(uuid::Uuid::from_u128(1)),
            properties: Default::default(),
            vector: Some(vec![1.0; 2]),
            only_if_version: None,
        };
        let create = Mutation::CreateCollection(Box::new(notes));
        tenant.write(vec![create, row]).await.unwrap();

        assert!(!tenant.work.flush_due(), "one row is no flush's worth");
        // Nothing is awaited from the ask to the look, so on this one thread
        // the flush task has not run.
        tenant.work.press();
        assert!(tenant.work.flush_due(), "the flush asked for is not due");
    }

    /// Refused writes do not each walk every tenant open: with many open,
    /// an overload would be spent walking them (DW-1052).
    #[tokio::test]
    async fn writes_refused_one_after_another_do_not_each_walk_the_tenants() {
        let store = object_store::memory::InMemory::new();
        let node = Node::new(
            Arc::new(vellev_storage::coordinator::MemoryCoordinator::default()),
            Arc::new(vellev_storage::blobs::ObjectBlobs::new(Arc::new(store))),
            Arc::new(Embedders::new(Default::default())),
            Settings {
                warm: None,
                unflushed_bytes: Some(1 << 20),
                ..Settings::new(NodeId::generate("node"))
            },
        );
        let id = TenantId::new("acme").unwrap();
        node.create_tenant(&id).await.unwrap();
        let tenant = node.tenant(&id).await.unwrap();
        let notes = vellev_core::Collection {
            name: vellev_core::CollectionName::new("notes").unwrap(),
            properties: vec![],
            embedding: Embedding {
                provider: EmbeddingProvider::None,
                model: "stand-in".into(),
                dimensions: 2,
                query_prefix: None,
                document_prefix: None,
                properties: vec![],
            },
            distance: vellev_core::Distance::Cosine,
            bm25: Default::default(),
            access_rule: None,
            backup: true,
        };
        let name = notes.name.clone();
        let create = Mutation::CreateCollection(Box::new(notes));
        tenant.write(vec![create]).await.unwrap();
        // As if this much were on its way, so that nothing more is taken.
        tenant.work.coming.store(2 << 20, Ordering::SeqCst);
        let before = node.0.unflushed.walks();
        let began = std::time::Instant::now();
        for n in 0..1000 {
            let row = Mutation::Upsert {
                collection: name.clone(),
                id: vellev_core::ObjectId(uuid::Uuid::from_u128(n)),
                properties: Default::default(),
                vector: Some(vec![1.0; 2]),
                only_if_version: None,
            };
            let refused = tenant.write(vec![row]).await;
            assert!(
                matches!(refused, Err(NodeError::Full { .. })),
                "{refused:?}"
            );
        }
        let walks = node.0.unflushed.walks() - before;
        // One each ten milliseconds at the most, and one to start with.
        let most = began.elapsed().as_millis() as usize / 10 + 2;
        assert!(walks <= most, "{walks} walks, {most} expected at the most");
    }

    /// However many tenants write at the same moment, what is let in ends at
    /// the bound: each is weighed with all that was let in before it.
    #[tokio::test]
    async fn tenants_writing_at_once_are_let_in_to_the_bound_and_no_further() {
        let (node, tenants) = held_to(256 << 20, 20).await;
        for _ in 0..50 {
            let let_in = at_once(&node, &tenants, 32 << 20);
            assert_eq!(let_in.len(), 8, "32 MiB each against 256 MiB");
            // Dropped, each gives its room back, for the next time round.
        }
    }

    /// One write, and no more, goes past the bound: by less than itself.
    #[tokio::test]
    async fn one_write_only_is_let_past_the_bound() {
        let (node, tenants) = held_to(256 << 20, 20).await;
        for _ in 0..50 {
            let under = at_once(&node, &tenants[..7], 32 << 20);
            assert_eq!(under.len(), 7, "224 MiB are under the bound");
            let past = at_once(&node, &tenants[7..], 100 << 20);
            assert_eq!(past.len(), 1, "100 MiB each from 13 tenants");
        }
    }

    /// The room each of `tenants` is given, all asking at the same moment.
    fn at_once(node: &Node, tenants: &[Arc<Tenant>], bytes: usize) -> Vec<unflushed::Coming> {
        let start = std::sync::Barrier::new(tenants.len());
        std::thread::scope(|scope| {
            let asking: Vec<_> = tenants
                .iter()
                .map(|tenant| {
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        node.0.unflushed.admit(&tenant.work, bytes).ok()
                    })
                })
                .collect();
            asking
                .into_iter()
                .filter_map(|asked| asked.join().expect("an admission panicked"))
                .collect()
        })
    }

    /// A node held to `bound` bytes of unflushed rows, and `count` tenants.
    async fn held_to(bound: usize, count: usize) -> (Node, Vec<Arc<Tenant>>) {
        let store = object_store::memory::InMemory::new();
        let node = Node::new(
            Arc::new(vellev_storage::coordinator::MemoryCoordinator::default()),
            Arc::new(vellev_storage::blobs::ObjectBlobs::new(Arc::new(store))),
            Arc::new(Embedders::new(Default::default())),
            Settings {
                warm: None,
                unflushed_bytes: Some(bound),
                ..Settings::new(NodeId::generate("node"))
            },
        );
        let mut tenants = Vec::new();
        for n in 0..count {
            let id = TenantId::new(format!("t{n}")).unwrap();
            node.create_tenant(&id).await.unwrap();
            tenants.push(node.tenant(&id).await.unwrap());
        }
        (node, tenants)
    }

    /// Writes whose rows have not arrived have nothing to ask a flush for,
    /// and do not walk the tenants for it (DW-1052).
    #[tokio::test]
    async fn what_has_not_arrived_is_not_walked_for() {
        let (node, tenant) = bounded().await;
        // Past the half at which a flush is asked for, none of it applied.
        tenant.work.coming.store(800 << 10, Ordering::SeqCst);
        let before = node.0.unflushed.walks();
        let began = std::time::Instant::now();
        for _ in 0..1000 {
            drop(node.0.unflushed.admit(&tenant.work, 1).unwrap());
        }
        let walks = node.0.unflushed.walks() - before;
        // Those that fall due of themselves.
        let most = began.elapsed().as_millis() as usize / 100 + 2;
        assert!(walks <= most, "{walks} walks, {most} expected at the most");
    }

    /// A tenant not opened to its end is in no walk, and so in no total
    /// (DW-1052).
    #[tokio::test]
    async fn a_tenant_not_opened_to_its_end_is_in_no_total() {
        let (_node, tenant) = bounded().await;
        tenant.work.registered.store(false, Ordering::SeqCst);
        let other = unflushed::Unflushed::new(Some(1 << 20), None);
        let _first = other.admit(&tenant.work, 2 << 20).unwrap();
        // Looked at before any walk, which would put the totals right.
        assert_eq!(other.totals(), 0, "it was counted");
    }

    /// A node held to 1 MiB of unflushed rows, and a tenant of it.
    async fn bounded() -> (Node, Arc<Tenant>) {
        let (node, mut tenants) = held_to(1 << 20, 1).await;
        (node, tenants.remove(0))
    }

    #[tokio::test]
    async fn a_collection_whose_clients_supply_the_vectors_is_never_embedded_for() {
        let supplied = Embedding {
            provider: EmbeddingProvider::None,
            model: "client".into(),
            dimensions: 2,
            query_prefix: None,
            document_prefix: None,
            properties: vec!["title".into()],
        };
        let documents = Documents(Arc::new(Embedders::new(Default::default())));
        assert_eq!(
            documents.vectors(&supplied, vec!["fox".into()]).await,
            Err(Unembedded::for_good(
                ModelFault::Setup,
                "its collection's clients supply the vectors"
            ))
        );
    }
}

#[cfg(test)]
mod segment_tests {
    use super::*;
    use vellev_storage::format::SegmentMeta;

    fn meta(rows: u64, clustered: bool, merged: bool) -> SegmentMeta {
        let marker = if merged { "-merged" } else { "" };
        SegmentMeta {
            key: format!("segment/{rows}{marker}.segment"),
            rows,
            tombstones: 0,
            index: clustered.then(|| format!("index-{rows}")),
            vectors: Some(format!("vectors-{rows}")),
            probes: vec![],
        }
    }

    /// A segment with an index file is counted as clustered, and one no
    /// merge wrote as awaiting a merge, whichever it is.
    #[test]
    fn a_segment_with_an_index_file_is_counted_as_clustered() {
        // Two tenants' figures, the first of two segments, added up.
        let (mut first, mut second) = (vellev_storage::Figures::default(), Default::default());
        for (rows, clustered, merged) in [(800_000, true, true), (200_000, false, false)] {
            first.count(&meta(rows, clustered, merged));
        }
        vellev_storage::Figures::count(&mut second, &meta(50_000, false, false));
        (first.full_unclustered, second.full_unclustered) = (2, 1);
        let mut segments = Segments::default();
        segments.add(&first);
        segments.add(&second);
        assert_eq!(
            segments,
            Segments {
                clustered: 1,
                clustered_rows: 800_000,
                plain: 2,
                plain_rows: 250_000,
                unmerged: 2,
                unmerged_rows: 250_000,
                probes: Probes::default(),
                full_unclustered: 3,
                index_missing: 0,
            }
        );
    }
}

#[cfg(test)]
mod merge_settings {
    use super::*;

    fn set(bytes: Option<usize>, builds: Option<usize>) -> Settings {
        Settings {
            merge_build_bytes: bytes,
            merge_builds: builds,
            ..Settings::new(NodeId::generate("n"))
        }
    }

    #[test]
    fn no_allowance_is_no_cap_and_two_builds() {
        let settings = set(None, None);
        assert_eq!(settings.builds_at_once(), MERGE_BUILDS);
        assert_eq!(settings.build_at_most(), usize::MAX);
    }

    /// The cap is the allowance over the builds, halved.
    #[test]
    fn a_cap_is_a_builds_share_of_the_allowance_halved() {
        let settings = set(Some(12_000_000_000), Some(3));
        assert_eq!(settings.builds_at_once(), 3);
        assert_eq!(settings.build_at_most(), 2_000_000_000);
        let derived = set(Some(1_000_000_000), None);
        assert_eq!(derived.builds_at_once(), 1);
        assert_eq!(derived.build_at_most(), 500_000_000);
    }

    #[test]
    fn a_cap_under_two_clustered_merges_is_short() {
        let room = 4 * CLUSTERED_ABOVE * MERGE_ROW_BYTES;
        assert!(!set(None, None).merge_cap_short());
        assert!(!set(Some(room), Some(1)).merge_cap_short());
        assert!(set(Some(room - 2 * MERGE_ROW_BYTES), Some(1)).merge_cap_short());
        assert!(set(Some(room), Some(2)).merge_cap_short());
    }

    #[test]
    fn no_builds_at_once_is_refused() {
        let wrong = set(Some(1_000_000_000), Some(0)).check();
        assert!(matches!(wrong, Err(NodeError::Settings(_))), "{wrong:?}");
    }
}

#[cfg(test)]
mod given_up_as_opened {
    use super::*;

    /// A node, and a writer of `acme` opened on an entry it does not list.
    async fn unlisted() -> (Node, TenantId, Opening, Arc<Tenant>) {
        let store = object_store::memory::InMemory::new();
        let node = Node::new(
            Arc::new(vellev_storage::coordinator::MemoryCoordinator::default()),
            Arc::new(vellev_storage::blobs::ObjectBlobs::new(Arc::new(store))),
            Arc::new(Embedders::new(Default::default())),
            Settings {
                warm: None,
                ..Settings::new(NodeId::generate("node"))
            },
        );
        let id = TenantId::new("acme").unwrap();
        node.create_tenant(&id).await.unwrap();
        let writer = node
            .0
            .opening(&id, HowOpened::Loaded, &mut None)
            .await
            .unwrap();
        (node, id, Opening::default(), writer)
    }

    /// A node shutting down that no longer has the entry, as after a drop,
    /// refuses the writer and sends no release: the shutdown did not take
    /// the entry either, so the lease is left to run out (DW-1058).
    #[tokio::test]
    async fn a_writer_of_an_unlisted_entry_of_a_stopping_node_is_refused() {
        let (node, id, entry, writer) = unlisted().await;
        node.0.opened().stopped = true;

        let refused = node.listed_or_given_up(&id, &entry, writer.clone()).await;

        let refused = refused.expect_err("a stopping node handed the writer out");
        assert!(matches!(refused, NodeError::Stopped), "{refused:?}");
        assert!(!writer.held(), "the hold was kept");
        assert_eq!(node.leases().released, 0);
    }

    /// The lease of a writer given up as it opened is let go at the
    /// coordinator, not only counted so (DW-1058).
    #[tokio::test]
    async fn the_lease_of_a_writer_given_up_as_it_opened_is_freed() {
        let (node, id, entry, writer) = unlisted().await;
        let ours = Some(node.0.settings.node.clone());
        assert_eq!(node.0.coordinator.holder(&key(&id)).await.unwrap(), ours);

        let refused = node.listed_or_given_up(&id, &entry, writer).await;

        let refused = refused.expect_err("an unlisted writer was handed out");
        assert!(matches!(refused, NodeError::Lost(_)), "{refused:?}");
        assert_eq!(node.0.coordinator.holder(&key(&id)).await.unwrap(), None);
        assert_eq!(node.leases().released, 1);
    }

    /// A writer another call gave up first, as for a model the node cannot
    /// run, has its lease counted as given back once (DW-1058).
    #[tokio::test]
    async fn a_writer_given_up_already_is_not_released_again() {
        let (node, id, entry, writer) = unlisted().await;
        assert!(writer.work.hold.lose(Lost::LetGo));
        node.0.release(writer.work.writer.lease(), true).await;

        let refused = node.listed_or_given_up(&id, &entry, writer.clone()).await;

        let refused = refused.expect_err("an unlisted writer was handed out");
        assert!(matches!(refused, NodeError::Lost(_)), "{refused:?}");
        assert_eq!(node.leases().released, 1);
    }
}
