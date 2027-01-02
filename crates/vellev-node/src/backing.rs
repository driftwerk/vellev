//! Tenants backed up to a second store, daily and when asked, and put back
//! from it: into their own cluster, or into one that has lost them.
//!
//! Nothing of a backup comes into a tenant's store under the key it had:
//! a restore copies every file it needs from the backup under keys of its
//! own and commits a head that names only those (DW-680; see
//! `vellev_storage::blobs`). So a delete sent before the restore, by a
//! clean, a purge or a node since deposed, and landing after it, takes
//! nothing the restored tenant names, and no file is taken from the
//! tenant's store in place of the backup's: a backup that lacks one is
//! refused, even where the tenant's store still has the file, until the
//! next backup copies it back.
//!
//! One node at a time backs a tenant up or restores it from a backup, by a
//! claim in the coordinator, so that pruning never deletes a file another
//! backup is copying or a restore is reading. A claim is taken by an id the
//! node picks, so that one asked for again after its answer was lost is the
//! node's still. It is held for [`Settings::backup_claim`] at a time and
//! renewed every third of that while the work runs, so that a node gone, or
//! a claim it never heard it took, blocks the tenant for no longer.
//!
//! A claim is fenced in three layers, as no one clock can fence it whole:
//!
//! 1. The node takes its claim for lost a third of a hold before the
//!    coordinator could let another take it, measured from when it last
//!    asked to renew it, on a clock that counts the time the system was
//!    suspended ([`ClaimClock`]). Every check reads that deadline against
//!    the clock: before each file a backup copies, once it is read; its
//!    complete record; before a restore reads the backup's head, before
//!    each file it copies, and before its commit; and each file deleted. A
//!    node that stalled or slept past the deadline does nothing more. The
//!    margin is at least as long as the node waits for a request to the
//!    backup store ([`Settings::check`]), each of which it gives up after
//!    that long, so that while the machine runs it waits for no write to
//!    that store once another may take the claim. That wait is timed by the
//!    runtime, whose clock stops with the machine: a request in flight when
//!    the machine slept is still waited for when it wakes, and may have
//!    landed since, as may one the node gave up on, the store having had
//!    it. Those are the third layer's to put right. A restore writes
//!    nothing to the backup store, and what it writes to the tenant's
//!    store goes under keys of its own, which nothing else names (DW-680):
//!    a copy that lands once the claim is lost is litter, and the claim
//!    does not fence it. Its reads of the backup store are given up a part
//!    at a time, as the store client gives a part up (see `Within`).
//! 2. Deleting goes [`DELETED_AT_ONCE`] files at a time, each batch once
//!    the coordinator has renewed the claim, so a node whose claim another
//!    took deletes nothing more once it asks. This is the fence that needs
//!    no clock: a guest paused by its hypervisor resumes with its clocks
//!    where they were, and the first layer sees nothing.
//! 3. What can still happen is a delete that lands after another took the
//!    claim, of a file that one's backup reuses: sent before a stall, or
//!    one of the at most [`DELETED_AT_ONCE`] of a batch a paused guest was
//!    told it might delete before it was paused. So a backup, once its
//!    complete record is written, looks again, under its claim, that every
//!    file it lists is there, and copies any that is not from the tenant's
//!    own store. A backup that cannot be made whole so is forgotten and the
//!    run fails. A delete that lands later still is put right by the next
//!    backup that lists the file, as every backup copies whatever its files
//!    lack; until then, restoring the backup it broke fails for the missing
//!    file rather than restore anything else.
//!
//! Asking the coordinator before every delete, not every sixteenth, would
//! shrink what a paused guest can delete late from sixteen files to one, at
//! sixteen times the writes to the coordinator, and the one would still
//! need the third layer; asking again once some seconds have gone by since
//! it last answered would not help at all, as a paused guest's clock shows
//! none gone. So the batch stays.
//!
//! The steps of a restore before its commit stop once the claim is lost;
//! the commit, once begun, is not the claim's to stop: it runs to its end
//! and its outcome is the restore's. A restore runs as any restore does
//! ([`Tenant::restoring`]): on a task of its own, stopped by the node losing
//! its hold on the tenant, recorded with its commit under the request that
//! asked for it, so that the request made again is answered as it was. A
//! claim whose work is stopped so is let go all the same, by a task of its
//! own. A restore that adopts a backup takes
//! nothing of it before that commit: it has the coordinator note what the
//! tenant is to become, and the commit, of the lease the node then holds
//! and no other, makes it so in the one transaction, or the tenant stays
//! as it was. A backup whose complete record was
//! written is the run's outcome whatever the claim does after. Each piece
//! of work runs to its end, or to where it stops, whoever stops waiting for
//! it, and its claim is let go when it does. A claim is left to run out
//! within its hold by a panic, by the runtime stopping, by a coordinator
//! that does not answer the letting go, and, on purpose, where it is a
//! claim to purge under which a delete was sent and the purge did not end
//! well ([`Claim::left_to_run_out`]). The daily backups
//! need no node to hold the tenant, so tenants nobody has used for a while
//! are backed up too; a tenant that never committed is not, holding
//! nothing. A backup of a tenant removed meanwhile forgets itself, and what
//! it wrote is the tenant's purge to delete, which looks again for a day
//! after it is done.
//!
//! [`Settings::backup_claim`]: crate::Settings::backup_claim
//! [`Settings::check`]: crate::Settings::check
//! [`DELETED_AT_ONCE`]: vellev_storage::backups::DELETED_AT_ONCE

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use uuid::Uuid;
use vellev_core::{CollectionName, RequestId, TenantId};
use vellev_storage::backups::{Backup, Backups, Choices, Held, Named, Owner, Retention, Taken};
use vellev_storage::blobs::{unanswered, Blobs, Created, Listed};
use vellev_storage::coordinator::{
    Adoption, BackupAges, Coordinator, CoordinatorError, Identity, Incarnation, Lease, LogPosition,
    ManifestRef, PartitionKey, Restored, MAX_BACKUP_HOLD,
};
use vellev_storage::link::Timeline;
use vellev_storage::restore_shipped::assemble;
pub use vellev_storage::restore_shipped::Point as ShippedPoint;
use vellev_storage::{StorageError, Transfers};

use crate::{
    key, Asking, ClaimClock, Inner, Node, NodeError, Replay, RequestBounds, Result, SetAside,
    Target, Tenant,
};

/// How many times the coordinator is asked to take, renew or let go of a
/// claim when it fails to answer; asking again is harmless.
const CLAIM_ATTEMPTS: u32 = 3;
/// How long to wait before asking again, times the attempts so far.
const CLAIM_RETRY_DELAY: Duration = Duration::from_millis(200);
/// How long after the node gave a request to object storage up the store
/// is taken to have applied it or let it drop. This is an assumption about
/// the store, and the one thing here the node cannot see to itself: giving
/// a request up stops the node waiting for it, not the store working on it.
/// A store answers a delete in milliseconds and gives up a request it
/// holds within seconds, so half a minute is several times what any does;
/// a store that applied one later still would be beyond any margin, and
/// what it could then undo is what `purging` says it could.
pub const LANDED_AFTER: Duration = Duration::from_secs(30);
/// How many tenants are looked through at a time.
const PAGE: usize = 256;

/// How long the time a pass took is told for: as long as it was while the
/// node looked every 10 minutes whatever the interval, so that a pass that
/// took long is not forgotten by the quick ones that follow it, which find
/// nothing due.
const PASSES_TOLD_FOR: Duration = Duration::from_secs(10 * 60);

/// How many tenants a report of backups names, those that have gone longest
/// without one. Every other tenant is counted, as overdue or not, and no more.
pub const WORST_BACKUPS: usize = 20;

/// Where a backup that failed went wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupStage {
    /// Taking the claim on backing a tenant up.
    Claim,
    /// From holding the claim to the backup made and looked at again: its
    /// files, its record, and the look after.
    Backup,
    /// Pruning the tenant's old backups once one was made.
    Prune,
    /// Reading how long tenants have gone without a backup.
    Ages,
}

impl BackupStage {
    pub const ALL: [BackupStage; 4] = [Self::Claim, Self::Backup, Self::Prune, Self::Ages];

    /// The stage as a metric names it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Claim => "claim",
            Self::Backup => "backup",
            Self::Prune => "prune",
            Self::Ages => "ages",
        }
    }

    fn slot(self) -> usize {
        Self::ALL.iter().position(|stage| *stage == self).unwrap()
    }
}

/// What a node has to report of backups.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupReport {
    /// How long tenants hold data have gone without a backup, as of when it
    /// was last read and the time since added: of every tenant of the
    /// cluster, not only those this node serves. `None` before it is read.
    pub ages: Option<BackupAges>,
    /// How long the last pass of the node over its tenants took.
    pub last_pass: Option<Duration>,
    /// How long the longest backup of that pass took, if it made any.
    pub longest_backup: Option<Duration>,
    /// How long the longest pass of the last ten minutes took (the last,
    /// if none ended in them): a pass that finds nothing due takes next to
    /// no time, and the node looks as often as every 30 seconds, so the
    /// last pass says little of one that was slow.
    pub longest_recent_pass: Option<Duration>,
    /// How many backups have failed since the node started, by
    /// [`BackupStage`], in the order of [`BackupStage::ALL`].
    pub failed: [u64; BackupStage::ALL.len()],
}

impl BackupReport {
    /// How many failed at `stage`.
    pub fn failures(&self, stage: BackupStage) -> u64 {
        self.failed[stage.slot()]
    }
}

/// What [`BackupReport`] is made from.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    failed: [AtomicU64; BackupStage::ALL.len()],
    seen: std::sync::Mutex<Seen>,
}

impl Stats {
    pub(crate) fn failed(&self, stage: BackupStage) {
        self.failed[stage.slot()].fetch_add(1, Ordering::Relaxed);
    }

    fn report(&self) -> BackupReport {
        let seen = self.seen.lock().expect("backup stats lock");
        let ages = seen.ages.as_ref().map(|(ages, read)| {
            // What was read has grown older by the time since.
            let since = read.elapsed();
            BackupAges {
                tenants: ages.tenants,
                overdue: ages.overdue,
                worst: ages
                    .worst
                    .iter()
                    .map(|(tenant, age)| (tenant.clone(), *age + since))
                    .collect(),
            }
        });
        let longest_recent_pass = seen
            .passes
            .iter()
            .filter(|(at, _)| at.elapsed() <= PASSES_TOLD_FOR)
            .map(|(_, took)| *took)
            .max()
            .or(seen.passes.back().map(|(_, took)| *took));
        BackupReport {
            ages,
            last_pass: seen.last_pass,
            longest_backup: seen.longest_backup,
            longest_recent_pass,
            failed: std::array::from_fn(|n| self.failed[n].load(Ordering::Relaxed)),
        }
    }

    fn pass_begun(&self) {
        self.seen.lock().expect("backup stats lock").longest_now = None;
    }

    fn backup_took(&self, took: Duration) {
        let mut seen = self.seen.lock().expect("backup stats lock");
        seen.longest_now = Some(seen.longest_now.map_or(took, |longest| longest.max(took)));
    }

    fn pass_took(&self, took: Duration) {
        let mut seen = self.seen.lock().expect("backup stats lock");
        seen.last_pass = Some(took);
        seen.longest_backup = seen.longest_now;
        let now = tokio::time::Instant::now();
        seen.passes.push_back((now, took));
        // Those older than the time they are told for go, bar the last.
        while seen.passes.len() > 1
            && seen
                .passes
                .front()
                .is_some_and(|(at, _)| now.duration_since(*at) > PASSES_TOLD_FOR)
        {
            seen.passes.pop_front();
        }
    }

    fn ages_read(&self, ages: BackupAges) {
        let at = tokio::time::Instant::now();
        self.seen.lock().expect("backup stats lock").ages = Some((ages, at));
    }
}

#[derive(Debug, Default)]
struct Seen {
    ages: Option<(BackupAges, tokio::time::Instant)>,
    last_pass: Option<Duration>,
    longest_backup: Option<Duration>,
    /// How long each pass took, with when it ended, of the last few
    /// minutes.
    passes: std::collections::VecDeque<(tokio::time::Instant, Duration)>,
    /// The longest backup of the pass under way.
    longest_now: Option<Duration>,
}

impl RequestBounds {
    /// Why a backup claim of `hold` cannot be held with requests that take
    /// as long as these bounds say, if it cannot: its margin, a third of
    /// it, must outlast a request to object storage already sent and the
    /// [`LANDED_AFTER`] the store is given to apply it once given up; and
    /// the rest must leave time for every attempt to take or renew it.
    pub fn claim_problem(&self, hold: Duration) -> Option<String> {
        claim_problem(hold, *self)
    }
}

fn claim_problem(hold: Duration, bounds: RequestBounds) -> Option<String> {
    let margin = hold / 3;
    let asking = bounds.coordinator * CLAIM_ATTEMPTS
        + (1..CLAIM_ATTEMPTS)
            .map(|attempt| CLAIM_RETRY_DELAY * attempt)
            .sum::<Duration>();
    if hold > MAX_BACKUP_HOLD {
        Some(format!(
            "a backup claim of {hold:?} is longer than the {MAX_BACKUP_HOLD:?} one may last"
        ))
    } else if margin < bounds.store + LANDED_AFTER {
        Some(format!(
            "a backup claim of {hold:?} is taken for lost a third of it before it runs out, \
             which must outlast a request to object storage, {:?}, and the {LANDED_AFTER:?} \
             the store is given to apply one given up",
            bounds.store
        ))
    } else if hold - margin < asking {
        Some(format!(
            "a backup claim of {hold:?} leaves {:?} before it is taken for lost, less than \
             the {asking:?} its {CLAIM_ATTEMPTS} attempts to take or renew it may take",
            hold - margin
        ))
    } else {
        None
    }
}

impl Node {
    /// Back `tenant` up now, whenever it was last backed up.
    pub async fn back_up(&self, tenant: &TenantId) -> Result<Backup> {
        self.back_up_choosing(tenant, Choices::new()).await
    }

    /// [`Self::back_up`], holding or leaving out the collections `choices`
    /// names, for this backup alone. One asked to leave something out is not
    /// counted as the tenant's backup by the schedule, which still takes its
    /// own when due.
    pub async fn back_up_choosing(&self, tenant: &TenantId, choices: Choices) -> Result<Backup> {
        self.back_up_choosing_as(tenant, choices, None).await
    }

    /// [`Self::back_up_choosing`] for the request `request` names, so that
    /// it asked for again is answered with the backup it made and not made
    /// twice. The name is kept in the backup's own record, and answers for
    /// [`vellev_storage::backups::REQUESTS_KEPT_FOR`] from when the backup was taken.
    ///
    /// - Asked for again once the first made a backup: that backup is
    ///   answered, and nothing is copied, pruned or noted as made for the
    ///   schedule.
    /// - Asked for again while the first is still making it, or the tenant's
    ///   backups are being pruned: refused as [`NodeError::BackingUpAgain`],
    ///   which the caller is to ask again after, under the same name.
    /// - Asked for again with other settings than the backup was made with:
    ///   [`NodeError::ReusedBackup`], and nothing is made.
    /// - The first having failed, no backup carries its name, and this makes
    ///   one.
    ///
    /// With no name a backup is made each time, and one asked for while
    /// another is made is [`NodeError::BackingUp`], as ever.
    pub async fn back_up_as(
        &self,
        tenant: &TenantId,
        choices: Choices,
        request: RequestId,
    ) -> Result<Backup> {
        self.back_up_choosing_as(tenant, choices, Some(request))
            .await
    }

    async fn back_up_choosing_as(
        &self,
        tenant: &TenantId,
        choices: Choices,
        request: Option<RequestId>,
    ) -> Result<Backup> {
        self.0.served(tenant)?;
        if choices.values().any(|held| !held) {
            self.0.can_leave_out()?;
        }
        let backups = self.0.backups()?;
        if self.0.coordinator.identity(tenant).await?.is_none() {
            return Err(NodeError::UnknownTenant(tenant.clone()));
        }
        let (inner, tenant) = (self.0.clone(), tenant.clone());
        let named = request.map(|request| Named::of(request, &choices));
        finished(async move {
            // Looked for before the claim is asked for: a backup made is
            // answered too while the tenant's backups are pruned, or a
            // scheduled pass holds the claim, and the claim is not to be
            // waited for.
            if let Some(named) = &named {
                if let Some(made) = inner.made_as(&backups, &tenant, named).await? {
                    return Ok(made);
                }
            }
            let claim = inner.claim(&tenant, None).await.inspect_err(|_| {
                inner.backup_stats.failed(BackupStage::Claim);
            })?;
            let Some(claim) = claim else {
                // Another is making a backup, perhaps this very request's
                // first try: a request that names itself is told to ask
                // again, and not that it conflicts, which it would take
                // as final and ask for a second backup.
                return Err(match named {
                    Some(Named { id, .. }) => NodeError::BackingUpAgain {
                        tenant: tenant.clone(),
                        request: id,
                    },
                    None => NodeError::BackingUp(tenant.clone()),
                });
            };
            if let Some(named) = &named {
                // Looked for again under the claim, when no other can be
                // making one: two asks of the name cannot both miss.
                // Given up as no backup made, for the schedule, whatever is
                // found.
                match inner.made_as(&backups, &tenant, named).await {
                    Ok(None) => {}
                    Ok(Some(made)) => {
                        claim.let_go(false).await;
                        return Ok(made);
                    }
                    Err(error) => {
                        claim.let_go(false).await;
                        return Err(error);
                    }
                }
            }
            inner
                .backed_up(&backups, claim, &choices, named.as_ref())
                .await
        })
        .await
    }

    /// The backups `tenant` may be put back from, oldest first. Of a tenant
    /// that has been written to they are its own, whichever cluster took
    /// them, and none of any other tenant of its name. Of a tenant this
    /// cluster does not have, or has and has never written to, they are
    /// every backup kept under the name, each saying the lineage it is of
    /// and the cluster that took it: what the tenant may [take up]. Only
    /// its own are restored from otherwise.
    ///
    /// [take up]: Self::adopt_backup
    pub async fn backups(&self, tenant: &TenantId) -> Result<Vec<Backup>> {
        let backups = self.0.backups()?;
        match self.0.known(tenant).await? {
            Some((now, owner)) if now.committed => Ok(backups.list(&owner).await?),
            _ => Ok(backups.of_any(tenant).await?),
        }
    }

    /// The collections backup `id` of those [`Self::backups`] lists left
    /// out; none if it is not listed, as one pruned since is not.
    pub async fn left_out_of(&self, tenant: &TenantId, id: Uuid) -> Result<Vec<CollectionName>> {
        let listed = self.backups(tenant).await?;
        let found = listed.into_iter().find(|backup| backup.id == id);
        Ok(found.map(|backup| backup.left_out).unwrap_or_default())
    }

    /// Put `tenant` back as its own backup `id` took it, as a new commit,
    /// for `request`. It keeps the keys it has now, so that a key revoked
    /// since stays revoked. A backup of another tenant of its name is not
    /// found. Returns what it went back to and the commit that put it back.
    /// The request made again is answered as it was, as for
    /// [`Self::restore`].
    pub async fn restore_backup(
        &self,
        tenant: &TenantId,
        id: Uuid,
        request: RequestId,
    ) -> Result<Restored> {
        // On the heap, so that the caller's own future, which a test or a
        // handler awaits this in, does not carry this one's large state.
        Box::pin(self.restore_backup_boxed(tenant, id, request, Replay::Tried))
            .await
            .map(|(restored, _)| restored)
    }

    /// As [`Self::restore_backup`], without opening the tenant first, for
    /// one whose log cannot be replayed. Everything committed after the
    /// backup is set aside: refused, [`NodeError::SetAsideUnnamed`], until
    /// `accepting` covers it. Also says what came of that, unless the
    /// request was answered from its record.
    pub async fn restore_backup_without_opening(
        &self,
        tenant: &TenantId,
        id: Uuid,
        request: RequestId,
        accepting: Option<(LogPosition, LogPosition)>,
    ) -> Result<(Restored, Option<WithoutOpening>)> {
        let replay = Replay::Skipped { accepting };
        Box::pin(self.restore_backup_boxed(tenant, id, request, replay)).await
    }

    async fn restore_backup_boxed(
        &self,
        tenant: &TenantId,
        id: Uuid,
        request: RequestId,
        replay: Replay,
    ) -> Result<(Restored, Option<WithoutOpening>)> {
        let backups = self.0.backups()?;
        let asking = Asking::of(request, Target::Backup(id)).replaying(replay);
        let known = self.0.known(tenant).await?;
        let (_, owner) = known.ok_or_else(|| NodeError::UnknownTenant(tenant.clone()))?;
        let Some(backup) = backups.find(&owner, id).await? else {
            // A restore made from a backup pruned since is answered still.
            let coordinator = self.0.coordinator.as_ref();
            let recorded = asking.recorded(coordinator, tenant).await?;
            return recorded
                .map(|recorded| (recorded, None))
                .ok_or_else(|| NodeError::UnknownBackup(tenant.clone(), id));
        };
        // As for a restore from shipped history: asked again after the
        // node stopped before shipping was based again, it is based now.
        let coordinator = self.0.coordinator.as_ref();
        if let Some(recorded) = asking.recorded(coordinator, tenant).await? {
            self.rebase_after(tenant, &recorded, true).await;
            return Ok((recorded, None));
        }
        if matches!(replay, Replay::Skipped { .. }) {
            if let Some(held) = self.held_open(tenant) {
                self.may_let_go(&held, taken(&backup)?.position, replay)
                    .await?;
            }
        }
        // Boxed: built in place it takes most of a 2 MiB stack in a debug build.
        Box::pin(self.restored(backups, backup, Asked::ItsOwn, asking, replay)).await
    }

    /// Put `tenant` back as it stood at `point` of what was shipped to the
    /// backup store, as a new commit, for `request`.
    ///
    /// The point is found among what the cluster shipped of the tenant's
    /// current incarnation, and the restore made as one from a backup is,
    /// under the backup claim: its files are read by the keys they had,
    /// each against the sum shipped, and copied in under keys of the
    /// restore's own. Asked for the latest, it goes to the newest position
    /// whose history is unbroken, and says what was shipped beyond it.
    /// The request made again is answered as it was, as for
    /// [`Self::restore`].
    pub async fn restore_shipped(
        &self,
        tenant: &TenantId,
        point: ShippedPoint,
        request: RequestId,
    ) -> Result<ShippedRestored> {
        // On the heap, so that the caller's own future, which a test or a
        // handler awaits this in, does not carry this one's large state.
        Box::pin(self.restore_shipped_boxed(tenant, point, request, Replay::Tried)).await
    }

    /// As [`Self::restore_shipped`], without opening the tenant first, as
    /// [`Self::restore_backup_without_opening`] does.
    pub async fn restore_shipped_without_opening(
        &self,
        tenant: &TenantId,
        point: ShippedPoint,
        request: RequestId,
        accepting: Option<(LogPosition, LogPosition)>,
    ) -> Result<ShippedRestored> {
        let replay = Replay::Skipped { accepting };
        Box::pin(self.restore_shipped_boxed(tenant, point, request, replay)).await
    }

    async fn restore_shipped_boxed(
        &self,
        tenant: &TenantId,
        point: ShippedPoint,
        request: RequestId,
        replay: Replay,
    ) -> Result<ShippedRestored> {
        let store = self.0.backup_store()?;
        let asking = Asking::of(request, Target::Shipped(point)).replaying(replay);
        let known = self.0.known(tenant).await?;
        let (_, owner) = known.ok_or_else(|| NodeError::UnknownTenant(tenant.clone()))?;
        let coordinator = self.0.coordinator.as_ref();
        if let Some(recorded) = asking.recorded(coordinator, tenant).await? {
            // A restore made where the primary's files were lost, whose
            // node stopped before the run of shipping was based again, left
            // the run stopped for a head lost below the restore: asked
            // again, it is based at the restore's checkpoint now. A run
            // that is not stopped so is left as it is.
            self.rebase_after(tenant, &recorded, true).await;
            return Ok(ShippedRestored {
                restored: recorded,
                newest_shipped: None,
                lost: None,
                without_opening: None,
            });
        }
        if matches!(replay, Replay::Skipped { .. }) {
            if let Some(held) = self.held_open(tenant) {
                let incarnation = held.work.writer.partition().incarnation();
                let timeline = timeline(&owner, incarnation);
                let assembled = assemble(&store, &timeline, point).await.map_err(claimed)?;
                self.may_let_go(&held, assembled.position, replay).await?;
            }
        }
        let newest = Arc::new(std::sync::Mutex::new(Told::default()));
        let (restored, lost) = self
            .restoring_from_elsewhere(tenant, asking, replay, |node, opened| {
                let (store, asked, newest) = (store.clone(), owner.clone(), newest.clone());
                async move {
                    let tenant = opened.id();
                    let claim = node.0.claim(tenant, None).await?;
                    let claim = claim.ok_or_else(|| NodeError::BackingUp(tenant.clone()))?;
                    // The tenant as it is now that the claim is held, which
                    // is the one asked about only if it is still: another
                    // restore, that took it up from a backup, may have run
                    // while this one waited its turn.
                    let restored = match claim.during(node.0.known(tenant)).await {
                        Ok(Some((_, owner))) if owner == asked => {
                            node.restored_shipped(
                                &store, &owner, &opened, point, asking, replay, &claim, &newest,
                            )
                            .await
                        }
                        Ok(_) => Err(NodeError::UnknownTenant(tenant.clone())),
                        Err(error) => Err(error),
                    };
                    claim.let_go(false).await;
                    restored
                }
            })
            .await?;
        if lost {
            self.rebase_after(tenant, &restored, false).await;
        }
        let Told {
            newest_shipped,
            lost,
            without_opening,
        } = *newest.lock().expect("newest lock");
        Ok(ShippedRestored {
            restored,
            newest_shipped,
            lost,
            without_opening,
        })
    }

    /// Asked of a copy that serves before it is let go of for a restore from
    /// `from` made without opening it: what would refuse the restore, so
    /// that a request refused leaves the copy serving.
    async fn may_let_go(&self, held: &Tenant, from: LogPosition, replay: Replay) -> Result<()> {
        held.set_aside(from, replay)?;
        self.no_older_node_runs().await?;
        let claim = self.0.claim(held.id(), None).await?;
        let claim = claim.ok_or_else(|| NodeError::BackingUp(held.id().clone()))?;
        claim.let_go(false).await;
        Ok(())
    }

    /// Start the run of shipping `tenant` over at the checkpoint `restored`
    /// made, if the partition was put back where its files were lost
    /// (`only_if_stalled`: only a run stopped for a head lost below it, as
    /// for a restore asked again). Said, not failed: the restore is made,
    /// and shipping is seen by its own alerts.
    async fn rebase_after(&self, tenant: &TenantId, restored: &Restored, only_if_stalled: bool) {
        let key = key(tenant);
        // Boxed: the shipper's futures are large, and a restore's, which
        // this ends, is awaited in frames that are not to carry them.
        let based = Box::pin(
            self.0
                .rebase_shipping(&key, restored.position, only_if_stalled),
        )
        .await;
        if let Err(error) = based {
            tracing::error!(%tenant, position = ?restored.position, %error, "shipping was not based again after a restore; it stays stopped until it is");
        }
    }

    /// The restore of [`Self::restore_shipped`] into `opened`, under `claim`.
    #[allow(clippy::too_many_arguments)]
    async fn restored_shipped(
        &self,
        store: &Arc<dyn Blobs>,
        owner: &Owner,
        opened: &Tenant,
        point: ShippedPoint,
        asking: Asking,
        replay: Replay,
        claim: &Claim,
        newest: &std::sync::Mutex<Told>,
    ) -> Result<Restored> {
        let tenant = &owner.tenant;
        let incarnation = opened.work.writer.partition().incarnation();
        let timeline = timeline(owner, incarnation);
        let told = |error: StorageError| match claimed(error) {
            NodeError::Storage(error) => opened.work.told(error),
            lost => lost,
        };
        let assembled = claim
            .during(async { assemble(store, &timeline, point).await.map_err(told) })
            .await?;
        let restore = asking.to(assembled.position, assembled.committed_at);
        let set_aside = opened.set_aside(assembled.position, replay)?;
        // Where the files were lost, what was committed beyond what was
        // shipped is gone: told as the positions, before the restore's own
        // commit is made over them.
        let found_lost = matches!(replay, Replay::Tried) && opened.work.writer.is_primary_lost();
        let lost = match found_lost {
            true => {
                let committed = opened
                    .work
                    .writer
                    .partition()
                    .read(|state| state.position());
                let first = LogPosition(assembled.newest_shipped.0 + 1);
                (first <= committed).then_some((first, committed))
            }
            false => None,
        };
        let preparing = opened.work.writer.restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore.clone(),
            None,
            claim,
        );
        let prepared = claim
            .during(async { preparing.await.map_err(told) })
            .await?;
        claim.still()?;
        let position = prepared.commit().await.map_err(told)?;
        opened.work.round_for_missing_indexes();
        // Only of a try that made the restore: one that ended unrecorded and
        // was asked again is not what the answer then given came from.
        warn_set_aside(tenant, set_aside);
        *newest.lock().expect("newest lock") = Told {
            newest_shipped: Some(assembled.newest_shipped),
            lost,
            without_opening: without_opening(opened, replay, set_aside),
        };
        let restored = Restored {
            restore,
            incarnation,
            position,
        };
        tracing::info!(%tenant, ?restored, reached = ?assembled.position, "restored from what was shipped");
        Ok(restored)
    }

    /// Take up again a tenant this cluster has lost, as backup `id` kept
    /// under its name took it: the tenant is made, if there is none, and
    /// with the commit that restores it becomes the tenant the backup is
    /// of, with the restore window it had and, `with_keys`, the keys the
    /// backup kept, which are those it had when the backup was taken: one
    /// revoked since comes back. Until that commit nothing of the backup is
    /// the tenant's, and a restore that fails leaves it as it was, to be
    /// asked again or to take up another.
    ///
    /// Only a tenant that has never been written to and has no key takes a
    /// backup up: one written to is some other tenant of the name, and a
    /// key issued to an empty tenant was issued for whatever was to be put
    /// in it, which may not be this. Both are refused, and the keys are to
    /// be revoked first. This is what brings a tenant into a cluster from
    /// another's backups, so it is for whoever runs the cluster to ask for.
    /// The request made again is answered as it was, as for
    /// [`Self::restore`]; one that asked for another backup, or for the
    /// keys the other way, is refused.
    pub async fn adopt_backup(
        &self,
        tenant: &TenantId,
        id: Uuid,
        with_keys: bool,
        request: RequestId,
    ) -> Result<Restored> {
        // On the heap, so that the caller's own future, which a test or a
        // handler awaits this in, does not carry this one's large state.
        Box::pin(self.adopt_backup_boxed(tenant, id, with_keys, request)).await
    }

    async fn adopt_backup_boxed(
        &self,
        tenant: &TenantId,
        id: Uuid,
        with_keys: bool,
        request: RequestId,
    ) -> Result<Restored> {
        // Before the tenant is made, which comes before it is opened.
        self.0.served(tenant)?;
        let backups = self.0.backups()?;
        let asking = Asking::of(
            request,
            Target::Adopt {
                backup: id,
                with_keys,
            },
        );
        let kept = backups.of_any(tenant).await?;
        let backup = kept.into_iter().find(|backup| backup.id == id);
        let Some(backup) = backup else {
            let coordinator = self.0.coordinator.as_ref();
            let recorded = asking.recorded(coordinator, tenant).await?;
            return recorded.ok_or_else(|| NodeError::UnknownBackup(tenant.clone(), id));
        };
        // Made already, or made and written to since: the request that
        // made it is answered as it was before anything is refused.
        let coordinator = self.0.coordinator.as_ref();
        if let Some(recorded) = asking.recorded(coordinator, tenant).await? {
            return Ok(recorded);
        }
        self.0.adoptable(tenant).await?;
        self.0.register(tenant).await?;
        let asked = Asked::ToAdopt { with_keys };
        self.restored(backups, backup, asked, asking, Replay::Tried)
            .await
            .map(|(restored, _)| restored)
    }

    /// Restore its tenant from `backup` as `asking` asks, under a claim,
    /// as [`Tenant::restoring`] runs a restore: on a task of its own, to
    /// the end whoever stops waiting, unless the node's hold on the tenant
    /// is lost. The claim is let go whatever ends the restore.
    async fn restored(
        &self,
        backups: Backups,
        backup: Backup,
        asked: Asked,
        asking: Asking,
        replay: Replay,
    ) -> Result<(Restored, Option<WithoutOpening>)> {
        let tenant = backup.tenant.clone();
        let newest = Arc::new(std::sync::Mutex::new(Told::default()));
        let told = newest.clone();
        let (restored, lost) = self
            .restoring_from_elsewhere(&tenant, asking, replay, move |node, opened| {
                let (backups, backup, newest) = (backups.clone(), backup.clone(), told.clone());
                async move {
                    let tenant = opened.id();
                    let claim = node.0.claim(tenant, None).await?;
                    let claim = claim.ok_or_else(|| NodeError::BackingUp(tenant.clone()))?;
                    let restored = node
                        .restored_from(
                            &backups, &opened, &backup, asked, asking, replay, &claim, &newest,
                        )
                        .await;
                    if restored.is_err() {
                        let lease = opened.lease();
                        node.0.adopting_no_more(tenant, asked, &lease).await;
                    }
                    // A restore is no backup: a tenant put back as a backup
                    // took it, its own or one it has taken up, is as due one
                    // of its own as before, and one whose restore failed is
                    // too. If it was left empty, none is taken.
                    claim.let_go(false).await;
                    restored
                }
            })
            .await?;
        if lost {
            self.rebase_after(&tenant, &restored, false).await;
        }
        let without_opening = newest.lock().expect("newest lock").without_opening;
        Ok((restored, without_opening))
    }

    /// The restore of [`Self::restored`] into `opened`, under `claim`,
    /// which may stop any step before the commit; the commit, once begun,
    /// runs to its end.
    ///
    /// Nothing of the backup comes into the tenant's store under the key it
    /// had (DW-680): its files are read by the keys they had, through the
    /// backup store, and copied in under keys of the restore's own
    /// ([`Writer::restore_from`]). The claim keeps pruning off the files
    /// while they are read, and is asked about before each; it fences no
    /// write into the tenant's store, for a copy that lands after it is
    /// given up lies under a key nothing names. The commit reads nothing of
    /// the backup, so a claim lost once it has begun takes nothing from it.
    ///
    /// [`Writer::restore_from`]: vellev_storage::Writer::restore_from
    #[allow(clippy::too_many_arguments)]
    async fn restored_from(
        &self,
        backups: &Backups,
        opened: &Tenant,
        backup: &Backup,
        asked: Asked,
        asking: Asking,
        replay: Replay,
        claim: &Claim,
        newest: &std::sync::Mutex<Told>,
    ) -> Result<Restored> {
        let (tenant, id) = (&backup.tenant, backup.id);
        claim.during(self.0.still_asked(backup, asked)).await?;
        let taken = taken(backup)?;
        let set_aside = opened.set_aside(taken.position, replay)?;
        let head = taken.head.clone().map(ManifestRef);
        let restore = asking.to(taken.position, backup.taken_at);
        let adopting = matches!(asked, Asked::ToAdopt { .. }).then_some(backup.lineage);
        // Read through the backup store, each part of a file given up as
        // the store client gives one up: see `Within`.
        let source: Arc<dyn Blobs> = Arc::new(backups.source(backup)?);
        let told = |error: StorageError| match claimed(error) {
            NodeError::Storage(error) => opened.work.told(error),
            lost => lost,
        };
        let preparing = opened.work.writer.restore_from(
            source,
            head.as_ref(),
            restore.clone(),
            adopting,
            claim,
        );
        let prepared = claim
            .during(async { preparing.await.map_err(told) })
            .await?;
        // The tenant the backup is to make it is noted just before the
        // commit that makes it, under the lease the node holds then.
        if let Asked::ToAdopt { with_keys } = asked {
            let lease = opened.lease();
            let noting = self.0.adopting(backup, taken.position, with_keys, &lease);
            claim.during(noting).await?;
        }
        claim.still()?;
        let position = prepared.commit().await.map_err(told)?;
        newest.lock().expect("newest lock").without_opening =
            without_opening(opened, replay, set_aside);
        warn_set_aside(tenant, set_aside);
        opened.work.round_for_missing_indexes();
        let restored = Restored {
            restore,
            incarnation: opened.work.writer.partition().incarnation(),
            position,
        };
        tracing::info!(%tenant, backup = %id, ?restored, "restored from a backup");
        Ok(restored)
    }

    /// What the node has to report of backups.
    pub fn backup_report(&self) -> BackupReport {
        self.0.backup_stats.report()
    }

    /// Read how long tenants have gone without a backup, to be reported,
    /// and which are overdue: those that have gone twice as long as
    /// tenants are backed up at.
    pub async fn read_backup_ages(&self) -> Result<()> {
        self.0.read_backup_ages().await
    }

    /// Back up each tenant this node serves whose last backup is as old as
    /// the node backs tenants up, that no node is backing up already.
    pub async fn back_up_due(&self) -> Result<()> {
        self.0.back_up_due().await
    }

    /// Back up every tenant due a backup, now and then, for as long as the
    /// node runs, starting a while after it does so that nodes started
    /// together look at different times. Does nothing without a backup
    /// store, or on a node set not to back up of its own accord.
    pub fn backing_up(&self) {
        let settings = &self.0.settings;
        if settings.backups.is_none() || !settings.backups_scheduled {
            return;
        }
        let mut backing = self.0.backing.lock().expect("backing lock");
        if backing.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let inner = Arc::downgrade(&self.0);
        let stopped = self.0.backing_stopped.clone();
        let every = self.0.settings.looked_for_every();
        let first = every.mul_f64(f64::from(Uuid::new_v4().as_u128() as u16) / 65_536.0);
        let task = tokio::spawn(async move {
            let waited = |wait: Duration| {
                let stopped = stopped.clone();
                async move {
                    tokio::select! {
                        () = tokio::time::sleep(wait) => true,
                        () = stopped.notified() => false,
                    }
                }
            };
            if !waited(first).await {
                return;
            }
            loop {
                let Some(node) = inner.upgrade() else { return };
                if node.opened().stopped {
                    return;
                }
                if let Err(error) = node.back_up_due().await {
                    tracing::warn!(%error, "could not look for tenants to back up");
                }
                if let Err(error) = node.read_backup_ages().await {
                    tracing::warn!(%error, "could not read how long tenants have gone without a backup");
                }
                drop(node);
                if !waited(every).await {
                    return;
                }
            }
        });
        *backing = Some(task);
    }
}

/// A task aborted if this is dropped, as a wait for it given up is.
struct AbortedOnDrop(JoinHandle<()>);

impl Drop for AbortedOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Inner {
    /// Have the task that backs tenants up of the node's own accord stop,
    /// the backup it is in the middle of made first, and wait for it, until
    /// `over`: past which it is aborted, its claim let go as it is dropped.
    pub(crate) async fn backing_ended(&self, over: impl Future<Output = ()>) {
        let Some(task) = self.backing.lock().expect("backing lock").take() else {
            return;
        };
        let mut task = AbortedOnDrop(task);
        self.backing_stopped.notify_one();
        if crate::unless(over, &mut task.0).await.is_none() {
            task.0.abort();
            let _ = (&mut task.0).await;
        }
        // Whichever way it ended, a backup that failed or was cut off has
        // dropped its claim, which is let go on a task of its own, and its
        // uploads' aborts are sent on tasks of their own: not stopped until
        // they are answered or given up.
        let releases = std::mem::take(&mut *self.releasing.lock().expect("releasing lock"));
        futures::future::join_all(releases).await;
        self.settings
            .aborts
            .finished(self.settings.release_within)
            .await;
    }

    /// The backup store, each request to it given up after as long as a
    /// request to object storage may take: the bound a claim's margin is
    /// checked against is the one the node keeps to.
    pub(crate) fn backup_store(&self) -> Result<Arc<dyn Blobs>> {
        let within = self.settings.request_bounds.store;
        let inner = self.settings.backups.clone().ok_or(NodeError::NoBackups)?;
        Ok(Arc::new(Within::new(inner, within)))
    }

    pub(crate) fn backups(&self) -> Result<Backups> {
        self.backups_through(|store| store)
    }

    /// [`Self::backups`], asked through whatever `through` makes of the
    /// store so bounded.
    pub(crate) fn backups_through(
        &self,
        through: impl FnOnce(Arc<dyn Blobs>) -> Arc<dyn Blobs>,
    ) -> Result<Backups> {
        let within = self.settings.request_bounds.store;
        let inner = self.settings.backups.clone().ok_or(NodeError::NoBackups)?;
        let store = through(Arc::new(Within::new(inner, within)));
        let backups = Backups::new(store).timed_by(self.settings.clock.clone());
        Ok(backups
            .copying_in(self.copying.clone())
            .remembering_in(self.summaries.clone()))
    }

    /// Which tenant `tenant` is now, and as the backups this cluster takes
    /// of it know it, if there is one.
    pub(crate) async fn known(&self, tenant: &TenantId) -> Result<Option<(Identity, Owner)>> {
        let Some(now) = self.coordinator.identity(tenant).await? else {
            return Ok(None);
        };
        let cluster = self.coordinator.cluster().await?;
        Ok(Some((now, Owner::new(tenant, now, cluster))))
    }

    /// Make `tenant`, if it is not there. One whose name is still being
    /// purged is refused, saying how long it may be until that is done.
    pub(crate) async fn register(&self, tenant: &TenantId) -> Result<()> {
        match self.coordinator.register(&key(tenant)).await {
            Err(CoordinatorError::Purging { tenant, asked }) => Err(NodeError::Purging {
                tenant,
                wait: self.purged_within(asked),
            }),
            registered => Ok(registered?),
        }
    }

    /// Refuse unless `tenant` may take a backup up: it is not there, or has
    /// never been written to and has no key.
    async fn adoptable(&self, tenant: &TenantId) -> Result<()> {
        let now = self.coordinator.identity(tenant).await?;
        if now.is_some_and(|now| now.committed) {
            return Err(NodeError::NotLost(tenant.clone()));
        }
        if !self.coordinator.keys(tenant).await?.is_empty() {
            return Err(NodeError::Keyed(tenant.clone()));
        }
        Ok(())
    }

    /// Refuse unless `backup` may still be restored into its tenant as
    /// `asked`, now that the claim is held: its own while the tenant is
    /// still the one it is of, and to adopt while the tenant may take one
    /// up.
    async fn still_asked(&self, backup: &Backup, asked: Asked) -> Result<()> {
        let tenant = &backup.tenant;
        match asked {
            Asked::ToAdopt { .. } => self.adoptable(tenant).await,
            Asked::ItsOwn => match self.known(tenant).await? {
                Some((_, owner)) if owner.owns(backup) => Ok(()),
                Some(_) => Err(NodeError::UnknownBackup(tenant.clone(), backup.id)),
                None => Err(NodeError::UnknownTenant(tenant.clone())),
            },
        }
    }

    /// Have the tenant `backup` is of become that tenant with the commit
    /// that restores its partition from `position`, by `lease`, which this
    /// node holds on it now, and with no other: its lineage,
    /// its restore window and, `with_keys`, its keys.
    async fn adopting(
        &self,
        backup: &Backup,
        position: LogPosition,
        with_keys: bool,
        lease: &Lease,
    ) -> Result<()> {
        let tenant = &backup.tenant;
        let at = position.next().ok_or_else(|| StorageError::Corrupt {
            key: backup.id.to_string(),
            reason: format!("backup {} is at the last position there is", backup.id),
        })?;
        let adoption = Adoption {
            lineage: backup.lineage,
            at,
            keys: backup.keys.iter().filter(|_| with_keys).cloned().collect(),
            restore_window: backup.restore_window,
        };
        let noted = self.coordinator.adopt_on_commit(lease, &adoption);
        if noted.await? {
            return Ok(());
        }
        self.adoptable(tenant).await?;
        Err(NodeError::Lost(tenant.clone()))
    }

    /// Give up the adoption `asked` for, if one was, noted or not, by
    /// `lease`: its restore failed. One noted since by
    /// another lease, which took the tenant over meanwhile, is that
    /// lease's to make.
    async fn adopting_no_more(&self, tenant: &TenantId, asked: Asked, lease: &Lease) {
        if asked == Asked::ItsOwn {
            return;
        }
        let given_up = self.coordinator.adopt_no_more(lease);
        if let Err(error) = given_up.await {
            tracing::warn!(%tenant, %error, "an adoption given up was left noted");
        }
    }

    async fn read_backup_ages(&self) -> Result<()> {
        let overdue_over = self.settings.backup_every * 2;
        match self
            .coordinator
            .backup_ages(WORST_BACKUPS, overdue_over)
            .await
        {
            Ok(ages) => {
                self.backup_stats.ages_read(ages);
                Ok(())
            }
            Err(error) => {
                self.backup_stats.failed(BackupStage::Ages);
                Err(error.into())
            }
        }
    }

    /// [`Self::back_up_each_due`], timed: how long the pass took is
    /// reported, and one that took over half the time tenants are backed up
    /// at is warned of, as those that follow it may fall behind.
    async fn back_up_due(&self) -> Result<()> {
        self.backup_stats.pass_begun();
        let began = tokio::time::Instant::now();
        let looked = self.back_up_each_due().await;
        let took = began.elapsed();
        // A pass that failed to look is not one to report the time of.
        if looked.is_ok() {
            self.backup_stats.pass_took(took);
        }
        if took > self.settings.backup_every / 2 {
            tracing::warn!(
                ?took,
                every = ?self.settings.backup_every,
                "a pass over the tenants to back up took over half as long as tenants are backed up at"
            );
        }
        looked
    }

    async fn back_up_each_due(&self) -> Result<()> {
        let backups = self.backups()?;
        let due = Some(self.settings.backup_every);
        let mut after: Option<PartitionKey> = None;
        let mut seen = std::collections::HashSet::new();
        loop {
            let page = self.coordinator.partitions(after.as_ref(), PAGE).await?;
            for key in &page {
                if self.opened().stopped {
                    return Ok(());
                }
                // Each tenant is backed up by a node that serves it.
                if !self.settings.served.serves(&key.tenant) {
                    continue;
                }
                seen.insert(key.tenant.clone());
                // A partition that never committed holds nothing to back
                // up, and is passed over without taking its tenant's lock.
                match self.coordinator.committed(key).await {
                    Ok(Some(committed)) if committed.manifest.is_some() => {}
                    Ok(_) => continue,
                    Err(error) => {
                        tracing::warn!(tenant = %key.tenant, %error, "could not tell if it is due");
                        continue;
                    }
                }
                match self.claim(&key.tenant, due).await {
                    Ok(Some(claim)) => match self
                        .backed_up(&backups, claim, &Choices::new(), None)
                        .await
                    {
                        Ok(_) | Err(NodeError::Empty(_)) => {}
                        Err(error) => tracing::warn!(tenant = %key.tenant, %error, "backup failed"),
                    },
                    Ok(None) => {}
                    Err(error) => {
                        self.backup_stats.failed(BackupStage::Claim);
                        tracing::warn!(tenant = %key.tenant, %error, "could not claim")
                    }
                }
            }
            match page.last() {
                Some(last) if page.len() == PAGE => after = Some(last.clone()),
                _ => break,
            }
        }
        // What is remembered of a tenant no longer here is of no use.
        self.summaries.retain(|tenant| seen.contains(tenant));
        Ok(())
    }

    /// A new claim on `tenant`, taken as [`Coordinator::claim_backup`]
    /// takes it with `due`; `None` if it was not taken. One whose every
    /// answer was lost is let go, as it may have been taken.
    async fn claim(&self, tenant: &TenantId, due: Option<Duration>) -> Result<Option<Claim>> {
        let claimed = Claimed {
            right: Right::BackUp,
            coordinator: self.coordinator.clone(),
            clock: self.settings.claim_clock.clone(),
            tenant: tenant.clone(),
            id: Uuid::new_v4(),
            hold: self.settings.backup_claim,
            within: self.settings.request_bounds.coordinator,
            deleted: Arc::default(),
            unanswered: Arc::default(),
            releasing: self.releasing.clone(),
        };
        let asked = self.settings.claim_clock.now();
        let (id, hold, within) = (claimed.id, claimed.hold, claimed.within);
        match retried(within, || {
            self.coordinator.claim_backup(tenant, id, due, hold)
        })
        .await
        {
            Ok(taken) => Ok(taken.then(|| claimed.renewed(asked))),
            Err(error) => {
                claimed.released(false).await;
                Err(error.into())
            }
        }
    }

    /// The backup this cluster made for the request `named` stands for, if
    /// it made one within [`vellev_storage::backups::REQUESTS_KEPT_FOR`];
    /// refused, for the same name asked for with other settings. None of a
    /// tenant that has not been written to.
    async fn made_as(
        &self,
        backups: &Backups,
        tenant: &TenantId,
        named: &Named,
    ) -> Result<Option<Backup>> {
        let Some((_, owner)) = self.known(tenant).await? else {
            return Ok(None);
        };
        match backups.requested(&owner, named.id).await? {
            None => Ok(None),
            Some(made) if made.request.as_ref() == Some(named) => Ok(Some(made)),
            Some(_) => Err(NodeError::ReusedBackup {
                tenant: tenant.clone(),
                request: named.id,
            }),
        }
    }

    /// Back up the tenant `claim` is on, under it, prune its backups, and
    /// let the claim go.
    async fn backed_up(
        &self,
        backups: &Backups,
        mut claim: Claim,
        choices: &Choices,
        named: Option<&Named>,
    ) -> Result<Backup> {
        let began = tokio::time::Instant::now();
        let made = self
            .backed_up_under(backups, &mut claim, choices, named)
            .await;
        let whole = choices.values().all(|held| *held);
        claim.let_go(made.is_ok() && whole).await;
        if made.is_ok() {
            self.backup_stats.backup_took(began.elapsed());
        }
        made
    }

    /// The backup of [`Self::backed_up`]: of the tenant as it is once the
    /// claim is held, if it is still that tenant once the backup is made,
    /// made sure of and with the tenant's backups pruned. One of a tenant
    /// removed while it was copied is forgotten: its files lie under that
    /// tenant's lineage, which its purge deletes, and looks over again for
    /// a day after.
    async fn backed_up_under(
        &self,
        backups: &Backups,
        claim: &mut Claim,
        choices: &Choices,
        named: Option<&Named>,
    ) -> Result<Backup> {
        let tenant = claim.of.tenant.clone();
        let (backup, owner) = self
            .backup_made(backups, claim, choices, named)
            .await
            .inspect_err(|error| {
                // A tenant removed meanwhile, or with nothing to back up, has
                // no backup to have failed at.
                // Nor has one asked for by a collection there is not.
                let asked_wrongly = matches!(
                    error,
                    NodeError::Storage(StorageError::UnknownCollection(_))
                );
                if !asked_wrongly
                    && !matches!(error, NodeError::UnknownTenant(_) | NodeError::Empty(_))
                {
                    self.backup_stats.failed(BackupStage::Backup);
                }
            })?;
        let retention = match self.settings.backup_tiers.as_slice() {
            [] => Retention::Age(self.settings.backups_kept),
            tiers => Retention::Tiers(tiers.to_vec()),
        };
        let pruning = backups.prune(&self.blobs, &owner, retention, &*claim);
        let pruned = match self.database_sound().await {
            Ok(()) => claim.during(async { Ok(pruning.await?) }).await,
            Err(refused) => Err(refused),
        };
        if pruned.is_err() {
            self.backup_stats.failed(BackupStage::Prune);
        }
        match pruned {
            Ok(pruned) => tracing::info!(%tenant, backup = %backup.id, pruned, "backed up"),
            Err(NodeError::ClaimLost(_) | NodeError::Storage(StorageError::Unheld(_))) => {
                tracing::warn!(
                    %tenant,
                    backup = %backup.id,
                    "backed up, but the claim was lost while pruning, so pruning stopped; the \
                     backup is noted as made only if the claim was still this node's when let go"
                )
            }
            Err(error @ NodeError::Storage(StorageError::UnusableRecords { .. })) => {
                tracing::error!(%tenant, backup = %backup.id, %error, "backed up; pruning is refused")
            }
            Err(error) => {
                tracing::warn!(%tenant, backup = %backup.id, %error, "backed up; pruning failed")
            }
        }
        Ok(backup)
    }

    /// [`Self::backed_up_under`] up to the backup made and looked at again.
    async fn backup_made(
        &self,
        backups: &Backups,
        claim: &mut Claim,
        choices: &Choices,
        named: Option<&Named>,
    ) -> Result<(Backup, Owner)> {
        let tenant = claim.of.tenant.clone();
        let known = self.known(&tenant).await?;
        let (_, owner) = known.ok_or_else(|| NodeError::UnknownTenant(tenant.clone()))?;
        let partitions = [key(&tenant)];
        let copying = backups.copy_named(
            &self.blobs,
            self.coordinator.as_ref(),
            &owner,
            &partitions,
            choices,
            named.cloned(),
            &*claim,
        );
        let copied = claim
            .during(async { copying.await.map_err(claimed) })
            .await?
            .ok_or_else(|| NodeError::Empty(tenant.clone()))?;
        // Not the claim's to stop once begun: a complete record written is
        // a backup made, whatever happens to the claim after.
        let copy = copied.backup().clone();
        let backup = match backups.complete(copied, &*claim).await.map_err(claimed) {
            Ok(backup) => backup,
            Err(error) => {
                // A tenant removed takes its claim with it: that is what is
                // to be said of it, not that the claim was lost. Where it
                // cannot be told, the claim lost is what is said.
                let lost = matches!(error, NodeError::ClaimLost(_));
                if lost && matches!(self.unchanged(&owner, &copy).await, Ok(false)) {
                    return Err(NodeError::UnknownTenant(tenant));
                }
                return Err(error);
            }
        };
        if !self.unchanged(&owner, &backup).await? {
            backups.forget(&backup).await?;
            tracing::info!(%tenant, backup = %backup.id, "a backup of a tenant removed meanwhile was forgotten");
            return Err(NodeError::UnknownTenant(tenant));
        }
        self.made_sure_of(backups, claim, &backup).await?;
        Ok((backup, owner))
    }

    /// Look again, under `claim`, that every file `backup` lists is there,
    /// copying any that is not from the tenant's store: a node that stalled
    /// past its claim may have deleted one this backup reuses. A backup
    /// that cannot be made whole is forgotten, and the run fails. One that
    /// cannot be looked at again, the claim lost or the store failing, is
    /// kept: it was whole when its record was written.
    async fn made_sure_of(&self, backups: &Backups, claim: &Claim, backup: &Backup) -> Result<()> {
        match backups.mended(&self.blobs, backup, claim).await {
            Ok(lacking) if lacking.is_empty() => Ok(()),
            Ok(lacking) => {
                tracing::error!(
                    tenant = %backup.tenant,
                    backup = %backup.id,
                    ?lacking,
                    "a backup lacks files the tenant no longer has; it is forgotten"
                );
                backups.forget(backup).await?;
                Err(StorageError::Missing {
                    key: lacking.join(", "),
                }
                .into())
            }
            Err(error) => {
                tracing::warn!(tenant = %backup.tenant, backup = %backup.id, %error, "a backup could not be looked at again");
                Ok(())
            }
        }
    }

    /// Whether the tenant is still `owner`, and every partition `backup`
    /// took still the one it took.
    async fn unchanged(&self, owner: &Owner, backup: &Backup) -> Result<bool> {
        let known = self.known(&owner.tenant).await?;
        if known.map(|(_, now)| now).as_ref() != Some(owner) {
            return Ok(false);
        }
        for taken in &backup.partitions {
            let now = self
                .coordinator
                .committed(&taken.key(&owner.tenant))
                .await?;
            if now.is_none_or(|now| now.incarnation != taken.incarnation) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Which backup a restore was asked to be from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Asked {
    /// One of the tenant's own.
    ItsOwn,
    /// One kept under the tenant's name, whose tenant it is to become, with
    /// the keys the backup kept or without.
    ToAdopt { with_keys: bool },
}

/// A store each request to which is given up, as failed, after `within`;
/// a listing, once any one answer of it has taken that long, however many
/// it takes; and a file put a part at a time, once the store has taken
/// that long over any one part handed on, however many there are. A
/// request given up may still land: the store had it already.
///
/// A file read, whole or a part at a time, is given up once any one part
/// of it has taken `part` to come, however many parts it has: as long as
/// the store client gives one range, each asked for as often as it may
/// be. Whole, it is read a part at a time and the parts put together,
/// which, unlike a read whole by the store client, cannot make room for
/// the whole file once its size is known: for a moment it is held twice,
/// in its parts and put together, and the parts go before it is handed on.
/// Read so, a file comes from the store and never from a copy a store
/// keeps on local disk (see [`CachedBlobs::parts`]); no store is wrapped
/// so that keeps one and is read through it.
///
/// [`CachedBlobs::parts`]: vellev_storage::blobs::CachedBlobs
/// A read outlasting a claim writes nothing, so only writes are held to
/// `within`, which a claim's margin is checked against.
#[derive(Debug)]
pub(crate) struct Within {
    pub(crate) inner: Arc<dyn Blobs>,
    pub(crate) within: Duration,
    pub(crate) part: Duration,
}

impl Within {
    /// Over `inner`, each request given up after `within`, and each part
    /// read after as long as the store client gives a range of a file
    /// whose every request it gives up after `within`. A node's stores,
    /// the tenants' and the backup store, are both made of the one store
    /// client set up as `request_bounds.store` says (see `vellev::config`),
    /// so that is the bound the backup store's client keeps to itself.
    pub(crate) fn new(inner: Arc<dyn Blobs>, within: Duration) -> Self {
        let read = Transfers {
            request_within: within,
            ..Transfers::default()
        };
        Self {
            inner,
            within,
            part: read.part_within(),
        }
    }

    async fn bounded<T>(
        &self,
        key: &str,
        request: impl Future<Output = vellev_storage::Result<T>>,
    ) -> vellev_storage::Result<T> {
        tokio::time::timeout(self.within, request)
            .await
            .map_err(|_| unanswered(key, self.within))?
    }
}

/// Word that a store putting a file a part at a time waits for the next
/// part to come, and, once this goes, of when it stopped waiting: with the
/// part, or because it no longer asked for one.
struct Awaited<'a>(&'a watch::Sender<Option<tokio::time::Instant>>);

impl<'a> Awaited<'a> {
    fn begun(left: &'a watch::Sender<Option<tokio::time::Instant>>) -> Self {
        left.send_replace(None);
        Self(left)
    }
}

impl Drop for Awaited<'_> {
    fn drop(&mut self) {
        self.0.send_replace(Some(tokio::time::Instant::now()));
    }
}

#[async_trait::async_trait]
impl Blobs for Within {
    fn keeps_local(&self) -> bool {
        self.inner.keeps_local()
    }
    async fn local(&self, key: &str) -> vellev_storage::Result<Option<vellev_storage::Local>> {
        self.inner.local(key).await
    }
    fn spilled_up_in_parts_of(&self) -> Option<usize> {
        self.inner.spilled_up_in_parts_of()
    }
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.bounded(key, self.inner.put(key, bytes)).await
    }
    /// A create given up may have landed, as a put given up may.
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.bounded(key, self.inner.put_new(key, bytes)).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    fn lists_from_in_key_order(&self) -> bool {
        self.inner.lists_from_in_key_order()
    }
    fn lands_within(&self) -> Duration {
        self.inner.lands_within()
    }
    /// The store is given `within` each time it is left to itself: from
    /// when it is asked until it asks for the first part, from each part
    /// it is handed until it asks for the next, and from the end of them
    /// until it answers. So a file is given as long as its parts take,
    /// however many they are, and a store that stops is given up on. The
    /// bound is on each such time, not on each request the store makes
    /// in it: a store that starts an upload, sends a part and completes
    /// it has two of them in the first and in the last. How long a part
    /// takes to come is not counted against it: whatever the parts are
    /// read from gives that up itself.
    async fn put_parts(
        &self,
        key: &str,
        parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        // Since when the store has been left to itself; `None` while it
        // waits for a part to come.
        let (left, mut leaving) = watch::channel(Some(tokio::time::Instant::now()));
        let left = &left;
        let handed = stream::unfold(parts, move |mut parts| async move {
            let _awaited = Awaited::begun(left);
            let part = parts.next().await;
            part.map(|part| (part, parts))
        });
        let put = self.inner.put_parts(key, handed.boxed());
        tokio::pin!(put);
        loop {
            let since = *leaving.borrow_and_update();
            let overdue = async {
                match since {
                    Some(since) => tokio::time::sleep_until(since + self.within).await,
                    None => std::future::pending().await,
                }
            };
            // A put that has answered is taken as answered, though its
            // bound ran out at the same moment: given up, a file that
            // went up whole would be taken for one that did not.
            tokio::select! {
                biased;
                put = &mut put => return put,
                _ = leaving.changed() => {}
                () = overdue => return Err(unanswered(key, self.within)),
            }
        }
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.bounded(key, self.inner.size(key)).await
    }
    /// The file's parts, each within its bound, put together: see above.
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        use futures::TryStreamExt;
        let mut parts: Vec<Bytes> = self.parts(key).try_collect().await?;
        if parts.len() == 1 {
            return Ok(parts.pop().expect("one part"));
        }
        Ok(Bytes::from(parts.concat()))
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_within(prefix, self.within).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.bounded(prefix, self.inner.list_from(prefix, after, limit))
            .await
    }
    async fn list_within(
        &self,
        prefix: &str,
        each: Duration,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_within(prefix, each.min(self.within)).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.bounded(key, self.inner.delete(key)).await
    }
    /// As the store gives the file, each part given up once it has taken
    /// `part` to come, after which no more of it is asked for.
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, vellev_storage::Result<Bytes>> {
        let parts = Some(self.inner.parts(key));
        stream::unfold(parts, move |parts| async move {
            let mut parts = parts?;
            match tokio::time::timeout(self.part, parts.next()).await {
                Ok(part) => part.map(|part| (part, Some(parts))),
                Err(_) => Some((Err(unanswered(key, self.part)), None)),
            }
        })
        .boxed()
    }
}

/// A store that notes, before it is asked for each, that a delete was sent
/// through it under a claim: sent, whatever becomes of it, answered or
/// given up or its future dropped, for the store may have it.
#[derive(Debug)]
struct Deleting {
    inner: Arc<dyn Blobs>,
    sent: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl Blobs for Deleting {
    fn keeps_local(&self) -> bool {
        self.inner.keeps_local()
    }
    async fn local(&self, key: &str) -> vellev_storage::Result<Option<vellev_storage::Local>> {
        self.inner.local(key).await
    }
    fn spilled_up_in_parts_of(&self) -> Option<usize> {
        self.inner.spilled_up_in_parts_of()
    }
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    fn lists_from_in_key_order(&self) -> bool {
        self.inner.lists_from_in_key_order()
    }
    fn lands_within(&self) -> Duration {
        self.inner.lands_within()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    async fn list_within(
        &self,
        prefix: &str,
        each: Duration,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_within(prefix, each).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.sent.store(true, Ordering::SeqCst);
        self.inner.delete(key).await
    }
}

/// Notes on drop that a delete was not answered as done.
#[cfg(test)]
struct NotingUnanswered<'a> {
    to: &'a AtomicBool,
    done: bool,
}

#[cfg(test)]
impl Drop for NotingUnanswered<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.to.store(true, Ordering::SeqCst);
        }
    }
}

/// A store that notes each delete sent through it that was not answered as
/// done, and keeps the note: one that errors, is given up, or whose future
/// is dropped may yet land, for the store may have it, and a later delete
/// answered as done says nothing of it. For a claim to back up under which
/// old log is cleared (DW-668), whose deletes go one at a time; contrast
/// [`Deleting`], which notes any delete sent.
#[cfg(test)]
#[derive(Debug)]
struct Pruning {
    inner: Arc<dyn Blobs>,
    unanswered: Arc<AtomicBool>,
}

#[cfg(test)]
#[async_trait::async_trait]
impl Blobs for Pruning {
    fn spilled_up_in_parts_of(&self) -> Option<usize> {
        self.inner.spilled_up_in_parts_of()
    }
    fn as_written(&self, key: &str) -> bool {
        self.inner.as_written(key)
    }
    fn lists_from_in_key_order(&self) -> bool {
        self.inner.lists_from_in_key_order()
    }
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    fn lands_within(&self) -> Duration {
        self.inner.lands_within()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    async fn list_within(
        &self,
        prefix: &str,
        each: Duration,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_within(prefix, each).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        // Noted when this is dropped unless the answer was that it was done:
        // an error, a request given up, and a future dropped, all alike.
        let mut noting = NotingUnanswered {
            to: &self.unanswered,
            done: false,
        };
        let answered = self.inner.delete(key).await;
        noting.done = answered.is_ok();
        answered
    }
}

/// What a claim is the right to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Right {
    /// Back a tenant up, or restore it from a backup.
    BackUp,
    /// Purge a tenant removed.
    Purge,
}

/// What a claim is, whether held or not: which claim, to do what, on which
/// tenant, through which coordinator, how long it is held at a time, how
/// long each request about it may take, and the clock it is measured on.
#[derive(Debug, Clone)]
pub(crate) struct Claimed {
    pub(crate) right: Right,
    pub(crate) coordinator: Arc<dyn Coordinator>,
    pub(crate) clock: Arc<dyn ClaimClock>,
    pub(crate) tenant: TenantId,
    pub(crate) id: Uuid,
    pub(crate) hold: Duration,
    pub(crate) within: Duration,
    /// Whether a delete was sent under the claim, through a store that
    /// says so ([`Claim::deleting_through`]).
    pub(crate) deleted: Arc<AtomicBool>,
    /// Whether a delete sent under the claim through a store that says so
    /// (`Claim::pruning_through`) has not been answered as done: sent
    /// and not answered, answered with an error, or dropped.
    pub(crate) unanswered: Arc<AtomicBool>,
    /// The tasks that let go a claim dropped before it was let go, for
    /// whoever must wait for them ([`Inner::backing_ended`]).
    pub(crate) releasing: Releasing,
}

/// Tasks letting go claims dropped unreleased.
pub(crate) type Releasing = Arc<std::sync::Mutex<Vec<JoinHandle<()>>>>;

impl Claimed {
    /// Until when the claim, asked for or renewed at `asked` on its clock,
    /// is taken for held: a third of a hold before it could run out.
    fn held_until(&self, asked: Duration) -> Duration {
        asked + self.hold - self.hold / 3
    }

    /// Let the claim go, each attempt given up after `within`, noting a
    /// backup made now if `made`, which is nothing to a claim to purge.
    /// Harmless if it was never taken; one that cannot be let go runs out
    /// by itself.
    async fn released(&self, made: bool) {
        let (tenant, id) = (&self.tenant, self.id);
        let release = || async move {
            match self.right {
                Right::BackUp => self.coordinator.release_backup(tenant, id, made).await,
                Right::Purge => self.coordinator.release_purge(tenant, id).await,
            }
        };
        if let Err(error) = retried(self.within, release).await {
            tracing::warn!(%tenant, %error, "a claim was left to run out");
        }
    }

    /// The claim, asked for at `asked` on its clock and taken, renewed from
    /// now on.
    pub(crate) fn renewed(self, asked: Duration) -> Claim {
        let deadline = Arc::new(watch::Sender::new(self.held_until(asked)));
        let renewing = tokio::spawn(renewing(self.clone(), asked, deadline.clone()));
        Claim {
            of: self,
            deadline,
            renewing,
            let_go: false,
        }
    }

    /// Renew the claim, an attempt given up after `within`. Returns whether
    /// it is still held.
    async fn renewal(&self) -> std::result::Result<bool, CoordinatorError> {
        let (coordinator, tenant) = (&self.coordinator, &self.tenant);
        match self.right {
            Right::BackUp => {
                let renewing = || coordinator.renew_backup(tenant, self.id, self.hold);
                retried(self.within, renewing).await
            }
            Right::Purge => {
                let renewing = || coordinator.renew_purge(tenant, self.id, self.hold);
                retried(self.within, renewing).await
            }
        }
    }
}

/// A claim held, on backing a tenant up or restoring it or on purging it,
/// renewed on a task of its own until it is let go or dropped.
///
/// What says whether it is held is a deadline on its clock, which every
/// check reads against the clock: a node that stalls or sleeps, its renewal
/// with it, and wakes past the deadline finds the claim lost before it does
/// anything more, whichever of its tasks runs first.
pub(crate) struct Claim {
    pub(crate) of: Claimed,
    /// Until when, on its clock, the claim is taken for held. Moved on by
    /// each renewal, and back to now once the claim is known to be lost.
    deadline: Arc<watch::Sender<Duration>>,
    renewing: JoinHandle<()>,
    /// Whether it has been let go.
    let_go: bool,
}

/// Move `deadline` on to `until`, if that is later.
fn extended(deadline: &watch::Sender<Duration>, until: Duration) {
    deadline.send_if_modified(|deadline| {
        let later = until > *deadline;
        if later {
            *deadline = until;
        }
        later
    });
}

/// Move `deadline` back to `now`, if it is later: the claim is lost.
fn lost(deadline: &watch::Sender<Duration>, now: Duration) {
    deadline.send_if_modified(|deadline| {
        let later = *deadline > now;
        if later {
            *deadline = now;
        }
        later
    });
}

impl Claim {
    /// Whether the claim is still taken for held, by its clock now.
    fn still(&self) -> Result<()> {
        if self.of.clock.now() >= *self.deadline.borrow() {
            return Err(NodeError::ClaimLost(self.of.tenant.clone()));
        }
        Ok(())
    }

    /// Once the claim is no longer taken for held, as far as the runtime's
    /// timers tell: they say when to look at the claim's clock again, and
    /// stop with the machine, so this may come late to a machine woken
    /// from sleep. What keeps such a machine from going on is not this but
    /// [`Self::still`], which reads the claim's clock, and which every step
    /// of the work asks before it writes or deletes anything.
    async fn lost(&self) {
        let mut deadline = self.deadline.subscribe();
        loop {
            let until = *deadline.borrow_and_update();
            let now = self.of.clock.now();
            if now >= until {
                return;
            }
            // The sender lives as long as this claim, so `changed` only
            // ever says the deadline moved.
            tokio::select! {
                _ = tokio::time::sleep(until - now) => {}
                _ = deadline.changed() => {}
            }
        }
    }

    /// `work`, stopped where it is once the claim is lost, and not taken
    /// up again, at any point it waited, once the claim's clock says so;
    /// one lost just as the work is done counts as lost.
    pub(crate) async fn during<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        self.still()?;
        // The claim's clock is asked each time the work is taken up again,
        // whatever woke it: `lost` below looks at the clock only when its
        // own timer fires or the deadline moves, and work woken by a timer
        // of its own, as a request waiting out the store client's backoff
        // between two tries is on a machine just woken from sleep, would
        // go on and send with no clock asked.
        let mut work = std::pin::pin!(work);
        let asked = std::future::poll_fn(|context| {
            if self.still().is_err() {
                return std::task::Poll::Ready(Err(NodeError::ClaimLost(self.of.tenant.clone())));
            }
            work.as_mut().poll(context)
        });
        tokio::select! {
            biased;
            () = self.lost() => Err(NodeError::ClaimLost(self.of.tenant.clone())),
            done = asked => done,
        }
    }

    /// Stop renewing the claim and let it go, noting a backup made now if
    /// `made`. The release runs on a task of its own, as a dropped claim's
    /// does, so that whoever stops waiting here does not leave the claim
    /// to run out.
    ///
    /// **Not if a delete sent under a claim to back up through
    /// [`Self::pruning_through`] was not answered as done:** it may yet
    /// land, and the claim is what keeps another node from claiming the
    /// tenant until it has (see [`Self::left_to_run_out`]), so it is
    /// dropped, to run out, whichever way the work ends. A claim to purge
    /// is let go as it was: its flag says only that a delete was sent, and
    /// whoever lets it go has had every one answered. Returns whether the
    /// claim was let go.
    pub(crate) async fn let_go(mut self, made: bool) -> bool {
        self.renewing.abort();
        if self.of.right == Right::BackUp && self.of.unanswered.load(Ordering::SeqCst) {
            tracing::warn!(
                tenant = %self.of.tenant,
                "a claim with a delete that may yet land is left to run out"
            );
            // Dropped here, with `let_go` false, so `Drop` leaves it.
            return false;
        }
        self.let_go = true;
        let of = self.of.clone();
        let releasing = tokio::spawn(async move { of.released(made).await });
        if releasing.await.is_err() {
            tracing::warn!(tenant = %self.of.tenant, "a claim's release did not run to its end");
        }
        true
    }

    /// Stop renewing a claim the coordinator has ended already, as it has
    /// a claim to purge once the purge is noted done: there is nothing to
    /// let go.
    pub(crate) fn ended(mut self) {
        self.renewing.abort();
        self.let_go = true;
    }

    /// `store`, noting on the claim each delete sent through it: so that
    /// the claim, dropped, knows whether one may still be on its way.
    pub(crate) fn deleting_through(&self, store: Arc<dyn Blobs>) -> Arc<dyn Blobs> {
        Arc::new(Deleting {
            inner: store,
            sent: self.of.deleted.clone(),
        })
    }

    /// `store`, noting on the claim each delete sent through it that was
    /// not answered as done: so that the claim, dropped, knows whether one
    /// may still be on its way ([`Claim::left_to_run_out`]). For deletes
    /// sent one at a time, as clearing old log does (DW-668): not
    /// [`Claim::deleting_through`], which notes any delete sent.
    ///
    /// Built for tests only until the clearing of old log is (build step 3
    /// of the design), as nothing else uses it.
    #[cfg(test)]
    pub(crate) fn pruning_through(&self, store: Arc<dyn Blobs>) -> Arc<dyn Blobs> {
        Arc::new(Pruning {
            inner: store,
            unanswered: self.of.unanswered.clone(),
        })
    }

    /// Whether the claim, dropped now, is to be left to run out rather
    /// than let go: a claim to purge under which a delete was sent, or (from
    /// DW-668, once clearing old log uses it) a claim to back up under which
    /// a delete was sent through `pruning_through` that was not answered as
    /// done. The work it was dropped from did not end well, or it would
    /// have been let go or ended, so the fate of its last deletes is not
    /// known: one
    /// given up unanswered, or cut short with the work, may yet land. It
    /// lands within what a request to the store may take, and was sent
    /// while the claim was taken for held, a third of a hold before it
    /// could run out; a third of a hold is at least what a request may
    /// take ([`RequestBounds::claim_problem`]). So by when the claim has
    /// run out, and no sooner, nobody purges the tenant or makes it again
    /// under a delete still to land. Let go at once, the next pass would
    /// purge it, the name be taken, and the delete land on the new tenant:
    /// on the very keys, if it took the old one's lineage up from a
    /// backup.
    fn left_to_run_out(&self) -> bool {
        match self.of.right {
            Right::Purge => self.of.deleted.load(Ordering::SeqCst),
            // A backup's claim under which a delete was sent that may yet
            // land: one that errored, was given up or was dropped. Every
            // other exit lets the claim go at once.
            Right::BackUp => self.of.unanswered.load(Ordering::SeqCst),
        }
    }
}

/// A claim dropped without being let go, as one is when the task holding
/// it is stopped or the work under it fails, is let go on a task of its
/// own, which runs to its end whatever becomes of the one that held the
/// claim: so a claim is not left to run out because the work under it was
/// cut short. One that cannot be let go, the coordinator not answering,
/// runs out by itself; and one to purge under which a delete was sent, or
/// to back up under which one was left unanswered, is left to
/// ([`Claim::left_to_run_out`]).
impl Drop for Claim {
    fn drop(&mut self) {
        self.renewing.abort();
        if self.let_go || self.left_to_run_out() {
            return;
        }
        let of = self.of.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let releasing = of.releasing.clone();
            let release = runtime.spawn(async move { of.released(false).await });
            let mut releasing = releasing.lock().expect("releasing lock");
            releasing.retain(|release| !release.is_finished());
            releasing.push(release);
        }
    }
}

#[async_trait::async_trait]
impl Held for Claim {
    /// Renew the claim now, waiting for the answer no longer than it is
    /// held, then say whether it still is, by its clock after the answer.
    /// A no is the answer, whatever the deadline reads next: a renewal
    /// answered before it may be applied after, and move it on again.
    async fn held(&self) -> vellev_storage::Result<bool> {
        let asked = self.of.clock.now();
        let until = *self.deadline.borrow();
        let renewal = tokio::time::timeout(until.saturating_sub(asked), self.of.renewal());
        match renewal.await {
            Ok(Ok(true)) => extended(&self.deadline, self.of.held_until(asked)),
            Ok(Ok(false)) => {
                lost(&self.deadline, self.of.clock.now());
                return Ok(false);
            }
            Ok(Err(error)) => return Err(error.into()),
            Err(_) => {}
        }
        Ok(self.still().is_ok())
    }

    /// Renew the claim now: only the coordinator saying it is still this
    /// node's confirms it. One that does not answer for as long as the
    /// claim is held confirms nothing, whatever a renewal under way says
    /// meanwhile, and nor is a claim past its deadline asked about.
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        if Claim::still(self).is_err() {
            return Ok(false);
        }
        let asked = self.of.clock.now();
        let until = *self.deadline.borrow();
        let renewal = tokio::time::timeout(until.saturating_sub(asked), self.of.renewal());
        match renewal.await {
            Ok(Ok(true)) => extended(&self.deadline, self.of.held_until(asked)),
            // A no is the answer, whatever the deadline reads next: a
            // renewal answered before it may be applied after, and move it
            // on again.
            Ok(Ok(false)) => {
                lost(&self.deadline, self.of.clock.now());
                return Ok(false);
            }
            Ok(Err(error)) => return Err(error.into()),
            Err(_) => return Ok(false),
        }
        Ok(Claim::still(self).is_ok())
    }

    fn still(&self) -> bool {
        Claim::still(self).is_ok()
    }
}

/// Renew `claim`, first asked for at `asked` on its clock, every third of
/// its hold, moving `deadline` on with each renewal, until it may no longer
/// be taken for held: another holds it, or the tenant went, or `deadline`
/// passed. Then move `deadline` back to now. A renewal is waited for no
/// longer than `deadline`.
async fn renewing(claim: Claimed, asked: Duration, deadline: Arc<watch::Sender<Duration>>) {
    let every = claim.hold / 3;
    let mut next = asked + every;
    loop {
        let (now, until) = (claim.clock.now(), *deadline.borrow());
        tokio::time::sleep(next.min(until).saturating_sub(now)).await;
        let (now, until) = (claim.clock.now(), *deadline.borrow());
        if now >= until {
            tracing::warn!(tenant = %claim.tenant, "a backup claim could not be renewed in time");
            break;
        }
        if now < next {
            continue;
        }
        match tokio::time::timeout((until - now).min(every), claim.renewal()).await {
            Ok(Ok(true)) => {
                extended(&deadline, claim.held_until(now));
                next = now + every;
            }
            Ok(Ok(false)) => {
                tracing::warn!(tenant = %claim.tenant, "a backup claim is no longer held");
                break;
            }
            Ok(Err(error)) if !error.is_retryable() => {
                tracing::warn!(tenant = %claim.tenant, %error, "renewing a backup claim was refused");
                break;
            }
            Ok(Err(error)) => {
                tracing::warn!(tenant = %claim.tenant, %error, "renewing a backup claim failed");
                next = now + every / 4;
            }
            Err(_) => {
                tracing::warn!(tenant = %claim.tenant, "renewing a backup claim took too long");
                next = now + every / 4;
            }
        }
    }
    lost(&deadline, claim.clock.now());
}

/// `call` made, each attempt given up after `within`, and made again while
/// it fails in a way worth retrying, up to [`CLAIM_ATTEMPTS`] times.
async fn retried<T, F>(
    within: Duration,
    call: impl Fn() -> F,
) -> std::result::Result<T, CoordinatorError>
where
    F: Future<Output = std::result::Result<T, CoordinatorError>>,
{
    let mut attempt = 1;
    loop {
        let answered = tokio::time::timeout(within, call())
            .await
            .unwrap_or_else(|_| {
                Err(CoordinatorError::Backend(
                    format!("no answer within {within:?}").into(),
                ))
            });
        match answered {
            Err(error) if error.is_retryable() && attempt < CLAIM_ATTEMPTS => {
                tracing::info!(%error, "the coordinator failed to answer; asking again");
                tokio::time::sleep(CLAIM_RETRY_DELAY * attempt).await;
                attempt += 1;
            }
            answered => return answered,
        }
    }
}

/// `error`, from work under a claim, as the node says it: the store's
/// refusal to go on once the claim is lost is the claim lost.
pub(crate) fn claimed(error: StorageError) -> NodeError {
    match error {
        StorageError::Unheld(tenant) => NodeError::ClaimLost(tenant),
        other => other.into(),
    }
}

/// Run `work` to its end on a task of its own, whoever stops waiting.
async fn finished<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    tokio::spawn(work)
        .await
        .map_err(|error| StorageError::Background(error.to_string()))?
}

#[cfg(test)]
mod listing_order_tests;

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use futures::TryStreamExt;
    use tokio::time::Instant;

    use vellev_storage::coordinator::{ManualClock, MemoryCoordinator};

    use super::*;

    /// A copy into the backup store goes by its part size: what goes up in
    /// parts is asked about again before it completes.
    #[test]
    fn a_bounded_store_says_the_part_size_of_the_one_it_bounds() {
        let transfers = vellev_storage::Transfers {
            part_bytes: 5 * 1024 * 1024,
            ..vellev_storage::Transfers::default()
        };
        let memory = Arc::new(object_store::memory::InMemory::new());
        let store = vellev_storage::blobs::ObjectBlobs::new(memory).transferring(transfers);
        let within = Within::new(Arc::new(store), Duration::from_secs(1));
        assert_eq!(within.spilled_up_in_parts_of(), Some(5 * 1024 * 1024));
    }

    const WITHIN: Duration = Duration::from_secs(10);
    const HOUR: Duration = Duration::from_secs(60 * 60);
    /// Less than the bound, and more than it by the second time.
    const EACH: Duration = Duration::from_secs(6);

    /// A store of one file, read and put a part at a time and no other
    /// way, that takes `each` before it asks for a part put or hands on
    /// one read, the end of them included, and stops for good in place of
    /// the `silent`th time.
    #[derive(Debug, Default)]
    struct Paced {
        each: Duration,
        silent: Option<usize>,
        kept: Mutex<Vec<Bytes>>,
    }

    impl Paced {
        async fn paced(&self, time: usize) {
            if self.silent == Some(time) {
                std::future::pending::<()>().await;
            }
            tokio::time::sleep(self.each).await;
        }
    }

    /// The failure of anything asked of it but a file a part at a time.
    fn whole(key: &str) -> StorageError {
        StorageError::Missing {
            key: key.to_string(),
        }
    }

    #[async_trait::async_trait]
    impl Blobs for Paced {
        async fn put(&self, key: &str, _bytes: Bytes) -> vellev_storage::Result<()> {
            Err(whole(key))
        }
        /// Answered as created once `each` has passed, or never if silent
        /// the first time.
        async fn put_new(&self, _key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
            self.paced(0).await;
            *self.kept.lock().unwrap() = vec![bytes];
            Ok(Created::Written)
        }
        async fn put_parts(
            &self,
            _key: &str,
            mut parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
        ) -> vellev_storage::Result<()> {
            let mut taken = Vec::new();
            loop {
                self.paced(taken.len()).await;
                match parts.try_next().await? {
                    Some(part) => taken.push(part),
                    None => break,
                }
            }
            // The end of them was the time after the last.
            self.paced(taken.len() + 1).await;
            *self.kept.lock().unwrap() = taken;
            Ok(())
        }
        async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
            Err(whole(key))
        }
        async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
            Err(whole(prefix))
        }
        async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
            Err(whole(key))
        }
        fn parts<'a>(&'a self, _key: &'a str) -> BoxStream<'a, vellev_storage::Result<Bytes>> {
            let kept = self.kept.lock().unwrap().clone();
            stream::unfold(0, move |time| {
                let part = kept.get(time).cloned();
                async move {
                    self.paced(time).await;
                    part.map(|part| (Ok(part), time + 1))
                }
            })
            .boxed()
        }
    }

    /// What `work` came to, failing the test rather than letting it hang
    /// if that took an hour, which on a paused clock means it never ends.
    async fn ended<T>(work: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(60 * 60), work)
            .await
            .expect("done within its bound")
    }

    fn file() -> Vec<Bytes> {
        ["one", "two", "three"].map(Bytes::from).to_vec()
    }

    fn coming(file: Vec<Bytes>) -> BoxStream<'static, vellev_storage::Result<Bytes>> {
        stream::iter(file.into_iter().map(Ok)).boxed()
    }

    fn bounded(inner: Arc<Paced>) -> Within {
        Within::new(inner, WITHIN)
    }

    fn unanswered_within(result: vellev_storage::Result<()>) {
        let error = result.unwrap_err();
        assert_eq!(
            error.to_string(),
            unanswered("file", WITHIN).to_string(),
            "{error}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_put_a_part_at_a_time_through_a_bounded_store_is_given_its_bound_for_each_part()
    {
        let each = EACH;
        let inner = Arc::new(Paced {
            each,
            ..Paced::default()
        });
        let started = Instant::now();
        let store = bounded(inner.clone());
        ended(store.put_parts("file", coming(file())))
            .await
            .unwrap();
        // Longer than the bound in all, and no time it was left to itself.
        assert_eq!(started.elapsed(), EACH * 5);
        assert!(started.elapsed() > WITHIN);
        assert_eq!(*inner.kept.lock().unwrap(), file());
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_that_stops_while_a_file_is_put_a_part_at_a_time_is_given_up_within_the_bound()
    {
        // Before it asks for the first part, between two, once it has
        // been told there are no more, and with them all, before it
        // answers.
        for silent in [0, 2, 3, 4] {
            let inner = Arc::new(Paced {
                each: EACH,
                silent: Some(silent),
                ..Paced::default()
            });
            let started = Instant::now();
            let store = bounded(inner.clone());
            unanswered_within(ended(store.put_parts("file", coming(file()))).await);
            let before = u32::try_from(silent).unwrap();
            assert_eq!(started.elapsed(), EACH * before + WITHIN, "{silent}");
            assert_eq!(*inner.kept.lock().unwrap(), Vec::<Bytes>::new());
        }
    }

    /// A store that asks for a part, stops waiting for it once `each` has
    /// passed, and never answers.
    #[derive(Debug)]
    struct Abandoning(Duration);

    #[async_trait::async_trait]
    impl Blobs for Abandoning {
        async fn put(&self, key: &str, _bytes: Bytes) -> vellev_storage::Result<()> {
            Err(whole(key))
        }
        async fn put_parts(
            &self,
            _key: &str,
            mut parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
        ) -> vellev_storage::Result<()> {
            let _ = tokio::time::timeout(self.0, parts.next()).await;
            drop(parts);
            std::future::pending().await
        }
        async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
            Err(whole(key))
        }
        async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
            Err(whole(prefix))
        }
        async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
            Err(whole(key))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_that_stops_waiting_for_a_part_and_never_answers_is_given_up_within_the_bound()
    {
        let store = Within::new(Arc::new(Abandoning(EACH)), WITHIN);
        let started = Instant::now();
        let never = stream::pending().boxed();
        unanswered_within(ended(store.put_parts("file", never)).await);
        assert_eq!(started.elapsed(), EACH + WITHIN);
    }

    fn in_memory() -> Arc<dyn Blobs> {
        let store = object_store::memory::InMemory::new();
        Arc::new(vellev_storage::blobs::ObjectBlobs::new(Arc::new(store)))
    }

    /// The backup store's wrappers list from a key as their store does,
    /// so a shipper's check of what is past the committed position reaches
    /// the store (DW-668, S5).
    #[tokio::test]
    async fn the_backup_stores_wrappers_list_from_a_key_as_their_store_does() {
        let store = object_store::memory::InMemory::new();
        let inner: Arc<dyn Blobs> =
            Arc::new(vellev_storage::blobs::ObjectBlobs::new(Arc::new(store)));
        for key in ["t/links/1", "t/links/2", "u/links/3"] {
            inner.put(key, Bytes::from("x")).await.unwrap();
        }
        let within = Within::new(inner.clone(), WITHIN);
        let deleting = Deleting {
            inner: inner.clone(),
            sent: Arc::new(AtomicBool::new(false)),
        };
        for (name, wrapper) in [("within", &within as &dyn Blobs), ("deleting", &deleting)] {
            let listed = wrapper.list_from("t/links/", "t/links/1", 5).await.unwrap();
            let keys: Vec<_> = listed.into_iter().map(|file| file.key).collect();
            assert_eq!(keys, ["t/links/2"], "{name}");
        }
    }

    #[tokio::test]
    async fn a_file_is_created_only_once_through_a_bounded_store_as_through_the_store_itself() {
        let inner = in_memory();
        let store = Within::new(inner.clone(), WITHIN);
        assert!(inner.creates_at_most().is_some());
        assert_eq!(store.creates_at_most(), inner.creates_at_most());
        let first = store.put_new("file", Bytes::from("A")).await.unwrap();
        assert_eq!(first, Created::Written);
        let second = store.put_new("file", Bytes::from("B")).await.unwrap();
        assert_eq!(second, Created::AlreadyThere);
        assert_eq!(inner.get("file").await.unwrap(), "A");
    }

    #[tokio::test(start_paused = true)]
    async fn a_create_through_a_bounded_store_is_given_up_within_the_bound() {
        let answering = Arc::new(Paced {
            each: EACH,
            ..Paced::default()
        });
        let started = Instant::now();
        let created = ended(bounded(answering.clone()).put_new("file", "A".into())).await;
        assert_eq!(created.unwrap(), Created::Written);
        assert_eq!(started.elapsed(), EACH);
        assert_eq!(*answering.kept.lock().unwrap(), vec![Bytes::from("A")]);

        let silent = Arc::new(Paced {
            each: EACH,
            silent: Some(0),
            ..Paced::default()
        });
        let started = Instant::now();
        let created = ended(bounded(silent).put_new("file", "A".into())).await;
        unanswered_within(created.map(|_| ()));
        assert_eq!(started.elapsed(), WITHIN);
    }

    #[tokio::test]
    async fn a_create_through_a_store_that_notes_deletes_is_made_and_is_no_delete() {
        let inner = in_memory();
        let sent = Arc::new(AtomicBool::new(false));
        let store = Deleting {
            inner: inner.clone(),
            sent: sent.clone(),
        };
        assert!(inner.creates_at_most().is_some());
        assert_eq!(store.creates_at_most(), inner.creates_at_most());
        let first = store.put_new("file", Bytes::from("A")).await.unwrap();
        assert_eq!(first, Created::Written);
        let second = store.put_new("file", Bytes::from("B")).await.unwrap();
        assert_eq!(second, Created::AlreadyThere);
        assert_eq!(inner.get("file").await.unwrap(), "A");
        assert!(!sent.load(Ordering::SeqCst));
    }

    #[tokio::test(start_paused = true)]
    async fn how_long_a_part_takes_to_come_is_not_counted_against_the_store_it_is_put_to() {
        let inner = Arc::new(Paced::default());
        let slow = coming(file()).then(|part| async {
            tokio::time::sleep(WITHIN * 3).await;
            part
        });
        let started = Instant::now();
        let store = bounded(inner.clone());
        ended(store.put_parts("file", slow.boxed())).await.unwrap();
        assert_eq!(started.elapsed(), WITHIN * 9);
        assert_eq!(*inner.kept.lock().unwrap(), file());

        // Nor is a failure of theirs taken for the store's.
        let lost = stream::iter([Ok(Bytes::from("one")), Err(whole("from"))]);
        let failed = store.put_parts("file", lost.boxed()).await.unwrap_err();
        assert!(matches!(failed, StorageError::Missing { .. }), "{failed}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_is_read_a_part_at_a_time_through_a_bounded_store_each_part_within_the_bound() {
        let paced = |silent| {
            Arc::new(Paced {
                each: EACH,
                silent,
                kept: Mutex::new(file()),
            })
        };
        let started = Instant::now();
        let store = bounded(paced(None));
        let read: Vec<Bytes> = ended(store.parts("file").try_collect()).await.unwrap();
        assert_eq!(read, file(), "as the store parts it, never asked for whole");
        assert_eq!(started.elapsed(), EACH * 4);

        let (started, store) = (Instant::now(), bounded(paced(Some(1))));
        let mut parts = store.parts("file");
        assert_eq!(parts.try_next().await.unwrap(), Some(Bytes::from("one")));
        let given_up = ended(parts.try_next()).await.unwrap_err();
        assert_eq!(given_up.to_string(), unanswered("file", PART).to_string());
        assert_eq!(started.elapsed(), EACH + PART);
        assert!(
            ended(parts.next()).await.is_none(),
            "and no more is asked for"
        );
    }

    /// How long one part of a file read through a store bounded by
    /// `WITHIN` may take: as the store client gives a range, asked for
    /// twice.
    const PART: Duration = Duration::from_secs(20);

    /// A file read through a bounded store, whole or a part at a time, is
    /// given each part as long as the store client gives a range, and so
    /// as long as all of them take: each part slower than one request may
    /// be, and the whole far slower, is waited for; one part that stalls is
    /// given up once it has taken as long as a range may.
    #[tokio::test(start_paused = true)]
    async fn a_file_read_through_a_bounded_store_is_given_each_part_as_long_as_a_range_may_take() {
        assert_eq!(Within::new(Arc::new(Paced::default()), WITHIN).part, PART);
        let slow = WITHIN + WITHIN / 2;
        let paced = |silent| {
            Arc::new(Paced {
                each: slow,
                silent,
                kept: Mutex::new(file()),
            })
        };
        let (started, store) = (Instant::now(), bounded(paced(None)));
        let read: Vec<Bytes> = ended(store.parts("file").try_collect()).await.unwrap();
        assert_eq!(read, file());
        assert_eq!(started.elapsed(), slow * 4);
        let (started, store) = (Instant::now(), bounded(paced(None)));
        let whole = ended(store.get("file")).await.unwrap();
        assert_eq!(whole, file().concat(), "the parts put together");
        assert_eq!(started.elapsed(), slow * 4);

        let (started, store) = (Instant::now(), bounded(paced(Some(2))));
        let given_up = ended(store.get("file")).await.unwrap_err();
        assert_eq!(given_up.to_string(), unanswered("file", PART).to_string());
        assert_eq!(started.elapsed(), slow * 2 + PART);
    }

    /// A backup's file of several parts, an index file as a restore reads
    /// it, read whole through its source over a bounded backup store: each
    /// part as long as a range may take, one slower than a request waited
    /// for, and one that stalls given up as a range is.
    #[tokio::test(start_paused = true)]
    async fn a_backups_file_read_whole_through_its_source_is_given_each_part_as_a_range() {
        let backup = |files: Vec<String>| Backup {
            version: vellev_storage::backups::RECORD_VERSION,
            id: Uuid::new_v4(),
            tenant: TenantId::new("acme").unwrap(),
            lineage: vellev_storage::coordinator::Lineage(Uuid::new_v4()),
            cluster: vellev_storage::coordinator::ClusterId(Uuid::new_v4()),
            taken_at: chrono::Utc::now(),
            partitions: vec![vellev_storage::backups::Taken {
                partition: vellev_core::Partition::DEFAULT,
                incarnation: vellev_storage::coordinator::Incarnation(1),
                position: LogPosition(1),
                head: None,
                files,
                left_out: Vec::new(),
            }],
            left_out: Vec::new(),
            partial: false,
            keys: Vec::new(),
            restore_window: None,
            request: None,
        };
        let index = "acme/0/index/00000000000000000001-x.index".to_string();
        let backup = backup(vec![index.clone()]);
        let slow = WITHIN + WITHIN / 2;
        for (silent, read) in [(None, true), (Some(2), false)] {
            let inner = Arc::new(Paced {
                each: slow,
                silent,
                kept: Mutex::new(file()),
            });
            let backups = Backups::new(Arc::new(bounded(inner)));
            let source = backups.source(&backup).unwrap();
            let started = Instant::now();
            let got = ended(source.get(&index)).await;
            match read {
                true => {
                    assert_eq!(got.unwrap(), file().concat());
                    assert_eq!(started.elapsed(), slow * 4);
                }
                false => {
                    let given_up = got.unwrap_err();
                    assert!(
                        given_up.to_string().contains("no answer within 20s"),
                        "{given_up}"
                    );
                    assert_eq!(started.elapsed(), slow * 2 + PART);
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_put_a_part_at_a_time_under_a_claim_is_put_and_no_delete_noted() {
        let inner = Arc::new(Paced::default());
        let deleting = Deleting {
            inner: inner.clone(),
            sent: Arc::default(),
        };
        deleting.put_parts("file", coming(file())).await.unwrap();
        assert_eq!(*inner.kept.lock().unwrap(), file());
        assert!(!deleting.sent.load(Ordering::SeqCst));
    }

    /// A clock that stands still: a claim is never past its deadline. A test
    /// must not advance virtual time past a hold's third with the claim
    /// alive: its renewal would wake, find the clock unmoved and sleep again.
    #[derive(Debug)]
    struct Still;

    impl ClaimClock for Still {
        fn now(&self) -> Duration {
            Duration::ZERO
        }
    }

    /// A clock standing still that, read once the claim has been found
    /// lost, first moves the deadline on again: as a renewal answered
    /// before that does when it is applied after.
    #[derive(Debug, Default)]
    struct Late {
        deadline: std::sync::OnceLock<Arc<watch::Sender<Duration>>>,
    }

    impl ClaimClock for Late {
        fn now(&self) -> Duration {
            let found_lost = self.deadline.get().filter(|held| held.borrow().is_zero());
            if let Some(deadline) = found_lost {
                extended(deadline, Duration::from_secs(40));
            }
            Duration::ZERO
        }
    }

    /// DW-1244: the coordinator's no to a confirmation stays a no, though a
    /// renewal from before it moves the deadline on as it is being read.
    /// The coordinator here has given the claim to no one.
    #[tokio::test]
    async fn a_claim_the_coordinator_will_not_confirm_is_not_confirmed_by_a_late_renewal() {
        let (mut claim, _releasing) = claim_to(Right::BackUp);
        let late = Arc::new(Late::default());
        late.deadline.set(claim.deadline.clone()).unwrap();
        claim.of.clock = late;
        assert!(!claim.confirmed().await.unwrap(), "a no came back as a yes");
    }

    /// DW-1244: nor does such a renewal make a yes of the no asked for
    /// before files are deleted.
    #[tokio::test]
    async fn a_claim_the_coordinator_says_is_gone_is_not_held_by_a_late_renewal() {
        let (mut claim, _releasing) = claim_to(Right::BackUp);
        let late = Arc::new(Late::default());
        late.deadline.set(claim.deadline.clone()).unwrap();
        claim.of.clock = late;
        assert!(!claim.held().await.unwrap(), "a no came back as a yes");
    }

    /// A claim to `right` on a tenant, taken as if at time zero, and the
    /// tasks that let go claims dropped unreleased, which a claim let go
    /// on its drop adds one to and one left to run out adds none.
    fn claim_to(right: Right) -> (Claim, Releasing) {
        let releasing = Releasing::default();
        let claimed = Claimed {
            right,
            coordinator: Arc::new(vellev_storage::coordinator::MemoryCoordinator::new(
                Arc::new(vellev_storage::coordinator::SystemClock),
            )),
            clock: Arc::new(Still),
            tenant: TenantId::new("acme").unwrap(),
            id: Uuid::new_v4(),
            hold: Duration::from_secs(60),
            within: WITHIN,
            deleted: Arc::default(),
            unanswered: Arc::default(),
            releasing: releasing.clone(),
        };
        (claimed.renewed(Duration::ZERO), releasing)
    }

    fn released(releasing: &Releasing) -> usize {
        releasing.lock().unwrap().len()
    }

    /// Pins what purge does with its claim, which a change to the claims
    /// (DW-668 retention) must leave as it is: a purge that sent a delete
    /// and was dropped leaves its claim to run out, for the delete may yet
    /// land (see `Claim::left_to_run_out`).
    #[tokio::test]
    async fn a_claim_to_purge_dropped_after_a_delete_was_sent_is_left_to_run_out() {
        let (claim, releasing) = claim_to(Right::Purge);
        let store = claim.deleting_through(in_memory());
        store.delete("a-file").await.unwrap();
        drop(claim);
        assert_eq!(released(&releasing), 0, "let go with a delete sent");
    }

    #[tokio::test]
    async fn a_claim_to_purge_dropped_before_any_delete_was_sent_is_let_go() {
        let (claim, releasing) = claim_to(Right::Purge);
        let _store = claim.deleting_through(in_memory());
        drop(claim);
        assert_eq!(released(&releasing), 1, "left to run out with no delete");
    }

    /// A claim to purge answers only for the deletes sent through
    /// `deleting_through`: one noted unanswered by the other wrapper changes
    /// nothing for it.
    #[tokio::test]
    async fn a_claim_to_purge_ignores_a_delete_noted_unanswered_by_the_other_wrapper() {
        let (claim, releasing) = claim_to(Right::Purge);
        let store = claim.pruning_through(Arc::new(Paced::default()));
        store.delete("a-file").await.unwrap_err();
        drop(claim);
        assert_eq!(released(&releasing), 1, "left to run out");
    }

    /// A claim to back up is let go on its drop whatever was deleted through
    /// `deleting_through`, today: only purge's is left to run out by it.
    #[tokio::test]
    async fn a_claim_to_back_up_dropped_after_a_delete_was_sent_is_let_go() {
        let (claim, releasing) = claim_to(Right::BackUp);
        let store = claim.deleting_through(in_memory());
        store.delete("a-file").await.unwrap();
        drop(claim);
        assert_eq!(released(&releasing), 1, "left to run out");
    }

    /// A store whose deletes are never answered.
    #[derive(Debug)]
    struct Hangs;

    #[async_trait::async_trait]
    impl Blobs for Hangs {
        async fn put(&self, key: &str, _bytes: Bytes) -> vellev_storage::Result<()> {
            Err(whole(key))
        }
        async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
            Err(whole(key))
        }
        async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
            Err(whole(prefix))
        }
        async fn delete(&self, _key: &str) -> vellev_storage::Result<()> {
            std::future::pending().await
        }
    }

    /// Clearing old log deletes under a claim to back up, one at a time. A
    /// delete that was answered as done leaves nothing on its way, so the
    /// claim is let go at once.
    #[tokio::test]
    async fn a_claim_to_back_up_dropped_after_its_deletes_were_answered_is_let_go() {
        let (claim, releasing) = claim_to(Right::BackUp);
        let store = claim.pruning_through(in_memory());
        store.delete("a-file").await.unwrap();
        store.delete("another").await.unwrap();
        drop(claim);
        assert_eq!(released(&releasing), 1, "left to run out");
    }

    /// One answered with an error, or given up, may yet land: the claim is
    /// left to run out, as a claim to purge is, so that no other node
    /// claims the tenant under a delete still to land.
    #[tokio::test]
    async fn a_claim_to_back_up_dropped_after_a_delete_failed_is_left_to_run_out() {
        let (claim, releasing) = claim_to(Right::BackUp);
        let store = claim.pruning_through(Arc::new(Paced::default()));
        store.delete("a-file").await.unwrap_err();
        drop(claim);
        assert_eq!(released(&releasing), 0, "let go with a delete in doubt");
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_to_back_up_dropped_after_a_delete_was_cut_short_is_left_to_run_out() {
        let (claim, releasing) = claim_to(Right::BackUp);
        let store = claim.pruning_through(Arc::new(Hangs));
        tokio::time::timeout(Duration::from_secs(5), store.delete("a-file"))
            .await
            .unwrap_err();
        drop(claim);
        assert_eq!(released(&releasing), 0, "let go with a delete in doubt");
    }

    /// A claim to back up taken on a coordinator, and a second node's way
    /// of asking that coordinator for the same tenant: what is given to it
    /// is told by the coordinator, not by anything this node counts. The
    /// coordinator runs on a clock that moves only when told to.
    async fn taken_by_a_node() -> (
        Claim,
        impl Fn(Option<Duration>) -> BoxClaim,
        Arc<ManualClock>,
    ) {
        let clock = Arc::new(ManualClock::starting_at(chrono::Utc::now()));
        let coordinator = Arc::new(MemoryCoordinator::new(clock.clone()));
        let acme = TenantId::new("acme").unwrap();
        coordinator.register(&crate::key(&acme)).await.unwrap();
        let id = Uuid::new_v4();
        let held = coordinator
            .claim_backup(&acme, id, None, Duration::from_secs(60))
            .await
            .unwrap();
        assert!(held, "the first node was not given the claim");
        let claimed = Claimed {
            right: Right::BackUp,
            coordinator: coordinator.clone(),
            clock: Arc::new(Still),
            tenant: acme.clone(),
            id,
            hold: Duration::from_secs(60),
            within: WITHIN,
            deleted: Arc::default(),
            unanswered: Arc::default(),
            releasing: Releasing::default(),
        };
        let second = move |due: Option<Duration>| -> BoxClaim {
            let (coordinator, acme) = (coordinator.clone(), acme.clone());
            Box::pin(async move {
                coordinator
                    .claim_backup(&acme, Uuid::new_v4(), due, Duration::from_secs(60))
                    .await
                    .unwrap()
            })
        };
        (claimed.renewed(Duration::ZERO), second, clock)
    }

    type BoxClaim = std::pin::Pin<Box<dyn Future<Output = bool> + Send>>;

    /// Clearing old log must not let another node take the tenant while a
    /// delete sent under the claim may still land: that is what makes a
    /// late delete safe. After a delete cut short, `let_go` leaves the
    /// claim to run out, and the coordinator refuses a second node until
    /// the hold has passed.
    #[tokio::test(start_paused = true)]
    async fn after_a_delete_cut_short_and_let_go_a_second_node_is_refused_until_the_hold_passes() {
        let (claim, second, clock) = taken_by_a_node().await;
        let store = claim.pruning_through(Arc::new(Hangs));
        tokio::time::timeout(Duration::from_secs(5), store.delete("a-file"))
            .await
            .unwrap_err();
        assert!(!claim.let_go(true).await, "let_go says it released");
        assert!(!second(None).await, "given to a second node at once");
        clock.advance(Duration::from_secs(59));
        assert!(
            !second(None).await,
            "given to a second node within the hold"
        );
        clock.advance(Duration::from_secs(2));
        assert!(second(None).await, "never given, the hold has passed");
    }

    #[tokio::test]
    async fn after_a_delete_failed_and_let_go_a_second_node_is_refused_until_the_hold_passes() {
        let (claim, second, clock) = taken_by_a_node().await;
        let store = claim.pruning_through(Arc::new(Paced::default()));
        store.delete("a-file").await.unwrap_err();
        assert!(!claim.let_go(false).await, "let_go says it released");
        assert!(!second(None).await, "given to a second node at once");
        clock.advance(Duration::from_secs(59));
        assert!(
            !second(None).await,
            "given to a second node within the hold"
        );
        clock.advance(Duration::from_secs(2));
        assert!(second(None).await, "never given, the hold has passed");
    }

    /// With every delete answered as done, or none sent, the claim is
    /// released and a second node is given it at once.
    #[tokio::test]
    async fn after_answered_deletes_and_let_go_a_second_node_is_given_the_claim_at_once() {
        let (claim, second, _) = taken_by_a_node().await;
        let store = claim.pruning_through(in_memory());
        store.delete("a-file").await.unwrap();
        store.delete("another").await.unwrap();
        assert!(claim.let_go(false).await, "left to run out");
        assert!(
            second(None).await,
            "refused after every delete was answered"
        );
        let (claim, second, _) = taken_by_a_node().await;
        assert!(claim.let_go(false).await, "left to run out with no delete");
        assert!(second(None).await, "refused with no delete sent");
    }
    /// A claim to purge let go once its deletes were answered is released
    /// at once: the coordinator gives the purge to a second node without
    /// waiting out the hold. (A claim to purge with a delete in doubt is
    /// left to run out by `Drop`, pinned above.)
    #[tokio::test]
    async fn after_a_purge_whose_deletes_were_answered_and_let_go_a_second_node_is_given_it_at_once(
    ) {
        let clock = Arc::new(ManualClock::starting_at(chrono::Utc::now()));
        let coordinator = Arc::new(MemoryCoordinator::new(clock.clone()));
        let acme = TenantId::new("acme").unwrap();
        coordinator.register(&crate::key(&acme)).await.unwrap();
        assert!(coordinator.remove(&crate::key(&acme)).await.unwrap());
        let hold = Duration::from_secs(60);
        let purge = coordinator
            .claim_purge(&acme, Duration::ZERO, hold)
            .await
            .unwrap()
            .expect("the first node was not given the purge");
        let claimed = Claimed {
            right: Right::Purge,
            coordinator: coordinator.clone(),
            clock: Arc::new(Still),
            tenant: acme.clone(),
            id: purge.id,
            hold,
            within: WITHIN,
            deleted: Arc::default(),
            unanswered: Arc::default(),
            releasing: Releasing::default(),
        };
        let claim = claimed.renewed(Duration::ZERO);
        let store = claim.deleting_through(in_memory());
        store.delete("a-file").await.unwrap();
        assert!(claim.let_go(false).await, "left to run out");
        assert!(
            coordinator
                .claim_purge(&acme, Duration::ZERO, hold)
                .await
                .unwrap()
                .is_some(),
            "refused to a second node after the purge was let go"
        );
    }

    /// A backup made (`let_go(true)`) under a claim with a delete in doubt
    /// is not noted as done: the claim is left to run out and no release
    /// carries `made`, so the tenant is due again, as one never backed up.
    /// The backup itself is not touched: its record and files are in the
    /// backup store, which prunes by what the records list, not by when the
    /// coordinator was told a backup was made.
    #[tokio::test]
    async fn a_backup_made_under_a_claim_with_a_delete_in_doubt_is_not_noted_done() {
        let (claim, second, clock) = taken_by_a_node().await;
        let store = claim.pruning_through(Arc::new(Paced::default()));
        store.delete("a-file").await.unwrap_err();
        assert!(!claim.let_go(true).await, "released with a delete in doubt");
        clock.advance(Duration::from_secs(61));
        assert!(
            second(Some(HOUR)).await,
            "noted as backed up, so not due again"
        );
    }

    /// The other way: a backup made under a claim whose deletes were all
    /// answered is noted done, so the tenant is not due for an hour.
    #[tokio::test]
    async fn a_backup_made_under_a_claim_whose_deletes_were_answered_is_noted_done() {
        let (claim, second, _) = taken_by_a_node().await;
        let store = claim.pruning_through(in_memory());
        store.delete("a-file").await.unwrap();
        assert!(
            claim.let_go(true).await,
            "not released with every delete answered"
        );
        assert!(
            !second(Some(HOUR)).await,
            "not noted as backed up, so due at once"
        );
        assert!(
            second(None).await,
            "the claim was released but still refused"
        );
    }

    /// A failed delete is told by its answer, whatever came before: a later
    /// delete answered as done does not clear one that was not.
    #[tokio::test]
    async fn a_delete_answered_after_one_that_failed_does_not_clear_it() {
        let (claim, releasing) = claim_to(Right::BackUp);
        let failing = claim.pruning_through(Arc::new(Paced::default()));
        let working = claim.pruning_through(in_memory());
        failing.delete("a-file").await.unwrap_err();
        working.delete("another").await.unwrap();
        drop(claim);
        assert_eq!(released(&releasing), 0, "the failed delete was forgotten");
    }

    /// A right that ran out under a store's work is told as the claim
    /// lost, whatever work it was; anything else as it was.
    #[test]
    fn a_right_run_out_under_a_stores_work_is_told_as_the_claim_lost() {
        let acme = TenantId::new("acme").unwrap();
        let lost = claimed(StorageError::Unheld(acme.clone()));
        assert!(
            matches!(&lost, NodeError::ClaimLost(tenant) if *tenant == acme),
            "{lost}"
        );
        let other = claimed(StorageError::Closed);
        assert!(
            matches!(other, NodeError::Storage(StorageError::Closed)),
            "{other}"
        );
    }
}

/// What a restore from another store tells beyond the restore.
#[derive(Debug, Clone, Copy, Default)]
struct Told {
    newest_shipped: Option<LogPosition>,
    lost: Option<(LogPosition, LogPosition)>,
    without_opening: Option<WithoutOpening>,
}

/// What came of restoring a tenant without opening it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WithoutOpening {
    /// The positions it set aside, first to last, if any.
    pub set_aside: Option<(LogPosition, LogPosition)>,
    /// How many commits could not be read. The collection ids and answered
    /// requests they recorded were not kept.
    pub unread: usize,
    /// Set where no checkpoint was reached: no collection id left out,
    /// request answered or checkpoint from before what was read is kept.
    pub checkpoint_unreached: bool,
}

/// What to tell of a restore of `opened` that skipped the replay, if
/// `replay` says it did.
fn without_opening(opened: &Tenant, replay: Replay, set_aside: SetAside) -> Option<WithoutOpening> {
    matches!(replay, Replay::Skipped { .. }).then(|| WithoutOpening {
        set_aside,
        unread: opened.work.writer.unread(),
        checkpoint_unreached: opened.work.writer.checkpoint_unreached(),
    })
}

/// Say what a restore of `tenant` set aside, if it did.
fn warn_set_aside(tenant: &TenantId, set_aside: SetAside) {
    if let Some((first, last)) = set_aside {
        tracing::warn!(%tenant, first = first.0, last = last.0, "a restore set aside what was committed");
    }
}

/// What `backup` holds of its tenant.
fn taken(backup: &Backup) -> Result<&Taken> {
    let (tenant, id) = (&backup.tenant, backup.id);
    let taken = backup
        .partitions
        .iter()
        .find(|taken| taken.key(tenant) == key(tenant));
    Ok(taken.ok_or_else(|| StorageError::Corrupt {
        key: id.to_string(),
        reason: format!("backup {id} holds nothing of tenant {tenant}"),
    })?)
}

/// What was shipped of `owner`'s tenant in `incarnation`.
fn timeline(owner: &Owner, incarnation: Incarnation) -> Timeline {
    Timeline {
        tenant: owner.tenant.clone(),
        lineage: owner.lineage,
        cluster: owner.cluster,
        incarnation,
        partition: vellev_core::Partition::DEFAULT,
    }
}

/// A restore from shipped history made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShippedRestored {
    pub restored: vellev_storage::coordinator::Restored,
    /// The newest position shipped, which is above what was restored where
    /// the history above it is broken or was not asked for: what a restore
    /// to the latest point did not reach. None when the request was
    /// answered from its record.
    pub newest_shipped: Option<LogPosition>,
    /// Where the partition's files were lost, the positions committed
    /// after the newest shipped, first to last, which the restore does not
    /// have and nothing can bring back: their files are gone and none was
    /// shipped. None where the files were not lost, and when the request
    /// was answered from its record.
    pub lost: Option<(LogPosition, LogPosition)>,
    /// Where it was made without opening the tenant. Not said when the
    /// request was answered from its record.
    pub without_opening: Option<WithoutOpening>,
}
