//! The node's half of continuous backup (DW-668): it runs a shipper for the
//! partitions it serves, so that each commit reaches the backup store within
//! seconds, and says how far behind it is.
//!
//! Off unless [`crate::Settings::shipping`] is set, and then only where
//! every node registered speaks protocol 4 or later, whose releases keep
//! what is yet to be shipped from being forgotten or cleaned. Shipping never
//! delays or fails a write: it reads what has been committed, from the rows
//! of the commits and the primary store, and a failure of the backup store
//! is the sweep's, logged and counted, not the writer's. Nothing here
//! takes a lease or a claim: shippers of one partition on several nodes
//! ship the same bytes and are fenced by the coordinator
//! (see `vellev_storage::shipper`), so a node ships what it serves to avoid
//! doing the same work twice, not to be safe.
//!
//! Two sweeps, apart:
//! - **Shipping**, often: the partitions whose run has commits to ship
//!   (`Coordinator::unshipped`), each shipped a few batches, and how long
//!   the oldest commit not yet shipped has waited.
//! - **Beginning**, seldom: every partition, to begin the shipping of one
//!   without a base (flushing a tenant this node holds if it needs one),
//!   and to count the runs that have stalled, which the first never sees.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::SubsecRound;
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use vellev_core::{RequestId, TenantId};
use vellev_storage::blobs::Blobs;
use vellev_storage::breaks::{self, Break};
use vellev_storage::coordinator::{Incarnation, LogPosition, PartitionKey, Restore};
use vellev_storage::link::Timeline;
use vellev_storage::shipper::{Batch, Begin, Idle, Shipper};
use vellev_storage::StorageError;

use crate::backing::Within;
use crate::{Inner, Lost, Node, NodeError, Result, Tenant, PROTOCOL};

/// How many commits a shipper ships in a batch.
const BATCH: usize = 100;
/// How many batches one partition is shipped in a sweep, so that one tenant
/// that writes faster than it ships does not keep the others waiting.
const BATCHES: usize = 10;
/// How long a flush to begin shipping may take before the sweep goes on.
const FLUSH_WITHIN: Duration = Duration::from_secs(60);
/// How many partitions a sweep reads at a time.
const PAGE: usize = 256;

/// What shipping is doing, as of the node's last sweeps.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ShippingReport {
    /// How long the commit that has waited longest to be shipped, of the
    /// partitions this node ships, had waited when last looked at, by this
    /// node's clock against the database's time of the commit; none before
    /// the first sweep, zero if nothing waited.
    pub lag: Option<Duration>,
    /// How many partitions had commits waiting.
    pub behind: u64,
    /// How many were to begin shipping and waited for their tenant to be
    /// flushed, which only the node that holds it does.
    pub waiting_for_flush: u64,
    /// How many runs were stalled, until an operator looks: of every
    /// partition, as of the last beginning sweep.
    pub stalled: u64,
    /// How many runs this node has stopped shipping for reasons of its own
    /// node's (its store, how it is set up), as of the last sweep.
    pub stopped: u64,
    /// How long the commit that has waited longest, of the runs stalled as of
    /// the last beginning sweep, had waited then: they are not shipped, so
    /// their commits only wait.
    pub stalled_lag: Duration,
    /// How many batches failed, since the node started.
    pub failed: u64,
}

/// What shipping a tenant's partition is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShippingState {
    /// This node does not ship: shipping is not on, or it has no backup
    /// store.
    Off,
    /// Shipping is on but paused while a node of a release that does not
    /// read what is shipped is registered; what was shipped stays.
    Paused,
    /// Committed, and the run of shipping is yet to begin: it begins at a
    /// checkpoint, and waits for the tenant to be flushed if it has none.
    Bootstrapping,
    /// Shipped, or nothing waits, or what waits has waited for fewer than
    /// three sweeps.
    Ok,
    /// A commit has waited three sweeps or more to be shipped.
    Behind,
    /// The run stopped, and shows why, until an operator looks: it never
    /// skips a commit.
    Stalled,
}

/// What shipping a tenant's partition is doing, from the coordinator, so
/// that it is the same wherever it is asked and whether or not a node
/// holds the tenant (DW-668).
#[derive(Debug, Clone, PartialEq)]
pub struct ShippingStatus {
    pub state: ShippingState,
    /// The position committed; none before the first commit.
    pub committed: Option<LogPosition>,
    /// The position the run has shipped up to, none if it has shipped none.
    pub shipped: Option<LogPosition>,
    /// When the shipped commit was made, by the database's clock.
    pub shipped_at: Option<chrono::DateTime<chrono::Utc>>,
    /// How long the first commit not yet shipped has waited, by this
    /// node's clock against the database's time of the commit; zero if
    /// none waits; none while no run has begun.
    pub lag: Option<Duration>,
    /// Why the run stopped, if it has.
    pub stalled: Option<String>,
    /// The position the run begins at: nothing before it is in this run,
    /// though an earlier run of the incarnation may be restorable.
    pub begins: Option<LogPosition>,
}

/// A run of shipping started again: see [`Node::restart_shipping`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Restarted {
    /// The last position the database's history and what was shipped share;
    /// 0 where they share none.
    pub shared: LogPosition,
    /// The position the run is based at now: what lies between the two is
    /// restored from nothing shipped.
    pub base: LogPosition,
}

/// What a request to start a run again records its commit as asking.
fn restart_digest() -> [u8; 32] {
    Sha256::digest(b"shipping-restart").into()
}

/// What a node keeps for shipping.
#[derive(Debug, Default)]
pub(crate) struct Shipping {
    shippers: Mutex<HashMap<PartitionKey, (Incarnation, Shipper)>>,
    report: Mutex<ShippingReport>,
    task: Mutex<Option<JoinHandle<()>>>,
    /// A run is started again by one asking at a time; one tenant's does
    /// not hold up another's.
    restarting: Mutex<HashMap<PartitionKey, Arc<tokio::sync::Mutex<()>>>>,
}

impl Node {
    /// What shipping is doing.
    pub fn shipping_report(&self) -> ShippingReport {
        self.0
            .shipping
            .report
            .lock()
            .expect("shipping report")
            .clone()
    }

    /// What shipping `tenant` is doing: see [`ShippingStatus`]. Read from
    /// the coordinator, and opens nothing. `Behind` is a commit that has
    /// waited three of this node's sweeps ([`Settings::ship_every`]).
    ///
    /// [`Settings::ship_every`]: crate::Settings::ship_every
    pub async fn shipping_status(&self, tenant: &TenantId) -> Result<ShippingStatus> {
        self.0.served(tenant)?;
        if self.0.coordinator.identity(tenant).await?.is_none() {
            return Err(crate::NodeError::UnknownTenant(tenant.clone()));
        }
        self.0.shipping_status(&crate::key(tenant)).await
    }

    /// Start `tenant`'s run of shipping again after the coordinator's
    /// database was restored to an earlier time and left it stalled
    /// (DW-1139). Nothing shipped is deleted or changed: the partition is
    /// given a checkpoint past every link there is, where the histories
    /// parted is put beside the links ([`vellev_storage::breaks`]), and the
    /// run is based at the checkpoint. The checkpoint is counted as a
    /// restore, so collections' identities change.
    ///
    /// Made by the node that holds the tenant's writer. A step that failed
    /// is finished by asking again with the same `request`.
    pub async fn restart_shipping(
        &self,
        tenant: &TenantId,
        request: RequestId,
    ) -> Result<Restarted> {
        if !self.0.may_ship().await? {
            return Err(NodeError::NotRestartable(
                "this node does not ship, or a node of an older release is registered".into(),
            ));
        }
        self.no_older_node_runs().await?;
        let opened = self.tenant(tenant).await?;
        let (node, held) = (self.clone(), opened.clone());
        // On a task of its own, which goes on whoever stops waiting, until
        // this node's hold on the tenant is lost.
        let task = tokio::spawn(async move {
            let made = node.0.restarted(&held, request).await;
            if held.work.writer.is_closed() {
                held.work.hold.lose(Lost::Lease);
            }
            made
        });
        opened.work.hold.stops(task.abort_handle());
        match task.await {
            Ok(made) => made,
            Err(stopped) if stopped.is_cancelled() => Err(NodeError::Lost(tenant.clone())),
            Err(stopped) => Err(StorageError::Background(stopped.to_string()).into()),
        }
    }

    /// One sweep of the runs with commits to ship. Does nothing unless
    /// shipping is on and may be.
    pub async fn ship_due(&self) -> Result<()> {
        self.0.ship_due().await
    }

    /// One sweep over every partition, beginning the shipping of those that
    /// have not, and counting those that have stalled.
    pub async fn begin_shipping(&self) -> Result<()> {
        self.0.begin_shipping().await
    }

    /// Ship for as long as the node runs. Does nothing unless shipping is
    /// on, and there is a backup store.
    pub fn shipping_up(&self) {
        let settings = &self.0.settings;
        if !settings.shipping || settings.backups.is_none() {
            return;
        }
        let mut task = self.0.shipping.task.lock().expect("shipping task");
        if task.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let inner = Arc::downgrade(&self.0);
        let (every, begin_every) = (settings.ship_every, settings.ship_begin_every);
        *task = Some(tokio::spawn(async move {
            let mut begun: Option<tokio::time::Instant> = None;
            loop {
                let Some(node) = inner.upgrade() else { return };
                if node.opened().stopped {
                    return;
                }
                if begun.is_none_or(|at| at.elapsed() >= begin_every) {
                    if let Err(error) = node.begin_shipping().await {
                        tracing::warn!(%error, "could not begin shipping");
                    }
                    begun = Some(tokio::time::Instant::now());
                }
                if let Err(error) = node.ship_due().await {
                    tracing::warn!(%error, "could not ship");
                }
                drop(node);
                tokio::time::sleep(every).await;
            }
        }));
    }
}

impl Inner {
    /// Whether shipping is on and every node registered may be shipped
    /// beside.
    async fn may_ship(&self) -> Result<bool> {
        if !self.settings.shipping || self.settings.backups.is_none() {
            return Ok(false);
        }
        let oldest = self.coordinator.oldest().await?;
        match oldest {
            Some(oldest) if oldest.protocol < PROTOCOL => {
                tracing::warn!(
                    protocol = oldest.protocol,
                    "not shipping while a node of a release before protocol {PROTOCOL} is registered"
                );
                Ok(false)
            }
            _ => Ok(true),
        }
    }

    /// The shipper of `key`, of its incarnation, kept between sweeps.
    async fn shipper(&self, key: &PartitionKey, incarnation: Incarnation) -> Result<Shipper> {
        if let Some((kept, shipper)) = self.shipping.shippers.lock().expect("shippers").get(key) {
            if *kept == incarnation {
                return Ok(shipper.clone());
            }
        }
        let Some(identity) = self.coordinator.identity(&key.tenant).await? else {
            return Err(crate::NodeError::UnknownTenant(key.tenant.clone()));
        };
        let cluster = self.coordinator.cluster().await?;
        let backup = self.shipped_to()?;
        let shipper = Shipper::new(
            self.blobs.clone(),
            backup,
            self.coordinator.clone(),
            key.clone(),
            identity.lineage,
            cluster,
        );
        self.shipping
            .shippers
            .lock()
            .expect("shippers")
            .insert(key.clone(), (incarnation, shipper.clone()));
        Ok(shipper)
    }

    /// The backup store, as shipping asks it.
    fn shipped_to(&self) -> Result<Arc<dyn Blobs>> {
        let backups = self.settings.backups.clone();
        Ok(Arc::new(Within::new(
            backups.ok_or(NodeError::NoBackups)?,
            self.settings.request_bounds.store,
        )))
    }

    /// The work of [`Node::restart_shipping`], on the tenant `opened`.
    async fn restarted(&self, opened: &Tenant, request: RequestId) -> Result<Restarted> {
        let tenant = opened.id();
        let key = crate::key(tenant);
        let one = self
            .shipping
            .restarting
            .lock()
            .expect("restarting")
            .entry(key.clone())
            .or_default()
            .clone();
        let _one = one.lock().await;
        let refused = |why: String| NodeError::NotRestartable(why);
        let incarnation = opened.work.writer.partition().incarnation();
        let shipper = self.shipper(&key, incarnation).await?;
        let timeline = shipper.timeline(incarnation);
        let store = self.shipped_to()?;
        let shipping = self.coordinator.shipping(&key).await?;
        let Some(current) = shipping
            .base
            .filter(|_| shipping.incarnation == incarnation)
        else {
            return Err(refused("no run of shipping has begun".into()));
        };
        let recorded = self.coordinator.restored(&key, request).await?;
        if recorded
            .as_ref()
            .is_some_and(|done| done.restore.asked != restart_digest())
        {
            return Err(NodeError::Reused {
                tenant: tenant.clone(),
                request,
            });
        }
        let made = breaks::read(&store, &timeline).await?;
        // Asked again with the run sound and at or past the commit this
        // request made: answered with where the run is based now, and the
        // break there, which may be a later step's. A stalled run is for a
        // new step, whatever was made before.
        if let Some(done) = &recorded {
            if shipping.stalled.is_none() && current.position >= done.position {
                if let Some(found) = made.iter().find(|found| found.before == current.position) {
                    return Ok(Restarted {
                        shared: found.after,
                        base: found.before,
                    });
                }
            }
        }
        let Some(why) = shipping.stalled else {
            return Err(refused("the run is not stalled".into()));
        };
        // The commit this request made, where no run was based at it, is
        // taken up again only while nothing has come past it: not the run's
        // base, nor a link, nor another step's break. The database may since
        // have been restored to an earlier time, and basing the run there
        // would ship into what is there already.
        let cut = match recorded.map(|done| done.position) {
            Some(at) if at > current.position && made.iter().all(|found| found.before <= at) => {
                let newest = shipper.newest_linked(incarnation).await?;
                newest.is_none_or(|newest| newest < at).then_some(at)
            }
            _ => None,
        };
        // With its break put, it is finished from the two, not from where
        // the histories parted: that may no longer be told, rows forgotten
        // since.
        if let Some(step) = cut.and_then(|at| made.iter().find(|found| found.before == at)) {
            // Not based there, its checkpoint gone: a step made afresh.
            if self
                .based_past(&shipper, incarnation, &store, &timeline, *step)
                .await?
            {
                return Ok(Restarted {
                    shared: step.after,
                    base: step.before,
                });
            }
        }
        let Some(committed) = self.coordinator.committed(&key).await? else {
            return Err(NodeError::UnknownTenant(tenant.clone()));
        };
        let parting = shipper
            .parting(incarnation, committed.log_position, shipping.shipped, &why)
            .await?
            .map_err(refused)?;
        // With its break not put, from where they parted.
        if let Some(before) = cut.filter(|at| made.iter().all(|found| found.before != *at)) {
            let step = Break {
                after: parting.shared,
                before,
            };
            // Not based there, its checkpoint gone: a step made afresh.
            if self
                .based_past(&shipper, incarnation, &store, &timeline, step)
                .await?
            {
                return Ok(Restarted {
                    shared: step.after,
                    base: step.before,
                });
            }
        }
        // Past every position anything has been shipped or said of: a
        // break whose link is not shipped yet among them.
        let floor = made
            .last()
            .map_or(LogPosition(0), |found| found.before)
            .max(parting.newest)
            .max(committed.log_position);
        let restore = Restore {
            request,
            asked: restart_digest(),
            from: committed.log_position,
            from_at: self.settings.clock.now().trunc_subsecs(6),
        };
        let before = opened
            .work
            .writer
            .checkpoint_past(floor, restore)
            .await
            .map_err(|error| opened.work.told(error))?;
        let step = Break {
            after: parting.shared,
            before,
        };
        if !self
            .based_past(&shipper, incarnation, &store, &timeline, step)
            .await?
        {
            return Err(refused(format!(
                "the run was not based at position {}; ask again",
                before.0
            )));
        }
        tracing::warn!(
            partition = %key,
            shared = step.after.0,
            base = step.before.0,
            "shipping starts again after the database was restored; the positions between are restored from nothing shipped"
        );
        Ok(Restarted {
            shared: step.after,
            base: step.before,
        })
    }

    /// Put `step`'s break, then base the run at its checkpoint: in that
    /// order, so that no link is made past a break not said. Whether the run
    /// is based there now; based past it, the step is refused, as the answer
    /// would name a base the run is not at.
    async fn based_past(
        &self,
        shipper: &Shipper,
        incarnation: Incarnation,
        store: &Arc<dyn Blobs>,
        timeline: &Timeline,
        step: Break,
    ) -> Result<bool> {
        breaks::put(store, timeline, step).await?;
        match shipper.rebase(incarnation, step.before).await? {
            Begin::Based(base) | Begin::Already(base) if base.position > step.before => {
                Err(NodeError::NotRestartable(format!(
                    "the run was not based at position {}; ask again",
                    step.before.0
                )))
            }
            Begin::Based(base) | Begin::Already(base) => Ok(base.position == step.before),
            Begin::Idle(_) | Begin::NeedsFlush => Ok(false),
        }
    }

    /// Start the run of shipping `key` over at `checkpoint`, the one a
    /// restore made, after the partition was put back from the shipped log
    /// or a backup where its primary files were lost (DW-668): the commits
    /// between what was shipped and that checkpoint are lost with the
    /// store, and no run can ship them. The base is that checkpoint, not a
    /// newer one.
    ///
    /// With `only_if_stalled`, as for a restore asked again, it does so
    /// only for a run stopped because a head of a position below
    /// `checkpoint` is not in the primary store, which is what a lost
    /// commit's file does: a run stopped for any other reason is left as
    /// it is, to be seen. Nothing is done where shipping is off, or for a
    /// partition not shipped. Returns whether the run was based again.
    pub(crate) async fn rebase_shipping(
        &self,
        key: &PartitionKey,
        checkpoint: LogPosition,
        only_if_stalled: bool,
    ) -> Result<bool> {
        if self.settings.backups.is_none() || !self.settings.shipping {
            return Ok(false);
        }
        let Some(committed) = self.coordinator.committed(key).await? else {
            return Ok(false);
        };
        let shipping = self.coordinator.shipping(key).await?;
        if shipping.base.is_none() {
            return Ok(false);
        }
        let shipper = self.shipper(key, committed.incarnation).await?;
        if only_if_stalled {
            let lost_below = shipping
                .stalled
                .as_deref()
                .and_then(|why| shipper.missing_head_in(why))
                .is_some_and(|missing| missing < checkpoint);
            if !lost_below {
                return Ok(false);
            }
        }
        let based = matches!(
            shipper.rebase(committed.incarnation, checkpoint).await?,
            Begin::Based(_)
        );
        if based {
            tracing::warn!(
                partition = %key,
                checkpoint = checkpoint.0,
                "shipping starts over at the restore's checkpoint; the commits between what was shipped and it are lost"
            );
        }
        Ok(based)
    }

    async fn ship_due(&self) -> Result<()> {
        if !self.may_ship().await? {
            // Paused: the lag it last had is not what it is now.
            self.shipping.report.lock().expect("shipping report").lag = None;
            return Ok(());
        }
        let result = self.ship_sweep().await;
        if result.is_err() {
            self.shipping.report.lock().expect("shipping report").lag = None;
        }
        result
    }

    async fn ship_sweep(&self) -> Result<()> {
        let (mut lag, mut behind, mut stopped) = (Duration::ZERO, 0u64, 0u64);
        let mut unknown = false;
        let mut after: Option<PartitionKey> = None;
        loop {
            let page = self.coordinator.unshipped(after.as_ref(), PAGE).await?;
            for run in &page {
                if self.opened().stopped {
                    return Ok(());
                }
                if !self.settings.served.serves(&run.key.tenant) {
                    continue;
                }
                let first = run.shipped.is_none();
                match self.ship_run(&run.key, run.incarnation, first).await {
                    Ok(Shipped::Stopped) => stopped += 1,
                    Ok(Shipped::Done) => {}
                    Err(error) => {
                        self.shipping.report.lock().expect("shipping report").failed += 1;
                        tracing::warn!(partition = %run.key, %error, "could not ship");
                    }
                }
                match self.waited(&run.key, run.incarnation).await {
                    Ok(Some(waited)) => {
                        behind += 1;
                        lag = lag.max(waited);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        // Not told as nothing waiting.
                        unknown = true;
                        self.shipping.report.lock().expect("shipping report").failed += 1;
                        tracing::warn!(partition = %run.key, %error, "could not tell how long commits waited");
                    }
                }
            }
            match page.last() {
                Some(last) if page.len() == PAGE => after = Some(last.key.clone()),
                _ => break,
            }
        }
        let mut report = self.shipping.report.lock().expect("shipping report");
        report.lag = (!unknown).then_some(lag.max(report.stalled_lag));
        report.behind = behind;
        report.stopped = stopped;
        Ok(())
    }

    /// Ship `key`'s run for up to [`BATCHES`] batches; `first`, if it has
    /// shipped nothing.
    async fn ship_run(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        first: bool,
    ) -> Result<Shipped> {
        let shipper = self.shipper(key, incarnation).await?;
        if first {
            if let Some(stall) = shipper.stall_in_break(incarnation).await? {
                tracing::error!(partition = %key, reason = stall.reason(), "shipping stalled");
                return Ok(Shipped::Done);
            }
        }
        for _ in 0..BATCHES {
            match shipper.ship_batch(incarnation, BATCH).await? {
                Batch::Shipped {
                    through: Some(_),
                    stalled: None,
                } => {}
                Batch::Shipped {
                    stalled: Some(stall),
                    ..
                } => {
                    tracing::error!(partition = %key, reason = stall.reason(), "shipping stalled");
                    return Ok(Shipped::Done);
                }
                Batch::Stopped { why, .. } => {
                    tracing::error!(partition = %key, reason = why.reason(), "shipping stopped on this node");
                    return Ok(Shipped::Stopped);
                }
                Batch::Shipped { through: None, .. } | Batch::Idle(_) => return Ok(Shipped::Done),
            }
        }
        Ok(Shipped::Done)
    }

    /// How long the first commit of `key` not yet shipped has waited, if
    /// any has.
    async fn waited(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
    ) -> Result<Option<Duration>> {
        let shipping = self.coordinator.shipping(key).await?;
        if shipping.incarnation != incarnation {
            return Ok(None);
        }
        let Some(base) = shipping.base else {
            return Ok(None);
        };
        let after = shipping
            .shipped
            .unwrap_or(vellev_storage::coordinator::LogPosition(
                base.position.0.saturating_sub(1),
            ));
        let next = self
            .coordinator
            .commits_after(key, incarnation, after, 1)
            .await?;
        Ok(next.first().map(|next| {
            (self.settings.clock.now() - next.at)
                .to_std()
                .unwrap_or_default()
        }))
    }

    pub(crate) async fn shipping_status(&self, key: &PartitionKey) -> Result<ShippingStatus> {
        // A partition made and never written to is at position 0.
        let committed = self
            .coordinator
            .committed(key)
            .await?
            .filter(|committed| committed.log_position.0 > 0);
        let mut status = ShippingStatus {
            state: ShippingState::Ok,
            committed: committed.as_ref().map(|committed| committed.log_position),
            shipped: None,
            shipped_at: None,
            lag: None,
            stalled: None,
            begins: None,
        };
        // A node that does not ship still tells what the coordinator has of
        // a run: a stall is for an operator whichever node is asked.
        let off = !self.settings.shipping || self.settings.backups.is_none();
        let Some(committed) = committed.filter(|committed| committed.manifest.is_some()) else {
            // Nothing committed, or nothing yet to begin from: nothing waits.
            status.state = match (off, status.committed) {
                (true, _) => ShippingState::Off,
                (false, Some(_)) => ShippingState::Bootstrapping,
                (false, None) => ShippingState::Ok,
            };
            return Ok(status);
        };
        let shipping = self.coordinator.shipping(key).await?;
        // A run of another incarnation is not this one's.
        let run = shipping.incarnation == committed.incarnation;
        status.stalled = shipping.stalled.clone().filter(|_| run);
        let Some(base) = shipping.base.filter(|_| run) else {
            status.state = match (&status.stalled, off) {
                (Some(_), _) => ShippingState::Stalled,
                (None, true) => ShippingState::Off,
                (None, false) => ShippingState::Bootstrapping,
            };
            return Ok(status);
        };
        status.begins = Some(base.position);
        status.shipped = shipping.shipped;
        if let Some(shipped) = shipping.shipped {
            let rows = self
                .coordinator
                .commits_after(
                    key,
                    committed.incarnation,
                    LogPosition(shipped.0.saturating_sub(1)),
                    1,
                )
                .await?;
            status.shipped_at = rows
                .into_iter()
                .find(|row| row.position == shipped)
                .map(|row| row.at);
        }
        let lag = self.waited(key, committed.incarnation).await?;
        status.lag = Some(lag.unwrap_or_default());
        let may = !off && self.may_ship().await?;
        status.state = match (&status.stalled, off, may) {
            (Some(_), _, _) => ShippingState::Stalled,
            (None, true, _) => ShippingState::Off,
            (None, false, false) => ShippingState::Paused,
            (None, false, true)
                if status.lag >= Some(self.settings.ship_every.saturating_mul(3)) =>
            {
                ShippingState::Behind
            }
            (None, false, true) => ShippingState::Ok,
        };
        Ok(status)
    }

    async fn begin_shipping(&self) -> Result<()> {
        if !self.may_ship().await? {
            return Ok(());
        }
        let (mut waiting, mut stalled, mut stalled_lag) = (0u64, 0u64, Duration::ZERO);
        let mut seen = std::collections::HashSet::new();
        let mut after: Option<PartitionKey> = None;
        loop {
            let page = self.coordinator.partitions(after.as_ref(), PAGE).await?;
            for key in &page {
                if self.opened().stopped {
                    return Ok(());
                }
                if !self.settings.served.serves(&key.tenant) {
                    continue;
                }
                seen.insert(key.clone());
                match self.begin_one(key).await {
                    Ok(Begun::Waiting) => waiting += 1,
                    Ok(Begun::Stalled(waited)) => {
                        stalled += 1;
                        stalled_lag = stalled_lag.max(waited);
                    }
                    Ok(Begun::Fine) => {}
                    Err(error) => {
                        self.shipping.report.lock().expect("shipping report").failed += 1;
                        tracing::warn!(partition = %key, %error, "could not begin shipping")
                    }
                }
            }
            match page.last() {
                Some(last) if page.len() == PAGE => after = Some(last.clone()),
                _ => break,
            }
        }
        let mut report = self.shipping.report.lock().expect("shipping report");
        report.waiting_for_flush = waiting;
        report.stalled = stalled;
        report.stalled_lag = stalled_lag;
        drop(report);
        // Shippers of partitions that are gone, or no longer served, go.
        self.shipping
            .shippers
            .lock()
            .expect("shippers")
            .retain(|key, _| seen.contains(key));
        Ok(())
    }

    async fn begin_one(&self, key: &PartitionKey) -> Result<Begun> {
        // A partition that never committed has nothing to ship.
        let Some(committed) = self.coordinator.committed(key).await? else {
            return Ok(Begun::Fine);
        };
        if committed.manifest.is_none() {
            return Ok(Begun::Fine);
        }
        let shipping = self.coordinator.shipping(key).await?;
        if shipping.stalled.is_some() {
            let waited = self.waited(key, committed.incarnation).await?;
            return Ok(Begun::Stalled(waited.unwrap_or_default()));
        }
        if shipping.base.is_some() {
            return Ok(Begun::Fine);
        }
        let shipper = self.shipper(key, committed.incarnation).await?;
        match shipper.begin(committed.incarnation).await? {
            Begin::Based(_) | Begin::Already(_) | Begin::Idle(Idle::OtherIncarnation) => {
                Ok(Begun::Fine)
            }
            Begin::Idle(_) => Ok(Begun::Fine),
            Begin::NeedsFlush => {
                // Only the node that holds the tenant flushes it, and
                // never opens one just to.
                let open = self
                    .opened()
                    .tenants
                    .get(&key.tenant)
                    .and_then(|opening| opening.get().cloned());
                match open {
                    Some(tenant) => {
                        // Bounded, so that one that hangs does not hold up
                        // the shipping of every other tenant.
                        match tokio::time::timeout(FLUSH_WITHIN, tenant.flush()).await {
                            Ok(flushed) => flushed?,
                            Err(_) => {
                                tracing::warn!(partition = %key, "a flush to begin shipping is taking long; going on");
                                return Ok(Begun::Waiting);
                            }
                        };
                        match shipper.begin(committed.incarnation).await? {
                            Begin::NeedsFlush => Ok(Begun::Waiting),
                            _ => Ok(Begun::Fine),
                        }
                    }
                    None => Ok(Begun::Waiting),
                }
            }
        }
    }
}

enum Shipped {
    Done,
    Stopped,
}

enum Begun {
    Fine,
    Waiting,
    Stalled(Duration),
}
