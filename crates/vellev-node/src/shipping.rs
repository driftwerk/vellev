//! The node's half of continuous backup (DW-668): it runs a shipper for the
//! partitions it serves, so that each commit reaches the backup store within
//! seconds, and says how far behind it is.
//!
//! Off unless [`crate::Settings::shipping`] is set, and then only where
//! every node registered speaks protocol 2 or later, whose releases keep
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

use tokio::task::JoinHandle;
use vellev_storage::blobs::Blobs;
use vellev_storage::coordinator::{Incarnation, LogPosition, PartitionKey};
use vellev_storage::shipper::{Batch, Begin, Idle, Shipper};

use crate::backing::Within;
use crate::{Inner, Node, Result, PROTOCOL};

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

/// What a node keeps for shipping.
#[derive(Debug, Default)]
pub(crate) struct Shipping {
    shippers: Mutex<HashMap<PartitionKey, (Incarnation, Shipper)>>,
    report: Mutex<ShippingReport>,
    task: Mutex<Option<JoinHandle<()>>>,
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
        let within = self.settings.request_bounds.store;
        let backup: Arc<dyn Blobs> = Arc::new(Within::new(
            self.settings
                .backups
                .clone()
                .ok_or(crate::NodeError::NoBackups)?,
            within,
        ));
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
                match self.ship_run(&run.key, run.incarnation).await {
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

    /// Ship `key`'s run for up to [`BATCHES`] batches.
    async fn ship_run(&self, key: &PartitionKey, incarnation: Incarnation) -> Result<Shipped> {
        let shipper = self.shipper(key, incarnation).await?;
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
