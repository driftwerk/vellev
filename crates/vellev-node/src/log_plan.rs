//! The plan of the log clean-up, run on a timer (DW-668, step 1): what a
//! clean-up of the shipped log could delete, worked out and reported.
//! **It deletes nothing, writes nothing and takes no claim**: it reads
//! through [`vellev_storage::retention::ReadOnly`] and the coordinator's
//! reads, and says what it found in metrics and a log line.
//!
//! Off unless [`crate::Settings::log_plan`] is set, and then only where
//! shipping is on and there is a backup store. With it absent the node
//! starts no task and makes no request for it.
//!
//! One tenant at a time, by rotation: a tick plans the next tenant this
//! node serves, its default partition and its current incarnation only. It
//! is skipped for a tenant whose shipping is not `Ok` (behind, stalled,
//! paused, bootstrapping). A plan that was cut short by its budget goes on
//! from where it was at the tenant's next turn; that is kept in memory, so a
//! restart begins again.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::task::JoinHandle;
use vellev_core::{Partition, TenantId};
use vellev_storage::coordinator::Lineage;
use vellev_storage::coordinator::PartitionKey;
use vellev_storage::link::Timeline;
use vellev_storage::retention::{
    plan, Ask, Limits, Outcome, ReadOnly, RecordsCache, Resume, Stopped,
};

use crate::shipping::ShippingState;
use crate::{Inner, Node, NodeError, Result};

/// How many partitions a look at the coordinator reads at a time.
const PAGE: usize = 256;
/// How many tenants one tick looks at to find one it plans: a tenant whose
/// shipping is not as it should be is passed over, and not for a whole tick.
const LOOKED_AT: usize = 32;
/// How many tenants' resumes a node keeps, each of up to the cap of
/// candidates: more are dropped, and begin again at their turn.
const RESUMES_KEPT: usize = 16;
/// How many tenants' lists of backup records a node keeps.
const RECORDS_KEPT: usize = 16;

/// What the plans found, as of the node's last ones.
#[derive(Debug, Clone, PartialEq)]
pub struct LogPlanReport {
    /// How many tenants have a plan that found a floor, as last looked at.
    pub tenants: u64,
    /// Log links, spilled frames and bytes the last plans of those tenants
    /// say a clean-up could delete, added up.
    pub candidate_links: u64,
    pub candidate_frames: u64,
    pub candidate_bytes: u64,
    /// How many of those plans were complete.
    pub complete: u64,
    /// How many plans stopped, since the node started, by reason: every
    /// reason of [`Stopped::NAMES`] is there, from zero.
    pub stopped: BTreeMap<&'static str, u64>,
    /// How many plans ran, since the node started.
    pub plans: u64,
    /// How many plans failed on a read that did not answer, since the node
    /// started: the tenant's plan goes on from where it was.
    pub failed: u64,
    /// Requests the last plan made, and how long it took.
    pub last_reads: u64,
    pub last_took: Duration,
}

impl Default for LogPlanReport {
    fn default() -> Self {
        Self {
            tenants: 0,
            candidate_links: 0,
            candidate_frames: 0,
            candidate_bytes: 0,
            complete: 0,
            stopped: Stopped::NAMES.iter().map(|name| (*name, 0)).collect(),
            plans: 0,
            failed: 0,
            last_reads: 0,
            last_took: Duration::ZERO,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Last {
    links: u64,
    frames: u64,
    bytes: u64,
    complete: bool,
    /// The reason it stopped, if it did: said again only when it changes.
    stopped: Option<&'static str>,
}

#[derive(Debug, Default)]
struct State {
    resumes: HashMap<TenantId, (Timeline, Resume)>,
    /// What was learned of each tenant's backup records, of its lineage.
    records: HashMap<TenantId, (Lineage, RecordsCache)>,
    /// When each tenant was last planned, as a count of plans, so that the
    /// one planned longest ago is the one dropped.
    touched: HashMap<TenantId, u64>,
    last: HashMap<TenantId, Last>,
    after: Option<PartitionKey>,
    turn: u64,
    report: LogPlanReport,
}

impl State {
    /// Keep `resume` of `tenant`, dropping another's if there are too many: a
    /// plan that finished needs nothing to go on from, so those go first; then
    /// the one planned most lately, whose turn is the furthest off in a
    /// rotation, and not the one planned longest ago, whose turn is next.
    /// Failed plans keep theirs the same way, so a store that does not answer
    /// cannot make a node hold every tenant's.
    fn keep(&mut self, tenant: TenantId, timeline: Timeline, resume: Resume) {
        if self.resumes.len() >= RESUMES_KEPT && !self.resumes.contains_key(&tenant) {
            let turn_of = |tenant: &TenantId| self.touched.get(tenant).copied().unwrap_or(0);
            let finished =
                |tenant: &TenantId| self.last.get(tenant).is_some_and(|last| last.complete);
            let oldest = self
                .resumes
                .keys()
                .filter(|tenant| finished(tenant))
                .min_by_key(|tenant| turn_of(tenant))
                .or_else(|| self.resumes.keys().max_by_key(|tenant| turn_of(tenant)))
                .cloned();
            if let Some(dropped) = oldest {
                self.resumes.remove(&dropped);
            }
        }
        self.turn += 1;
        let turn = self.turn;
        self.touched.insert(tenant.clone(), turn);
        self.resumes.insert(tenant, (timeline, resume));
    }

    /// What is kept of a tenant this node no longer serves goes.
    fn forget(&mut self, served: impl Fn(&TenantId) -> bool) {
        self.resumes.retain(|tenant, _| served(tenant));
        self.last.retain(|tenant, _| served(tenant));
        self.touched.retain(|tenant, _| served(tenant));
        self.records.retain(|tenant, _| served(tenant));
    }

    /// A list of backup records its tenant has not used for more than two
    /// rotations goes, still being filled or not.
    fn forget_idle(&mut self) {
        // Each plan counts two turns (its list kept, then its resume), so a
        // rotation of the tenants planned (those with a turn, whether or not
        // their plan finished) is twice their number, and two rotations four
        // times; at least the lists a node holds.
        let planned = self.touched.len().max(self.last.len());
        let window = 4 * planned.max(RECORDS_KEPT) as u64;
        let (turn, touched) = (self.turn, &self.touched);
        self.records.retain(|tenant, _| {
            let used = touched.get(tenant).copied().unwrap_or(0);
            turn.saturating_sub(used) <= window
        });
    }

    /// Keep `cache`, the list of `tenant`'s backup records. One still being
    /// filled is never dropped for another's: if there are too many, a list
    /// that is done goes, the one planned longest ago first, and if none is
    /// done the new list is not kept, to be read again at its turn.
    fn keep_records(&mut self, tenant: TenantId, lineage: Lineage, cache: RecordsCache) {
        if self.records.len() >= RECORDS_KEPT && !self.records.contains_key(&tenant) {
            let turn_of = |tenant: &TenantId| self.touched.get(tenant).copied().unwrap_or(0);
            let done = self
                .records
                .iter()
                .filter(|(_, (_, cache))| !cache.filling())
                .map(|(tenant, _)| tenant)
                .min_by_key(|tenant| turn_of(tenant))
                .cloned();
            match done {
                Some(dropped) => {
                    self.records.remove(&dropped);
                }
                None => return,
            }
        }
        // Planned now, for the rule that the one planned longest ago goes.
        self.turn += 1;
        self.touched.insert(tenant.clone(), self.turn);
        self.records.insert(tenant, (lineage, cache));
    }
}

/// What a node keeps of its plans.
#[derive(Debug, Default)]
pub(crate) struct LogPlans {
    task: Mutex<Option<JoinHandle<()>>>,
    state: Mutex<State>,
}

impl Node {
    /// What the plans of the log clean-up found.
    pub fn log_plan_report(&self) -> LogPlanReport {
        let state = self.0.log_plans.state.lock().expect("log plan state");
        let mut report = state.report.clone();
        // Of the tenants this node serves now: one it no longer serves is
        // not counted while it waits to be dropped at the next tick.
        let last = || {
            state
                .last
                .iter()
                .filter(|(tenant, _)| self.0.settings.served.serves(tenant))
                .map(|(_, last)| last)
        };
        report.tenants = last().filter(|last| last.stopped.is_none()).count() as u64;
        report.candidate_links = last().map(|last| last.links).sum();
        report.candidate_frames = last().map(|last| last.frames).sum();
        report.candidate_bytes = last().map(|last| last.bytes).sum();
        report.complete = last().filter(|last| last.complete).count() as u64;
        report
    }

    /// Whether the node plans the log clean-up at all: the setting is
    /// there, shipping is on and there is a backup store.
    pub fn log_plan_on(&self) -> bool {
        let settings = &self.0.settings;
        settings.log_plan.is_some() && settings.shipping && settings.backups.is_some()
    }

    /// Whether this node started a task to plan: it does not unless
    /// [`crate::Settings::log_plan`] is set.
    pub fn log_plan_started(&self) -> bool {
        self.0
            .log_plans
            .task
            .lock()
            .expect("log plan task")
            .is_some()
    }

    /// Plan the next tenant this node serves, once. Does nothing, and reads
    /// nothing, unless [`crate::Settings::log_plan`] is set and shipping is
    /// on. Whether it planned one.
    pub async fn log_plan_next(&self) -> Result<bool> {
        self.0.log_plan_next().await
    }

    /// Plan, a tenant every [`crate::Settings::log_plan_every`], for as long
    /// as the node runs. Starts nothing unless the setting is there.
    pub fn log_plan_up(&self) {
        let settings = &self.0.settings;
        if settings.log_plan.is_none() || !settings.shipping || settings.backups.is_none() {
            return;
        }
        let mut task = self.0.log_plans.task.lock().expect("log plan task");
        if task.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let inner = Arc::downgrade(&self.0);
        let every = settings.log_plan_every;
        *task = Some(tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(node) = inner.upgrade() else { return };
                if node.opened().stopped {
                    return;
                }
                if let Err(error) = node.log_plan_next().await {
                    tracing::warn!(%error, "could not plan the log clean-up");
                }
            }
        }));
    }
}

impl Inner {
    /// The next partition after `after` that is a tenant's default and this
    /// node serves, wrapping once.
    async fn next_planned(&self, after: Option<PartitionKey>) -> Result<Option<PartitionKey>> {
        let mut from = after.clone();
        for wrapped in [false, true] {
            loop {
                let page = self.coordinator.partitions(from.as_ref(), PAGE).await?;
                let found = page.iter().find(|key| {
                    key.partition == Partition::DEFAULT && self.settings.served.serves(&key.tenant)
                });
                if let Some(found) = found {
                    return Ok(Some(found.clone()));
                }
                match page.last() {
                    Some(last) if page.len() == PAGE => from = Some(last.clone()),
                    _ => break,
                }
            }
            if wrapped || after.is_none() {
                break;
            }
            from = None;
        }
        Ok(None)
    }

    async fn log_plan_next(&self) -> Result<bool> {
        if self.settings.log_plan.is_none()
            || !self.settings.shipping
            || self.settings.backups.is_none()
        {
            return Ok(false);
        }
        {
            // What is kept of a tenant this node no longer serves goes.
            let mut state = self.log_plans.state.lock().expect("log plan state");
            state.forget(|tenant| self.settings.served.serves(tenant));
            state.forget_idle();
        }
        let mut tried = std::collections::HashSet::new();
        for _ in 0..LOOKED_AT {
            let (planned, key) = self.log_plan_one().await?;
            if planned {
                return Ok(true);
            }
            // Round to the one already looked at: no other is to be had.
            match key {
                Some(key) if !tried.contains(&key) => {
                    tried.insert(key);
                }
                _ => break,
            }
        }
        Ok(false)
    }

    /// The next tenant in the rotation, planned if its shipping is as it
    /// should be: whether it was.
    async fn log_plan_one(&self) -> Result<(bool, Option<PartitionKey>)> {
        let Some(floor) = self.settings.log_plan else {
            return Ok((false, None));
        };
        let after = self
            .log_plans
            .state
            .lock()
            .expect("log plan state")
            .after
            .clone();
        let Some(key) = self.next_planned(after).await? else {
            return Ok((false, None));
        };
        self.log_plans.state.lock().expect("log plan state").after = Some(key.clone());
        let tenant = key.tenant.clone();
        let Some((identity, owner)) = self.known(&tenant).await? else {
            return Ok((false, Some(key.clone())));
        };
        // Only a tenant whose shipping is as it should be: not one behind,
        // stalled, paused or yet to begin.
        match self.shipping_status(&key).await {
            Ok(status) if status.state == ShippingState::Ok => {}
            Ok(_) | Err(NodeError::UnknownTenant(_)) => return Ok((false, Some(key.clone()))),
            Err(error) => return Err(error),
        }
        let shipping = self.coordinator.shipping(&key).await?;
        let Some(shipped) = shipping.shipped else {
            return Ok((false, Some(key.clone())));
        };
        let cluster = self.coordinator.cluster().await?;
        let timeline = Timeline {
            tenant: tenant.clone(),
            lineage: identity.lineage,
            cluster,
            incarnation: shipping.incarnation,
            partition: key.partition,
        };
        let keep = floor.max(self.restore_window(&tenant).await?);
        let backups = self.backups()?;
        // The list kept of this tenant's backup records, if of this lineage:
        // taken out while it is used, and put back, read or not.
        let mut cache = {
            let mut state = self.log_plans.state.lock().expect("log plan state");
            match state.records.remove(&tenant) {
                Some((kept, cache)) if kept == identity.lineage => cache,
                _ => RecordsCache::default(),
            }
        };
        let records = backups
            .kept_cached(&owner, &mut cache, Limits::default().records)
            .await;
        self.log_plans
            .state
            .lock()
            .expect("log plan state")
            .keep_records(tenant.clone(), identity.lineage, cache);
        let records = records?;
        let store = ReadOnly::bounded(
            self.settings.backups.clone().ok_or(NodeError::NoBackups)?,
            self.settings.request_bounds.store,
        );

        let mut resume = {
            let mut state = self.log_plans.state.lock().expect("log plan state");
            match state.resumes.remove(&tenant) {
                Some((kept, resume)) if kept == timeline => resume,
                _ => Resume::default(),
            }
        };
        let started = tokio::time::Instant::now();
        let ask = Ask {
            timeline: &timeline,
            shipped: Some(shipped),
            now: self.settings.clock.now(),
            keep,
            backups: &records,
            limits: Limits::default(),
        };
        let outcome = plan(&store, &ask, &mut resume).await;
        let took = started.elapsed();
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                // A read that did not answer: counted, and the tenant goes on
                // from where it was at its next turn, not from the start.
                let mut state = self.log_plans.state.lock().expect("log plan state");
                state.report.failed += 1;
                state.keep(tenant.clone(), timeline, resume);
                return Err(error.into());
            }
        };

        // Without a claim: what it read may have changed under it, and a
        // result of another tenant, or another run, is not this one's.
        let now = self.coordinator.identity(&tenant).await?;
        let again = self.coordinator.shipping(&key).await?;
        if now.map(|now| now.lineage) != Some(identity.lineage)
            || again.incarnation != shipping.incarnation
        {
            tracing::debug!(%tenant, "the log plan was of a tenant or run that changed; dropped");
            return Ok((true, Some(key.clone())));
        }

        let mut state = self.log_plans.state.lock().expect("log plan state");
        state.keep(tenant.clone(), timeline, resume);
        state.report.plans += 1;
        state.report.last_took = took;
        let last = match &outcome {
            Outcome::Plan(found) => {
                state.report.last_reads = found.reads as u64;
                Last {
                    links: found.links() as u64,
                    frames: found.frames() as u64,
                    bytes: found.bytes,
                    complete: found.complete,
                    stopped: None,
                }
            }
            Outcome::Stopped(why) => {
                state.report.last_reads = 0;
                *state.report.stopped.entry(why.name()).or_default() += 1;
                Last {
                    links: 0,
                    frames: 0,
                    bytes: 0,
                    complete: false,
                    stopped: Some(why.name()),
                }
            }
        };
        let changed = state.last.get(&tenant) != Some(&last);
        let stopped = last.stopped;
        state.last.insert(tenant.clone(), last);
        drop(state);
        if changed {
            match &outcome {
                Outcome::Plan(found) => tracing::info!(
                    %tenant,
                    lineage = %identity.lineage.0,
                    floor = found.floor.0,
                    start = found.start.0,
                    links = found.links(),
                    frames = found.frames(),
                    bytes = found.bytes,
                    complete = found.complete,
                    files_checked = found.files_checked,
                    "the plan of the log clean-up lists this much below the start: an upper bound, not safe to delete from (nothing is deleted)"
                ),
                Outcome::Stopped(why) => tracing::warn!(
                    %tenant,
                    reason = stopped.unwrap_or_default(),
                    detail = ?why,
                    "the plan of the log clean-up stopped"
                ),
            }
        }
        Ok((true, Some(key)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use vellev_storage::backups::{Backups, Owner};
    use vellev_storage::blobs::{Blobs, ObjectBlobs};
    use vellev_storage::coordinator::ClusterId;

    fn tenant(n: usize) -> TenantId {
        TenantId::new(format!("tenant-{n}")).unwrap()
    }

    /// A list of records that is still being filled (`filling`), or done: one
    /// record listed, and a budget of none to read it, or of one.
    async fn list(n: usize, filling: bool) -> (Lineage, RecordsCache) {
        let lineage = Lineage(uuid::Uuid::from_u128(1));
        let cluster = ClusterId(uuid::Uuid::from_u128(2));
        let store: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        store
            .put(
                &format!("_backups/tenant-{n}/records/{lineage}/{cluster}/1.backup.json"),
                Bytes::from_static(b"{"),
            )
            .await
            .unwrap();
        let owner = Owner {
            tenant: tenant(n),
            lineage,
            cluster,
        };
        let mut cache = RecordsCache::default();
        Backups::new(store)
            .kept_cached(&owner, &mut cache, usize::from(!filling))
            .await
            .unwrap();
        assert_eq!(cache.filling(), filling);
        (lineage, cache)
    }

    async fn full(state: &mut State, filling: bool) {
        for n in 0..RECORDS_KEPT {
            let (lineage, cache) = list(n, filling).await;
            state.keep_records(tenant(n), lineage, cache);
        }
        assert_eq!(state.records.len(), RECORDS_KEPT);
    }

    #[tokio::test]
    async fn a_list_still_being_filled_is_never_dropped_for_another_tenants() {
        let mut state = State::default();
        full(&mut state, true).await;
        let (lineage, cache) = list(99, true).await;
        state.keep_records(tenant(99), lineage, cache);
        assert_eq!(state.records.len(), RECORDS_KEPT);
        assert!(!state.records.contains_key(&tenant(99)), "not kept");
        assert!((0..RECORDS_KEPT).all(|n| state.records.contains_key(&tenant(n))));
    }

    #[tokio::test]
    async fn a_list_that_is_done_is_dropped_for_another_tenants_the_oldest_first() {
        let mut state = State::default();
        full(&mut state, false).await;
        let (lineage, cache) = list(99, true).await;
        state.keep_records(tenant(99), lineage, cache);
        assert_eq!(state.records.len(), RECORDS_KEPT);
        assert!(state.records.contains_key(&tenant(99)));
        assert!(
            !state.records.contains_key(&tenant(0)),
            "planned longest ago"
        );
        assert!((1..RECORDS_KEPT).all(|n| state.records.contains_key(&tenant(n))));
    }

    #[tokio::test]
    async fn a_list_of_a_tenant_this_node_no_longer_serves_goes_though_it_is_filling() {
        let mut state = State::default();
        full(&mut state, true).await;
        state.forget(|served| served != &tenant(3));
        assert_eq!(state.records.len(), RECORDS_KEPT - 1);
        assert!(!state.records.contains_key(&tenant(3)));
    }

    #[tokio::test]
    async fn a_list_its_tenant_has_not_used_for_two_rotations_goes_though_it_is_filling() {
        // A tenant that is deleted, or whose shipping is paused or stalled,
        // is not planned, and its list would hold a slot for ever.
        let mut state = State::default();
        full(&mut state, true).await;
        // Others are planned meanwhile: for less than two rotations of the
        // sixteen tenants this node holds lists of, nothing goes.
        state.turn += 40;
        state.forget_idle();
        assert_eq!(state.records.len(), RECORDS_KEPT);
        // For more, what its tenant has not used goes; what was used lately
        // stays.
        state.touched.insert(tenant(5), state.turn);
        state.turn += 30;
        state.forget_idle();
        assert_eq!(state.records.len(), 1, "only the tenant used lately stays");
        assert!(state.records.contains_key(&tenant(5)));
        // The slots are free for another tenant's.
        let (lineage, cache) = list(99, true).await;
        state.keep_records(tenant(99), lineage, cache);
        assert!(state.records.contains_key(&tenant(99)));
    }

    #[tokio::test]
    async fn the_idle_window_counts_the_tenants_planned_and_not_only_those_that_finished() {
        // A hundred tenants are in the rotation, and the store is failing for
        // most: only a few plans finish, so `last` is short, but every
        // tenant's turn counts. A rotation is two hundred turns.
        let mut state = State::default();
        full(&mut state, true).await;
        for n in 100..200 {
            state.touched.insert(tenant(n), 1);
        }
        state.turn += 150;
        state.forget_idle();
        assert_eq!(state.records.len(), RECORDS_KEPT, "less than two rotations");
    }

    #[tokio::test]
    async fn a_tenant_already_kept_is_updated_and_nothing_is_dropped() {
        let mut state = State::default();
        full(&mut state, true).await;
        let (lineage, cache) = list(3, false).await;
        state.keep_records(tenant(3), lineage, cache);
        assert_eq!(state.records.len(), RECORDS_KEPT);
        assert!(!state.records[&tenant(3)].1.filling());
    }
}
