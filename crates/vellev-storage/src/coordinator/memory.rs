use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use async_trait::async_trait;
use chrono::{DateTime, SubsecRound, Utc};
use uuid::Uuid;
use vellev_core::{NodeId, RequestId, TenantId};

use super::{
    base_decision, checked_hold, checked_note, checked_ship_base, checked_ttl, checked_window,
    hold_decision, not_of_history, past_shipped, same_incarnation, window_start, Acquired,
    Adoption, BackupAges, Cleaned, ClusterId, Commit, Committed, Coordinator, CoordinatorError,
    Epoch, Era, Forgotten, Generation, Identity, Incarnation, KeyHash, Lease, Lineage, LogPosition,
    ManifestRef, OlderNode, PartitionKey, Point, PurgeClaim, Purges, Removed, RestorePoint,
    Restored, Result, Ship, ShipBase, ShipFacts, Shipping, TenantKey, Unshipped, Versions,
    RESTORES_KEPT_FOR,
};

pub trait Clock: fmt::Debug + Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

#[derive(Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// A clock that moves only when told to, for tests and simulation.
#[derive(Debug)]
pub struct ManualClock(Mutex<DateTime<Utc>>);

impl ManualClock {
    pub fn starting_at(now: DateTime<Utc>) -> Self {
        Self(Mutex::new(now))
    }

    pub fn advance(&self, by: Duration) {
        let mut now = self.0.lock().expect("clock lock");
        *now += by;
    }
}

impl Clock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().expect("clock lock")
    }
}

#[derive(Debug, Clone)]
struct Row {
    generation: Generation,
    incarnation: Incarnation,
    lineage: Lineage,
    lease: Option<(NodeId, DateTime<Utc>)>,
    log_position: LogPosition,
    manifest: Option<ManifestRef>,
    /// How many restores the partition has had in its incarnation.
    restores_made: u64,
    /// The era of the coordinator the row is of, as it is renewed.
    era: Arc<Mutex<Era>>,
    /// Every commit since the partition was registered, oldest first.
    history: Vec<RestorePoint>,
    /// The restores recorded lately, with when each was.
    restores: Vec<(DateTime<Utc>, Restored)>,
    restore_window: Option<Duration>,
    backed_up_at: Option<DateTime<Utc>>,
    /// Who holds the right to back the tenant up, and until when.
    backup_claim: Option<(Uuid, DateTime<Utc>)>,
    /// What its tenant is to become with a commit, and the generation of
    /// the lease that is to make it.
    adopting: Option<(Generation, Adoption)>,
    /// What a clean last recorded it deletes below.
    cleaned: Option<Cleaned>,
    /// Shipping's hold and cap, and the base of the run under way.
    ship_hold_from: Option<LogPosition>,
    ship_cap: Option<LogPosition>,
    ship_base: Option<ShipBase>,
    /// The run's own record: its base, what it has shipped, and why it
    /// stopped.
    ship_run: Option<ShipRun>,
}

/// A run of shipping's own record, as `vellev.shipping` keeps it.
#[derive(Debug, Clone)]
struct ShipRun {
    base: LogPosition,
    shipped: Option<LogPosition>,
    stalled: Option<String>,
}

impl Row {
    fn shipping(&self) -> Shipping {
        let run = self.ship_run.as_ref();
        Shipping {
            incarnation: self.incarnation,
            hold_from: self.ship_hold_from,
            cap: self.ship_cap,
            base: self.ship_base.clone(),
            shipped: run.and_then(|run| run.shipped),
            stalled: run.and_then(|run| run.stalled.clone()),
        }
    }

    /// What the row says for a shipping hold or base at `base` with its
    /// checkpoint at `checkpoint_at` to be decided on.
    fn ship_facts(&self, base: LogPosition, checkpoint_at: LogPosition) -> ShipFacts {
        let row_at =
            |position: LogPosition| self.history.iter().find(|row| row.position == position);
        ShipFacts {
            shipping: self.shipping(),
            committed: self.log_position,
            cleaned: self.cleaned.as_ref().map(|cleaned| cleaned.position),
            row_at_base: row_at(base).is_some(),
            head_at_checkpoint: row_at(checkpoint_at).map(|row| row.head.clone()),
        }
    }

    fn committed(&self) -> Committed {
        Committed {
            generation: self.generation,
            incarnation: self.incarnation,
            log_position: self.log_position,
            manifest: self.manifest.clone(),
            epoch: Epoch {
                era: *self.era.lock().expect("era lock"),
                incarnation: self.incarnation,
                restores: self.restores_made,
            },
        }
    }

    /// Whether the row is `lease`'s still: at its generation and held by its
    /// holder, as Postgres matches both (DW-997).
    fn held_by(&self, lease: &Lease) -> bool {
        self.generation == lease.generation
            && self
                .lease
                .as_ref()
                .is_some_and(|(holder, _)| *holder == lease.holder)
    }

    /// Whether the partition has ever committed anything.
    fn has_committed(&self) -> bool {
        self.manifest.is_some() || self.log_position != LogPosition(0)
    }

    /// The commits a restore reaching back from `start` may go to.
    fn reachable(&self, start: DateTime<Utc>) -> &[RestorePoint] {
        let within = self.history.partition_point(|commit| commit.at < start);
        &self.history[within.saturating_sub(1)..]
    }
}

/// A removed tenant's purge.
#[derive(Debug, Clone)]
struct Purge {
    removed: Removed,
    requested: DateTime<Utc>,
    purged: Option<DateTime<Utc>>,
    claim: Option<(Uuid, DateTime<Utc>)>,
    /// When a node last looked for anything written for the tenant since.
    looked: Option<DateTime<Utc>>,
}

/// The coordinator's rules without a database: the same fencing, driven by an
/// injectable clock.
#[derive(Debug)]
pub struct MemoryCoordinator {
    cluster: ClusterId,
    era: Arc<Mutex<Era>>,
    mark: Mutex<u64>,
    clock: Arc<dyn Clock>,
    generations: AtomicU64,
    rows: Mutex<HashMap<PartitionKey, Row>>,
    nodes: Mutex<HashMap<NodeId, (Versions, DateTime<Utc>)>>,
    format: Mutex<u16>,
    keys: Mutex<Vec<(TenantId, KeyHash, TenantKey)>>,
    purges: Mutex<HashMap<TenantId, Purge>>,
}

impl Default for MemoryCoordinator {
    fn default() -> Self {
        Self::new(Arc::new(SystemClock))
    }
}

impl MemoryCoordinator {
    /// The time by the coordinator's clock, to the microsecond: as Postgres
    /// keeps every time it is given, so that a time this coordinator hands
    /// out is the same read back from a record of it as when it was given.
    fn now(&self) -> DateTime<Utc> {
        self.clock.now().trunc_subsecs(6)
    }

    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            cluster: ClusterId(Uuid::new_v4()),
            era: Arc::new(Mutex::new(Era(Uuid::new_v4()))),
            mark: Mutex::new(0),
            clock,
            generations: AtomicU64::new(0),
            rows: Mutex::new(HashMap::new()),
            nodes: Mutex::new(HashMap::new()),
            format: Mutex::new(1),
            keys: Mutex::new(Vec::new()),
            purges: Mutex::default(),
        }
    }

    /// Give the coordinator a new era: see `PostgresCoordinator::renew_era`.
    pub fn renew_era(&self) -> Era {
        let era = Era(Uuid::new_v4());
        let mut mark = self.mark.lock().expect("mark lock");
        let now = u64::try_from(self.now().timestamp_millis()).unwrap_or(0);
        *mark = (*mark).max(now) + 1;
        *self.era.lock().expect("era lock") = era;
        era
    }

    /// Whether `tenant` has any key.
    fn keyed(&self, tenant: &TenantId) -> bool {
        let keys = self.keys.lock().expect("coordinator lock");
        keys.iter().any(|(of, ..)| of == tenant)
    }

    fn next_generation(&self) -> Generation {
        Generation(self.generations.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn with_row<T>(
        &self,
        key: &PartitionKey,
        f: impl FnOnce(&mut Row, DateTime<Utc>) -> Result<T>,
    ) -> Result<T> {
        let now = self.now();
        let mut rows = self.rows.lock().expect("coordinator lock");
        let row = rows
            .get_mut(key)
            .ok_or_else(|| CoordinatorError::UnknownPartition(key.clone()))?;
        f(row, now)
    }

    fn with_current<T>(
        &self,
        lease: &Lease,
        f: impl FnOnce(&mut Row, DateTime<Utc>) -> Result<T>,
    ) -> Result<T> {
        self.with_row(&lease.key, |row, now| {
            if row.held_by(lease) {
                f(row, now)
            } else {
                Err(lease.fenced_by(row.generation))
            }
        })
    }
}

fn unknown_is_none<T>(error: CoordinatorError) -> Result<Option<T>> {
    match error {
        CoordinatorError::UnknownPartition(_) => Ok(None),
        other => Err(other),
    }
}

fn expiry(now: DateTime<Utc>, ttl: Duration) -> Result<DateTime<Utc>> {
    chrono::Duration::from_std(ttl)
        .ok()
        .and_then(|ttl| now.checked_add_signed(ttl))
        .ok_or_else(|| {
            CoordinatorError::InvalidArgument(format!("ttl {ttl:?} overflows the clock"))
        })
}

/// Whether `history` has the commit at `position`, of the head `head`.
fn holds(history: &[RestorePoint], position: LogPosition, head: &str) -> bool {
    history
        .binary_search_by_key(&position, |commit| commit.position)
        .is_ok_and(|at| history[at].head.0 == head)
}

/// The run a shipper's write on the run from `base` is made to, as its own
/// record has it: refused for another incarnation, or for a run of
/// another base or none.
fn shipper_run<'a>(
    key: &PartitionKey,
    incarnation: Incarnation,
    base: LogPosition,
    row: &'a mut Row,
) -> Result<&'a mut ShipRun> {
    same_incarnation(key, incarnation, row.incarnation)?;
    let recorded = row.ship_run.as_ref().map(|run| run.base);
    match row.ship_run.as_mut() {
        Some(run) if run.base == base => Ok(run),
        _ => Err(CoordinatorError::OtherBase {
            key: key.clone(),
            asked: base,
            recorded,
        }),
    }
}

#[async_trait]
impl Coordinator for MemoryCoordinator {
    async fn mark(&self) -> Result<Option<(u64, Era)>> {
        let mark = self.mark.lock().expect("mark lock");
        Ok(Some((*mark, *self.era.lock().expect("era lock"))))
    }

    async fn raise_mark(&self, at_least: u64) -> Result<Option<(u64, Era)>> {
        let mut mark = self.mark.lock().expect("mark lock");
        if *mark < at_least {
            return Ok(None);
        }
        *mark += 1;
        Ok(Some((*mark, *self.era.lock().expect("era lock"))))
    }

    async fn cluster(&self) -> Result<ClusterId> {
        Ok(self.cluster)
    }

    async fn register(&self, key: &PartitionKey) -> Result<()> {
        let mut rows = self.rows.lock().expect("coordinator lock");
        let purging = self.purges.lock().expect("coordinator lock");
        let undone = purging
            .get(&key.tenant)
            .filter(|purge| purge.purged.is_none());
        if let Some(purge) = undone {
            let asked = self.now() - purge.requested;
            return Err(CoordinatorError::Purging {
                tenant: key.tenant.clone(),
                asked: asked.to_std().unwrap_or_default(),
            });
        }
        if !rows.contains_key(key) {
            let generation = self.next_generation();
            let lineage = rows
                .iter()
                .find(|(other, _)| other.tenant == key.tenant)
                .map_or_else(|| Lineage(Uuid::new_v4()), |(_, row)| row.lineage);
            let row = Row {
                generation,
                incarnation: Incarnation(generation.0),
                lineage,
                lease: None,
                log_position: LogPosition(0),
                manifest: None,
                restores_made: 0,
                era: self.era.clone(),
                history: Vec::new(),
                restores: Vec::new(),
                restore_window: None,
                backed_up_at: None,
                backup_claim: None,
                adopting: None,
                cleaned: None,
                ship_hold_from: None,
                ship_cap: None,
                ship_base: None,
                ship_run: None,
            };
            rows.insert(key.clone(), row);
        }
        Ok(())
    }

    async fn identity(&self, tenant: &TenantId) -> Result<Option<Identity>> {
        let rows = self.rows.lock().expect("coordinator lock");
        let mut of: Vec<(&PartitionKey, &Row)> = rows
            .iter()
            .filter(|(key, _)| &key.tenant == tenant)
            .collect();
        of.sort_by_key(|(key, _)| key.partition.0);
        Ok(of.first().map(|(_, first)| Identity {
            lineage: first.lineage,
            committed: of.iter().any(|(_, row)| row.has_committed()),
        }))
    }

    async fn adopt_on_commit(&self, lease: &Lease, adoption: &Adoption) -> Result<bool> {
        let mut rows = self.rows.lock().expect("coordinator lock");
        let mut tenants = rows
            .iter()
            .filter(|(other, _)| other.tenant == lease.key.tenant);
        let committed = tenants.any(|(_, row)| row.has_committed());
        let keyed = self.keyed(&lease.key.tenant);
        let row = rows
            .get_mut(&lease.key)
            .filter(|row| row.held_by(lease) && !committed && !keyed);
        let noted = row.is_some();
        if let Some(row) = row {
            row.adopting = Some((lease.generation, adoption.clone()));
        }
        Ok(noted)
    }

    async fn adopt_no_more(&self, lease: &Lease) -> Result<()> {
        let mut rows = self.rows.lock().expect("coordinator lock");
        let noted = rows.get_mut(&lease.key).filter(|row| {
            let by_it = row.adopting.as_ref();
            row.held_by(lease) && by_it.is_some_and(|(by, _)| *by == lease.generation)
        });
        if let Some(row) = noted {
            row.adopting = None;
        }
        Ok(())
    }

    async fn remove(&self, key: &PartitionKey) -> Result<bool> {
        let mut rows = self.rows.lock().expect("coordinator lock");
        let removed = rows.remove(key);
        if !rows.keys().any(|other| other.tenant == key.tenant) {
            self.keys
                .lock()
                .expect("coordinator lock")
                .retain(|(tenant, ..)| tenant != &key.tenant);
            if let Some(row) = &removed {
                let purge = Purge {
                    removed: Removed {
                        tenant: key.tenant.clone(),
                        lineage: row.lineage,
                    },
                    requested: self.now(),
                    purged: None,
                    claim: None,
                    looked: None,
                };
                self.purges
                    .lock()
                    .expect("coordinator lock")
                    .insert(key.tenant.clone(), purge);
            }
        }
        Ok(removed.is_some())
    }

    async fn acquire(
        &self,
        key: &PartitionKey,
        holder: &NodeId,
        ttl: Duration,
    ) -> Result<Acquired> {
        let ttl = checked_ttl(ttl)?;
        let requested_at = Instant::now();
        self.with_row(key, |row, now| {
            let live = row
                .lease
                .as_ref()
                .filter(|(current, expires_at)| *expires_at > now && current != holder);
            if let Some((current, expires_at)) = live {
                return Ok(Acquired::Held {
                    holder: current.clone(),
                    expires_at: *expires_at,
                });
            }
            let expires_at = expiry(now, ttl)?;
            row.generation = self.next_generation();
            row.lease = Some((holder.clone(), expires_at));
            Ok(Acquired::Lease {
                lease: Lease {
                    key: key.clone(),
                    holder: holder.clone(),
                    generation: row.generation,
                    ttl,
                    expires_at,
                    requested_at,
                },
                committed: row.committed(),
            })
        })
    }

    async fn holder(&self, key: &PartitionKey) -> Result<Option<NodeId>> {
        let now = self.clock.now();
        let rows = self.rows.lock().expect("coordinator lock");
        Ok(rows.get(key).and_then(|row| {
            row.lease
                .as_ref()
                .filter(|(_, expires_at)| *expires_at > now)
                .map(|(holder, _)| holder.clone())
        }))
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<Lease> {
        let ttl = checked_ttl(ttl)?;
        let requested_at = Instant::now();
        self.with_current(lease, |row, now| {
            let expires_at = expiry(now, ttl)?;
            row.lease = Some((lease.holder.clone(), expires_at));
            Ok(Lease {
                ttl,
                expires_at,
                requested_at,
                ..lease.clone()
            })
        })
    }

    async fn release(&self, lease: &Lease) -> Result<()> {
        let mut rows = self.rows.lock().expect("coordinator lock");
        if let Some(row) = rows.get_mut(&lease.key).filter(|row| row.held_by(lease)) {
            row.generation = self.next_generation();
            row.lease = None;
        }
        Ok(())
    }

    async fn commit(&self, lease: &Lease, commit: Commit) -> Result<Committed> {
        if commit.adopting.is_some() && commit.restore.is_none() {
            return Err(CoordinatorError::Unrestored(lease.key.tenant.clone()));
        }
        let now = self.now();
        let tenant = &lease.key.tenant;
        let mut rows = self.rows.lock().expect("coordinator lock");
        let mut others = rows.iter().filter(|(key, _)| key != &&lease.key);
        let elsewhere = others.any(|(key, row)| &key.tenant == tenant && row.has_committed());
        let row = rows
            .get_mut(&lease.key)
            .ok_or_else(|| CoordinatorError::UnknownPartition(lease.key.clone()))?;
        if !row.held_by(lease) {
            return Err(lease.fenced_by(row.generation));
        }
        let follows = commit
            .after
            .as_ref()
            .is_none_or(|after| after.position == row.log_position && after.head == row.manifest);
        let advances = follows && commit.log_position > row.log_position;
        let repeats = commit.log_position == row.log_position && commit.manifest == row.manifest;
        if !(advances || repeats) {
            return Err(CoordinatorError::Regressed {
                key: lease.key.clone(),
                committed: row.log_position,
                attempted: commit.log_position,
            });
        }
        // An adoption is made by the first commit of the lease it was noted
        // for, saying so, or not at all; one of a lease since moved on is
        // no more. A commit that says it adopts and finds none noted is
        // refused, unless it is the very commit that made it, asked again.
        let adopting = row
            .adopting
            .take()
            .filter(|(generation, _)| *generation == row.generation && !row.has_committed());
        match (&adopting, commit.adopting) {
            (Some((generation, adoption)), says) => {
                let restores = says == Some(adoption.lineage)
                    && adoption.at == commit.log_position
                    && commit.manifest.is_some();
                if !restores || elsewhere || self.keyed(tenant) {
                    row.adopting = Some((*generation, adoption.clone()));
                    return Err(CoordinatorError::Adopting(tenant.clone()));
                }
            }
            (None, Some(lineage)) if !(repeats && row.lineage == lineage) => {
                return Err(CoordinatorError::Unadopted(tenant.clone()));
            }
            (None, _) => {}
        }
        if let (true, Some(head)) = (advances, &commit.manifest) {
            row.history.push(RestorePoint {
                position: commit.log_position,
                head: head.clone(),
                at: now,
            });
        }
        if let (true, Some(restore)) = (advances, commit.restore) {
            row.restores_made += 1;
            let restored = Restored {
                restore,
                incarnation: row.incarnation,
                position: commit.log_position,
            };
            row.restores.push((now, restored));
        }
        row.log_position = commit.log_position;
        row.manifest = commit.manifest;
        let committed = row.committed();
        if let Some((_, adoption)) = adopting {
            for (_, row) in rows.iter_mut().filter(|(key, _)| &key.tenant == tenant) {
                row.lineage = adoption.lineage;
                row.restore_window = adoption.restore_window;
            }
            let kept = adoption.keys.into_iter();
            let kept = kept.map(|key| (tenant.clone(), key.hash, key));
            self.keys.lock().expect("coordinator lock").extend(kept);
        }
        Ok(committed)
    }

    async fn cleaned(&self, key: &PartitionKey) -> Result<Option<Cleaned>> {
        self.with_row(key, |row, _| Ok(row.cleaned.clone()))
    }

    async fn clean_below(
        &self,
        lease: &Lease,
        base: &ManifestRef,
        position: LogPosition,
    ) -> Result<Cleaned> {
        self.with_current(lease, |row, _| {
            let raised = Cleaned {
                base: base.clone(),
                position,
            };
            match (&row.cleaned, row.ship_cap) {
                (Some(cleaned), _) if cleaned.position >= position => Ok(cleaned.clone()),
                // Held below the cap, on the record to be written (H).
                (_, Some(cap)) if position > cap => Err(CoordinatorError::CleanAboveCap {
                    key: lease.key.clone(),
                    asked: position,
                    cap,
                }),
                _ => {
                    row.cleaned = Some(raised.clone());
                    Ok(raised)
                }
            }
        })
    }

    async fn shipping(&self, key: &PartitionKey) -> Result<Shipping> {
        self.with_row(key, |row, _| Ok(row.shipping()))
    }

    async fn hold_for_shipping(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        cap: LogPosition,
    ) -> Result<Shipping> {
        self.with_row(key, |row, _| {
            let facts = row.ship_facts(LogPosition(0), LogPosition(0));
            if let Ship::Write = hold_decision(key, incarnation, cap, &facts)? {
                let lowest = row.history.first().map(|row| row.position);
                row.ship_hold_from = Some(lowest.unwrap_or(LogPosition(row.log_position.0 + 1)));
                row.ship_cap = Some(cap);
            }
            Ok(row.shipping())
        })
    }

    async fn record_base(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: &ShipBase,
    ) -> Result<Shipping> {
        checked_ship_base(base)?;
        self.with_row(key, |row, _| {
            let facts = row.ship_facts(base.position, base.checkpoint_at);
            if let Ship::Write = base_decision(key, incarnation, base, &facts)? {
                row.ship_base = Some(base.clone());
                row.ship_cap = Some(base.checkpoint_at);
                row.ship_run = Some(ShipRun {
                    base: base.position,
                    shipped: None,
                    stalled: None,
                });
            }
            Ok(row.shipping())
        })
    }

    async fn raise_ship_cap(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        cap: LogPosition,
    ) -> Result<Shipping> {
        self.with_row(key, |row, _| {
            let run = shipper_run(key, incarnation, base, row)?;
            let shipped = run.shipped;
            if row.ship_cap.is_some_and(|stands| stands >= cap) {
                return Ok(row.shipping());
            }
            if shipped.is_none_or(|shipped| cap > shipped) {
                return Err(past_shipped(key, cap, shipped));
            }
            row.ship_cap = Some(cap);
            Ok(row.shipping())
        })
    }

    async fn note_shipped(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        position: LogPosition,
    ) -> Result<Shipping> {
        checked_note(base, position)?;
        self.with_row(key, |row, _| {
            let run = shipper_run(key, incarnation, base, row)?;
            if run.shipped.is_none_or(|shipped| shipped < position) {
                run.shipped = Some(position);
            }
            Ok(row.shipping())
        })
    }

    async fn note_shipped_commit(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        position: LogPosition,
        head: &str,
    ) -> Result<Shipping> {
        checked_note(base, position)?;
        self.with_row(key, |row, _| {
            let standing = shipper_run(key, incarnation, base, row)?.shipped;
            if standing.is_none_or(|shipped| shipped < position) {
                if !holds(&row.history, position, head) {
                    return Err(not_of_history(key, position, head));
                }
                shipper_run(key, incarnation, base, row)?.shipped = Some(position);
            }
            Ok(row.shipping())
        })
    }

    async fn stall_shipping_commit(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        seen: Option<LogPosition>,
        through: Option<(LogPosition, &str)>,
        reason: &str,
    ) -> Result<Shipping> {
        if let Some((through, _)) = through {
            checked_note(base, through)?;
        }
        self.with_row(key, |row, _| {
            let run = shipper_run(key, incarnation, base, row)?;
            if run.stalled.is_some() {
                return Ok(row.shipping());
            }
            if run.shipped != seen {
                return Err(CoordinatorError::ShippedSince {
                    key: key.clone(),
                    seen,
                    shipped: run.shipped,
                });
            }
            let shipped = run.shipped;
            if let Some((position, head)) = through.filter(|(at, _)| shipped < Some(*at)) {
                if !holds(&row.history, position, head) {
                    return Err(not_of_history(key, position, head));
                }
            }
            let run = shipper_run(key, incarnation, base, row)?;
            if let Some((through, _)) = through.filter(|(at, _)| run.shipped < Some(*at)) {
                run.shipped = Some(through);
            }
            run.stalled = Some(reason.to_string());
            Ok(row.shipping())
        })
    }

    async fn stall_shipping(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        seen: Option<LogPosition>,
        through: Option<LogPosition>,
        reason: &str,
    ) -> Result<Shipping> {
        if let Some(through) = through {
            checked_note(base, through)?;
        }
        self.with_row(key, |row, _| {
            let run = shipper_run(key, incarnation, base, row)?;
            if run.stalled.is_some() {
                return Ok(row.shipping());
            }
            if run.shipped != seen {
                return Err(CoordinatorError::ShippedSince {
                    key: key.clone(),
                    seen,
                    shipped: run.shipped,
                });
            }
            if let Some(through) = through.filter(|through| run.shipped < Some(*through)) {
                run.shipped = Some(through);
            }
            run.stalled = Some(reason.to_string());
            Ok(row.shipping())
        })
    }

    async fn commits_after(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        after: LogPosition,
        limit: usize,
    ) -> Result<Vec<RestorePoint>> {
        self.with_row(key, |row, _| {
            same_incarnation(key, incarnation, row.incarnation)?;
            Ok(row
                .history
                .iter()
                .filter(|commit| commit.position > after)
                .take(limit)
                .cloned()
                .collect())
        })
    }

    async fn commits_to_ship(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        seen: Option<LogPosition>,
        limit: usize,
    ) -> Result<Vec<RestorePoint>> {
        let after = seen.unwrap_or(LogPosition(base.0.saturating_sub(1)));
        self.with_row(key, |row, _| {
            let shipped = shipper_run(key, incarnation, base, row)?.shipped;
            if shipped != seen {
                return Err(CoordinatorError::ShippedSince {
                    key: key.clone(),
                    seen,
                    shipped,
                });
            }
            Ok(row
                .history
                .iter()
                .filter(|commit| commit.position > after)
                .take(limit)
                .cloned()
                .collect())
        })
    }

    async fn unshipped(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<Unshipped>> {
        let rows = self.rows.lock().expect("coordinator lock");
        let mut behind: Vec<Unshipped> = rows
            .iter()
            .filter(|(key, _)| after.is_none_or(|after| *key > after))
            .filter_map(|(key, row)| {
                let run = row.ship_run.as_ref().filter(|run| run.stalled.is_none())?;
                let shipped = run.shipped.map_or(run.base.0.saturating_sub(1), |at| at.0);
                (row.log_position.0 > shipped).then(|| Unshipped {
                    key: key.clone(),
                    incarnation: row.incarnation,
                    base: run.base,
                    shipped: run.shipped,
                    committed: row.log_position,
                })
            })
            .collect();
        behind.sort_unstable_by(|one, other| one.key.cmp(&other.key));
        behind.truncate(limit);
        Ok(behind)
    }

    async fn committed(&self, key: &PartitionKey) -> Result<Option<Committed>> {
        Ok(self
            .rows
            .lock()
            .expect("coordinator lock")
            .get(key)
            .map(Row::committed))
    }

    async fn committed_held(
        &self,
        key: &PartitionKey,
    ) -> Result<Option<(Committed, Option<NodeId>)>> {
        let now = self.clock.now();
        let rows = self.rows.lock().expect("coordinator lock");
        Ok(rows.get(key).map(|row| {
            let holder = row
                .lease
                .as_ref()
                .filter(|(_, expires_at)| *expires_at > now)
                .map(|(holder, _)| holder.clone());
            (row.committed(), holder)
        }))
    }

    async fn partitions(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<PartitionKey>> {
        let rows = self.rows.lock().expect("coordinator lock");
        let mut keys: Vec<PartitionKey> = rows
            .keys()
            .filter(|key| after.is_none_or(|after| *key > after))
            .cloned()
            .collect();
        keys.sort_unstable();
        keys.truncate(limit);
        Ok(keys)
    }

    async fn ping(&self) -> Result<()> {
        Ok(())
    }

    async fn announce(&self, node: &NodeId, versions: Versions) -> Result<u16> {
        let mut nodes = self.nodes.lock().expect("coordinator lock");
        nodes.insert(node.clone(), (versions, self.now()));
        Ok(*self.format.lock().expect("coordinator lock"))
    }

    async fn depart(&self, node: &NodeId) -> Result<()> {
        self.nodes.lock().expect("coordinator lock").remove(node);
        Ok(())
    }

    async fn oldest(&self) -> Result<Option<Versions>> {
        Ok(self
            .nodes
            .lock()
            .expect("coordinator lock")
            .values()
            .map(|(versions, _)| *versions)
            .reduce(Versions::least))
    }

    async fn older_node(&self, protocol: u16, seen_within: Duration) -> Result<Option<OlderNode>> {
        let since = chrono::Duration::from_std(seen_within)
            .ok()
            .and_then(|within| self.now().checked_sub_signed(within));
        let nodes = self.nodes.lock().expect("coordinator lock");
        Ok(nodes
            .iter()
            .filter(|(_, (versions, seen))| {
                versions.protocol < protocol && since.is_none_or(|since| *seen >= since)
            })
            .max_by_key(|(_, (_, seen))| *seen)
            .map(|(node, (versions, seen))| OlderNode {
                node: node.clone(),
                protocol: versions.protocol,
                seen_at: *seen,
            }))
    }

    async fn format(&self) -> Result<u16> {
        Ok(*self.format.lock().expect("coordinator lock"))
    }

    async fn raise_format(&self, format: u16) -> Result<u16> {
        let nodes = self.nodes.lock().expect("coordinator lock");
        let mut current = self.format.lock().expect("coordinator lock");
        if *current < format && nodes.values().all(|(node, _)| node.format >= format) {
            *current = format;
        }
        Ok(*current)
    }

    async fn issue_key(
        &self,
        tenant: &TenantId,
        id: Uuid,
        hash: &KeyHash,
    ) -> Result<Option<TenantKey>> {
        let rows = self.rows.lock().expect("coordinator lock");
        if !rows.keys().any(|key| &key.tenant == tenant) {
            return Ok(None);
        }
        let issued = TenantKey {
            id,
            created: self.now(),
            hash: *hash,
        };
        let mut keys = self.keys.lock().expect("coordinator lock");
        if keys
            .iter()
            .any(|(_, kept, key)| kept == hash || key.id == id)
        {
            return Err(CoordinatorError::InvalidArgument(
                "a key with this id or secret is already kept".into(),
            ));
        }
        keys.push((tenant.clone(), *hash, issued.clone()));
        Ok(Some(issued))
    }

    async fn keys(&self, tenant: &TenantId) -> Result<Vec<TenantKey>> {
        Ok(self
            .keys
            .lock()
            .expect("coordinator lock")
            .iter()
            .filter(|(of, ..)| of == tenant)
            .map(|(.., key)| key.clone())
            .collect())
    }

    async fn revoke_key(&self, tenant: &TenantId, id: Uuid) -> Result<bool> {
        let mut keys = self.keys.lock().expect("coordinator lock");
        let before = keys.len();
        keys.retain(|(of, _, key)| !(of == tenant && key.id == id));
        Ok(keys.len() < before)
    }

    async fn key_tenant(&self, hash: &KeyHash) -> Result<Option<TenantId>> {
        Ok(self
            .keys
            .lock()
            .expect("coordinator lock")
            .iter()
            .find(|(_, kept, _)| kept == hash)
            .map(|(tenant, ..)| tenant.clone()))
    }

    async fn restore_point(
        &self,
        key: &PartitionKey,
        point: Point,
        window: Duration,
    ) -> Result<Option<RestorePoint>> {
        self.with_row(key, |row, now| {
            let start = window_start(now, window)?;
            let reachable = row.reachable(start);
            Ok(match point {
                Point::At(at) if at > now || at < start => None,
                Point::At(at) => reachable.iter().rev().find(|commit| commit.at <= at),
                Point::Position(position) => {
                    reachable.iter().find(|commit| commit.position == position)
                }
            }
            .cloned())
        })
        .or_else(unknown_is_none)
    }

    async fn restore_points(
        &self,
        key: &PartitionKey,
        window: Duration,
    ) -> Result<Option<(RestorePoint, RestorePoint)>> {
        self.with_row(key, |row, now| {
            let reachable = row.reachable(window_start(now, window)?);
            Ok(reachable.first().cloned().zip(reachable.last().cloned()))
        })
        .or_else(unknown_is_none)
    }

    async fn forget_history(&self, key: &PartitionKey, window: Duration) -> Result<u64> {
        self.with_row(key, |row, now| {
            let start = window_start(now, window)?;
            let unreachable = row.history.len() - row.reachable(start).len();
            // Nothing from the floor shipping needs: what its run shipped,
            // whose row a checkpoint made on its link is checked against
            // (DW-1350), else from its base, else from its hold.
            let floor = row
                .ship_run
                .as_ref()
                .and_then(|run| run.shipped)
                .or(row.ship_base.as_ref().map(|base| base.position))
                .or(row.ship_hold_from);
            let below = floor.map_or(row.history.len(), |floor| {
                row.history
                    .partition_point(|commit| commit.position < floor)
            });
            let forgotten = unreachable.min(below);
            row.history.drain(..forgotten);
            let kept_since = window_start(now, RESTORES_KEPT_FOR)?;
            row.restores.retain(|(at, _)| *at >= kept_since);
            Ok(forgotten as u64)
        })
        .or_else(|error| unknown_is_none::<()>(error).map(|_| 0))
    }

    async fn restored(&self, key: &PartitionKey, request: RequestId) -> Result<Option<Restored>> {
        self.with_row(key, |row, now| {
            let kept_since = window_start(now, RESTORES_KEPT_FOR)?;
            Ok(row
                .restores
                .iter()
                .filter(|(at, _)| *at >= kept_since)
                .map(|(_, restored)| restored)
                .find(|restored| restored.restore.request == request)
                .cloned())
        })
        .or_else(unknown_is_none)
    }

    /// Nothing is kept of a partition removed here: its row, history and
    /// restores and all, go together.
    async fn forget_removed(
        &self,
        _key: &PartitionKey,
        _after: Option<Forgotten>,
        _limit: usize,
    ) -> Result<Option<Forgotten>> {
        Ok(None)
    }

    async fn forget_restores(&self) -> Result<u64> {
        let kept_since = window_start(self.now(), RESTORES_KEPT_FOR)?;
        let mut rows = self.rows.lock().expect("coordinator lock");
        Ok(rows
            .values_mut()
            .map(|row| {
                let before = row.restores.len();
                row.restores.retain(|(at, _)| *at >= kept_since);
                (before - row.restores.len()) as u64
            })
            .sum())
    }

    async fn backup_ages(&self, worst: usize, overdue_over: Duration) -> Result<BackupAges> {
        let now = self.now();
        let rows = self.rows.lock().expect("coordinator lock");
        // Each tenant as of the partition it has gone longest without a
        // backup of: from its last, or from its first commit if none.
        let mut since: BTreeMap<&TenantId, DateTime<Utc>> = BTreeMap::new();
        for (key, row) in rows.iter().filter(|(_, row)| row.manifest.is_some()) {
            let at = row
                .backed_up_at
                .or_else(|| row.history.first().map(|first| first.at))
                .unwrap_or(DateTime::UNIX_EPOCH);
            let oldest = since.entry(&key.tenant).or_insert(at);
            *oldest = (*oldest).min(at);
        }
        let mut ages: Vec<(TenantId, Duration)> = since
            .into_iter()
            .map(|(tenant, at)| (tenant.clone(), (now - at).to_std().unwrap_or_default()))
            .collect();
        let overdue = ages.iter().filter(|(_, age)| *age > overdue_over).count();
        let tenants = ages.len();
        ages.sort_by(|(a, x), (b, y)| y.cmp(x).then_with(|| a.cmp(b)));
        ages.truncate(worst);
        Ok(BackupAges {
            tenants: tenants as u64,
            overdue: overdue as u64,
            worst: ages,
        })
    }

    async fn purges(&self, due: Duration, lately: Duration) -> Result<Purges> {
        let now = self.now();
        let (due, lately) = (window_start(now, due)?, window_start(now, lately)?);
        let purges = self.purges.lock().expect("coordinator lock");
        let mut found = Purges::default();
        for (tenant, purge) in purges.iter() {
            match purge.purged {
                None if purge.requested <= due => found.due.push(tenant.clone()),
                Some(purged) if purged >= lately => found.lately.push(tenant.clone()),
                _ => {}
            }
        }
        found.due.sort();
        found.lately.sort();
        Ok(found)
    }

    async fn claim_purge(
        &self,
        tenant: &TenantId,
        due: Duration,
        hold: Duration,
    ) -> Result<Option<PurgeClaim>> {
        let now = self.now();
        let until = expiry(now, checked_hold(hold)?)?;
        let due = window_start(now, due)?;
        let mut purges = self.purges.lock().expect("coordinator lock");
        let Some(purge) = purges.get_mut(tenant).filter(|purge| {
            purge.purged.is_none()
                && purge.requested <= due
                && purge.claim.is_none_or(|(_, until)| until < now)
        }) else {
            return Ok(None);
        };
        let id = Uuid::new_v4();
        purge.claim = Some((id, until));
        Ok(Some(PurgeClaim {
            id,
            removed: purge.removed.clone(),
        }))
    }

    async fn release_purge(&self, tenant: &TenantId, claim: Uuid) -> Result<()> {
        let mut purges = self.purges.lock().expect("coordinator lock");
        let held = purges.get_mut(tenant).filter(|purge| {
            purge.purged.is_none() && purge.claim.is_some_and(|(held, _)| held == claim)
        });
        if let Some(purge) = held {
            purge.claim = None;
        }
        Ok(())
    }

    async fn renew_purge(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        let until = expiry(self.now(), checked_hold(hold)?)?;
        let rows = self.rows.lock().expect("coordinator lock");
        let mut purges = self.purges.lock().expect("coordinator lock");
        let held = purges
            .get_mut(tenant)
            .filter(|purge| {
                purge.purged.is_none() && purge.claim.is_some_and(|(held, _)| held == claim)
            })
            .filter(|_| !rows.keys().any(|key| &key.tenant == tenant));
        let renewed = held.is_some();
        if let Some(purge) = held {
            purge.claim = Some((claim, until));
        }
        Ok(renewed)
    }

    async fn purged(&self, tenant: &TenantId, claim: Uuid, forget_after: Duration) -> Result<()> {
        let now = self.now();
        let forgotten = window_start(now, forget_after)?;
        let mut purges = self.purges.lock().expect("coordinator lock");
        let held = purges.get_mut(tenant).filter(|purge| {
            purge.purged.is_none() && purge.claim.is_some_and(|(held, _)| held == claim)
        });
        if let Some(purge) = held {
            purge.purged = Some(now);
            purge.looked = Some(now);
            purge.claim = None;
        }
        purges.retain(|_, purge| purge.purged.is_none_or(|purged| purged >= forgotten));
        Ok(())
    }

    async fn reopen_purge(&self, tenant: &TenantId) -> Result<bool> {
        let rows = self.rows.lock().expect("coordinator lock");
        let mut purges = self.purges.lock().expect("coordinator lock");
        let done = purges
            .get_mut(tenant)
            .filter(|purge| purge.purged.is_some())
            .filter(|_| !rows.keys().any(|key| &key.tenant == tenant));
        let reopened = done.is_some();
        if let Some(purge) = done {
            purge.purged = None;
            purge.claim = None;
        }
        Ok(reopened)
    }

    async fn look_overs(
        &self,
        lately: Duration,
        every: Duration,
        limit: usize,
    ) -> Result<Vec<Removed>> {
        let now = self.now();
        let (lately, since) = (window_start(now, lately)?, window_start(now, every)?);
        let mut purges = self.purges.lock().expect("coordinator lock");
        let mut due: Vec<&mut Purge> = purges
            .values_mut()
            .filter(|purge| purge.purged.is_some_and(|purged| purged >= lately))
            .filter(|purge| purge.looked.is_none_or(|looked| looked <= since))
            .collect();
        due.sort_by(|a, b| (a.looked, &a.removed.tenant).cmp(&(b.looked, &b.removed.tenant)));
        Ok(due
            .into_iter()
            .take(limit)
            .map(|purge| {
                purge.looked = Some(now);
                purge.removed.clone()
            })
            .collect())
    }

    async fn claim_backup(
        &self,
        tenant: &TenantId,
        claim: Uuid,
        due: Option<Duration>,
        hold: Duration,
    ) -> Result<bool> {
        let now = self.now();
        let until = expiry(now, checked_hold(hold)?)?;
        let since = due.map(|due| window_start(now, due)).transpose()?;
        let mut rows = self.rows.lock().expect("coordinator lock");
        let mut rows: Vec<&mut Row> = rows
            .iter_mut()
            .filter(|(key, _)| &key.tenant == tenant)
            .map(|(_, row)| row)
            .collect();
        let takeable = |row: &&mut Row| match row.backup_claim {
            Some((held, _)) if held == claim => true,
            held => {
                held.is_none_or(|(_, until)| until < now)
                    && since.is_none_or(|since| row.backed_up_at.is_none_or(|at| at <= since))
            }
        };
        if rows.is_empty() || !rows.iter().all(takeable) {
            return Ok(false);
        }
        for row in &mut rows {
            row.backup_claim = Some((claim, until));
        }
        Ok(true)
    }

    async fn renew_backup(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        let until = expiry(self.now(), checked_hold(hold)?)?;
        let mut rows = self.rows.lock().expect("coordinator lock");
        let held = rows.iter_mut().filter(|(key, row)| {
            &key.tenant == tenant && row.backup_claim.is_some_and(|(held, _)| held == claim)
        });
        let mut renewed = false;
        for (_, row) in held {
            row.backup_claim = Some((claim, until));
            renewed = true;
        }
        Ok(renewed)
    }

    async fn release_backup(&self, tenant: &TenantId, claim: Uuid, made: bool) -> Result<()> {
        let now = self.now();
        let mut rows = self.rows.lock().expect("coordinator lock");
        let held = rows.iter_mut().filter(|(key, row)| {
            &key.tenant == tenant && row.backup_claim.is_some_and(|(held, _)| held == claim)
        });
        for (_, row) in held {
            row.backup_claim = None;
            if made {
                row.backed_up_at = Some(now);
            }
        }
        Ok(())
    }

    async fn restore_window(&self, tenant: &TenantId) -> Result<Option<Duration>> {
        Ok(self
            .rows
            .lock()
            .expect("coordinator lock")
            .iter()
            .find(|(key, _)| &key.tenant == tenant)
            .and_then(|(_, row)| row.restore_window))
    }

    async fn set_restore_window(
        &self,
        tenant: &TenantId,
        window: Option<Duration>,
    ) -> Result<bool> {
        let window = window.map(checked_window).transpose()?;
        let mut rows = self.rows.lock().expect("coordinator lock");
        let mut found = false;
        for (_, row) in rows.iter_mut().filter(|(key, _)| &key.tenant == tenant) {
            row.restore_window = window;
            found = true;
        }
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever its clock says, to the nanosecond on some machines, the
    /// times it hands out are to the microsecond, as those Postgres hands
    /// out are: a restore point's time is the one a restore to it records.
    #[tokio::test]
    async fn the_times_it_hands_out_are_to_the_microsecond() {
        let fine = DateTime::<Utc>::from_timestamp(1_760_000_000, 123_456_789).unwrap();
        let c = MemoryCoordinator::new(Arc::new(ManualClock::starting_at(fine)));
        let key = PartitionKey {
            tenant: TenantId::new("acme").unwrap(),
            partition: vellev_core::Partition::DEFAULT,
        };
        c.register(&key).await.unwrap();
        let holder = NodeId::generate("a");
        let Acquired::Lease { lease, .. } = c
            .acquire(&key, &holder, Duration::from_secs(30))
            .await
            .unwrap()
        else {
            panic!("not leased");
        };
        let first = Commit {
            after: None,
            log_position: LogPosition(1),
            manifest: Some(ManifestRef("m1".into())),
            restore: None,
            adopting: None,
        };
        c.commit(&lease, first).await.unwrap();
        let hour = Duration::from_secs(60 * 60);
        let (_, latest) = c.restore_points(&key, hour).await.unwrap().unwrap();
        assert_eq!(latest.at.timestamp_subsec_nanos(), 123_456_000);
    }

    /// As Postgres does: see the test of the same name among its own.
    #[tokio::test]
    async fn a_lease_moved_on_gives_up_nothing() {
        let c = MemoryCoordinator::new(Arc::new(ManualClock::starting_at(Utc::now())));
        let key = PartitionKey {
            tenant: TenantId::new("acme").unwrap(),
            partition: vellev_core::Partition::DEFAULT,
        };
        c.register(&key).await.unwrap();
        let holder = NodeId::generate("a");
        let ttl = Duration::from_secs(30);
        let Acquired::Lease { lease: first, .. } = c.acquire(&key, &holder, ttl).await.unwrap()
        else {
            panic!("not leased");
        };
        let to_be = Adoption {
            lineage: Lineage(Uuid::new_v4()),
            at: LogPosition(1),
            keys: Vec::new(),
            restore_window: None,
        };
        assert!(c.adopt_on_commit(&first, &to_be).await.unwrap());
        let Acquired::Lease { lease: second, .. } = c.acquire(&key, &holder, ttl).await.unwrap()
        else {
            panic!("not leased");
        };
        assert_ne!(second.generation, first.generation);

        c.adopt_no_more(&first).await.unwrap();
        assert!(c.rows.lock().unwrap()[&key].adopting.is_some());
    }

    /// An adoption is noted only on a tenant that has not committed, and
    /// the commit that makes it is the first: should one be found noted on
    /// a partition that has committed since, as nothing writes it, it is
    /// a note of a lease that is no more, and no commit makes it.
    #[tokio::test]
    async fn an_adoption_noted_on_a_partition_that_has_committed_is_never_made() {
        let clock = Arc::new(ManualClock::starting_at(Utc::now()));
        let c = MemoryCoordinator::new(clock);
        let key = PartitionKey {
            tenant: TenantId::new("acme").unwrap(),
            partition: vellev_core::Partition::DEFAULT,
        };
        c.register(&key).await.unwrap();
        let holder = NodeId::generate("a");
        let Acquired::Lease { lease, .. } = c
            .acquire(&key, &holder, Duration::from_secs(30))
            .await
            .unwrap()
        else {
            panic!("not leased");
        };
        let own = c.identity(&key.tenant).await.unwrap().unwrap().lineage;
        let to_be = Adoption {
            lineage: Lineage(Uuid::new_v4()),
            at: LogPosition(2),
            keys: Vec::new(),
            restore_window: None,
        };
        assert!(c.adopt_on_commit(&lease, &to_be).await.unwrap());
        {
            let mut rows = c.rows.lock().unwrap();
            let row = rows.get_mut(&key).unwrap();
            row.log_position = LogPosition(1);
            assert!(row.adopting.is_some());
        }
        let restoring = Commit {
            after: None,
            log_position: LogPosition(2),
            manifest: Some(ManifestRef("restored".into())),
            restore: Some(super::super::Restore {
                request: vellev_core::RequestId::generate(),
                asked: [0; 32],
                from: LogPosition(0),
                from_at: Utc::now(),
            }),
            adopting: Some(to_be.lineage),
        };
        let refused = c.commit(&lease, restoring).await;
        assert!(
            matches!(refused, Err(CoordinatorError::Unadopted(_))),
            "{refused:?}"
        );
        assert_eq!(c.identity(&key.tenant).await.unwrap().unwrap().lineage, own);
        let plain = Commit {
            after: None,
            log_position: LogPosition(2),
            manifest: Some(ManifestRef("m2".into())),
            restore: None,
            adopting: None,
        };
        c.commit(&lease, plain).await.unwrap();
        assert_eq!(c.identity(&key.tenant).await.unwrap().unwrap().lineage, own);
        assert_eq!(
            c.committed(&key).await.unwrap().map(|at| at.log_position),
            Some(LogPosition(2))
        );
    }
}
