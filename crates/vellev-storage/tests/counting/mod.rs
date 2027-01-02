//! A coordinator that counts the reads of a partition's committed state
//! and holder made through it, and otherwise passes every call on
//! (DW-1190). Made from `Bounded`'s impl, so it passes on every method of
//! the trait. A test can hold the next `committed_held` after it has read
//! its answer (`hold_next_held`), to move a lease while a read waits.
//!
//! The answers of `committed` can also be scripted (DW-1190): `answer_as`
//! has every one say the state it is given, as a coordinator restored to an
//! earlier time does, and `script_committed` gives the next few calls a step
//! each, to answer with an earlier state or to run something between two
//! answers.

#![allow(dead_code, unused_imports)]

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Notify;
use uuid::Uuid;
use vellev_core::{NodeId, RequestId, TenantId};
use vellev_storage::coordinator::{
    Acquired, Adoption, BackupAges, Cleaned, ClusterId, Commit, Committed, Coordinator,
    CoordinatorError, Era, Forgotten, Identity, Incarnation, KeyHash, Lease, LogPosition,
    ManifestRef, OlderNode, PartitionKey, Point, PurgeClaim, Purges, Removed, RestorePoint,
    Restored, ShipBase, Shipping, TenantKey, Unshipped, Versions,
};

type Result<T> = std::result::Result<T, CoordinatorError>;

/// Calls to `committed`, to `holder` and to `committed_held`, each counted
/// apart, over `inner`.
#[derive(Debug)]
pub struct Counting {
    inner: Arc<dyn Coordinator>,
    committed: AtomicUsize,
    holder: AtomicUsize,
    held: AtomicUsize,
    hold: Mutex<Option<Hold>>,
    /// What every `committed` says while it is set.
    restored: Mutex<Option<Committed>>,
    /// What the next calls of `committed` do, one step each.
    script: Mutex<VecDeque<Step>>,
}

/// A stop armed after the next `committed_held` has answered: the call
/// says it reached the stop, then waits to be let go.
#[derive(Debug)]
struct Hold {
    reached: Arc<Notify>,
    release: Arc<Notify>,
}

/// Something a test runs inside a call of `committed`.
pub type Run = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

/// What one call of `committed` does.
pub enum Step {
    /// Say this, and ask nothing.
    Say(Committed),
    /// Run this first, then answer as a call with no step does.
    Before(Run),
    /// Answer as a call with no step does, then run this, then return the
    /// answer: what it was answered with has by then been moved past.
    After(Run),
}

impl std::fmt::Debug for Step {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Step::Say(_) => "Say",
            Step::Before(_) => "Before",
            Step::After(_) => "After",
        })
    }
}

impl Counting {
    pub fn over(inner: Arc<dyn Coordinator>) -> Self {
        Self {
            inner,
            committed: AtomicUsize::new(0),
            holder: AtomicUsize::new(0),
            held: AtomicUsize::new(0),
            hold: Mutex::new(None),
            restored: Mutex::new(None),
            script: Mutex::new(VecDeque::new()),
        }
    }

    /// Have every `committed` say `state`, as a coordinator restored to an
    /// earlier time does, or, with none, ask `inner` again.
    pub fn answer_as(&self, state: Option<Committed>) {
        *self.restored.lock().unwrap() = state;
    }

    /// Give the next calls of `committed` a step each, in this order.
    pub fn script_committed(&self, steps: Vec<Step>) {
        self.script.lock().unwrap().extend(steps);
    }

    /// Hold the next `committed_held` after it has read its answer, and
    /// before it returns it. The first notify is given once the call is
    /// held; the second lets it go, and may be given before it is held.
    pub fn hold_next_held(&self) -> (Arc<Notify>, Arc<Notify>) {
        let (reached, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        *self.hold.lock().unwrap() = Some(Hold {
            reached: reached.clone(),
            release: release.clone(),
        });
        (reached, release)
    }

    /// Calls of `committed` so far.
    pub fn committed_calls(&self) -> usize {
        self.committed.load(Ordering::SeqCst)
    }

    /// Calls of `holder` so far.
    pub fn holder_calls(&self) -> usize {
        self.holder.load(Ordering::SeqCst)
    }

    /// Calls of `committed_held` so far.
    pub fn held_calls(&self) -> usize {
        self.held.load(Ordering::SeqCst)
    }

    /// What a call of `committed` with no step answers: what `answer_as` was
    /// given, or what `inner` says.
    async fn answered(&self, key: &PartitionKey) -> Result<Option<Committed>> {
        let restored = self.restored.lock().unwrap().clone();
        match restored {
            Some(state) => Ok(Some(state)),
            None => self.inner.committed(key).await,
        }
    }

    /// Every read of the committed state or the holder, however asked.
    pub fn reads(&self) -> usize {
        self.committed_calls() + self.holder_calls() + self.held_calls()
    }
}

#[async_trait]
impl Coordinator for Counting {
    async fn mark(&self) -> Result<Option<(u64, Era)>> {
        self.inner.mark().await
    }

    async fn raise_mark(&self, at_least: u64) -> Result<Option<(u64, Era)>> {
        self.inner.raise_mark(at_least).await
    }

    async fn register(&self, key: &PartitionKey) -> Result<()> {
        self.inner.register(key).await
    }

    async fn remove(&self, key: &PartitionKey) -> Result<bool> {
        self.inner.remove(key).await
    }

    async fn acquire(
        &self,
        key: &PartitionKey,
        holder: &NodeId,
        ttl: Duration,
    ) -> Result<Acquired> {
        self.inner.acquire(key, holder, ttl).await
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<Lease> {
        self.inner.renew(lease, ttl).await
    }

    async fn release(&self, lease: &Lease) -> Result<()> {
        self.inner.release(lease).await
    }

    async fn commit(&self, lease: &Lease, commit: Commit) -> Result<Committed> {
        self.inner.commit(lease, commit).await
    }

    async fn holder(&self, key: &PartitionKey) -> Result<Option<NodeId>> {
        self.holder.fetch_add(1, Ordering::SeqCst);
        self.inner.holder(key).await
    }

    async fn committed(&self, key: &PartitionKey) -> Result<Option<Committed>> {
        self.committed.fetch_add(1, Ordering::SeqCst);
        let step = self.script.lock().unwrap().pop_front();
        match step {
            None => self.answered(key).await,
            Some(Step::Say(state)) => Ok(Some(state)),
            Some(Step::Before(run)) => {
                run().await;
                self.answered(key).await
            }
            Some(Step::After(run)) => {
                let said = self.answered(key).await;
                run().await;
                said
            }
        }
    }

    async fn committed_held(
        &self,
        key: &PartitionKey,
    ) -> Result<Option<(Committed, Option<NodeId>)>> {
        self.held.fetch_add(1, Ordering::SeqCst);
        let answer = self.inner.committed_held(key).await;
        let hold = self.hold.lock().unwrap().take();
        if let Some(hold) = hold {
            hold.reached.notify_one();
            hold.release.notified().await;
        }
        answer
    }

    async fn cleaned(&self, key: &PartitionKey) -> Result<Option<Cleaned>> {
        self.inner.cleaned(key).await
    }

    async fn clean_below(
        &self,
        lease: &Lease,
        base: &ManifestRef,
        position: LogPosition,
    ) -> Result<Cleaned> {
        self.inner.clean_below(lease, base, position).await
    }

    async fn shipping(&self, key: &PartitionKey) -> Result<Shipping> {
        self.inner.shipping(key).await
    }
    async fn hold_for_shipping(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        cap: LogPosition,
    ) -> Result<Shipping> {
        self.inner.hold_for_shipping(key, incarnation, cap).await
    }
    async fn record_base(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: &ShipBase,
    ) -> Result<Shipping> {
        self.inner.record_base(key, incarnation, base).await
    }
    async fn raise_ship_cap(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        cap: LogPosition,
    ) -> Result<Shipping> {
        self.inner.raise_ship_cap(key, incarnation, base, cap).await
    }
    async fn note_shipped(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        position: LogPosition,
    ) -> Result<Shipping> {
        self.inner
            .note_shipped(key, incarnation, base, position)
            .await
    }
    async fn note_shipped_commit(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        position: LogPosition,
        head: &str,
    ) -> Result<Shipping> {
        self.inner
            .note_shipped_commit(key, incarnation, base, position, head)
            .await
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
        self.inner
            .stall_shipping(key, incarnation, base, seen, through, reason)
            .await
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
        self.inner
            .stall_shipping_commit(key, incarnation, base, seen, through, reason)
            .await
    }

    async fn commits_after(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        after: LogPosition,
        limit: usize,
    ) -> Result<Vec<RestorePoint>> {
        self.inner
            .commits_after(key, incarnation, after, limit)
            .await
    }

    async fn commits_to_ship(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        seen: Option<LogPosition>,
        limit: usize,
    ) -> Result<Vec<RestorePoint>> {
        self.inner
            .commits_to_ship(key, incarnation, base, seen, limit)
            .await
    }

    async fn unshipped(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<Unshipped>> {
        self.inner.unshipped(after, limit).await
    }

    async fn partitions(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<PartitionKey>> {
        self.inner.partitions(after, limit).await
    }

    async fn ping(&self) -> Result<()> {
        self.inner.ping().await
    }

    async fn announce(&self, node: &NodeId, versions: Versions) -> Result<u16> {
        self.inner.announce(node, versions).await
    }

    async fn depart(&self, node: &NodeId) -> Result<()> {
        self.inner.depart(node).await
    }

    async fn older_node(&self, protocol: u16, seen_within: Duration) -> Result<Option<OlderNode>> {
        self.inner.older_node(protocol, seen_within).await
    }

    async fn oldest(&self) -> Result<Option<Versions>> {
        self.inner.oldest().await
    }

    async fn format(&self) -> Result<u16> {
        self.inner.format().await
    }

    async fn raise_format(&self, format: u16) -> Result<u16> {
        self.inner.raise_format(format).await
    }

    async fn issue_key(
        &self,
        tenant: &TenantId,
        id: Uuid,
        hash: &KeyHash,
    ) -> Result<Option<TenantKey>> {
        self.inner.issue_key(tenant, id, hash).await
    }

    async fn keys(&self, tenant: &TenantId) -> Result<Vec<TenantKey>> {
        self.inner.keys(tenant).await
    }

    async fn revoke_key(&self, tenant: &TenantId, id: Uuid) -> Result<bool> {
        self.inner.revoke_key(tenant, id).await
    }

    async fn key_tenant(&self, hash: &KeyHash) -> Result<Option<TenantId>> {
        self.inner.key_tenant(hash).await
    }

    async fn restore_point(
        &self,
        key: &PartitionKey,
        point: Point,
        window: Duration,
    ) -> Result<Option<RestorePoint>> {
        self.inner.restore_point(key, point, window).await
    }

    async fn restore_points(
        &self,
        key: &PartitionKey,
        window: Duration,
    ) -> Result<Option<(RestorePoint, RestorePoint)>> {
        self.inner.restore_points(key, window).await
    }

    async fn forget_history(&self, key: &PartitionKey, window: Duration) -> Result<u64> {
        self.inner.forget_history(key, window).await
    }

    async fn restored(&self, key: &PartitionKey, request: RequestId) -> Result<Option<Restored>> {
        self.inner.restored(key, request).await
    }

    async fn forget_removed(
        &self,
        key: &PartitionKey,
        after: Option<Forgotten>,
        limit: usize,
    ) -> Result<Option<Forgotten>> {
        self.inner.forget_removed(key, after, limit).await
    }

    async fn forget_restores(&self) -> Result<u64> {
        self.inner.forget_restores().await
    }

    async fn identity(&self, tenant: &TenantId) -> Result<Option<Identity>> {
        self.inner.identity(tenant).await
    }

    async fn cluster(&self) -> Result<ClusterId> {
        self.inner.cluster().await
    }

    async fn adopt_on_commit(&self, lease: &Lease, adoption: &Adoption) -> Result<bool> {
        self.inner.adopt_on_commit(lease, adoption).await
    }

    async fn adopt_no_more(&self, lease: &Lease) -> Result<()> {
        self.inner.adopt_no_more(lease).await
    }

    async fn claim_backup(
        &self,
        tenant: &TenantId,
        claim: Uuid,
        due: Option<Duration>,
        hold: Duration,
    ) -> Result<bool> {
        self.inner.claim_backup(tenant, claim, due, hold).await
    }

    async fn renew_backup(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        self.inner.renew_backup(tenant, claim, hold).await
    }

    async fn release_backup(&self, tenant: &TenantId, claim: Uuid, made: bool) -> Result<()> {
        self.inner.release_backup(tenant, claim, made).await
    }

    async fn backup_ages(&self, worst: usize, overdue_over: Duration) -> Result<BackupAges> {
        self.inner.backup_ages(worst, overdue_over).await
    }

    async fn purges(&self, due: Duration, lately: Duration) -> Result<Purges> {
        self.inner.purges(due, lately).await
    }

    async fn claim_purge(
        &self,
        tenant: &TenantId,
        due: Duration,
        hold: Duration,
    ) -> Result<Option<PurgeClaim>> {
        self.inner.claim_purge(tenant, due, hold).await
    }

    async fn renew_purge(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        self.inner.renew_purge(tenant, claim, hold).await
    }

    async fn release_purge(&self, tenant: &TenantId, claim: Uuid) -> Result<()> {
        self.inner.release_purge(tenant, claim).await
    }

    async fn reopen_purge(&self, tenant: &TenantId) -> Result<bool> {
        self.inner.reopen_purge(tenant).await
    }

    async fn look_overs(
        &self,
        lately: Duration,
        every: Duration,
        limit: usize,
    ) -> Result<Vec<Removed>> {
        self.inner.look_overs(lately, every, limit).await
    }

    async fn purged(&self, tenant: &TenantId, claim: Uuid, forget_after: Duration) -> Result<()> {
        self.inner.purged(tenant, claim, forget_after).await
    }

    async fn restore_window(&self, tenant: &TenantId) -> Result<Option<Duration>> {
        self.inner.restore_window(tenant).await
    }

    async fn set_restore_window(
        &self,
        tenant: &TenantId,
        window: Option<Duration>,
    ) -> Result<bool> {
        self.inner.set_restore_window(tenant, window).await
    }
}
