use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use uuid::Uuid;
use vellev_core::{NodeId, RequestId, TenantId};

use crate::failures::{CoordinatorFault, CoordinatorOp, Failures};

use super::{
    Acquired, Adoption, BackupAges, Cleaned, ClusterId, Commit, Committed, Coordinator,
    CoordinatorError, Era, Forgotten, Identity, Incarnation, KeyHash, Lease, LogPosition,
    ManifestRef, OlderNode, PartitionKey, Point, PurgeClaim, Purges, Removed, RestorePoint,
    Restored, Result, ShipBase, Shipping, TenantKey, Unshipped, Versions,
};

/// A coordinator whose every call is given up once it has gone unanswered
/// for `within`, as a backend failure: its outcome is unknown, as when a
/// connection drops. A connection that stops answering without closing,
/// which nothing else notices for many minutes, then holds up nothing.
#[derive(Debug)]
pub struct Bounded {
    inner: Arc<dyn Coordinator>,
    within: Duration,
}

impl Bounded {
    pub fn new(inner: Arc<dyn Coordinator>, within: Duration) -> Self {
        Self { inner, within }
    }

    async fn bounded<T>(
        &self,
        op: CoordinatorOp,
        call: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let answered = tokio::time::timeout(self.within, call)
            .await
            .unwrap_or_else(|_| {
                let reason = format!("the coordinator did not answer within {:?}", self.within);
                Err(CoordinatorError::backend(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    reason,
                )))
            });
        if let Err(CoordinatorError::Backend(source)) = &answered {
            let timed_out = source
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut);
            Failures::process().coordinator_failed(
                op,
                match timed_out {
                    true => CoordinatorFault::Timeout,
                    false => CoordinatorFault::Other,
                },
            );
        }
        answered
    }
}

#[async_trait]
impl Coordinator for Bounded {
    async fn mark(&self) -> Result<Option<(u64, Era)>> {
        self.bounded(CoordinatorOp::Other, self.inner.mark()).await
    }

    async fn raise_mark(&self, at_least: u64) -> Result<Option<(u64, Era)>> {
        self.bounded(CoordinatorOp::Other, self.inner.raise_mark(at_least))
            .await
    }

    async fn register(&self, key: &PartitionKey) -> Result<()> {
        self.bounded(CoordinatorOp::Other, self.inner.register(key))
            .await
    }

    async fn remove(&self, key: &PartitionKey) -> Result<bool> {
        self.bounded(CoordinatorOp::Other, self.inner.remove(key))
            .await
    }

    async fn acquire(
        &self,
        key: &PartitionKey,
        holder: &NodeId,
        ttl: Duration,
    ) -> Result<Acquired> {
        self.bounded(CoordinatorOp::Acquire, self.inner.acquire(key, holder, ttl))
            .await
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<Lease> {
        self.bounded(CoordinatorOp::Renew, self.inner.renew(lease, ttl))
            .await
    }

    async fn release(&self, lease: &Lease) -> Result<()> {
        self.bounded(CoordinatorOp::Release, self.inner.release(lease))
            .await
    }

    async fn commit(&self, lease: &Lease, commit: Commit) -> Result<Committed> {
        self.bounded(CoordinatorOp::Commit, self.inner.commit(lease, commit))
            .await
    }

    async fn holder(&self, key: &PartitionKey) -> Result<Option<NodeId>> {
        self.bounded(CoordinatorOp::Read, self.inner.holder(key))
            .await
    }

    async fn committed(&self, key: &PartitionKey) -> Result<Option<Committed>> {
        self.bounded(CoordinatorOp::Read, self.inner.committed(key))
            .await
    }

    async fn committed_held(
        &self,
        key: &PartitionKey,
    ) -> Result<Option<(Committed, Option<NodeId>)>> {
        self.bounded(CoordinatorOp::Read, self.inner.committed_held(key))
            .await
    }

    async fn cleaned(&self, key: &PartitionKey) -> Result<Option<Cleaned>> {
        self.bounded(CoordinatorOp::Read, self.inner.cleaned(key))
            .await
    }

    async fn clean_below(
        &self,
        lease: &Lease,
        base: &ManifestRef,
        position: LogPosition,
    ) -> Result<Cleaned> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.clean_below(lease, base, position),
        )
        .await
    }

    async fn shipping(&self, key: &PartitionKey) -> Result<Shipping> {
        self.bounded(CoordinatorOp::Other, self.inner.shipping(key))
            .await
    }
    async fn hold_for_shipping(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        cap: LogPosition,
    ) -> Result<Shipping> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.hold_for_shipping(key, incarnation, cap),
        )
        .await
    }
    async fn record_base(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: &ShipBase,
    ) -> Result<Shipping> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.record_base(key, incarnation, base),
        )
        .await
    }
    async fn raise_ship_cap(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        cap: LogPosition,
    ) -> Result<Shipping> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.raise_ship_cap(key, incarnation, base, cap),
        )
        .await
    }
    async fn note_shipped(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        position: LogPosition,
    ) -> Result<Shipping> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.note_shipped(key, incarnation, base, position),
        )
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
        self.bounded(
            CoordinatorOp::Other,
            self.inner
                .note_shipped_commit(key, incarnation, base, position, head),
        )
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
        self.bounded(
            CoordinatorOp::Other,
            self.inner
                .stall_shipping_commit(key, incarnation, base, seen, through, reason),
        )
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
        self.bounded(
            CoordinatorOp::Other,
            self.inner
                .stall_shipping(key, incarnation, base, seen, through, reason),
        )
        .await
    }

    async fn commits_after(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        after: LogPosition,
        limit: usize,
    ) -> Result<Vec<RestorePoint>> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.commits_after(key, incarnation, after, limit),
        )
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
        self.bounded(
            CoordinatorOp::Other,
            self.inner
                .commits_to_ship(key, incarnation, base, seen, limit),
        )
        .await
    }

    async fn unshipped(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<Unshipped>> {
        self.bounded(CoordinatorOp::Other, self.inner.unshipped(after, limit))
            .await
    }

    async fn partitions(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<PartitionKey>> {
        self.bounded(CoordinatorOp::Other, self.inner.partitions(after, limit))
            .await
    }

    async fn ping(&self) -> Result<()> {
        self.bounded(CoordinatorOp::Other, self.inner.ping()).await
    }

    async fn announce(&self, node: &NodeId, versions: Versions) -> Result<u16> {
        self.bounded(CoordinatorOp::Other, self.inner.announce(node, versions))
            .await
    }

    async fn depart(&self, node: &NodeId) -> Result<()> {
        self.bounded(CoordinatorOp::Other, self.inner.depart(node))
            .await
    }

    async fn older_node(&self, protocol: u16, seen_within: Duration) -> Result<Option<OlderNode>> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.older_node(protocol, seen_within),
        )
        .await
    }

    async fn oldest(&self) -> Result<Option<Versions>> {
        self.bounded(CoordinatorOp::Other, self.inner.oldest())
            .await
    }

    async fn format(&self) -> Result<u16> {
        self.bounded(CoordinatorOp::Other, self.inner.format())
            .await
    }

    async fn raise_format(&self, format: u16) -> Result<u16> {
        self.bounded(CoordinatorOp::Other, self.inner.raise_format(format))
            .await
    }

    async fn issue_key(
        &self,
        tenant: &TenantId,
        id: Uuid,
        hash: &KeyHash,
    ) -> Result<Option<TenantKey>> {
        self.bounded(CoordinatorOp::Other, self.inner.issue_key(tenant, id, hash))
            .await
    }

    async fn keys(&self, tenant: &TenantId) -> Result<Vec<TenantKey>> {
        self.bounded(CoordinatorOp::Other, self.inner.keys(tenant))
            .await
    }

    async fn revoke_key(&self, tenant: &TenantId, id: Uuid) -> Result<bool> {
        self.bounded(CoordinatorOp::Other, self.inner.revoke_key(tenant, id))
            .await
    }

    async fn key_tenant(&self, hash: &KeyHash) -> Result<Option<TenantId>> {
        self.bounded(CoordinatorOp::Other, self.inner.key_tenant(hash))
            .await
    }

    async fn restore_point(
        &self,
        key: &PartitionKey,
        point: Point,
        window: Duration,
    ) -> Result<Option<RestorePoint>> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.restore_point(key, point, window),
        )
        .await
    }

    async fn restore_points(
        &self,
        key: &PartitionKey,
        window: Duration,
    ) -> Result<Option<(RestorePoint, RestorePoint)>> {
        self.bounded(CoordinatorOp::Other, self.inner.restore_points(key, window))
            .await
    }

    async fn forget_history(&self, key: &PartitionKey, window: Duration) -> Result<u64> {
        self.bounded(CoordinatorOp::Other, self.inner.forget_history(key, window))
            .await
    }

    async fn restored(&self, key: &PartitionKey, request: RequestId) -> Result<Option<Restored>> {
        self.bounded(CoordinatorOp::Other, self.inner.restored(key, request))
            .await
    }

    async fn forget_removed(
        &self,
        key: &PartitionKey,
        after: Option<Forgotten>,
        limit: usize,
    ) -> Result<Option<Forgotten>> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.forget_removed(key, after, limit),
        )
        .await
    }

    async fn forget_restores(&self) -> Result<u64> {
        self.bounded(CoordinatorOp::Other, self.inner.forget_restores())
            .await
    }

    async fn identity(&self, tenant: &TenantId) -> Result<Option<Identity>> {
        self.bounded(CoordinatorOp::Other, self.inner.identity(tenant))
            .await
    }

    async fn cluster(&self) -> Result<ClusterId> {
        self.bounded(CoordinatorOp::Other, self.inner.cluster())
            .await
    }

    async fn adopt_on_commit(&self, lease: &Lease, adoption: &Adoption) -> Result<bool> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.adopt_on_commit(lease, adoption),
        )
        .await
    }

    async fn adopt_no_more(&self, lease: &Lease) -> Result<()> {
        self.bounded(CoordinatorOp::Other, self.inner.adopt_no_more(lease))
            .await
    }

    async fn claim_backup(
        &self,
        tenant: &TenantId,
        claim: Uuid,
        due: Option<Duration>,
        hold: Duration,
    ) -> Result<bool> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.claim_backup(tenant, claim, due, hold),
        )
        .await
    }

    async fn renew_backup(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.renew_backup(tenant, claim, hold),
        )
        .await
    }

    async fn release_backup(&self, tenant: &TenantId, claim: Uuid, made: bool) -> Result<()> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.release_backup(tenant, claim, made),
        )
        .await
    }

    async fn backup_ages(&self, worst: usize, overdue_over: Duration) -> Result<BackupAges> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.backup_ages(worst, overdue_over),
        )
        .await
    }

    async fn purges(&self, due: Duration, lately: Duration) -> Result<Purges> {
        self.bounded(CoordinatorOp::Other, self.inner.purges(due, lately))
            .await
    }

    async fn claim_purge(
        &self,
        tenant: &TenantId,
        due: Duration,
        hold: Duration,
    ) -> Result<Option<PurgeClaim>> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.claim_purge(tenant, due, hold),
        )
        .await
    }

    async fn renew_purge(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.renew_purge(tenant, claim, hold),
        )
        .await
    }

    async fn release_purge(&self, tenant: &TenantId, claim: Uuid) -> Result<()> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.release_purge(tenant, claim),
        )
        .await
    }

    async fn reopen_purge(&self, tenant: &TenantId) -> Result<bool> {
        self.bounded(CoordinatorOp::Other, self.inner.reopen_purge(tenant))
            .await
    }

    async fn look_overs(
        &self,
        lately: Duration,
        every: Duration,
        limit: usize,
    ) -> Result<Vec<Removed>> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.look_overs(lately, every, limit),
        )
        .await
    }

    async fn purged(&self, tenant: &TenantId, claim: Uuid, forget_after: Duration) -> Result<()> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.purged(tenant, claim, forget_after),
        )
        .await
    }

    async fn restore_window(&self, tenant: &TenantId) -> Result<Option<Duration>> {
        self.bounded(CoordinatorOp::Other, self.inner.restore_window(tenant))
            .await
    }

    async fn set_restore_window(
        &self,
        tenant: &TenantId,
        window: Option<Duration>,
    ) -> Result<bool> {
        self.bounded(
            CoordinatorOp::Other,
            self.inner.set_restore_window(tenant, window),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::{MemoryCoordinator, SystemClock};

    #[tokio::test(start_paused = true)]
    async fn a_call_left_unanswered_is_given_up_as_a_backend_failure() {
        let memory = Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let key = PartitionKey {
            tenant: TenantId::new("acme").unwrap(),
            partition: vellev_core::Partition::DEFAULT,
        };
        let bounded = Bounded::new(memory, Duration::from_secs(5));
        bounded.register(&key).await.unwrap();
        assert!(bounded.committed(&key).await.unwrap().is_some());

        let started = tokio::time::Instant::now();
        let silent = bounded.bounded(CoordinatorOp::Commit, std::future::pending::<Result<()>>());
        let given_up = silent.await.unwrap_err();
        assert!(given_up.is_retryable(), "{given_up}");
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    fn counted(op: CoordinatorOp, fault: CoordinatorFault) -> u64 {
        Failures::process().coordinator(op, fault)
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_given_up_is_counted_as_a_timeout_of_the_operation_asked() {
        let memory = Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let bounded = Bounded::new(memory, Duration::from_secs(5));
        let (renews, commits) = (
            counted(CoordinatorOp::Renew, CoordinatorFault::Timeout),
            counted(CoordinatorOp::Commit, CoordinatorFault::Timeout),
        );
        let _ = bounded
            .bounded(CoordinatorOp::Renew, std::future::pending::<Result<()>>())
            .await;
        assert_eq!(
            counted(CoordinatorOp::Renew, CoordinatorFault::Timeout),
            renews + 1
        );
        assert_eq!(
            counted(CoordinatorOp::Commit, CoordinatorFault::Timeout),
            commits
        );
    }

    #[tokio::test]
    async fn another_backend_failure_is_counted_as_other_and_a_definite_answer_is_not_counted() {
        let memory = Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
        let bounded = Bounded::new(memory, Duration::from_secs(5));
        let other = counted(CoordinatorOp::Acquire, CoordinatorFault::Other);
        let timeouts = counted(CoordinatorOp::Acquire, CoordinatorFault::Timeout);
        let refused: Result<()> = bounded
            .bounded(CoordinatorOp::Acquire, async {
                Err(CoordinatorError::backend(std::io::Error::other(
                    "connection reset",
                )))
            })
            .await;
        assert!(refused.is_err());
        assert_eq!(
            counted(CoordinatorOp::Acquire, CoordinatorFault::Other),
            other + 1
        );
        assert_eq!(
            counted(CoordinatorOp::Acquire, CoordinatorFault::Timeout),
            timeouts
        );

        let key = PartitionKey {
            tenant: TenantId::new("acme").unwrap(),
            partition: vellev_core::Partition::DEFAULT,
        };
        let unknown = bounded
            .bounded(CoordinatorOp::Acquire, async {
                Err::<(), _>(CoordinatorError::UnknownPartition(key))
            })
            .await;
        assert!(unknown.is_err());
        assert_eq!(
            counted(CoordinatorOp::Acquire, CoordinatorFault::Other),
            other + 1
        );
    }
}
