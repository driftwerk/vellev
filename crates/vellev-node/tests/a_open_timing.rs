//! DW-1058, timing only, DO NOT MERGE: do many failing opens of one tenant
//! wait longer with #373 than on main?
//!
//! The same file runs on three commits, each in its own draft: main
//! (6ada7ab3), #373 (08cda647), and a control, main with d4431f36's counter
//! change, which keeps a failed opening's entry until its last caller and so
//! makes later callers queue behind earlier tries.
//!
//! Time is paused: what is measured is waiting, in virtual milliseconds, and
//! not the work the node does. A failing read, and in case D an acquire,
//! takes 2 ms. In each group of callers all arrive together, so the time
//! until all have failed and the slowest single caller are one figure.
//!
//! Cases, at N = 10, 100 and 1000:
//! - A: N callers held on one entry, then released.
//! - B: as A, and 10 late callers once the first failure is back.
//! - C: a retry under way, its read held, on an entry whose first try
//!   failed; then N newcomers. The held read is let go when they are done,
//!   or after 10 s, and fails too.
//! - D: as B, but another node holds the tenant: every open is Elsewhere.
//!
//! PREDICTED, in ms, at N = 10 / 100 / 1000, written before any run:
//!
//! | figure                    | main, #373     | control               |
//! |---------------------------|----------------|-----------------------|
//! | A, the N                  | 20 / 200 / 2000| 20 / 200 / 2000       |
//! | B and D, the first N      | 20 / 200 / 2000| 20 / 200 / 2000       |
//! | B, the 10 late            | 20 / 20 / 20   | 38 / 218 / 2018       |
//! | C, the N newcomers        | 20 / 200 / 2000| 10020 / 10200 / 12000 |
//! | D, the 10 late            | 20 / 20 / 20   | 38 / 218 / 2018       |
//!
//! The rule, judged from the printed figures and not asserted: in every
//! cell, #373 is no more than main. If the control is not slower than main
//! in B, C and D, the result counts for nothing.
//!
//! The test fails only if a case's two runs differ, or a caller does not
//! fail as expected.

use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{TimeZone, Utc};
use object_store::memory::InMemory;
use serde_json::json;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{Notify, Semaphore};
use tokio::time::Instant;
use uuid::Uuid;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Node, NodeError, OpeningHeld, Settings};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::*;
use vellev_storage::{Mutation, StorageError};

/// How long a failing read, or a delayed acquire, takes.
const DELAY: Duration = Duration::from_millis(2);
/// How long C's held read is held at most.
const HELD: Duration = Duration::from_secs(10);
/// B's and D's callers that arrive after the first failure.
const LATE: usize = 10;

/// Object storage whose reads can be made to fail.
#[derive(Debug)]
struct Store {
    inner: ObjectBlobs,
    failing: AtomicBool,
    /// Reads asked for since reads began to fail.
    reads: AtomicUsize,
    /// Whether the second of them is held until let go.
    hold_second: AtomicBool,
    held: Notify,
    let_go: Semaphore,
}

#[async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if !self.failing.load(Ordering::SeqCst) {
            return self.inner.get(key).await;
        }
        let read = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if read == 2 && self.hold_second.load(Ordering::SeqCst) {
            self.held.notify_one();
            self.let_go.acquire().await.expect("never closed").forget();
        } else {
            tokio::time::sleep(DELAY).await;
        }
        Err(StorageError::Blob {
            key: key.into(),
            source: "connection reset".into(),
        })
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// A coordinator whose acquires take `delay`; all else is the inner one's.
#[derive(Debug)]
struct Slow {
    inner: Arc<MemoryCoordinator>,
    delay: Duration,
    acquires: AtomicUsize,
}

#[async_trait]
impl Coordinator for Slow {
    async fn cluster(&self) -> Result<ClusterId> {
        Coordinator::cluster(&*self.inner).await
    }
    async fn mark(&self) -> Result<Option<(u64, Era)>> {
        Coordinator::mark(&*self.inner).await
    }
    async fn raise_mark(&self, at_least: u64) -> Result<Option<(u64, Era)>> {
        Coordinator::raise_mark(&*self.inner, at_least).await
    }
    async fn register(&self, key: &PartitionKey) -> Result<()> {
        Coordinator::register(&*self.inner, key).await
    }
    async fn identity(&self, tenant: &TenantId) -> Result<Option<Identity>> {
        Coordinator::identity(&*self.inner, tenant).await
    }
    async fn adopt_on_commit(&self, lease: &Lease, adoption: &Adoption) -> Result<bool> {
        Coordinator::adopt_on_commit(&*self.inner, lease, adoption).await
    }
    async fn adopt_no_more(&self, lease: &Lease) -> Result<()> {
        Coordinator::adopt_no_more(&*self.inner, lease).await
    }
    async fn remove(&self, key: &PartitionKey) -> Result<bool> {
        Coordinator::remove(&*self.inner, key).await
    }
    async fn forget_removed(
        &self,
        key: &PartitionKey,
        after: Option<Forgotten>,
        limit: usize,
    ) -> Result<Option<Forgotten>> {
        Coordinator::forget_removed(&*self.inner, key, after, limit).await
    }
    async fn acquire(
        &self,
        key: &PartitionKey,
        holder: &NodeId,
        ttl: Duration,
    ) -> Result<Acquired> {
        self.acquires.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        Coordinator::acquire(&*self.inner, key, holder, ttl).await
    }
    async fn holder(&self, key: &PartitionKey) -> Result<Option<NodeId>> {
        Coordinator::holder(&*self.inner, key).await
    }
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<Lease> {
        Coordinator::renew(&*self.inner, lease, ttl).await
    }
    async fn release(&self, lease: &Lease) -> Result<()> {
        Coordinator::release(&*self.inner, lease).await
    }
    async fn commit(&self, lease: &Lease, commit: Commit) -> Result<Committed> {
        Coordinator::commit(&*self.inner, lease, commit).await
    }
    async fn committed(&self, key: &PartitionKey) -> Result<Option<Committed>> {
        Coordinator::committed(&*self.inner, key).await
    }
    async fn cleaned(&self, key: &PartitionKey) -> Result<Option<Cleaned>> {
        Coordinator::cleaned(&*self.inner, key).await
    }
    async fn clean_below(
        &self,
        lease: &Lease,
        base: &ManifestRef,
        position: LogPosition,
    ) -> Result<Cleaned> {
        Coordinator::clean_below(&*self.inner, lease, base, position).await
    }
    async fn shipping(&self, key: &PartitionKey) -> Result<Shipping> {
        Coordinator::shipping(&*self.inner, key).await
    }
    async fn hold_for_shipping(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        cap: LogPosition,
    ) -> Result<Shipping> {
        Coordinator::hold_for_shipping(&*self.inner, key, incarnation, cap).await
    }
    async fn record_base(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: &ShipBase,
    ) -> Result<Shipping> {
        Coordinator::record_base(&*self.inner, key, incarnation, base).await
    }
    async fn raise_ship_cap(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        cap: LogPosition,
    ) -> Result<Shipping> {
        Coordinator::raise_ship_cap(&*self.inner, key, incarnation, base, cap).await
    }
    async fn note_shipped(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        position: LogPosition,
    ) -> Result<Shipping> {
        Coordinator::note_shipped(&*self.inner, key, incarnation, base, position).await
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
        Coordinator::stall_shipping(&*self.inner, key, incarnation, base, seen, through, reason)
            .await
    }
    async fn commits_after(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        after: LogPosition,
        limit: usize,
    ) -> Result<Vec<RestorePoint>> {
        Coordinator::commits_after(&*self.inner, key, incarnation, after, limit).await
    }
    async fn commits_to_ship(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        seen: Option<LogPosition>,
        limit: usize,
    ) -> Result<Vec<RestorePoint>> {
        Coordinator::commits_to_ship(&*self.inner, key, incarnation, base, seen, limit).await
    }
    async fn unshipped(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<Unshipped>> {
        Coordinator::unshipped(&*self.inner, after, limit).await
    }
    async fn partitions(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<PartitionKey>> {
        Coordinator::partitions(&*self.inner, after, limit).await
    }
    async fn ping(&self) -> Result<()> {
        Coordinator::ping(&*self.inner).await
    }
    async fn announce(&self, node: &NodeId, versions: Versions) -> Result<u16> {
        Coordinator::announce(&*self.inner, node, versions).await
    }
    async fn depart(&self, node: &NodeId) -> Result<()> {
        Coordinator::depart(&*self.inner, node).await
    }
    async fn oldest(&self) -> Result<Option<Versions>> {
        Coordinator::oldest(&*self.inner).await
    }
    async fn older_node(&self, protocol: u16, seen_within: Duration) -> Result<Option<OlderNode>> {
        Coordinator::older_node(&*self.inner, protocol, seen_within).await
    }
    async fn format(&self) -> Result<u16> {
        Coordinator::format(&*self.inner).await
    }
    async fn raise_format(&self, format: u16) -> Result<u16> {
        Coordinator::raise_format(&*self.inner, format).await
    }
    async fn issue_key(
        &self,
        tenant: &TenantId,
        id: Uuid,
        hash: &KeyHash,
    ) -> Result<Option<TenantKey>> {
        Coordinator::issue_key(&*self.inner, tenant, id, hash).await
    }
    async fn keys(&self, tenant: &TenantId) -> Result<Vec<TenantKey>> {
        Coordinator::keys(&*self.inner, tenant).await
    }
    async fn revoke_key(&self, tenant: &TenantId, id: Uuid) -> Result<bool> {
        Coordinator::revoke_key(&*self.inner, tenant, id).await
    }
    async fn key_tenant(&self, hash: &KeyHash) -> Result<Option<TenantId>> {
        Coordinator::key_tenant(&*self.inner, hash).await
    }
    async fn restore_point(
        &self,
        key: &PartitionKey,
        point: Point,
        window: Duration,
    ) -> Result<Option<RestorePoint>> {
        Coordinator::restore_point(&*self.inner, key, point, window).await
    }
    async fn restore_points(
        &self,
        key: &PartitionKey,
        window: Duration,
    ) -> Result<Option<(RestorePoint, RestorePoint)>> {
        Coordinator::restore_points(&*self.inner, key, window).await
    }
    async fn forget_history(&self, key: &PartitionKey, window: Duration) -> Result<u64> {
        Coordinator::forget_history(&*self.inner, key, window).await
    }
    async fn restored(&self, key: &PartitionKey, request: RequestId) -> Result<Option<Restored>> {
        Coordinator::restored(&*self.inner, key, request).await
    }
    async fn forget_restores(&self) -> Result<u64> {
        Coordinator::forget_restores(&*self.inner).await
    }
    async fn claim_backup(
        &self,
        tenant: &TenantId,
        claim: Uuid,
        due: Option<Duration>,
        hold: Duration,
    ) -> Result<bool> {
        Coordinator::claim_backup(&*self.inner, tenant, claim, due, hold).await
    }
    async fn renew_backup(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        Coordinator::renew_backup(&*self.inner, tenant, claim, hold).await
    }
    async fn release_backup(&self, tenant: &TenantId, claim: Uuid, made: bool) -> Result<()> {
        Coordinator::release_backup(&*self.inner, tenant, claim, made).await
    }
    async fn backup_ages(&self, worst: usize, overdue_over: Duration) -> Result<BackupAges> {
        Coordinator::backup_ages(&*self.inner, worst, overdue_over).await
    }
    async fn purges(&self, due: Duration, lately: Duration) -> Result<Purges> {
        Coordinator::purges(&*self.inner, due, lately).await
    }
    async fn claim_purge(
        &self,
        tenant: &TenantId,
        due: Duration,
        hold: Duration,
    ) -> Result<Option<PurgeClaim>> {
        Coordinator::claim_purge(&*self.inner, tenant, due, hold).await
    }
    async fn renew_purge(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        Coordinator::renew_purge(&*self.inner, tenant, claim, hold).await
    }
    async fn release_purge(&self, tenant: &TenantId, claim: Uuid) -> Result<()> {
        Coordinator::release_purge(&*self.inner, tenant, claim).await
    }
    async fn purged(&self, tenant: &TenantId, claim: Uuid, forget_after: Duration) -> Result<()> {
        Coordinator::purged(&*self.inner, tenant, claim, forget_after).await
    }
    async fn reopen_purge(&self, tenant: &TenantId) -> Result<bool> {
        Coordinator::reopen_purge(&*self.inner, tenant).await
    }
    async fn look_overs(
        &self,
        lately: Duration,
        every: Duration,
        limit: usize,
    ) -> Result<Vec<Removed>> {
        Coordinator::look_overs(&*self.inner, lately, every, limit).await
    }
    async fn restore_window(&self, tenant: &TenantId) -> Result<Option<Duration>> {
        Coordinator::restore_window(&*self.inner, tenant).await
    }
    async fn set_restore_window(
        &self,
        tenant: &TenantId,
        window: Option<Duration>,
    ) -> Result<bool> {
        Coordinator::set_restore_window(&*self.inner, tenant, window).await
    }
}

/// What the nodes of one repeat share.
struct Cluster {
    coordinator: Arc<MemoryCoordinator>,
    store: Arc<Store>,
}

impl Cluster {
    async fn new() -> Self {
        let clock = Arc::new(ManualClock::starting_at(
            Utc.with_ymd_and_hms(2026, 10, 5, 9, 0, 0).unwrap(),
        ));
        let cluster = Self {
            coordinator: Arc::new(MemoryCoordinator::new(clock)),
            store: Arc::new(Store {
                inner: ObjectBlobs::new(Arc::new(InMemory::new())),
                failing: AtomicBool::new(false),
                reads: AtomicUsize::new(0),
                hold_second: AtomicBool::new(false),
                held: Notify::new(),
                let_go: Semaphore::new(0),
            }),
        };
        cluster.node().create_tenant(&acme()).await.unwrap();
        cluster
    }

    fn node(&self) -> Node {
        self.node_with(self.coordinator.clone())
    }

    fn node_with(&self, coordinator: Arc<dyn Coordinator>) -> Node {
        Node::new(
            coordinator,
            self.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                lease: Duration::from_secs(30),
                warm: None,
                ..Settings::new(NodeId::generate("node"))
            },
        )
    }

    /// A tenant with something committed, held by no node, whose reads then
    /// fail.
    async fn unreadable() -> Self {
        let cluster = Self::new().await;
        let node = cluster.node();
        let tenant = node.tenant(&acme()).await.unwrap();
        tenant.write(vec![schema(), note()]).await.unwrap();
        tenant.flush().await.unwrap();
        node.shutdown().await;
        cluster.store.failing.store(true, Ordering::SeqCst);
        cluster
    }
}

fn acme() -> TenantId {
    TenantId::new("acme").unwrap()
}

fn notes() -> CollectionName {
    CollectionName::new("notes").unwrap()
}

fn schema() -> Mutation {
    Mutation::CreateCollection(Box::new(Collection {
        name: notes(),
        properties: vec![
            Property::new("title", DataType::Text).searchable(),
            Property::new("n", DataType::Int),
        ],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "stand-in".into(),
            dimensions: 2,
            query_prefix: Some("find: ".into()),
            document_prefix: None,
            properties: vec!["title".into()],
        },
        distance: Distance::Cosine,
        bm25: Bm25::default(),
        access_rule: None,
        backup: true,
    }))
}

fn note() -> Mutation {
    Mutation::Upsert {
        collection: notes(),
        id: ObjectId(Uuid::from_u128(1)),
        properties: json!({ "title": "fox", "n": 1 })
            .as_object()
            .unwrap()
            .clone(),
        vector: None,
        only_if_version: None,
    }
}

/// One caller's answer.
struct Done {
    group: usize,
    at: Instant,
    opened: std::result::Result<(), NodeError>,
}

fn call(node: &Node, group: usize, count: usize, to: &UnboundedSender<Done>) {
    for _ in 0..count {
        let (node, to) = (node.clone(), to.clone());
        tokio::spawn(async move {
            let opened = node.tenant(&acme()).await.map(drop);
            let done = Done {
                group,
                at: Instant::now(),
                opened,
            };
            let _ = to.send(done);
        });
    }
}

/// `count` callers on one entry, all let go at once: when they were.
async fn held_then_released(node: &Node, count: usize, to: &UnboundedSender<Done>) -> Instant {
    node.hold_openings(OpeningHeld::Waiting);
    call(node, 0, count, to);
    // Every caller reaches the entry, and the clock is on a tick.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let released = Instant::now();
    node.hold_openings(OpeningHeld::Not);
    released
}

async fn next(from: &mut UnboundedReceiver<Done>) -> Done {
    from.recv().await.expect("a sender is kept")
}

fn unreadable(done: &Done) {
    assert!(
        matches!(done.opened, Err(NodeError::Storage(_))),
        "{:?}",
        done.opened
    );
}

fn elsewhere(done: &Done) {
    assert!(
        matches!(done.opened, Err(NodeError::Elsewhere { .. })),
        "{:?}",
        done.opened
    );
}

/// The longest any of `group` waited since `since`, when it arrived.
fn longest(all: &[Done], group: usize, since: Instant) -> Duration {
    let of_group = all.iter().filter(|done| done.group == group);
    of_group.map(|done| done.at - since).max().unwrap()
}

/// A: the N's figure.
async fn burst(n: usize) -> Vec<(&'static str, Duration)> {
    let cluster = Cluster::unreadable().await;
    let node = cluster.node();
    let (to, mut from) = unbounded_channel();
    let released = held_then_released(&node, n, &to).await;
    let mut all = Vec::new();
    while all.len() < n {
        let done = next(&mut from).await;
        unreadable(&done);
        all.push(done);
    }
    assert!(cluster.store.reads.load(Ordering::SeqCst) >= n);
    assert_eq!(node.opens().writers, 0, "a writer was opened");
    vec![("the N", longest(&all, 0, released))]
}

/// The N held and the late ones after the first failure, each failing as
/// `expected` has it.
async fn with_late(node: &Node, n: usize, expected: fn(&Done)) -> Vec<(&'static str, Duration)> {
    let (to, mut from) = unbounded_channel();
    let released = held_then_released(node, n, &to).await;
    let first = next(&mut from).await;
    let arrived = Instant::now();
    call(node, 1, LATE, &to);
    let mut all = vec![first];
    while all.len() < n + LATE {
        all.push(next(&mut from).await);
    }
    all.iter().for_each(expected);
    assert_eq!(node.opens().writers, 0, "a writer was opened");
    vec![
        ("the N", longest(&all, 0, released)),
        ("the 10 late", longest(&all, 1, arrived)),
    ]
}

/// B.
async fn late(n: usize) -> Vec<(&'static str, Duration)> {
    let cluster = Cluster::unreadable().await;
    let node = cluster.node();
    let figures = with_late(&node, n, unreadable).await;
    assert!(cluster.store.reads.load(Ordering::SeqCst) >= n + LATE);
    figures
}

/// C.
async fn retry_under_way(n: usize) -> Vec<(&'static str, Duration)> {
    let cluster = Cluster::unreadable().await;
    cluster.store.hold_second.store(true, Ordering::SeqCst);
    let node = cluster.node();
    let (to, mut from) = unbounded_channel();
    held_then_released(&node, 2, &to).await;
    let first = next(&mut from).await;
    unreadable(&first);
    cluster.store.held.notified().await;
    let arrived = Instant::now();
    call(&node, 1, n, &to);
    let mut all = Vec::new();
    let (mut newcomers, mut retried, mut let_go) = (0, false, false);
    while newcomers < n || !retried {
        if !let_go && newcomers == n {
            cluster.store.let_go.add_permits(1);
            let_go = true;
        }
        let done = if let_go {
            next(&mut from).await
        } else {
            match tokio::time::timeout_at(arrived + HELD, next(&mut from)).await {
                Ok(done) => done,
                Err(_) => {
                    cluster.store.let_go.add_permits(1);
                    let_go = true;
                    continue;
                }
            }
        };
        match done.group {
            0 => {
                // The retry, whose lease others may have taken meanwhile.
                assert!(done.opened.is_err(), "the retry opened");
                retried = true;
            }
            _ => {
                unreadable(&done);
                newcomers += 1;
                all.push(done);
            }
        }
    }
    assert!(cluster.store.reads.load(Ordering::SeqCst) >= n + 2);
    assert_eq!(node.opens().writers, 0, "a writer was opened");
    vec![("the N newcomers", longest(&all, 1, arrived))]
}

/// D.
async fn held_elsewhere(n: usize) -> Vec<(&'static str, Duration)> {
    let cluster = Cluster::new().await;
    let holder = cluster.node();
    holder.tenant(&acme()).await.unwrap();
    let slow = Arc::new(Slow {
        inner: cluster.coordinator.clone(),
        delay: DELAY,
        acquires: AtomicUsize::new(0),
    });
    let node = cluster.node_with(slow.clone());
    let figures = with_late(&node, n, elsewhere).await;
    assert!(slow.acquires.load(Ordering::SeqCst) >= n + LATE);
    holder.shutdown().await;
    figures
}

fn print(case: &str, n: usize, figures: &[(&'static str, Duration)]) {
    for (group, took) in figures {
        let ms = took.as_micros() as f64 / 1000.0;
        writeln!(
            std::io::stderr(),
            "DW-1058 timing: case {case}, N = {n}, {group}: total = slowest = {ms} ms"
        )
        .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn many_failing_opens_are_timed() {
    for n in [10, 100, 1000] {
        let first = burst(n).await;
        assert_eq!(first, burst(n).await, "A, N = {n}: two runs differ");
        print("A", n, &first);

        let first = late(n).await;
        assert_eq!(first, late(n).await, "B, N = {n}: two runs differ");
        print("B", n, &first);

        let first = retry_under_way(n).await;
        assert_eq!(
            first,
            retry_under_way(n).await,
            "C, N = {n}: two runs differ"
        );
        print("C", n, &first);

        let first = held_elsewhere(n).await;
        assert_eq!(
            first,
            held_elsewhere(n).await,
            "D, N = {n}: two runs differ"
        );
        print("D", n, &first);
    }
}
