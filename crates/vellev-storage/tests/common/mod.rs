#![allow(dead_code, unused_imports)]

pub mod shapes;

pub use std::collections::{BTreeMap, BTreeSet};
pub use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
pub use std::sync::{Arc, Mutex};
pub use std::time::Duration;

pub use async_trait::async_trait;
pub use bytes::Bytes;
pub use chrono::{TimeZone, Utc};
pub use futures::future::join_all;
pub use object_store::memory::InMemory;
pub use proptest::prelude::*;
pub use serde_json::json;
pub use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Partition as PartitionNumber, Property, RequestId, TenantId, Value,
};
pub use vellev_storage::blobs::{Author, Blobs, CachedBlobs, Layout, Listed, Local, ObjectBlobs};
pub use vellev_storage::coordinator::{
    Acquired, Commit, Committed, Coordinator, CoordinatorError, Forgotten, Generation, Incarnation,
    KeyHash, Lease, LogPosition, ManifestRef, ManualClock, MemoryCoordinator, PartitionKey, Point,
    Prior, RestorePoint, Restored, TenantKey, Versions,
};
pub use vellev_storage::format::{
    self, CollectionId, Kind, LogSegment, Manifest, Row, SegmentFile, SegmentIndex, SegmentMeta,
};
pub use vellev_storage::{Filter, Follower, Mutation, State, StorageError, Writer};

/// A tenant's store that has deleted everything, for a test of pruning by
/// the backup records alone: no unlisted file is held back for it.
pub fn cleaned() -> Arc<dyn Blobs> {
    Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))
}

pub const TTL: Duration = Duration::from_secs(30);

/// A node's room for builds under its memory line, as the test sets it.
#[derive(Debug)]
pub struct RoomFor(pub AtomicUsize);

impl vellev_storage::Room for RoomFor {
    fn bytes(&self) -> Option<usize> {
        Some(self.0.load(Ordering::SeqCst))
    }
}

pub fn name(collection: &str) -> CollectionName {
    CollectionName::new(collection).unwrap()
}

pub fn id(n: u8) -> ObjectId {
    ObjectId(uuid::Uuid::from_u128(u128::from(n)))
}

pub fn schema(collection: &str) -> Collection {
    Collection {
        name: name(collection),
        properties: vec![
            Property::new("title", DataType::Text).searchable(),
            Property::new("n", DataType::Int),
            Property::new("score", DataType::Number),
            Property::new("tags", DataType::TextArray),
        ],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "test".into(),
            dimensions: 2,
            query_prefix: None,
            document_prefix: None,
            properties: vec![],
        },
        distance: Distance::Cosine,
        bm25: Bm25::default(),
        access_rule: None,
        backup: true,
    }
}

pub fn create(collection: &str) -> Mutation {
    Mutation::CreateCollection(Box::new(schema(collection)))
}

pub fn upsert(collection: &str, object: u8, n: i64) -> Mutation {
    Mutation::Upsert {
        collection: name(collection),
        id: id(object),
        properties: json!({ "title": format!("row {object}"), "n": n })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![n as f32, 0.5]),
        only_if_version: None,
    }
}

pub fn delete(collection: &str, object: u8) -> Mutation {
    Mutation::Delete {
        collection: name(collection),
        id: id(object),
        only_if_version: None,
    }
}

pub fn n_of(state: &State, collection: &str, object: u8) -> Option<i64> {
    state
        .get(&name(collection), id(object))
        .map(|found| match found.object.properties["n"] {
            Value::Int(n) => n,
            ref other => panic!("{other:?}"),
        })
}

#[derive(Debug)]
pub struct Observed {
    pub inner: Arc<dyn Blobs>,
    pub gets: Mutex<Vec<String>>,
    pub fail_puts: AtomicBool,
}

impl Observed {
    pub fn fetched(&self) -> Vec<String> {
        std::mem::take(&mut self.gets.lock().unwrap())
    }
}

#[async_trait]
impl Blobs for Observed {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if self.fail_puts.load(Ordering::SeqCst) {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        self.inner.put(key, bytes).await
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.gets.lock().unwrap().push(key.to_string());
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// One partition's shared infrastructure: object storage and a coordinator.
pub struct Cluster {
    pub key: PartitionKey,
    pub blobs: Arc<dyn Blobs>,
    pub clock: Arc<ManualClock>,
    pub coordinator: Arc<MemoryCoordinator>,
}

impl Cluster {
    pub async fn new() -> Self {
        let clock = Arc::new(ManualClock::starting_at(
            Utc.with_ymd_and_hms(2026, 10, 5, 9, 0, 0).unwrap(),
        ));
        let coordinator = Arc::new(MemoryCoordinator::new(clock.clone()));
        let key = PartitionKey {
            tenant: TenantId::new("tenant-a").unwrap(),
            partition: PartitionNumber::DEFAULT,
        };
        coordinator.register(&key).await.unwrap();
        Self {
            key,
            blobs: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
            clock,
            coordinator,
        }
    }

    pub async fn committed(&self) -> Committed {
        self.coordinator
            .committed(&self.key)
            .await
            .unwrap()
            .unwrap()
    }

    /// A new node takes the lease, waiting out whoever holds it.
    pub async fn lease(&self) -> (Lease, Committed) {
        let holder = NodeId::generate("node");
        if let Acquired::Lease { lease, committed } = self
            .coordinator
            .acquire(&self.key, &holder, TTL)
            .await
            .unwrap()
        {
            return (lease, committed);
        }
        self.clock.advance(TTL);
        match self
            .coordinator
            .acquire(&self.key, &holder, TTL)
            .await
            .unwrap()
        {
            Acquired::Lease { lease, committed } => (lease, committed),
            held => panic!("{held:?}"),
        }
    }

    pub async fn writer(&self) -> Writer {
        self.writer_on(self.coordinator.clone()).await
    }

    pub async fn writer_on(&self, coordinator: Arc<dyn Coordinator>) -> Writer {
        let (lease, committed) = self.lease().await;
        Writer::open(self.blobs.clone(), coordinator, lease, &committed)
            .await
            .unwrap()
    }

    pub async fn open(&self) -> Follower {
        self.open_on(self.blobs.clone()).await.unwrap()
    }

    pub async fn open_on(&self, blobs: Arc<dyn Blobs>) -> vellev_storage::Result<Follower> {
        Follower::open(self.key.clone(), blobs, &self.committed().await).await
    }

    /// The store wrapped so that reads are recorded and writes can be failed.
    pub fn observed(&self) -> Arc<Observed> {
        Arc::new(Observed {
            inner: self.blobs.clone(),
            gets: Mutex::default(),
            fail_puts: AtomicBool::new(false),
        })
    }
}

/// A small deterministic generator of values in -0.5..0.5.
pub struct Random(pub u64);

impl Random {
    pub fn unit(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    }

    pub fn vector(&mut self, dimensions: usize) -> Vec<f32> {
        (0..dimensions).map(|_| self.unit()).collect()
    }
}

/// Blobs that, once armed, report each file of one kind they have stored
/// and then hold the upload until released, and report each listing taken.
#[derive(Debug)]
pub struct Paused {
    inner: Arc<dyn Blobs>,
    kind: &'static str,
    pub armed: AtomicBool,
    events: tokio::sync::mpsc::UnboundedSender<&'static str>,
    pub release: tokio::sync::Notify,
}

impl Paused {
    pub fn new(
        cluster: &mut Cluster,
        kind: &'static str,
    ) -> (
        Arc<Self>,
        tokio::sync::mpsc::UnboundedReceiver<&'static str>,
    ) {
        let (events, seen) = tokio::sync::mpsc::unbounded_channel();
        let paused = Arc::new(Self {
            inner: cluster.blobs.clone(),
            kind,
            armed: AtomicBool::new(false),
            events,
            release: tokio::sync::Notify::new(),
        });
        cluster.blobs = paused.clone();
        (paused, seen)
    }
}

#[async_trait]
impl Blobs for Paused {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await?;
        if self.armed.load(Ordering::SeqCst) && key.contains(self.kind) {
            self.events.send("stored").unwrap();
            self.release.notified().await;
        }
        Ok(())
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        let listed = self.inner.list(prefix).await?;
        self.events.send("listed").unwrap();
        Ok(listed)
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Purge a removed tenant as a node would, so that it may be made again.
pub async fn purge(coordinator: &dyn Coordinator, tenant: &TenantId) {
    let claim = coordinator
        .claim_purge(tenant, Duration::ZERO, Duration::from_secs(60))
        .await
        .unwrap()
        .expect("a purge to claim");
    coordinator
        .purged(tenant, claim.id, Duration::from_secs(24 * 60 * 60))
        .await
        .unwrap();
}

/// A coordinator whose commit responses can be lost after the commit landed,
/// which can stop accepting commits altogether, answer them slowly, or
/// never answer them at all.
#[derive(Debug)]
pub struct Unreliable {
    pub inner: Arc<MemoryCoordinator>,
    pub lose_responses: AtomicUsize,
    pub refuse_commits: AtomicUsize,
    pub hang_after_commit: AtomicBool,
    /// Commits are never answered, and never land.
    pub unanswered: AtomicBool,
    /// How many commits have been asked for and left unanswered.
    pub asked_unanswered: AtomicUsize,
    /// How long each commit takes to be answered.
    pub slowly: Mutex<Duration>,
    /// Commit rows as `commits_after` gives them, by position: one not
    /// given (`None`), or another in its place.
    pub rows: Mutex<BTreeMap<LogPosition, Option<RestorePoint>>>,
    /// Shipping noted nowhere: what a run shipped, why it stalled, or the
    /// cap raised to it, is answered as the record stands, and not
    /// recorded.
    pub unnoted: AtomicBool,
    /// A base recorded, once, as the next commit rows are read: a run
    /// re-based while a batch of it is under way.
    pub re_base: Mutex<Option<vellev_storage::coordinator::ShipBase>>,
    /// The run noted shipped to here, once, as the next commit rows to
    /// ship are read: by the shipper now holding it, while a batch of a
    /// stale one is under way.
    pub shipped_on: Mutex<Option<LogPosition>>,
    /// The record of shipping the next reading of it answers, once, in
    /// place of the one there: as a shipper read it before the run moved.
    pub shipping_once: Mutex<Option<vellev_storage::coordinator::Shipping>>,
    /// The position the next reading of what is committed answers, once,
    /// in place of the one committed: as read just before a commit.
    pub committed_once: Mutex<Option<LogPosition>>,
    /// How many times what is committed has been asked, the holder with it
    /// or not.
    pub reads: AtomicUsize,
    /// What is committed is never answered.
    pub unread: AtomicBool,
    /// This many askings of what is committed fail at once.
    pub failing_reads: AtomicUsize,
    /// Holds the next answer of what is committed, once, after it is read.
    pub read_gate: Mutex<Option<Arc<Gate>>>,
    /// A hold for shipping taken, once, capped here, as the next clean
    /// asks to record: taken between the clean's reading of the cap and
    /// its record.
    pub hold_on_clean: Mutex<Option<LogPosition>>,
    /// Every reading of shipping fails, as a coordinator not reached does.
    pub fail_shipping: AtomicBool,
    /// Each listing of commits keeps this many bytes for the coordinator
    /// itself, as a connection opened for it would.
    pub keeps: AtomicUsize,
    pub kept: Mutex<Vec<Vec<u8>>>,
}

impl Unreliable {
    /// Over `inner`, faultless until told otherwise.
    pub fn over(inner: Arc<MemoryCoordinator>) -> Self {
        Self {
            inner,
            lose_responses: AtomicUsize::new(0),
            refuse_commits: AtomicUsize::new(0),
            hang_after_commit: AtomicBool::new(false),
            unanswered: AtomicBool::new(false),
            asked_unanswered: AtomicUsize::new(0),
            slowly: Mutex::new(Duration::ZERO),
            rows: Mutex::new(BTreeMap::new()),
            unnoted: AtomicBool::new(false),
            re_base: Mutex::new(None),
            shipped_on: Mutex::new(None),
            shipping_once: Mutex::new(None),
            committed_once: Mutex::new(None),
            reads: AtomicUsize::new(0),
            unread: AtomicBool::new(false),
            failing_reads: AtomicUsize::new(0),
            read_gate: Mutex::new(None),
            hold_on_clean: Mutex::new(None),
            fail_shipping: AtomicBool::new(false),
            keeps: AtomicUsize::new(0),
            kept: Mutex::new(Vec::new()),
        }
    }

    /// A read of what is committed, `asked` of the coordinator within, as
    /// the test has it: counted, left unanswered, failed or held.
    async fn read<T: Send>(
        &self,
        asked: impl std::future::Future<Output = Result<T, CoordinatorError>> + Send,
    ) -> Result<T, CoordinatorError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.unread.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let failing = self
            .failing_reads
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if failing.is_ok() {
            return Err(CoordinatorError::Backend("connection reset".into()));
        }
        let answer = asked.await?;
        let gate = self.read_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
        Ok(answer)
    }
}

/// A request held: told when it is reached, and let go when released.
#[derive(Debug, Default)]
pub struct Gate {
    pub reached: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}

fn lost() -> CoordinatorError {
    CoordinatorError::backend(std::io::Error::other("connection reset"))
}

#[async_trait]
impl Coordinator for Unreliable {
    async fn mark(
        &self,
    ) -> Result<Option<(u64, vellev_storage::coordinator::Era)>, CoordinatorError> {
        self.inner.mark().await
    }
    async fn raise_mark(
        &self,
        at_least: u64,
    ) -> Result<Option<(u64, vellev_storage::coordinator::Era)>, CoordinatorError> {
        self.inner.raise_mark(at_least).await
    }
    async fn register(&self, key: &PartitionKey) -> Result<(), CoordinatorError> {
        self.inner.register(key).await
    }
    async fn remove(&self, key: &PartitionKey) -> Result<bool, CoordinatorError> {
        self.inner.remove(key).await
    }
    async fn acquire(
        &self,
        key: &PartitionKey,
        holder: &NodeId,
        ttl: Duration,
    ) -> Result<Acquired, CoordinatorError> {
        self.inner.acquire(key, holder, ttl).await
    }
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<Lease, CoordinatorError> {
        self.inner.renew(lease, ttl).await
    }
    async fn release(&self, lease: &Lease) -> Result<(), CoordinatorError> {
        self.inner.release(lease).await
    }
    async fn commit(&self, lease: &Lease, commit: Commit) -> Result<Committed, CoordinatorError> {
        let take = |counter: &AtomicUsize| {
            counter
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        };
        if self.unanswered.load(Ordering::SeqCst) {
            self.asked_unanswered.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<()>().await;
        }
        let slowly = *self.slowly.lock().unwrap();
        tokio::time::sleep(slowly).await;
        if take(&self.refuse_commits) {
            return Err(lost());
        }
        let committed = self.inner.commit(lease, commit).await?;
        if self.hang_after_commit.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if take(&self.lose_responses) {
            return Err(lost());
        }
        Ok(committed)
    }
    async fn holder(&self, key: &PartitionKey) -> Result<Option<NodeId>, CoordinatorError> {
        self.inner.holder(key).await
    }
    async fn committed(&self, key: &PartitionKey) -> Result<Option<Committed>, CoordinatorError> {
        let committed = self.read(self.inner.committed(key)).await?;
        let once = self.committed_once.lock().unwrap().take();
        Ok(committed.map(|committed| Committed {
            log_position: once.unwrap_or(committed.log_position),
            ..committed
        }))
    }
    async fn committed_held(
        &self,
        key: &PartitionKey,
    ) -> Result<Option<(Committed, Option<NodeId>)>, CoordinatorError> {
        let held = self.read(self.inner.committed_held(key)).await?;
        let once = self.committed_once.lock().unwrap().take();
        Ok(held.map(|(committed, holder)| {
            (
                Committed {
                    log_position: once.unwrap_or(committed.log_position),
                    ..committed
                },
                holder,
            )
        }))
    }
    async fn cleaned(
        &self,
        key: &PartitionKey,
    ) -> Result<Option<vellev_storage::coordinator::Cleaned>, CoordinatorError> {
        self.inner.cleaned(key).await
    }
    async fn clean_below(
        &self,
        lease: &Lease,
        base: &vellev_storage::coordinator::ManifestRef,
        position: vellev_storage::coordinator::LogPosition,
    ) -> Result<vellev_storage::coordinator::Cleaned, CoordinatorError> {
        let hold = self.hold_on_clean.lock().unwrap().take();
        if let Some(cap) = hold {
            let now = self.inner.committed(&lease.key).await?.unwrap().incarnation;
            self.inner.hold_for_shipping(&lease.key, now, cap).await?;
        }
        self.inner.clean_below(lease, base, position).await
    }
    async fn shipping(
        &self,
        key: &PartitionKey,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
        if let Some(seen) = self.shipping_once.lock().unwrap().take() {
            return Ok(seen);
        }
        if self.fail_shipping.load(Ordering::SeqCst) {
            return Err(lost());
        }
        self.inner.shipping(key).await
    }
    async fn hold_for_shipping(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        cap: vellev_storage::coordinator::LogPosition,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
        self.inner.hold_for_shipping(key, incarnation, cap).await
    }
    async fn record_base(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        base: &vellev_storage::coordinator::ShipBase,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
        self.inner.record_base(key, incarnation, base).await
    }
    async fn raise_ship_cap(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        base: vellev_storage::coordinator::LogPosition,
        cap: vellev_storage::coordinator::LogPosition,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
        if self.unnoted.load(Ordering::SeqCst) {
            return self.inner.shipping(key).await;
        }
        self.inner.raise_ship_cap(key, incarnation, base, cap).await
    }
    async fn note_shipped(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        base: vellev_storage::coordinator::LogPosition,
        position: vellev_storage::coordinator::LogPosition,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
        if self.unnoted.load(Ordering::SeqCst) {
            return self.inner.shipping(key).await;
        }
        self.inner
            .note_shipped(key, incarnation, base, position)
            .await
    }
    async fn note_shipped_commit(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        base: vellev_storage::coordinator::LogPosition,
        position: vellev_storage::coordinator::LogPosition,
        head: &str,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
        if self.unnoted.load(Ordering::SeqCst) {
            return self.inner.shipping(key).await;
        }
        self.inner
            .note_shipped_commit(key, incarnation, base, position, head)
            .await
    }
    async fn stall_shipping(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        base: vellev_storage::coordinator::LogPosition,
        seen: Option<vellev_storage::coordinator::LogPosition>,
        through: Option<vellev_storage::coordinator::LogPosition>,
        reason: &str,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
        if self.unnoted.load(Ordering::SeqCst) {
            return self.inner.shipping(key).await;
        }
        self.inner
            .stall_shipping(key, incarnation, base, seen, through, reason)
            .await
    }
    async fn stall_shipping_commit(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        base: vellev_storage::coordinator::LogPosition,
        seen: Option<vellev_storage::coordinator::LogPosition>,
        through: Option<(vellev_storage::coordinator::LogPosition, &str)>,
        reason: &str,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
        if self.unnoted.load(Ordering::SeqCst) {
            return self.inner.shipping(key).await;
        }
        self.inner
            .stall_shipping_commit(key, incarnation, base, seen, through, reason)
            .await
    }
    async fn commits_after(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        after: vellev_storage::coordinator::LogPosition,
        limit: usize,
    ) -> Result<Vec<vellev_storage::coordinator::RestorePoint>, CoordinatorError> {
        let keeps = self.keeps.load(Ordering::SeqCst);
        if keeps > 0 {
            self.kept.lock().unwrap().push(vec![0; keeps]);
        }
        let re_base = self.re_base.lock().unwrap().take();
        if let Some(base) = re_base {
            self.inner.record_base(key, incarnation, &base).await?;
        }
        let rows = self
            .inner
            .commits_after(key, incarnation, after, limit)
            .await?;
        let given = self.rows.lock().unwrap();
        Ok(rows
            .into_iter()
            .filter_map(|row| match given.get(&row.position) {
                Some(instead) => instead.clone(),
                None => Some(row),
            })
            .collect())
    }
    async fn commits_to_ship(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        base: vellev_storage::coordinator::LogPosition,
        seen: Option<vellev_storage::coordinator::LogPosition>,
        limit: usize,
    ) -> Result<Vec<vellev_storage::coordinator::RestorePoint>, CoordinatorError> {
        let rows = self
            .inner
            .commits_to_ship(key, incarnation, base, seen, limit)
            .await?;
        // The run moves just after the read, fenced as it is on the run as
        // read: before it, the read itself is refused, and the fences on a
        // batch's note and stall would go untested.
        let re_base = self.re_base.lock().unwrap().take();
        if let Some(raised) = re_base {
            self.inner.record_base(key, incarnation, &raised).await?;
        }
        let shipped_on = self.shipped_on.lock().unwrap().take();
        if let Some(position) = shipped_on {
            self.inner
                .note_shipped(key, incarnation, base, position)
                .await?;
        }
        let given = self.rows.lock().unwrap();
        Ok(rows
            .into_iter()
            .filter_map(|row| match given.get(&row.position) {
                Some(instead) => instead.clone(),
                None => Some(row),
            })
            .collect())
    }
    async fn unshipped(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<vellev_storage::coordinator::Unshipped>, CoordinatorError> {
        self.inner.unshipped(after, limit).await
    }
    async fn partitions(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<PartitionKey>, CoordinatorError> {
        self.inner.partitions(after, limit).await
    }
    async fn ping(&self) -> Result<(), CoordinatorError> {
        self.inner.ping().await
    }
    async fn announce(&self, node: &NodeId, versions: Versions) -> Result<u16, CoordinatorError> {
        self.inner.announce(node, versions).await
    }
    async fn depart(&self, node: &NodeId) -> Result<(), CoordinatorError> {
        self.inner.depart(node).await
    }
    async fn oldest(&self) -> Result<Option<Versions>, CoordinatorError> {
        self.inner.oldest().await
    }

    async fn older_node(
        &self,
        protocol: u16,
        seen_within: std::time::Duration,
    ) -> vellev_storage::coordinator::Result<Option<vellev_storage::coordinator::OlderNode>> {
        self.inner.older_node(protocol, seen_within).await
    }
    async fn format(&self) -> Result<u16, CoordinatorError> {
        self.inner.format().await
    }
    async fn raise_format(&self, format: u16) -> Result<u16, CoordinatorError> {
        self.inner.raise_format(format).await
    }

    async fn issue_key(
        &self,
        tenant: &TenantId,
        id: uuid::Uuid,
        hash: &KeyHash,
    ) -> Result<Option<TenantKey>, CoordinatorError> {
        self.inner.issue_key(tenant, id, hash).await
    }

    async fn keys(&self, tenant: &TenantId) -> Result<Vec<TenantKey>, CoordinatorError> {
        self.inner.keys(tenant).await
    }

    async fn revoke_key(
        &self,
        tenant: &TenantId,
        id: uuid::Uuid,
    ) -> Result<bool, CoordinatorError> {
        self.inner.revoke_key(tenant, id).await
    }

    async fn key_tenant(&self, hash: &KeyHash) -> Result<Option<TenantId>, CoordinatorError> {
        self.inner.key_tenant(hash).await
    }

    async fn restore_point(
        &self,
        key: &PartitionKey,
        point: Point,
        window: Duration,
    ) -> Result<Option<RestorePoint>, CoordinatorError> {
        self.inner.restore_point(key, point, window).await
    }

    async fn restore_points(
        &self,
        key: &PartitionKey,
        window: Duration,
    ) -> Result<Option<(RestorePoint, RestorePoint)>, CoordinatorError> {
        self.inner.restore_points(key, window).await
    }

    async fn forget_history(
        &self,
        key: &PartitionKey,
        window: Duration,
    ) -> Result<u64, CoordinatorError> {
        self.inner.forget_history(key, window).await
    }

    async fn restored(
        &self,
        key: &PartitionKey,
        request: RequestId,
    ) -> Result<Option<Restored>, CoordinatorError> {
        self.inner.restored(key, request).await
    }

    async fn forget_removed(
        &self,
        key: &PartitionKey,
        after: Option<Forgotten>,
        limit: usize,
    ) -> Result<Option<Forgotten>, CoordinatorError> {
        self.inner.forget_removed(key, after, limit).await
    }

    async fn forget_restores(&self) -> Result<u64, CoordinatorError> {
        self.inner.forget_restores().await
    }

    async fn restore_window(
        &self,
        tenant: &TenantId,
    ) -> Result<Option<Duration>, CoordinatorError> {
        self.inner.restore_window(tenant).await
    }

    async fn backup_ages(
        &self,
        worst: usize,
        overdue_over: Duration,
    ) -> Result<vellev_storage::coordinator::BackupAges, CoordinatorError> {
        self.inner.backup_ages(worst, overdue_over).await
    }

    async fn purges(
        &self,
        due: Duration,
        lately: Duration,
    ) -> Result<vellev_storage::coordinator::Purges, CoordinatorError> {
        self.inner.purges(due, lately).await
    }

    async fn identity(
        &self,
        tenant: &TenantId,
    ) -> Result<Option<vellev_storage::coordinator::Identity>, CoordinatorError> {
        self.inner.identity(tenant).await
    }

    async fn cluster(&self) -> Result<vellev_storage::coordinator::ClusterId, CoordinatorError> {
        self.inner.cluster().await
    }

    async fn adopt_on_commit(
        &self,
        lease: &Lease,
        adoption: &vellev_storage::coordinator::Adoption,
    ) -> Result<bool, CoordinatorError> {
        self.inner.adopt_on_commit(lease, adoption).await
    }

    async fn adopt_no_more(&self, lease: &Lease) -> Result<(), CoordinatorError> {
        self.inner.adopt_no_more(lease).await
    }

    async fn claim_purge(
        &self,
        tenant: &TenantId,
        due: Duration,
        hold: Duration,
    ) -> Result<Option<vellev_storage::coordinator::PurgeClaim>, CoordinatorError> {
        self.inner.claim_purge(tenant, due, hold).await
    }

    async fn renew_purge(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
        hold: Duration,
    ) -> Result<bool, CoordinatorError> {
        self.inner.renew_purge(tenant, claim, hold).await
    }

    async fn release_purge(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
    ) -> Result<(), CoordinatorError> {
        self.inner.release_purge(tenant, claim).await
    }

    async fn reopen_purge(&self, tenant: &TenantId) -> Result<bool, CoordinatorError> {
        self.inner.reopen_purge(tenant).await
    }

    async fn look_overs(
        &self,
        lately: Duration,
        every: Duration,
        limit: usize,
    ) -> Result<Vec<vellev_storage::coordinator::Removed>, CoordinatorError> {
        self.inner.look_overs(lately, every, limit).await
    }

    async fn purged(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
        forget_after: Duration,
    ) -> Result<(), CoordinatorError> {
        self.inner.purged(tenant, claim, forget_after).await
    }

    async fn claim_backup(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
        due: Option<Duration>,
        hold: Duration,
    ) -> Result<bool, CoordinatorError> {
        self.inner.claim_backup(tenant, claim, due, hold).await
    }

    async fn renew_backup(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
        hold: Duration,
    ) -> Result<bool, CoordinatorError> {
        self.inner.renew_backup(tenant, claim, hold).await
    }

    async fn release_backup(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
        made: bool,
    ) -> Result<(), CoordinatorError> {
        self.inner.release_backup(tenant, claim, made).await
    }

    async fn set_restore_window(
        &self,
        tenant: &TenantId,
        window: Option<Duration>,
    ) -> Result<bool, CoordinatorError> {
        self.inner.set_restore_window(tenant, window).await
    }
}
