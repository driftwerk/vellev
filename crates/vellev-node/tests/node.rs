use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::State as Shared;
use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use chrono::{TimeZone, Utc};
use futures::future::join_all;
use object_store::memory::InMemory;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use serde_json::{json, Value};
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, HttpApi,
    NodeId, ObjectId, Partition, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{
    BackupStage, ClaimClock, Freshness, Marked, Node, NodeError, OpeningHeld, Reader,
    RequestBounds, Served, Settings, ShippedPoint, ShippedRestored, Tenant, WithoutOpening,
    LET_GO_FLUSH_WITHIN, LOOKED_OVER_EVERY, RELEASES_AT_ONCE, RELEASE_WITHIN, REMEMBERED,
    WORST_BACKUPS,
};
use vellev_storage::backups::{Backup, Backups, DELETED_AT_ONCE};
use vellev_storage::blobs::{Blobs, CachedBlobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{
    Acquired, Adoption, Clock, Commit, Committed, Coordinator, CoordinatorError, Forgotten,
    KeyHash, Lease, LogPosition, ManualClock, MemoryCoordinator, PartitionKey, Point, RestorePoint,
    Restored, TenantKey, Versions, MAX_BACKUP_HOLD,
};
use vellev_storage::format::{decode_head, Head, Manifest};
use vellev_storage::{
    Batch, Mutation, Outcome, Receipt, Refused, State, StorageError, Transfers, Writer,
};

const LEASE: Duration = Duration::from_secs(30);

/// What goes wrong with writes of one kind of file.
#[derive(Debug, Clone, Copy)]
enum Fault {
    Fails,
    /// The next write fails, and then they go right again.
    FailsOnce,
    /// Every write is refused for permission, which is not tried again.
    Refused,
    /// The next write is refused for permission, and then they go right
    /// again.
    RefusedOnce,
    /// The next write lands and reports an error, and then they go right
    /// again.
    LandsThenFailsOnce,
    /// Every write fails until then, as of a store that throttles for a
    /// while, and goes right from then on.
    FailsUntil(tokio::time::Instant),
    NeverAnswers,
    /// Each write waits for a permit from [`Store::gate`], then goes right.
    Gated,
    /// The next write panics, and then they go right again.
    Panics,
    /// The next write waits for a permit, from [`Store::log_gate`] for a
    /// log file and [`Store::gate`] for any other, and panics, and then they
    /// go right again.
    GatedPanics,
    /// The next write fails as one does whose work off the async threads
    /// panicked, and then they go right again.
    PanickedOffThreads,
    /// The next write waits for a permit from [`Store::gate`] and fails,
    /// and then they go right again.
    GatedFailsOnce,
}

/// Object storage whose writes can be made to fail.
#[derive(Debug)]
struct Store {
    inner: ObjectBlobs,
    failing: AtomicBool,
    /// The kind of file, as its extension names it, whose writes go wrong,
    /// and how.
    faulty: std::sync::Mutex<Option<(&'static str, Fault)>>,
    unreadable: AtomicBool,
    /// Set for every read to fail as one does whose work off the async
    /// threads panicked.
    reads_panicked: AtomicBool,
    /// Set for every read of a log file to fail as one does whose work off
    /// the async threads panicked, as a replay does that cannot get through
    /// one.
    logs_panicked: AtomicBool,
    /// As `logs_panicked`, for every read of a checkpoint.
    checkpoints_panicked: AtomicBool,
    /// As `logs_panicked`, for every read of the one file under this key.
    panicked_file: std::sync::Mutex<Option<String>>,
    /// Set for the next read to fail, and no other.
    failing_once: AtomicBool,
    /// How long each read takes, when reads are to be slow.
    slow: std::sync::Mutex<Option<Duration>>,
    /// The keys under which reads are slow, and how slow.
    slow_under: std::sync::Mutex<Option<(&'static str, Duration)>>,
    /// How long each delete takes, when deletes are to be slow.
    slow_deleting: std::sync::Mutex<Option<Duration>>,
    /// Whether a read of a segment file takes a day, and how many have
    /// been asked for so.
    segments_stuck: AtomicBool,
    segments_waited_for: AtomicUsize,
    /// The prefixes whose cached copies were dropped.
    forgotten: std::sync::Mutex<Vec<String>>,
    /// When each vectors file was asked to be written, right or wrong:
    /// one for each flush that got as far as writing its segment.
    vectors_written: std::sync::Mutex<Vec<tokio::time::Instant>>,
    /// Permits for [`Fault::Gated`] writes, none to begin with.
    gate: tokio::sync::Semaphore,
    /// As [`Self::gate`], for a log file's [`Fault::GatedPanics`].
    log_gate: tokio::sync::Semaphore,
    /// How many writes have come to a gate.
    gated: AtomicUsize,
    /// Whether the next write of a file of a merge's panics.
    merged_panics: AtomicBool,
    /// The prefix of one tenant every write of whose segments panics, and
    /// of one every read of whose files does.
    panicking_flushes: std::sync::Mutex<Option<&'static str>>,
    panicking_reads: std::sync::Mutex<Option<&'static str>>,
    /// How many writes of a segment were asked for, right or wrong: as a
    /// flush comes to them once its vectors are up.
    segments_written: AtomicUsize,
    /// How many writes of a log file were asked for, right or wrong.
    logs_written: AtomicUsize,
    /// Set for the write under way to report an error once it has landed.
    failing_once_landed: AtomicBool,
    /// How many listings were asked for: cleaning up lists the tenant.
    listings: AtomicUsize,
    /// How many deletes were asked for.
    deletes: AtomicUsize,
    /// Whether the next delete waits, once it has said so in
    /// `delete_reached`, until `deletes_let_go` lets it through.
    holding_a_delete: AtomicBool,
    delete_reached: tokio::sync::Notify,
    deletes_let_go: tokio::sync::Notify,
}

impl Store {
    /// Have writes of `kind` of file go wrong as `fault` says, or with
    /// none go right again.
    fn fault(&self, faulty: Option<(&'static str, Fault)>) {
        *self.faulty.lock().unwrap() = faulty;
    }

    /// A write of `key` goes wrong, if it is to, as it is to.
    async fn written(&self, key: &str) -> vellev_storage::Result<()> {
        if key.ends_with(".vectors") {
            self.vectors_written
                .lock()
                .unwrap()
                .push(tokio::time::Instant::now());
        }
        if key.ends_with(".segment") {
            self.segments_written.fetch_add(1, Ordering::SeqCst);
            panics_for(&self.panicking_flushes, key);
        }
        if key.ends_with(".log") {
            self.logs_written.fetch_add(1, Ordering::SeqCst);
        }
        let fault = {
            let mut faulty = self.faulty.lock().unwrap();
            let fault = faulty
                .filter(|(kind, _)| key.ends_with(&format!(".{kind}")))
                .map(|(_, fault)| fault);
            if let Some(
                Fault::FailsOnce
                | Fault::RefusedOnce
                | Fault::LandsThenFailsOnce
                | Fault::Panics
                | Fault::GatedPanics
                | Fault::PanickedOffThreads
                | Fault::GatedFailsOnce,
            ) = fault
            {
                *faulty = None;
            }
            fault
        };
        assert!(
            !(key.contains("-merged") && self.merged_panics.swap(false, Ordering::SeqCst)),
            "a merge's write panics, as a test asks"
        );
        assert!(
            !matches!(fault, Some(Fault::Panics)),
            "a write panics, as a test asks"
        );
        if let Some(Fault::GatedPanics) = fault {
            let gate = match key.ends_with(".log") {
                true => &self.log_gate,
                false => &self.gate,
            };
            self.gated.fetch_add(1, Ordering::SeqCst);
            gate.acquire().await.expect("gate open").forget();
            panic!("a write held at a gate panics, as a test asks");
        }
        if let Some(Fault::PanickedOffThreads) = fault {
            return Err(StorageError::Panicked(format!("{key} panicked")));
        }
        if let Some(Fault::NeverAnswers) = fault {
            std::future::pending::<()>().await;
        }
        if let Some(Fault::Gated | Fault::GatedFailsOnce) = fault {
            self.gated.fetch_add(1, Ordering::SeqCst);
            self.gate.acquire().await.expect("gate open").forget();
        }
        if let Some(Fault::Refused | Fault::RefusedOnce) = fault {
            return Err(StorageError::Blob {
                key: key.into(),
                source: Box::new(object_store::Error::PermissionDenied {
                    path: key.into(),
                    source: "refused, as a test asks".into(),
                }),
            });
        }
        if let Some(Fault::LandsThenFailsOnce) = fault {
            self.failing_once_landed.store(true, Ordering::SeqCst);
            return Ok(());
        }
        let failed = fault.is_some_and(|fault| match fault {
            Fault::Gated | Fault::Panics | Fault::GatedPanics | Fault::PanickedOffThreads => false,
            Fault::FailsUntil(until) => tokio::time::Instant::now() < until,
            _ => true,
        });
        if self.failing.load(Ordering::SeqCst) || failed {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.written(key).await?;
        self.inner.put(key, bytes).await?;
        if self.failing_once_landed.swap(false, Ordering::SeqCst) {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "its answer was lost".into(),
            });
        }
        Ok(())
    }
    /// Goes wrong as a write of the same file whole does.
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.written(key).await?;
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        let delay = *self.slow.lock().unwrap();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        panics_for(&self.panicking_reads, key);
        let under = *self.slow_under.lock().unwrap();
        if let Some((prefix, delay)) = under {
            if key.starts_with(prefix) {
                tokio::time::sleep(delay).await;
            }
        }
        if key.ends_with(".segment") && self.segments_stuck.load(Ordering::SeqCst) {
            self.segments_waited_for.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(24 * 60 * 60)).await;
        }
        let log = key.ends_with(".log") && self.logs_panicked.load(Ordering::SeqCst);
        let checkpoint =
            key.ends_with(".manifest") && self.checkpoints_panicked.load(Ordering::SeqCst);
        let named = self.panicked_file.lock().unwrap().as_deref() == Some(key);
        if log || checkpoint || named || self.reads_panicked.load(Ordering::SeqCst) {
            return Err(StorageError::Panicked(format!("{key} panicked")));
        }
        let once = self.failing_once.swap(false, Ordering::SeqCst);
        if self.unreadable.load(Ordering::SeqCst) || once {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.listings.fetch_add(1, Ordering::SeqCst);
        panics_for(&self.panicking_reads, prefix);
        if self.unreadable.load(Ordering::SeqCst) {
            return Err(StorageError::Blob {
                key: prefix.into(),
                source: "connection reset".into(),
            });
        }
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        let delay = *self.slow_deleting.lock().unwrap();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        if self.holding_a_delete.swap(false, Ordering::SeqCst) {
            self.delete_reached.notify_one();
            self.deletes_let_go.notified().await;
        }
        self.inner.delete(key).await
    }
    async fn forget_local(&self, prefix: &str) -> vellev_storage::Result<()> {
        self.forgotten.lock().unwrap().push(prefix.to_string());
        Ok(())
    }
}

/// Panic if `key` is under the prefix `poisoned` names.
fn panics_for(poisoned: &std::sync::Mutex<Option<&'static str>>, key: &str) {
    // Let go of before the panic, which would poison it.
    let prefix = *poisoned.lock().unwrap();
    assert!(
        !prefix.is_some_and(|prefix| key.starts_with(prefix)),
        "{key} panics, as a test asks"
    );
}

/// What nodes of one cluster share.
struct Cluster {
    clock: Arc<ManualClock>,
    coordinator: Arc<MemoryCoordinator>,
    store: Arc<Store>,
}

impl Cluster {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::starting_at(
            Utc.with_ymd_and_hms(2026, 10, 5, 9, 0, 0).unwrap(),
        ));
        Self {
            coordinator: Arc::new(MemoryCoordinator::new(clock.clone())),
            clock,
            store: Arc::new(Store {
                inner: ObjectBlobs::new(Arc::new(InMemory::new())),
                failing: AtomicBool::new(false),
                faulty: std::sync::Mutex::new(None),
                unreadable: AtomicBool::new(false),
                failing_once: AtomicBool::new(false),
                slow: std::sync::Mutex::new(None),
                slow_under: std::sync::Mutex::new(None),
                slow_deleting: std::sync::Mutex::new(None),
                segments_stuck: AtomicBool::new(false),
                segments_waited_for: AtomicUsize::new(0),
                forgotten: std::sync::Mutex::default(),
                vectors_written: std::sync::Mutex::default(),
                gate: tokio::sync::Semaphore::new(0),
                log_gate: tokio::sync::Semaphore::new(0),
                gated: AtomicUsize::new(0),
                merged_panics: AtomicBool::new(false),
                panicking_flushes: std::sync::Mutex::default(),
                panicking_reads: std::sync::Mutex::default(),
                reads_panicked: AtomicBool::new(false),
                logs_panicked: AtomicBool::new(false),
                checkpoints_panicked: AtomicBool::new(false),
                panicked_file: std::sync::Mutex::default(),
                segments_written: AtomicUsize::new(0),
                logs_written: AtomicUsize::new(0),
                failing_once_landed: AtomicBool::new(false),
                listings: AtomicUsize::new(0),
                deletes: AtomicUsize::new(0),
                holding_a_delete: AtomicBool::new(false),
                delete_reached: tokio::sync::Notify::new(),
                deletes_let_go: tokio::sync::Notify::new(),
            }),
        }
    }

    fn node_with(&self, flush_rows: usize) -> Node {
        self.node_from(Settings {
            flush_rows,
            ..self.settings()
        })
    }

    fn settings(&self) -> Settings {
        Settings {
            lease: LEASE,
            restore_window: Duration::ZERO,
            grace: Duration::ZERO,
            purge_after: Duration::ZERO,
            claim_clock: Arc::new(RuntimeClock::new()),
            ..Settings::new(NodeId::generate("node"))
        }
    }

    /// A node whose copies of tenants look for new commits only when a
    /// read asks them to.
    fn reading_node(&self) -> Node {
        self.node_from(Settings {
            follow_every: Duration::from_secs(3_600),
            ..self.settings()
        })
    }

    fn node_from(&self, settings: Settings) -> Node {
        Node::new(
            self.coordinator.clone(),
            self.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    }

    fn node(&self) -> Node {
        self.node_with(50_000)
    }
}

fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

fn key(id: &str) -> PartitionKey {
    PartitionKey {
        tenant: tenant(id),
        partition: Partition::DEFAULT,
    }
}

fn notes() -> CollectionName {
    CollectionName::new("notes").unwrap()
}

fn schema(provider: EmbeddingProvider) -> Mutation {
    Mutation::CreateCollection(Box::new(Collection {
        name: notes(),
        properties: vec![
            Property::new("title", DataType::Text).searchable(),
            Property::new("n", DataType::Int),
        ],
        embedding: Embedding {
            provider,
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

fn id(n: u64) -> ObjectId {
    ObjectId(uuid::Uuid::from_u128(u128::from(n)))
}

fn note(n: u64, title: &str, vector: Option<Vec<f32>>) -> Mutation {
    Mutation::Upsert {
        collection: notes(),
        id: id(n),
        properties: json!({ "title": title, "n": n })
            .as_object()
            .unwrap()
            .clone(),
        vector,
        only_if_version: None,
    }
}

fn count(state: &State) -> usize {
    state.count(&notes())
}

#[tokio::test]
async fn tenants_are_created_listed_a_page_at_a_time_and_dropped() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.ready().await.unwrap();
    assert!(matches!(
        node.tenant(&tenant("acme")).await,
        Err(NodeError::UnknownTenant(unknown)) if unknown == tenant("acme")
    ));
    for name in ["zeta", "acme", "acme", "mid"] {
        node.create_tenant(&tenant(name)).await.unwrap();
    }
    assert_eq!(
        node.tenants(None, 2).await.unwrap(),
        [tenant("acme"), tenant("mid")]
    );
    assert_eq!(
        node.tenants(Some(&tenant("mid")), 2).await.unwrap(),
        [tenant("zeta")]
    );
    assert_eq!(node.tenants(Some(&tenant("zeta")), 2).await.unwrap(), []);
    let second = PartitionKey {
        tenant: tenant("mid"),
        partition: Partition(1),
    };
    cluster.coordinator.register(&second).await.unwrap();
    assert_eq!(
        node.tenants(None, 10).await.unwrap(),
        [tenant("acme"), tenant("mid"), tenant("zeta")]
    );
    assert_eq!(
        node.tenants(Some(&tenant("mid")), 10).await.unwrap(),
        [tenant("zeta")]
    );
    cluster.coordinator.remove(&second).await.unwrap();

    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    assert_eq!(acme.read(count), 1);
    assert_eq!(node.tenant(&tenant("mid")).await.unwrap().read(count), 0);

    assert!(node.drop_tenant(&tenant("acme")).await.unwrap());
    assert!(!node.drop_tenant(&tenant("acme")).await.unwrap());
    assert!(matches!(
        node.tenant(&tenant("acme")).await,
        Err(NodeError::UnknownTenant(_))
    ));
    // What still holds the tenant as it was writes to it no more.
    let orphaned = acme.write(vec![note(2, "hen", None)]).await.unwrap_err();
    assert!(
        matches!(&orphaned, NodeError::Storage(StorageError::Closed)),
        "{orphaned}"
    );
    for n in 0..50 {
        let ghost = tenant(&format!("ghost-{n}"));
        assert!(matches!(
            node.tenant(&ghost).await,
            Err(NodeError::UnknownTenant(_))
        ));
    }
    assert!(
        !format!("{node:?}").contains("ghost-"),
        "unopened tenants are not kept"
    );

    assert!(
        matches!(
            node.create_tenant(&tenant("acme")).await,
            Err(NodeError::Purging { .. })
        ),
        "not made again until what was kept of it is purged"
    );
    node.purge_due().await.unwrap();
    assert!(cluster.store.list("acme/").await.unwrap().is_empty());
    node.create_tenant(&tenant("acme")).await.unwrap();
    let anew = node.tenant(&tenant("acme")).await.unwrap();
    assert!(anew.read(|state| state.collection(&notes()).is_none()));
}

#[tokio::test]
async fn callers_arriving_together_share_one_opening_and_few_commits() {
    let cluster = Cluster::new();
    let node = Arc::new(cluster.node());
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = tenant("acme");
    let opened = join_all((0..16).map(|_| node.tenant(&acme))).await;
    let first = opened[0].as_ref().unwrap();
    assert!(opened
        .iter()
        .all(|other| Arc::ptr_eq(other.as_ref().unwrap(), first)));

    first
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let before = first.read(State::position);
    let writes = (0..200).map(|n| {
        let node = node.clone();
        tokio::spawn(async move {
            let acme = node.tenant(&tenant("acme")).await.unwrap();
            acme.write(vec![note(n, "fox", None)])
                .await
                .unwrap()
                .position
        })
    });
    let positions: Vec<_> = join_all(writes)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect();
    let after = first.read(State::position);
    assert_eq!(first.read(count), 200);
    assert!(positions
        .iter()
        .all(|position| *position > before && *position <= after));
    assert!(
        after.0 - before.0 < 200,
        "{} commits for 200 writes",
        after.0 - before.0
    );
}

#[tokio::test]
async fn a_tenant_is_written_by_one_node_until_it_lets_go_or_its_hold_runs_out() {
    let cluster = Cluster::new();
    let (first, second) = (cluster.node(), cluster.node());
    first.create_tenant(&tenant("acme")).await.unwrap();
    let held = first.tenant(&tenant("acme")).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    assert!(matches!(
        second.tenant(&tenant("acme")).await,
        Err(NodeError::Elsewhere { tenant: t, .. }) if t == tenant("acme")
    ));

    first.shutdown().await;
    let taken = second.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(taken.read(count), 1);
    taken.write(vec![note(2, "hen", None)]).await.unwrap();
    // The node that let it go writes to it no more, whoever still holds
    // the tenant as it was open there.
    let let_go = held.write(vec![note(3, "owl", None)]).await.unwrap_err();
    assert!(
        matches!(&let_go, NodeError::Storage(StorageError::Closed)),
        "{let_go}"
    );
    assert!(matches!(
        first.tenant(&tenant("acme")).await,
        Err(NodeError::Stopped)
    ));
    let first = cluster.node();
    assert!(matches!(
        first.tenant(&tenant("acme")).await,
        Err(NodeError::Elsewhere { .. })
    ));

    cluster.clock.advance(LEASE);
    let back = first.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(back.read(count), 2);
    assert!(taken.write(vec![note(4, "elk", None)]).await.is_err());
    assert!(matches!(
        second.tenant(&tenant("acme")).await,
        Err(NodeError::Elsewhere { .. })
    ));
    back.write(vec![note(5, "ant", None)]).await.unwrap();
    assert_eq!(back.read(count), 3);
}

/// A store that throttles for a few seconds costs a write time, not the
/// tenant its writer (DW-1170).
#[tokio::test]
async fn a_log_put_that_fails_for_five_seconds_is_tried_until_it_lands() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    cluster.store.fault(Some(("log", Fault::FailsUntil(until))));
    acme.write(vec![note(2, "hen", None)])
        .await
        .expect("acknowledged once the store takes the file");
    assert!(tokio::time::Instant::now() >= until);
    assert!(Arc::ptr_eq(
        &acme,
        &node.tenant(&tenant("acme")).await.unwrap()
    ));
    acme.write(vec![note(3, "owl", None)]).await.unwrap();
    assert_eq!(acme.read(count), 3);
}

/// The put is tried again, the tries end within the lease, and the writer
/// then closes (DW-1170).
#[tokio::test]
async fn a_log_put_that_keeps_failing_closes_the_writer_within_the_lease() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    let before = cluster.store.logs_written.load(Ordering::SeqCst);
    cluster.store.fault(Some(("log", Fault::Fails)));
    let failed = tokio::time::timeout(LEASE, acme.write(vec![note(2, "hen", None)]))
        .await
        .expect("given up within the lease");
    assert!(failed.is_err());
    cluster.store.fault(None);
    let tries = cluster.store.logs_written.load(Ordering::SeqCst) - before;
    assert!(tries > 1, "{tries} tries");
    let closed = acme.write(vec![note(2, "hen", None)]).await.unwrap_err();
    assert!(
        matches!(&closed, NodeError::Storage(error) if matches!(error.root(), StorageError::Closed)),
        "{closed}"
    );
}

/// A store that refuses whoever asks is not asked again (DW-1170).
#[tokio::test]
async fn a_log_put_refused_for_permission_is_not_tried_again() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    let before = cluster.store.logs_written.load(Ordering::SeqCst);
    cluster.store.fault(Some(("log", Fault::Refused)));
    let failed = tokio::time::timeout(
        Duration::from_secs(5),
        acme.write(vec![note(2, "hen", None)]),
    )
    .await
    .expect("given up at once");
    assert!(failed.is_err());
    cluster.store.fault(None);
    assert_eq!(
        cluster.store.logs_written.load(Ordering::SeqCst),
        before + 1
    );
    let closed = acme.write(vec![note(2, "hen", None)]).await.unwrap_err();
    assert!(
        matches!(&closed, NodeError::Storage(error) if matches!(error.root(), StorageError::Closed)),
        "{closed}"
    );
}

/// The next try writes the same file over the one that landed (DW-1170).
#[tokio::test]
async fn a_log_put_that_landed_and_reported_an_error_is_acknowledged() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    let before = cluster.store.logs_written.load(Ordering::SeqCst);
    cluster
        .store
        .fault(Some(("log", Fault::LandsThenFailsOnce)));
    acme.write(vec![note(2, "hen", None)])
        .await
        .expect("acknowledged by the try after the one that landed");
    assert_eq!(
        cluster.store.logs_written.load(Ordering::SeqCst),
        before + 2
    );
    assert!(Arc::ptr_eq(
        &acme,
        &node.tenant(&tenant("acme")).await.unwrap()
    ));
    acme.write(vec![note(3, "owl", None)]).await.unwrap();
    assert_eq!(acme.read(count), 3);
}

#[tokio::test]
async fn a_writer_lost_to_a_failed_write_is_replaced_on_the_next_call() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    cluster.store.failing.store(true, Ordering::SeqCst);
    assert!(acme.write(vec![note(2, "hen", None)]).await.is_err());
    cluster.store.failing.store(false, Ordering::SeqCst);
    let closed = acme.write(vec![note(2, "hen", None)]).await.unwrap_err();
    assert!(
        matches!(&closed, NodeError::Storage(error) if matches!(error.root(), StorageError::Closed)),
        "{closed}"
    );

    let reopened = node.tenant(&tenant("acme")).await.unwrap();
    assert!(!Arc::ptr_eq(&acme, &reopened));
    reopened.write(vec![note(2, "hen", None)]).await.unwrap();
    assert_eq!(reopened.read(count), 2);
    assert!(Arc::ptr_eq(
        &reopened,
        &node.tenant(&tenant("acme")).await.unwrap()
    ));

    let refused = reopened
        .write(vec![Mutation::DropCollection(
            CollectionName::new("nope").unwrap(),
        )])
        .await
        .unwrap_err();
    assert!(matches!(
        refused,
        NodeError::Storage(StorageError::UnknownCollection(_))
    ));
    assert!(Arc::ptr_eq(
        &reopened,
        &node.tenant(&tenant("acme")).await.unwrap()
    ));
}

#[tokio::test]
async fn a_tenant_is_flushed_once_enough_has_been_written() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    for n in 0..9 {
        acme.write(vec![note(n, "fox", None)]).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(acme.read(State::unflushed), 9);
    acme.write(vec![note(9, "fox", None)]).await.unwrap();
    for _ in 0..200 {
        if acme.read(State::unflushed) == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(acme.read(State::unflushed), 0);
    assert_eq!(acme.read(count), 10);

    acme.write(vec![note(10, "hen", None)]).await.unwrap();
    assert_eq!(acme.read(State::unflushed), 1);
    acme.flush().await.unwrap();
    assert_eq!(acme.read(State::unflushed), 0);
}

#[tokio::test]
async fn small_segments_are_merged_after_a_flush_and_the_old_files_cleaned_up() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    for n in 0..40 {
        acme.write(vec![note(n, "fox", None)]).await.unwrap();
        if n % 10 == 9 {
            for _ in 0..500 {
                if acme.read(State::unflushed) == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(acme.read(State::unflushed), 0, "flushed ten at a time");
        }
    }
    let stored = || async {
        let listed = cluster.store.list("acme/").await.unwrap();
        listed
            .into_iter()
            .filter(|listed| listed.key.ends_with(".segment"))
            .count()
    };
    for _ in 0..500 {
        if acme.read(|state| state.segments().count()) == 1 && stored().await == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let merged: Vec<(u64, u64)> = acme.read(|state| {
        state
            .segments()
            .map(|segment| (segment.rows, segment.tombstones))
            .collect()
    });
    assert_eq!(merged, vec![(40, 0)]);
    assert_eq!(stored().await, 1, "the merged segments are gone");
    assert_eq!(acme.read(count), 40);
    assert!(acme.read(|state| state.get(&notes(), id(7)).is_some()));
}

/// A stand-in embedding server. Under `/lengths` a text's vector is its
/// length and its number of words; under `/swapped`, the other way round.
async fn embedding_server(calls: Arc<AtomicUsize>) -> String {
    async fn embed(calls: Arc<AtomicUsize>, body: Value, swapped: bool) -> Json<Value> {
        calls.fetch_add(1, Ordering::SeqCst);
        let vectors: Vec<[usize; 2]> = body["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|text| text.as_str().unwrap())
            .map(|text| [text.len(), text.split_whitespace().count()])
            .map(|[length, words]| {
                if swapped {
                    [words, length]
                } else {
                    [length, words]
                }
            })
            .collect();
        Json(json!(vectors))
    }
    let lengths = |Shared(calls): Shared<Arc<AtomicUsize>>, Json(body): Json<Value>| {
        embed(calls, body, false)
    };
    let swapped =
        |Shared(calls): Shared<Arc<AtomicUsize>>, Json(body): Json<Value>| embed(calls, body, true);
    let router = Router::new()
        .route("/lengths/embed", post(lengths))
        .route("/swapped/embed", post(swapped))
        .with_state(calls);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}

fn served_by(url: &str, flavour: &str) -> EmbeddingProvider {
    EmbeddingProvider::Http {
        url: format!("{url}/{flavour}"),
        api: HttpApi::Tei,
    }
}

#[tokio::test]
async fn a_collection_that_embeds_its_objects_is_embedded_on_write_and_on_query() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let calls = Arc::new(AtomicUsize::new(0));
    let url = embedding_server(calls.clone()).await;
    let embedded = served_by(&url, "lengths");
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![
        schema(embedded),
        note(1, "a red fox", None),
        note(2, "supplied", Some(vec![1.0, 0.0])),
    ])
    .await
    .unwrap();
    let vector = |n: u64| {
        acme.read(|state| {
            state
                .get(&notes(), id(n))
                .unwrap()
                .vector
                .map(<[f32]>::to_vec)
        })
    };
    assert_eq!(vector(1), Some(vec![9.0, 3.0]));
    assert_eq!(vector(2), Some(vec![1.0, 0.0]));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let searching = node
        .reader(&tenant("acme"), Freshness::Eventual)
        .await
        .unwrap();
    let query = searching.query_vector(&notes(), "red fox").await.unwrap();
    assert_eq!(query, Some(vec![13.0, 3.0]));
    let again = searching.query_vector(&notes(), "red fox").await.unwrap();
    assert_eq!(again, query);
    let blank = searching.query_vector(&notes(), "  ").await.unwrap();
    assert_eq!(blank, None);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(matches!(
        searching
            .query_vector(&CollectionName::new("nope").unwrap(), "fox")
            .await,
        Err(NodeError::Storage(StorageError::UnknownCollection(_)))
    ));

    acme.write(vec![note(1, "a red fox", None), note(3, "hen", None)])
        .await
        .unwrap();
    assert_eq!(vector(3), Some(vec![3.0, 1.0]));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "only the new text is embedded"
    );
    acme.write(vec![note(1, "a red fox", None)]).await.unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "stored text is not embedded again"
    );
    let before = acme.read(State::position);
    let together =
        join_all((10..40).map(|n| acme.write(vec![note(n, &format!("note {n}"), None)])));
    assert!(together.await.iter().all(Result::is_ok));
    let commits = acme.read(State::position).0 - before.0;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        33,
        "each caller embeds for itself"
    );
    assert!(
        commits < 30,
        "{commits} commits for 30 callers embedding side by side"
    );
    assert!((10..40).all(|n| vector(n) == Some(vec![7.0, 2.0])));
    let calls_so_far = calls.load(Ordering::SeqCst);

    node.create_tenant(&tenant("plain")).await.unwrap();
    let plain = node.tenant(&tenant("plain")).await.unwrap();
    plain
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let searching = node
        .reader(&tenant("plain"), Freshness::Eventual)
        .await
        .unwrap();
    let supplied = searching.query_vector(&notes(), "fox").await.unwrap();
    assert_eq!(supplied, None);
    assert_eq!(
        plain.read(|state| state
            .get(&notes(), id(1))
            .unwrap()
            .vector
            .map(<[f32]>::to_vec)),
        None
    );
    assert_eq!(calls.load(Ordering::SeqCst), calls_so_far);
}

#[tokio::test]
async fn a_vector_is_made_the_way_the_collection_embeds_when_the_write_lands() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let url = embedding_server(Arc::new(AtomicUsize::new(0))).await;
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![
        schema(served_by(&url, "lengths")),
        note(1, "a red fox", None),
    ])
    .await
    .unwrap();
    let vector = |n: u64| {
        acme.read(|state| {
            state
                .get(&notes(), id(n))
                .unwrap()
                .vector
                .map(<[f32]>::to_vec)
        })
    };
    assert_eq!(vector(1), Some(vec![9.0, 3.0]));

    acme.write(vec![
        Mutation::DropCollection(notes()),
        schema(served_by(&url, "swapped")),
        note(1, "a red fox", None),
    ])
    .await
    .unwrap();
    assert_eq!(vector(1), Some(vec![3.0, 9.0]));

    acme.write(vec![
        Mutation::DropCollection(notes()),
        schema(EmbeddingProvider::None),
        note(1, "a red fox", None),
    ])
    .await
    .unwrap();
    assert_eq!(vector(1), None);
}

#[tokio::test]
async fn an_opening_that_fails_lets_go_of_the_tenant_and_a_stopped_node_opens_nothing() {
    let cluster = Cluster::new();
    let (first, second, third) = (cluster.node(), cluster.node(), cluster.node());
    first.create_tenant(&tenant("acme")).await.unwrap();
    let acme = first.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    acme.flush().await.unwrap();
    first.shutdown().await;

    cluster.store.unreadable.store(true, Ordering::SeqCst);
    assert!(matches!(
        second.tenant(&tenant("acme")).await,
        Err(NodeError::Storage(_))
    ));
    cluster.store.unreadable.store(false, Ordering::SeqCst);
    assert_eq!(third.tenant(&tenant("acme")).await.unwrap().read(count), 1);

    third.shutdown().await;
    assert!(matches!(
        third.tenant(&tenant("acme")).await,
        Err(NodeError::Stopped)
    ));
    assert_eq!(second.tenant(&tenant("acme")).await.unwrap().read(count), 1);
}

/// Review of f800a51, L3: an opening that fails gives its lease up within
/// [`RELEASE_WITHIN`], whatever the coordinator does with the release: one
/// that hangs holds up no caller past that, and the lease runs out.
#[tokio::test(start_paused = true)]
async fn a_failed_opening_s_release_that_hangs_ends_within_its_bound() {
    let cluster = Cluster::new();
    let first = cluster.node();
    first.create_tenant(&tenant("acme")).await.unwrap();
    let acme = first.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    acme.flush().await.unwrap();
    first.shutdown().await;
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let second = node_leasing(&cluster, coordinator.clone(), LEASE);
    coordinator
        .lease_releases_hang
        .store(true, Ordering::SeqCst);
    cluster.store.unreadable.store(true, Ordering::SeqCst);
    let asked = tokio::time::Instant::now();
    let bound = RELEASE_WITHIN + Duration::from_secs(1);
    let opened = tokio::time::timeout(bound, second.tenant(&tenant("acme")))
        .await
        .expect("a failed opening waited past its release's bound");
    assert!(matches!(opened, Err(NodeError::Storage(_))), "{opened:?}");
    assert!(asked.elapsed() >= RELEASE_WITHIN, "{:?}", asked.elapsed());
}

#[tokio::test]
async fn a_writer_lost_to_a_failed_flush_is_replaced_on_the_next_call() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    // A segment that could not be uploaded was never to be committed: the
    // writer carries on.
    cluster.store.failing.store(true, Ordering::SeqCst);
    assert!(acme.flush().await.is_err());
    cluster.store.failing.store(false, Ordering::SeqCst);
    assert!(Arc::ptr_eq(
        &acme,
        &node.tenant(&tenant("acme")).await.unwrap()
    ));

    cluster.store.fault(Some(("manifest", Fault::Refused)));
    assert!(acme.flush().await.is_err());
    cluster.store.fault(None);

    let reopened = node.tenant(&tenant("acme")).await.unwrap();
    assert!(!Arc::ptr_eq(&acme, &reopened));
    reopened.write(vec![note(2, "hen", None)]).await.unwrap();
    assert_eq!(reopened.read(count), 2);
}

#[tokio::test]
async fn a_request_repeated_in_one_commit_is_refused_alike_and_the_tenant_kept() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();

    // Both are queued before the committer runs, so they share a commit.
    let batch = Batch {
        request: Some(RequestId::generate()),
        mutations: vec![Mutation::DropCollection(
            CollectionName::new("nope").unwrap(),
        )],
    };
    let refused = join_all([acme.write(batch.clone()), acme.write(batch)]).await;
    for refused in refused {
        let refused = refused.unwrap_err();
        let NodeError::Storage(error) = &refused else {
            panic!("{refused}");
        };
        assert!(!matches!(error, StorageError::Shared(_)), "{error:?}");
        assert_eq!(
            error.refusal().map(|refusal| refusal.kind),
            Some(Refused::NotFound),
            "{error:?}"
        );
    }
    assert!(Arc::ptr_eq(
        &acme,
        &node.tenant(&tenant("acme")).await.unwrap()
    ));
}

#[tokio::test(start_paused = true)]
async fn writes_while_a_restore_runs_are_turned_away_and_the_restore_completes() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    assert!(node
        .set_restore_window(&acme, Some(Duration::from_secs(60 * 60)))
        .await
        .unwrap());
    let opened = node.tenant(&acme).await.unwrap();
    let kept = opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    opened.flush().await.unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();

    // Reading the state gone back to takes a while, and writes go on.
    *cluster.store.slow.lock().unwrap() = Some(Duration::from_millis(25));
    let restoring = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move {
            node.restore(&acme, Point::Position(kept.position), RequestId::generate())
                .await
        }
    });
    let mut turned_away = 0;
    let mut n = 3;
    while !restoring.is_finished() {
        let written = node.tenant(&acme).await.unwrap();
        match written.write(vec![note(n, "owl", None)]).await {
            Ok(_) => n += 1,
            Err(NodeError::Storage(StorageError::Restoring)) => turned_away += 1,
            Err(other) => panic!("{other}"),
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    *cluster.store.slow.lock().unwrap() = None;
    restoring.await.unwrap().unwrap();
    assert!(turned_away > 0, "some writes came while it ran");
    assert!(
        Arc::ptr_eq(&opened, &node.tenant(&acme).await.unwrap()),
        "the tenant was not opened again"
    );
    opened.write(vec![note(n, "owl", None)]).await.unwrap();
}

/// A tenant on `node` that may be restored for an hour back, with notes 1
/// and 2 written one after the other; returns the receipt of the first.
async fn restorable(node: &Node, acme: &TenantId) -> vellev_storage::Receipt {
    node.create_tenant(acme).await.unwrap();
    assert!(node
        .set_restore_window(acme, Some(Duration::from_secs(60 * 60)))
        .await
        .unwrap());
    let opened = node.tenant(acme).await.unwrap();
    let kept = opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    kept
}

/// Review of f800a51, L2: the hold a test puts on a flush's build holds no
/// restore's. A restore to a point with rows in memory builds a segment of
/// them, which nothing stops: held as a flush's, it would wait out the
/// hold's bound.
#[tokio::test]
async fn a_restore_s_build_is_not_held_as_a_flush_s() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let kept = restorable(&node, &acme).await;
    let builds = node.merge_builds().clone();
    builds.hold(Some(vellev_storage::Holding::FlushUntilStopped));
    let point = Point::Position(kept.position);
    let restoring = node.restore(&acme, point, RequestId::generate());
    let restored = tokio::time::timeout(Duration::from_secs(20), restoring).await;
    builds.hold(None);
    let restored = restored.expect("the restore's build was held as a flush's");
    assert!(restored.is_ok(), "{restored:?}");
}

#[tokio::test]
async fn a_restore_asked_for_again_is_answered_as_it_was_on_any_node_and_undoes_nothing_since() {
    let cluster = Cluster::new();
    let (first, second) = (cluster.node(), cluster.node());
    let acme = tenant("acme");
    let kept = restorable(&first, &acme).await;
    let (point, request) = (Point::Position(kept.position), RequestId::generate());

    let restored = first.restore(&acme, point, request).await.unwrap();
    assert_eq!(restored.restore.from, kept.position);
    let opened = first.tenant(&acme).await.unwrap();
    assert_eq!(opened.read(count), 1);
    opened.write(vec![note(3, "owl", None)]).await.unwrap();

    assert_eq!(
        first.restore(&acme, point, request).await.unwrap(),
        restored
    );
    assert_eq!(opened.read(count), 2, "the write since stays");

    first.shutdown().await;
    assert_eq!(
        second.restore(&acme, point, request).await.unwrap(),
        restored
    );
    assert_eq!(second.tenant(&acme).await.unwrap().read(count), 2);

    let again = second
        .restore(&acme, point, RequestId::generate())
        .await
        .unwrap();
    assert!(again.position > restored.position);
    assert_eq!(second.tenant(&acme).await.unwrap().read(count), 1);
}

#[tokio::test(start_paused = true)]
async fn a_restore_asked_for_while_another_runs_is_refused_and_the_same_one_waits_for_it() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let kept = restorable(&node, &acme).await;
    node.tenant(&acme).await.unwrap().flush().await.unwrap();
    let point = Point::Position(kept.position);
    let request = RequestId::generate();

    // Reading the state gone back to takes a while.
    *cluster.store.slow.lock().unwrap() = Some(Duration::from_millis(25));
    let restoring = |request| {
        let (node, acme) = (node.clone(), acme.clone());
        tokio::spawn(async move { node.restore(&acme, point, request).await })
    };
    let running = restoring(request);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(matches!(
        node.restore(&acme, point, RequestId::generate()).await,
        Err(NodeError::Restoring(_))
    ));
    let waiting = restoring(request);
    let (ran, waited) = (running.await.unwrap(), waiting.await.unwrap());
    *cluster.store.slow.lock().unwrap() = None;
    let ran = ran.unwrap();
    assert_eq!(waited.unwrap(), ran);
    let (_, latest) = node
        .restore_points(&acme)
        .await
        .unwrap()
        .unwrap()
        .1
        .unwrap();
    assert_eq!(latest.position, ran.position, "it was made once");
}

#[tokio::test(start_paused = true)]
async fn a_restore_asked_for_again_after_a_try_that_failed_is_made_on_the_tenant_opened_afresh() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let kept = restorable(&node, &acme).await;
    let opened = node.tenant(&acme).await.unwrap();
    let point = Point::Position(kept.position);
    let request = RequestId::generate();

    // The first try reads slowly and then fails as it commits, closing the
    // writer, while the second waits for it.
    *cluster.store.slow.lock().unwrap() = Some(Duration::from_millis(25));
    cluster.store.fault(Some(("manifest", Fault::RefusedOnce)));
    let restoring = || {
        let (node, acme) = (node.clone(), acme.clone());
        tokio::spawn(async move { node.restore(&acme, point, request).await })
    };
    let first = restoring();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let second = restoring();
    assert!(first.await.unwrap().is_err());
    let restored = second.await.unwrap().unwrap();
    *cluster.store.slow.lock().unwrap() = None;
    let reopened = node.tenant(&acme).await.unwrap();
    assert!(!Arc::ptr_eq(&opened, &reopened));
    assert_eq!(reopened.read(State::position), restored.position);
    assert_eq!(reopened.read(count), 1);
}

#[tokio::test]
async fn a_restore_whose_answer_was_lost_is_found_recorded_and_its_position_never_reused() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = node_leasing(&cluster, coordinator.clone(), LEASE);
    let acme = tenant("acme");
    let kept = restorable(&node, &acme).await;
    let point = Point::Position(kept.position);
    let request = RequestId::generate();

    // Every try of the commit lands, and every answer is lost: it is
    // looked for before its caller is told anything.
    coordinator.lose_answers.store(3, Ordering::SeqCst);
    let restored = node.restore(&acme, point, request).await.unwrap();
    let landed = cluster
        .coordinator
        .committed(&key("acme"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.position, landed.log_position, "found as recorded");
    assert_eq!(node.restore(&acme, point, request).await.unwrap(), restored);
    let (_, latest) = node
        .restore_points(&acme)
        .await
        .unwrap()
        .unwrap()
        .1
        .unwrap();
    assert_eq!(latest.position, restored.position, "it was made once");
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(opened.read(count), 1);
    let written = opened.write(vec![note(3, "owl", None)]).await.unwrap();
    assert_eq!(written.position, restored.position.next().unwrap());
}

#[tokio::test]
async fn a_request_asking_for_another_restore_than_it_did_is_refused() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let kept = restorable(&node, &acme).await;
    let request = RequestId::generate();
    let restored = node
        .restore(&acme, Point::Position(kept.position), request)
        .await
        .unwrap();

    let elsewhere = Point::Position(restored.position);
    assert!(matches!(
        node.restore(&acme, elsewhere, request).await,
        Err(NodeError::Reused { .. })
    ));
    assert_eq!(
        node.restore(&acme, Point::Position(kept.position), request)
            .await
            .unwrap(),
        restored
    );
}

#[tokio::test]
async fn a_restore_that_fails_as_it_commits_has_the_tenant_opened_afresh() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    assert!(node
        .set_restore_window(&acme, Some(Duration::from_secs(60 * 60)))
        .await
        .unwrap());
    let opened = node.tenant(&acme).await.unwrap();
    let kept = opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();

    cluster.store.fault(Some(("manifest", Fault::Refused)));
    assert!(node
        .restore(&acme, Point::Position(kept.position), RequestId::generate())
        .await
        .is_err());
    cluster.store.fault(None);

    let reopened = node.tenant(&acme).await.unwrap();
    assert!(!Arc::ptr_eq(&opened, &reopened));
    reopened.write(vec![note(3, "owl", None)]).await.unwrap();
    assert_eq!(reopened.read(count), 3);
}

/// `acme` on `node` that may be restored for an hour back, with a merge a
/// request makes held where it builds: the tenant, the receipt of its first
/// write, and the request.
async fn merged_by_a_request(
    node: &Node,
    acme: &TenantId,
) -> (
    Arc<Tenant>,
    vellev_storage::Receipt,
    tokio::task::JoinHandle<()>,
) {
    let builds = node.merge_builds().clone();
    builds.hold(Some(vellev_storage::Holding::UntilLetGo));
    let kept = restorable(node, acme).await;
    let opened = node.tenant(acme).await.unwrap();
    for n in 3..7 {
        opened.write(vec![note(n, "owl", None)]).await.unwrap();
        opened.flush().await.unwrap();
    }
    let request = tokio::spawn({
        let opened = opened.clone();
        async move {
            // Whatever it answers once the merge is stopped: it answers.
            let _ = opened.compact(Duration::from_secs(60 * 60)).await;
        }
    });
    let begun = async {
        while builds.held() != 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), begun)
        .await
        .expect("the request's merge came to build");
    (opened, kept, request)
}

/// Let a merge held by [`merged_by_a_request`] end.
async fn ended(node: &Node, request: tokio::task::JoinHandle<()>) {
    node.merge_builds().hold(None);
    tokio::time::timeout(Duration::from_secs(30), request)
        .await
        .expect("the request ended")
        .unwrap();
}

const LEASE_LOST: vellev_node::MergesStopped = vellev_node::MergesStopped {
    let_go: 0,
    lease: 1,
    drop: 0,
    shutdown: 0,
};

/// A write that fails closes the writer, and the hold goes with it, as the
/// write learns: a merge under way is stopped, and counted as a lease lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_stopped_by_a_write_that_closed_the_writer_is_counted_as_the_lease() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let (opened, _, request) = merged_by_a_request(&node, &tenant("acme")).await;
    cluster.store.fault(Some(("log", Fault::Refused)));
    assert!(opened.write(vec![note(7, "owl", None)]).await.is_err());
    cluster.store.fault(None);
    assert_eq!(node.merges().stopped, LEASE_LOST);
    ended(&node, request).await;
}

/// A restore that fails as it commits closes the writer, and the hold goes
/// with it as the restore's task ends: the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_stopped_by_a_restore_that_closed_the_writer_is_counted_as_the_lease() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let (_opened, kept, request) = merged_by_a_request(&node, &acme).await;
    cluster.store.fault(Some(("manifest", Fault::Refused)));
    assert!(node
        .restore(&acme, Point::Position(kept.position), RequestId::generate())
        .await
        .is_err());
    cluster.store.fault(None);
    assert_eq!(node.merges().stopped, LEASE_LOST);
    ended(&node, request).await;
}

/// A hold run out, with renewals failing but not refused, is lost only as
/// the tenant is next asked for: the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_stopped_as_a_tenant_whose_hold_ran_out_is_asked_for_is_counted_as_the_lease() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let lease = Duration::from_millis(500);
    let node = node_leasing(&cluster, coordinator.clone(), lease);
    let acme = tenant("acme");
    let (_opened, _, request) = merged_by_a_request(&node, &acme).await;
    coordinator.failing.store(true, Ordering::SeqCst);
    tokio::time::sleep(lease * 2).await;
    assert_eq!(node.merges().stopped, Default::default(), "lost by itself");
    let _ = node.tenant(&acme).await;
    assert_eq!(node.merges().stopped, LEASE_LOST);
    ended(&node, request).await;
}

/// A writer stuck in a commit is given up as the hold is next renewed: the
/// same, with no failure for anything else to learn of.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_stopped_as_a_stuck_writer_is_given_up_is_counted_as_the_lease() {
    let cluster = Cluster::new();
    // How long a commit may be held comes of the store's bounds.
    let node = cluster.node_from(Settings {
        lease: Duration::from_millis(600),
        transfers: Transfers {
            request_within: Duration::from_millis(100),
            ..Transfers::default()
        },
        ..cluster.settings()
    });
    let (opened, _, request) = merged_by_a_request(&node, &tenant("acme")).await;
    cluster.store.fault(Some(("log", Fault::NeverAnswers)));
    let stuck = tokio::spawn(async move { opened.write(vec![note(7, "owl", None)]).await });
    let given_up = async {
        while node.merges().stopped == Default::default() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(120), given_up)
        .await
        .expect("the stuck writer was given up");
    assert_eq!(node.merges().stopped, LEASE_LOST);
    cluster.store.fault(None);
    ended(&node, request).await;
    stuck.abort();
}

/// A node on `coordinator`, leasing for `lease`, flushing at ten rows, with
/// a failed flush put off for a hundredth of a second.
fn node_flushing(cluster: &Cluster, coordinator: Arc<Unrenewing>, lease: Duration) -> Node {
    Node::new(
        coordinator,
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            lease,
            flush_rows: 10,
            flush_backoff: Duration::from_millis(10),
            ..cluster.settings()
        },
    )
}

/// Ten notes, numbered from `from`: a flush's worth on [`node_flushing`].
fn ten_notes(from: u64) -> Vec<Mutation> {
    (from..from + 10).map(|n| note(n, "owl", None)).collect()
}

/// As [`ten_notes`], with vectors: their flush writes a vectors file, and
/// then its segment.
fn ten_with_vectors(from: u64) -> Vec<Mutation> {
    (from..from + 10)
        .map(|n| note(n, "owl", Some(vec![n as f32, 1.0])))
        .collect()
}

/// A hold that lapses, as renewals go unanswered for longer than the lease,
/// is not a hold lost: renewing goes on, and once one is answered the tenant
/// is held again, and is the one requests are handed. Its maintenance is
/// still there for it: what a write asked for during the lapse is done, and
/// so is what is asked for after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_whose_hold_lapsed_and_was_renewed_goes_on_being_looked_after() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    // Long enough that once held again, no stall of a loaded machine lets
    // the hold run out before the rule has looked.
    let lease = Duration::from_secs(3);
    let node = node_flushing(&cluster, coordinator.clone(), lease);
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let held = node.tenant(&acme).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();

    coordinator.failing.store(true, Ordering::SeqCst);
    until_lapsed(&held).await;
    // Asks for a flush, which finds the hold lapsed: no work is done on a
    // hold that may be lost, as much as none is forgotten.
    held.write(ten_notes(0)).await.unwrap();
    tokio::time::sleep(lease / 2).await;
    assert_eq!(held.read(State::unflushed), 10, "flushed through the lapse");

    coordinator.failing.store(false, Ordering::SeqCst);
    let flushed = async {
        while tokio::time::Instant::now() >= held.held_until() || held.read(State::unflushed) > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), flushed)
        .await
        .expect("what a write asked for during the lapse was done after it");
    assert!(
        Arc::ptr_eq(&held, &node.tenant(&acme).await.unwrap()),
        "opened afresh: the rule is of a tenant kept"
    );
    held.write(ten_notes(10)).await.unwrap();
    let flushed = async {
        while held.read(State::unflushed) > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), flushed)
        .await
        .expect("what is asked for after the lapse is done");
}

/// Wait until the hold on `held`, unrenewed, has run out.
async fn until_lapsed(held: &Tenant) {
    let lapsed = async {
        while tokio::time::Instant::now() < held.held_until() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), lapsed)
        .await
        .expect("the hold lapsed");
}

/// A lapse may end the other way: another node has taken the tenant, and the
/// next renewal is refused. The hold is lost then, and no round ever ran on
/// it, though a write asked for a flush all through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lapse_that_ends_in_a_refusal_loses_the_hold_with_no_round_run_on_it() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let lease = Duration::from_secs(1);
    let node = node_flushing(&cluster, coordinator.clone(), lease);
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let held = node.tenant(&acme).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();

    coordinator.failing.store(true, Ordering::SeqCst);
    until_lapsed(&held).await;
    let rounds = coordinator.history_forgotten.load(Ordering::SeqCst);
    held.write(ten_notes(0)).await.unwrap();
    // Time for what was asked to be done, were it to be. With the tenant
    // taken over at once, any flush would be refused, and show nothing.
    tokio::time::sleep(lease / 2).await;
    cluster.clock.advance(lease * 2);
    cluster.node().tenant(&acme).await.unwrap();
    coordinator.failing.store(false, Ordering::SeqCst);
    // Asking for the tenant would lose the hold itself, and show nothing:
    // that renewing has stopped asking is what says it was refused.
    let renewals = || coordinator.lease_renewals.load(Ordering::SeqCst);
    let refused = async {
        let mut asked = renewals();
        loop {
            tokio::time::sleep(lease).await;
            if renewals() == asked {
                return;
            }
            asked = renewals();
        }
    };
    tokio::time::timeout(Duration::from_secs(30), refused)
        .await
        .expect("renewing went on, refused");
    assert_eq!(
        coordinator.history_forgotten.load(Ordering::SeqCst),
        rounds,
        "a round ran on a hold that was lapsed, and then lost"
    );
    assert_eq!(held.read(State::unflushed), 10, "flushed on a lost hold");
    assert_eq!(node.tenants_given_up(), 0, "nothing panicked");
}

/// `work`, on a runtime of its own with time paused, given a minute of real
/// time. Paused time moves only while the runtime has nothing to do, so a
/// task that spins holds it still, and `work` never ends.
fn ends_unless_something_spins<F>(work: impl FnOnce() -> F + Send + 'static)
where
    F: std::future::Future<Output = ()>,
{
    let (ended, ends) = std::sync::mpsc::channel();
    let running = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(work());
        ended.send(()).unwrap();
    });
    match ends.recv_timeout(Duration::from_secs(60)) {
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("a task spun, and time stood still")
        }
        // Ended without a word: what it failed on is the failure.
        Ok(()) | Err(_) => {
            if let Err(failed) = running.join() {
                std::panic::resume_unwind(failed);
            }
        }
    }
}

/// Through a lapse, a task that waits for its hold looks at it as often as
/// it is renewed, not all the time, even with a failed flush whose backoff
/// is long past, which on its own would have it wake at once.
#[test]
fn a_hold_lapsed_with_a_failed_flush_due_keeps_nothing_busy() {
    ends_unless_something_spins(|| async {
        let cluster = Cluster::new();
        let coordinator = Arc::new(Unrenewing::slow(
            cluster.coordinator.clone(),
            Duration::ZERO,
        ));
        let lease = Duration::from_millis(600);
        let node = node_flushing(&cluster, coordinator.clone(), lease);
        let acme = tenant("acme");
        node.create_tenant(&acme).await.unwrap();
        let held = node.tenant(&acme).await.unwrap();
        held.write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        cluster.store.fault(Some(("segment", Fault::Fails)));
        held.write(ten_notes(0)).await.unwrap();
        coordinator.failing.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(60 * 60)).await;
        cluster.store.fault(None);
        coordinator.failing.store(false, Ordering::SeqCst);
        tokio::time::sleep(lease * 2).await;
        assert_eq!(held.read(State::unflushed), 0, "flushed after the lapse");
    });
}

/// A flush can panic: an upload that panics is raised again where the flush
/// waits for it. Its task is gone with it, and a tenant that lived on would
/// never be flushed again, with nothing to say so:
/// so the tenant is given up, and opened afresh for the next caller, as one
/// whose writer closed. Its rows are in the log, and flushed there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_whose_flush_panicked_is_given_up() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = node_flushing(&cluster, coordinator, LEASE);
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let held = node.tenant(&acme).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.fault(Some(("segment", Fault::Panics)));
    held.write(ten_notes(0)).await.unwrap();
    let given_up = async {
        while Arc::ptr_eq(&held, &node.tenant(&acme).await.unwrap()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), given_up)
        .await
        .expect("a tenant whose flush panicked lived on");
    assert_eq!(node.tenants_given_up(), 1, "given up with nothing to show");
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(opened.read(count), 10, "its rows were lost");
    opened.write(ten_notes(10)).await.unwrap();
    let flushed = async {
        while opened.read(State::unflushed) > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), flushed)
        .await
        .expect("flushed by the tenant opened afresh");
}

/// A round of maintenance can panic too, on its own task: a merge's upload
/// that panics is raised again where the merge waits for it. That task has
/// its own hold on the tenant's fate: the tenant is given up, and counted
/// once, its flush task with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_whose_merge_panicked_is_given_up() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = node_flushing(&cluster, coordinator, LEASE);
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let held = node.tenant(&acme).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.merged_panics.store(true, Ordering::SeqCst);
    for flush in 0..4 {
        held.write(ten_notes(flush * 10)).await.unwrap();
        let flushed = async {
            while held.read(State::unflushed) > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), flushed)
            .await
            .expect("the tenant was flushed");
    }
    let given_up = async {
        while Arc::ptr_eq(&held, &node.tenant(&acme).await.unwrap()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), given_up)
        .await
        .expect("a tenant whose merge panicked lived on");
    assert!(
        !cluster.store.merged_panics.load(Ordering::SeqCst),
        "no merge's write panicked: the rule is of a merge that did"
    );
    assert_eq!(node.tenants_given_up(), 1, "given up with nothing to show");
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(opened.read(count), 40, "its rows were lost");
}

/// `work`, failed rather than left to hang.
async fn timely<T>(what: &str, work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), work)
        .await
        .unwrap_or_else(|_| panic!("{what} never ended"))
}

/// A node that flushes at ten rows, and takes writes however far behind
/// its flushes are.
fn node_taking_a_backlog(cluster: &Cluster) -> Node {
    cluster.node_from(Settings {
        flush_rows: 10,
        backlog_rows: Some(100_000),
        ..cluster.settings()
    })
}

/// `rows` written to `name`, opened first if it has to be.
async fn written(node: &Node, name: &TenantId, rows: Vec<Mutation>) -> Result<Receipt, NodeError> {
    let opened = timely("an open", node.tenant(name)).await?;
    timely("a write", opened.write(rows)).await
}

/// `name` created, with the collection notes are written to.
async fn created_with_notes(node: &Node, name: &TenantId) {
    node.create_tenant(name).await.unwrap();
    created_schema(node, name).await;
}

/// The collection notes are written to, made in `name`.
async fn created_schema(node: &Node, name: &TenantId) {
    written(node, name, vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
}

/// How the task that opened `name` ended: a panic of the open is its
/// caller's.
async fn opened_on_a_task(
    node: &Node,
    name: &TenantId,
) -> Result<Result<(), NodeError>, tokio::task::JoinError> {
    let (node, name) = (node.clone(), name.clone());
    let opening = tokio::spawn(async move { node.tenant(&name).await.map(drop) });
    timely("an open on a task", opening).await
}

fn holds_every_row(opened: &Tenant, rows: &[u64]) {
    let missing: Vec<u64> = opened.read(|state| {
        rows.iter()
            .copied()
            .filter(|n| state.get(&notes(), id(*n)).is_none())
            .collect()
    });
    assert!(missing.is_empty(), "acknowledged rows lost: {missing:?}");
}

/// A tenant whose every flush panics is not opened again for every write:
/// each open replays what it holds only to give it up. Another tenant is
/// served all along, and once the panics stop nothing acknowledged is lost.
#[tokio::test(start_paused = true)]
async fn a_tenant_whose_flush_panics_every_time_is_not_reopened_for_every_write() {
    let cluster = Cluster::new();
    let node = node_taking_a_backlog(&cluster);
    let (acme, zeta) = (tenant("acme"), tenant("zeta"));
    created_with_notes(&node, &acme).await;
    created_with_notes(&node, &zeta).await;
    let before = node.leases().acquired;
    *cluster.store.panicking_flushes.lock().unwrap() = Some("acme/");
    written(&node, &acme, ten_notes(100)).await.unwrap();
    let mut acknowledged: Vec<u64> = (100..110).collect();

    for n in 0..60 {
        let wrote = written(&node, &acme, vec![note(n, "owl", None)]).await;
        acknowledged.extend(wrote.is_ok().then_some(n));
        written(&node, &zeta, vec![note(n, "hen", None)])
            .await
            .expect("another tenant is served");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    assert!(node.tenants_given_up() > 0, "no flush panicked");
    let taken = node.leases().acquired - before;
    assert!(taken <= 6, "{taken} leases taken in a minute");
    *cluster.store.panicking_flushes.lock().unwrap() = None;
    tokio::time::sleep(Duration::from_secs(5 * 60 + 1)).await;
    let opened = timely("the last open", node.tenant(&acme)).await.unwrap();
    holds_every_row(&opened, &acknowledged);
}

/// Nor is a tenant whose every open panics.
#[tokio::test(start_paused = true)]
async fn a_tenant_whose_open_panics_every_time_is_not_opened_for_every_request() {
    let cluster = Cluster::new();
    let first = cluster.node();
    let (acme, zeta) = (tenant("acme"), tenant("zeta"));
    created_with_notes(&first, &acme).await;
    written(&first, &acme, ten_notes(0)).await.unwrap();
    timely("the first node's shutdown", first.shutdown()).await;
    let node = node_taking_a_backlog(&cluster);
    created_with_notes(&node, &zeta).await;
    let before = node.leases().acquired;
    *cluster.store.panicking_reads.lock().unwrap() = Some("acme/");

    for n in 0..60 {
        let ended = opened_on_a_task(&node, &acme).await;
        if n == 0 {
            assert!(
                ended.is_err_and(|ended| ended.is_panic()),
                "the open did not panic"
            );
        }
        written(&node, &zeta, vec![note(n, "hen", None)])
            .await
            .expect("another tenant is served");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    let taken = node.leases().acquired - before;
    assert!(taken <= 6, "{taken} leases taken in a minute");
    *cluster.store.panicking_reads.lock().unwrap() = None;
    tokio::time::sleep(Duration::from_secs(5 * 60 + 1)).await;
    let opened = timely("the last open", node.tenant(&acme)).await.unwrap();
    holds_every_row(&opened, &(0..10).collect::<Vec<_>>());
}

/// One flush that panicked keeps nothing waiting.
#[tokio::test(start_paused = true)]
async fn a_tenant_whose_flush_panicked_once_is_opened_again_at_once() {
    let cluster = Cluster::new();
    let node = node_taking_a_backlog(&cluster);
    let acme = tenant("acme");
    created_with_notes(&node, &acme).await;
    let held = timely("the open", node.tenant(&acme)).await.unwrap();
    cluster.store.fault(Some(("segment", Fault::Panics)));
    written(&node, &acme, ten_notes(0)).await.unwrap();
    until("the panic", || node.tenants_given_up() == 1).await;

    let asked = tokio::time::Instant::now();
    let opened = timely("the open after", node.tenant(&acme)).await.unwrap();

    assert!(!Arc::ptr_eq(&held, &opened), "the tenant was not given up");
    assert!(asked.elapsed() < Duration::from_secs(1), "made to wait");
    holds_every_row(&opened, &(0..10).collect::<Vec<_>>());
}

/// Nor does one open that panicked.
#[tokio::test(start_paused = true)]
async fn a_tenant_whose_open_panicked_once_is_opened_again_at_once() {
    let cluster = Cluster::new();
    let first = cluster.node();
    let acme = tenant("acme");
    created_with_notes(&first, &acme).await;
    written(&first, &acme, ten_notes(0)).await.unwrap();
    timely("the first node's shutdown", first.shutdown()).await;
    let node = node_taking_a_backlog(&cluster);
    *cluster.store.panicking_reads.lock().unwrap() = Some("acme/");
    let ended = opened_on_a_task(&node, &acme).await;
    assert!(
        ended.is_err_and(|ended| ended.is_panic()),
        "the open did not panic"
    );
    *cluster.store.panicking_reads.lock().unwrap() = None;

    let asked = tokio::time::Instant::now();
    let opened = timely("the open after", node.tenant(&acme)).await.unwrap();

    assert!(asked.elapsed() < Duration::from_secs(1), "made to wait");
    holds_every_row(&opened, &(0..10).collect::<Vec<_>>());
}

/// While a tenant waits to be opened again, its reads are still answered,
/// by a copy of it.
#[tokio::test(start_paused = true)]
async fn a_tenant_waiting_to_be_opened_again_is_still_read_from_a_copy() {
    let cluster = Cluster::new();
    let node = node_taking_a_backlog(&cluster);
    let acme = tenant("acme");
    created_with_notes(&node, &acme).await;
    *cluster.store.panicking_flushes.lock().unwrap() = Some("acme/");
    written(&node, &acme, ten_notes(0)).await.unwrap();
    until("the first panic", || node.tenants_given_up() == 1).await;
    let receipt = written(&node, &acme, ten_notes(10)).await.unwrap();
    until("the second panic", || node.tenants_given_up() == 2).await;
    let opening_a_copy = node.reader(&acme, Freshness::Eventual);
    let copy = timely("the first read", opening_a_copy)
        .await
        .expect("a copy answers");
    assert!(copy.follows(), "not answered by a copy");
    let before = node.leases().acquired;
    let refused = timely("the refused open", node.tenant(&acme)).await;
    assert!(
        refused.is_err(),
        "opened again at once after a second panic"
    );
    assert_eq!(node.leases().acquired, before, "a lease was taken");

    for fresh in [Freshness::Eventual, after(&receipt), Freshness::Strong] {
        let reader = timely("a read", node.reader(&acme, fresh))
            .await
            .expect("a copy answers");
        assert!(reader.follows(), "{fresh:?} was not answered by a copy");
        assert_eq!(reader.read(count), 20, "{fresh:?}");
    }
    assert_eq!(node.copies(), 1);
}

/// Open `name` on `node`, for the opening's task to end by panic.
async fn open_panics(node: &Node, name: &TenantId) {
    node.hold_openings(OpeningHeld::Dies);
    let ended = opened_on_a_task(node, name).await;
    node.hold_openings(OpeningHeld::Not);
    assert!(
        ended.is_err_and(|ended| ended.is_panic()),
        "no opening was begun to panic"
    );
}

/// What is left of the wait `name` is refused for.
async fn refused_for(node: &Node, name: &TenantId) -> Duration {
    match timely("a refused open", node.tenant(name)).await {
        Err(NodeError::WaitingToReopen { wait, .. }) => wait,
        other => panic!("not made to wait: {:?}", other.map(drop)),
    }
}

/// Have openings of `name` on `node` panic until it waits the longest any
/// tenant does.
async fn waiting_the_longest(node: &Node, name: &TenantId) {
    for before in [0, 0, 5, 10, 20, 40, 80, 160] {
        tokio::time::sleep(Duration::from_secs(before) + Duration::from_millis(10)).await;
        open_panics(node, name).await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_wait_doubles_with_each_panic_up_to_five_minutes() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let margin = Duration::from_millis(10);
    open_panics(&node, &acme).await;

    for wait in [5, 10, 20, 40, 80, 160, 300, 300].map(Duration::from_secs) {
        open_panics(&node, &acme).await;
        tokio::time::sleep(wait - margin).await;
        let left = refused_for(&node, &acme).await;
        assert!(left <= margin, "{left:?} left of a wait of {wait:?}");
        tokio::time::sleep(margin * 2).await;
    }

    timely("the open after", node.tenant(&acme)).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_tenant_s_panics_are_forgotten_half_an_hour_after_the_last() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let (half_an_hour, second) = (Duration::from_secs(30 * 60), Duration::from_secs(1));
    open_panics(&node, &acme).await;
    open_panics(&node, &acme).await;

    tokio::time::sleep(half_an_hour - second).await;
    open_panics(&node, &acme).await;
    let left = refused_for(&node, &acme).await;
    assert!(
        left > Duration::from_secs(9),
        "{left:?}: not counted as a third"
    );

    tokio::time::sleep(half_an_hour + second).await;
    open_panics(&node, &acme).await;
    timely("the open after a first panic", node.tenant(&acme))
        .await
        .expect("counted as more than a first");
}

#[derive(Debug, Clone, Copy)]
enum RestoreBy {
    Point,
    Backup,
    Shipped,
}

#[tokio::test(start_paused = true)]
async fn each_kind_of_restore_is_made_while_a_tenant_waits_and_ends_its_wait() {
    for by in [RestoreBy::Point, RestoreBy::Backup, RestoreBy::Shipped] {
        let (cluster, first, backup) = shipping_cluster();
        let acme = tenant("acme");
        created_with_notes(&first, &acme).await;
        let receipt = written(&first, &acme, vec![note(1, "fox", None)])
            .await
            .unwrap();
        let kept = first.back_up(&acme).await.unwrap();
        shipped_through(&cluster, &first, &backup, &acme).await;
        timely("the first node's shutdown", first.shutdown()).await;
        let node = cluster.node_from(Settings {
            backups: Some(backup),
            backups_scheduled: false,
            restore_window: Duration::from_secs(24 * 60 * 60),
            ..cluster.settings()
        });
        waiting_the_longest(&node, &acme).await;
        refused_for(&node, &acme).await;

        let request = RequestId::generate();
        let restored = match by {
            RestoreBy::Point => {
                let point = Point::Position(receipt.position);
                node.restore(&acme, point, request).await.map(drop)
            }
            RestoreBy::Backup => node.restore_backup(&acme, kept.id, request).await.map(drop),
            RestoreBy::Shipped => node
                .restore_shipped(&acme, ShippedPoint::Latest, request)
                .await
                .map(drop),
        };

        restored.unwrap_or_else(|error| panic!("{by:?}: {error}"));
        // Opened again for the write: only a count cleared lets it be.
        timely("the open", node.tenant(&acme))
            .await
            .unwrap()
            .lose_hold();
        written(&node, &acme, vec![note(2, "hen", None)])
            .await
            .unwrap_or_else(|error| panic!("{by:?}: {error}"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_waiting_node_sends_a_write_on_to_the_node_that_took_the_tenant() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let settings = cluster.settings();
    let taker = settings.node.clone();
    let other = cluster.node_from(settings);
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    open_panics(&node, &acme).await;
    open_panics(&node, &acme).await;
    timely("the other node's open", other.tenant(&acme))
        .await
        .unwrap();

    let sent_on = timely("the open here", node.tenant(&acme)).await.map(drop);

    assert!(
        matches!(&sent_on, Err(NodeError::Elsewhere { holder, .. }) if *holder == taker),
        "{sent_on:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_open_that_fails_with_an_error_never_makes_a_tenant_wait() {
    let cluster = Cluster::new();
    let first = cluster.node();
    let acme = tenant("acme");
    created_with_notes(&first, &acme).await;
    written(&first, &acme, ten_notes(0)).await.unwrap();
    timely("the first node's shutdown", first.shutdown()).await;
    let node = cluster.node();
    cluster.store.unreadable.store(true, Ordering::SeqCst);

    for _ in 0..4 {
        let failed = timely("a failing open", node.tenant(&acme)).await.map(drop);
        assert!(
            matches!(&failed, Err(error) if !matches!(error, NodeError::WaitingToReopen { .. })),
            "{failed:?}"
        );
    }

    cluster.store.unreadable.store(false, Ordering::SeqCst);
    timely("the open after", node.tenant(&acme)).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_open_given_a_panic_as_an_error_counts_it_once() {
    let cluster = Cluster::new();
    let first = cluster.node();
    let acme = tenant("acme");
    created_with_notes(&first, &acme).await;
    written(&first, &acme, ten_notes(0)).await.unwrap();
    timely("the first node's shutdown", first.shutdown()).await;
    let node = cluster.node();
    cluster.store.reads_panicked.store(true, Ordering::SeqCst);

    // Counted twice an opening, the second would be refused.
    for _ in 0..2 {
        let failed = timely("a failing open", node.tenant(&acme)).await.map(drop);
        assert!(
            matches!(&failed, Err(NodeError::Storage(StorageError::Panicked(_)))),
            "{failed:?}"
        );
    }

    let left = refused_for(&node, &acme).await;
    assert!(left <= Duration::from_secs(5), "{left:?}");
    cluster.store.reads_panicked.store(false, Ordering::SeqCst);
    tokio::time::sleep(left + Duration::from_millis(10)).await;
    let opened = timely("the open after", node.tenant(&acme)).await.unwrap();
    holds_every_row(&opened, &(0..10).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn a_dropped_tenant_s_panics_are_forgotten() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    open_panics(&node, &acme).await;
    open_panics(&node, &acme).await;
    assert_eq!(node.tenants_waiting_to_reopen(), 1);

    assert!(node.drop_tenant(&acme).await.unwrap());

    assert_eq!(node.tenants_waiting_to_reopen(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_tenant_opening_or_open_is_never_refused_for_its_earlier_panics() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    waiting_the_longest(&node, &acme).await;
    refused_for(&node, &acme).await;

    // Only a restore begins an opening meanwhile, and one to a point there
    // is not leaves the tenant open and its count standing.
    node.hold_openings(OpeningHeld::Waiting);
    let restoring = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        let never = Point::At(Utc.with_ymd_and_hms(2200, 1, 1, 0, 0, 0).unwrap());
        async move { node.restore(&acme, never, RequestId::generate()).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    let asking = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move { node.tenant(&acme).await.map(drop) }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(!asking.is_finished(), "not left waiting for the opening");
    node.hold_openings(OpeningHeld::Not);

    let asked = timely("the request of an opening tenant", asking).await;
    asked.unwrap().unwrap();
    let restored = timely("the restore", restoring).await.unwrap();
    assert!(
        matches!(restored, Err(NodeError::NoRestorePoint(_))),
        "{restored:?}"
    );
    assert_eq!(node.tenants_waiting_to_reopen(), 1);
    timely("the request of an open tenant", node.tenant(&acme))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn restarting_shipping_waits_as_any_request_does() {
    let (cluster, _, backup) = shipping_cluster();
    let node = cluster.node_from(Settings {
        shipping: true,
        backups: Some(backup),
        backups_scheduled: false,
        ..cluster.settings()
    });
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    waiting_the_longest(&node, &acme).await;
    let before = node.leases().acquired;

    let restart = node.restart_shipping(&acme, RequestId::generate());
    let refused = timely("a restart of shipping", restart).await;

    assert!(
        matches!(refused, Err(NodeError::WaitingToReopen { .. })),
        "{refused:?}"
    );
    assert_eq!(node.leases().acquired, before, "a lease was taken");
}

#[tokio::test(start_paused = true)]
async fn a_tenant_whose_commits_keep_panicking_waits() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    created_with_notes(&node, &acme).await;

    for n in 0..2 {
        cluster.store.fault(Some(("log", Fault::Panics)));
        let failed = written(&node, &acme, vec![note(n, "owl", None)]).await;
        assert!(failed.is_err(), "{failed:?}");
    }

    refused_for(&node, &acme).await;
    assert_eq!(
        node.tenants_given_up(),
        0,
        "a commit's panic was counted as a task's"
    );
}

#[tokio::test(start_paused = true)]
async fn a_commit_the_store_fails_never_makes_a_tenant_wait() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    created_with_notes(&node, &acme).await;

    for n in 0..3 {
        cluster.store.fault(Some(("log", Fault::RefusedOnce)));
        let failed = written(&node, &acme, vec![note(n, "owl", None)]).await;
        assert!(failed.is_err(), "{failed:?}");
    }

    assert_eq!(node.tenants_waiting_to_reopen(), 0);
    written(&node, &acme, vec![note(3, "owl", None)])
        .await
        .expect("made to wait");
}

#[tokio::test(start_paused = true)]
async fn a_tenant_that_waits_is_told_so_though_its_holder_cannot_be_read() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_leasing(&cluster, coordinator.clone(), LEASE);
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    open_panics(&node, &acme).await;
    open_panics(&node, &acme).await;
    coordinator.holder_unread.store(true, Ordering::SeqCst);

    refused_for(&node, &acme).await;
}

#[test]
fn the_wait_is_told_in_whole_seconds_rounded_up() {
    for (wait, told) in [(4_999, "in 5s"), (5_000, "in 5s"), (1, "in 1s")] {
        let refused = NodeError::WaitingToReopen {
            tenant: tenant("acme"),
            wait: Duration::from_millis(wait),
        };
        let refused = refused.to_string();
        assert!(refused.ends_with(told), "{refused}");
    }
}

/// Write a note to `name` that panics as it is committed, once whoever asked
/// has gone, beside `held` writes already at a gate.
async fn commit_panics_unheard(cluster: &Cluster, node: &Node, name: &TenantId, held: usize) {
    cluster.store.fault(Some(("log", Fault::GatedPanics)));
    let writing = tokio::spawn({
        let (node, name) = (node.clone(), name.clone());
        async move { written(&node, &name, vec![note(100, "owl", None)]).await }
    });
    let gated = || cluster.store.gated.load(Ordering::SeqCst) == held + 1;
    until("the commit at its gate", gated).await;
    writing.abort();
    assert!(writing.await.unwrap_err().is_cancelled());
    cluster.store.log_gate.add_permits(1);
    tokio::time::sleep(Duration::from_millis(10)).await;
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_panics_off_the_async_threads_is_counted() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    created_with_notes(&node, &acme).await;

    for n in 0..2 {
        cluster
            .store
            .fault(Some(("log", Fault::PanickedOffThreads)));
        let failed = written(&node, &acme, vec![note(n, "owl", None)]).await;
        assert!(failed.is_err(), "{failed:?}");
    }

    refused_for(&node, &acme).await;
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_panics_once_its_caller_has_gone_is_counted_before_the_next_open() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    // A first panic, so that the commit's is the one that brings a wait.
    open_panics(&node, &acme).await;
    created_schema(&node, &acme).await;
    commit_panics_unheard(&cluster, &node, &acme, 0).await;

    // Told to the next caller, whose write finds the writer closed.
    let next = written(&node, &acme, vec![note(1, "owl", None)]).await;

    assert!(next.is_err(), "{next:?}");
    refused_for(&node, &acme).await;
}

#[tokio::test(start_paused = true)]
async fn a_commit_s_panic_and_a_task_s_in_one_opening_count_once() {
    let cluster = Cluster::new();
    let node = node_taking_a_backlog(&cluster);
    let acme = tenant("acme");
    created_with_notes(&node, &acme).await;
    cluster.store.fault(Some(("segment", Fault::GatedPanics)));
    written(&node, &acme, ten_notes(0)).await.unwrap();
    let flushing = || cluster.store.gated.load(Ordering::SeqCst) == 1;
    until("the flush at its gate", flushing).await;
    commit_panics_unheard(&cluster, &node, &acme, 1).await;

    cluster.store.gate.add_permits(1);
    until("the flush's panic", || node.tenants_given_up() == 1).await;

    // Counted twice, it would wait.
    assert_eq!(node.tenants_waiting_to_reopen(), 0);
    timely("the open after", node.tenant(&acme)).await.unwrap();
}

/// A flush that lands during a lapse asks for a round, and a round is no more
/// to be run on a hold that may be lost than a flush begun: it comes once
/// the hold is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_landing_in_a_lapse_has_its_round_after_it() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let lease = Duration::from_secs(3);
    let node = node_flushing(&cluster, coordinator.clone(), lease);
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let held = node.tenant(&acme).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.fault(Some(("vectors", Fault::Gated)));
    held.write(ten_with_vectors(0)).await.unwrap();
    let began = async {
        while cluster.store.vectors_written.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), began)
        .await
        .expect("the flush began");
    coordinator.failing.store(true, Ordering::SeqCst);
    until_lapsed(&held).await;
    let rounds = coordinator.history_forgotten.load(Ordering::SeqCst);
    cluster.store.fault(None);
    cluster.store.gate.add_permits(1);
    let flushed = async {
        while held.read(State::unflushed) > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), flushed)
        .await
        .expect("the flush landed");
    tokio::time::sleep(lease / 2).await;
    assert_eq!(
        coordinator.history_forgotten.load(Ordering::SeqCst),
        rounds,
        "a round ran through the lapse"
    );
    coordinator.failing.store(false, Ordering::SeqCst);
    let followed = async {
        while coordinator.history_forgotten.load(Ordering::SeqCst) == rounds {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), followed)
        .await
        .expect("no round followed the flush once the hold was back");
    assert_eq!(node.tenants_given_up(), 0, "nothing panicked");
}

/// What a round does beside its merges is under #174's rule as a round is:
/// nothing on a hold that may be lost. A clean falling due in a lapse waits
/// for the hold to come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_clean_beside_a_merge_runs_through_a_lapse() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let lease = Duration::from_secs(2);
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            lease,
            flush_rows: 10,
            clean_at_least_every: Duration::from_secs(1),
            ..cluster.settings()
        },
    );
    let builds = node.merge_builds().clone();
    builds.hold(Some(vellev_storage::Holding::UntilLetGo));
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let held = node.tenant(&acme).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let wrote = async {
        for flush in 0..4 {
            held.write(ten_notes(flush * 10)).await.unwrap();
            while held.read(State::unflushed) > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        while builds.held() != 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), wrote)
        .await
        .expect("the tenant's merge never came to build");
    coordinator.failing.store(true, Ordering::SeqCst);
    until_lapsed(&held).await;
    let listed = cluster.store.listings.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert_eq!(
        cluster.store.listings.load(Ordering::SeqCst),
        listed,
        "a clean ran through a lapse"
    );
    coordinator.failing.store(false, Ordering::SeqCst);
    let cleaned = async {
        while cluster.store.listings.load(Ordering::SeqCst) == listed {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), cleaned)
        .await
        .expect("no clean came once the hold was back");
    builds.hold(None);
}

/// A tenant with ten notes, a flush's worth on [`node_flushing`], and its
/// flush held part way, its vectors going up and its segment not yet.
async fn a_flush_held_part_way(cluster: &Cluster, node: &Node, tenant: &TenantId) -> Arc<Tenant> {
    node.create_tenant(tenant).await.unwrap();
    let held = node.tenant(tenant).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.fault(Some(("vectors", Fault::Gated)));
    held.write(ten_with_vectors(0)).await.unwrap();
    let began = async {
        while cluster.store.vectors_written.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), began)
        .await
        .expect("the flush began");
    held
}

/// The flush held by [`a_flush_held_part_way`] let go: nothing more of it
/// goes up, as the hold ended it.
async fn no_flush_goes_on(cluster: &Cluster) {
    cluster.store.fault(None);
    cluster.store.gate.add_permits(1);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        cluster.store.segments_written.load(Ordering::SeqCst),
        0,
        "a flush went on past the hold"
    );
}

/// M5-R4: dropping a tenant ends its flush, wherever it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_dropped_flushes_no_more() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    let acme = tenant("acme");
    let _held = a_flush_held_part_way(&cluster, &node, &acme).await;
    let dropped = tokio::time::timeout(Duration::from_secs(10), node.drop_tenant(&acme));
    assert!(dropped.await.expect("the drop never ended").unwrap());
    no_flush_goes_on(&cluster).await;
}

/// M5-R4: a hold lost ends its tenant's flush, wherever it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_whose_lease_was_lost_flushes_no_more() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = node_flushing(&cluster, coordinator, Duration::from_secs(1));
    let acme = tenant("acme");
    let held = a_flush_held_part_way(&cluster, &node, &acme).await;
    let other = cluster.node();
    let dropped = tokio::time::timeout(Duration::from_secs(10), other.drop_tenant(&acme));
    assert!(dropped.await.expect("the drop never ended").unwrap());
    let lost = async {
        while held.write(vec![note(99, "owl", None)]).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), lost)
        .await
        .expect("the hold was never lost");
    no_flush_goes_on(&cluster).await;
}

/// M5-R4: shutting down ends a flush under way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_shut_down_flushes_no_more() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    let acme = tenant("acme");
    let _held = a_flush_held_part_way(&cluster, &node, &acme).await;
    tokio::time::timeout(Duration::from_secs(10), node.shutdown())
        .await
        .expect("the shutdown never ended");
    no_flush_goes_on(&cluster).await;
}

/// M5-R4: a tenant is let go only with its building lock free, so no flush of
/// its is under way; but its flush task may come to one as it goes, a failed flush being tried
/// again behind the flush before letting go. Should that fail too, the rows
/// are left for the next opener, and the flush behind it, which holds no
/// tenant, must not go on: no flush runs after the hold is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_let_go_flushes_no_more() {
    let cluster = Cluster::new();
    let idle = Duration::from_millis(300);
    let backoff = Duration::from_secs(3);
    let node = cluster.node_from(Settings {
        flush_rows: 10,
        flush_backoff: backoff,
        tenant_idle: idle,
        ..cluster.settings()
    });
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let held = node.tenant(&acme).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.fault(Some(("vectors", Fault::Fails)));
    held.write(ten_with_vectors(0)).await.unwrap();
    let failed = async {
        while node.flushing().failed == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), failed)
        .await
        .expect("the flush failed");
    let retried_at = tokio::time::Instant::now() + backoff;
    let asked = cluster.store.vectors_written.lock().unwrap().len();
    cluster
        .store
        .fault(Some(("vectors", Fault::GatedFailsOnce)));
    drop(held);
    tokio::time::sleep(idle + Duration::from_millis(100)).await;
    let segments = cluster.store.segments_written.load(Ordering::SeqCst);
    let letting_go = async {
        while cluster.store.vectors_written.lock().unwrap().len() == asked {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Its flush task's next try comes, and waits behind this flush.
        tokio::time::sleep_until(retried_at + Duration::from_millis(300)).await;
        cluster.store.gate.add_permits(1);
    };
    let swept = async { tokio::join!(node.sweep_now(), letting_go) };
    tokio::time::timeout(Duration::from_secs(20), swept)
        .await
        .expect("the tenant was let go");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(node.resident(), 0, "not let go");
    assert_eq!(
        cluster.store.segments_written.load(Ordering::SeqCst),
        segments,
        "a flush went on past the hold"
    );
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(opened.read(count), 10, "its rows were lost");
}

/// A node on `coordinator` and the cluster's store, over its memory budget
/// from its first row, flushing only when asked, as `set` sets it up.
fn node_over_budget(
    cluster: &Cluster,
    coordinator: &Arc<Unrenewing>,
    set: impl FnOnce(&mut Settings),
) -> Node {
    let mut settings = Settings {
        memory: Some(1),
        flush_rows: 1_000_000,
        tenant_idle: Duration::from_secs(60 * 60),
        ..cluster.settings()
    };
    set(&mut settings);
    Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        settings,
    )
}

/// M7-R7: a restore holds its tenant as a request does, with whoever asked
/// gone and the restore held before it takes the building lock, so that
/// only the restore's own hold on the tenant keeps it. The sweeps that find
/// it so leave it be, and once the restore goes on it lands.
#[tokio::test(start_paused = true)]
async fn a_tenant_a_restore_holds_before_its_lock_is_not_let_go() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |_| {});
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let window = Some(Duration::from_secs(60 * 60));
    assert!(node.set_restore_window(&acme, window).await.unwrap());
    let held = node.tenant(&acme).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let kept = held.write(ten_notes(0)).await.unwrap();
    held.write(ten_notes(10)).await.unwrap();
    drop(held);
    coordinator.restores_wait.store(true, Ordering::SeqCst);
    let point = Point::Position(kept.position);
    let restoring = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move { node.restore(&acme, point, RequestId::generate()).await }
    });
    until("the restore at its first look", || {
        coordinator.restores_waiting.load(Ordering::SeqCst) > 0
    })
    .await;
    // Whoever asked stops waiting: the restore goes on, and only it holds
    // the tenant. Unused for longer than any tenant is kept regardless.
    restoring.abort();
    let _ = restoring.await;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    node.sweep_now().await;
    node.sweep_now().await;
    assert_eq!(node.census().holding.writers, 1, "let go mid-restore");
    assert_eq!(node.opens().writers, 1, "opened afresh mid-restore");
    coordinator.restore_gate.add_permits(1);
    until("the tenant never let go once the restore ended", || {
        coordinator.restores_waiting.load(Ordering::SeqCst) == 0
    })
    .await;
    for _ in 0..200 {
        node.sweep_now().await;
        if node.resident() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(node.resident(), 0, "never let go once the restore ended");
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(opened.read(count), 10, "the restore did not land");
}

/// A sweep is held up by no lease it gives up: sweeps run one at a time, so
/// one that never heard back would hold every let-go of the node. The
/// tenants let go by one sweep wait for their releases together, past the
/// limit on flushes at once, and the node goes on: their leases run out, and
/// until then each can be taken up again here, as a lease of the holder's own
/// always can.
#[tokio::test(start_paused = true)]
async fn a_release_that_hangs_holds_up_no_sweep() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |_| {});
    let names = ["acme", "globex", "initech"];
    for name in names {
        node.create_tenant(&tenant(name)).await.unwrap();
        let held = node.tenant(&tenant(name)).await.unwrap();
        held.write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        held.write(ten_notes(0)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    coordinator
        .lease_releases_hang
        .store(true, Ordering::SeqCst);
    let asked = tokio::time::Instant::now();
    let bound = RELEASE_WITHIN + Duration::from_secs(1);
    tokio::time::timeout(bound, node.sweep_now())
        .await
        .expect("the sweep was held by a release that hangs");
    assert!(asked.elapsed() >= RELEASE_WITHIN, "{:?}", asked.elapsed());
    assert_eq!(node.let_go().for_budget, 3, "{:?}", node.let_go());
    tokio::time::timeout(bound, node.sweep_now())
        .await
        .expect("the next sweep");
    coordinator
        .lease_releases_hang
        .store(false, Ordering::SeqCst);
    let opened = node.tenant(&tenant("acme")).await.unwrap();
    assert!(opened.held_until() > tokio::time::Instant::now());
}

/// Review A of #177, M3, and review B, M1: a sweep's releases share the
/// coordinator's pool with every live tenant's renewals and commits. Of a
/// hundred tenants let go with nothing to flush, on a coordinator whose
/// release hangs, at most [`RELEASES_AT_ONCE`] are released at once, and
/// all of them within one [`RELEASE_WITHIN`]: a release not begun by then is
/// not sent, and its lease runs out. Every tenant is let go.
#[tokio::test(start_paused = true)]
async fn a_sweep_s_releases_are_bounded_in_number_and_in_time() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |_| {});
    let tenants = 100;
    for n in 0..tenants {
        let name = tenant(&format!("idle-{n}"));
        node.create_tenant(&name).await.unwrap();
        let held = node.tenant(&name).await.unwrap();
        held.write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        held.write(ten_notes(0)).await.unwrap();
        // Nothing to flush as it is let go: straight to its release.
        held.flush().await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    coordinator
        .lease_releases_hang
        .store(true, Ordering::SeqCst);
    let bound = RELEASE_WITHIN + Duration::from_secs(1);
    tokio::time::timeout(bound, node.sweep_now())
        .await
        .expect("the sweep's releases outlasted their one bound");
    let most = coordinator
        .most_lease_releases_in_flight
        .load(Ordering::SeqCst);
    assert_eq!(most, RELEASES_AT_ONCE, "releases at once");
    assert_eq!(node.let_go().for_budget, tenants, "{:?}", node.let_go());
    assert_eq!(node.tenant_figures().len(), 0, "not let go");
}

/// Review of 79b8103, L3: shutdown gives its tenants' leases up as a sweep
/// does. Of twenty tenants held as a node shuts down, on a coordinator whose
/// release hangs, at most [`RELEASES_AT_ONCE`] are released at once, and all
/// within one [`RELEASE_WITHIN`], not one after another.
#[tokio::test(start_paused = true)]
async fn shutdown_s_releases_are_bounded_in_number_and_in_time() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |settings| {
        settings.memory = None;
    });
    for n in 0..20 {
        let name = tenant(&format!("held-{n}"));
        node.create_tenant(&name).await.unwrap();
        let held = node.tenant(&name).await.unwrap();
        held.write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        held.write(ten_notes(0)).await.unwrap();
    }
    coordinator
        .lease_releases_hang
        .store(true, Ordering::SeqCst);
    let bound = RELEASE_WITHIN + Duration::from_secs(1);
    tokio::time::timeout(bound, node.shutdown())
        .await
        .expect("shutdown's releases outlasted their one bound");
    let most = coordinator
        .most_lease_releases_in_flight
        .load(Ordering::SeqCst);
    assert_eq!(most, RELEASES_AT_ONCE, "releases at once");
}

/// `tenant` opening on `node`, on a task of its own, held at its lease's
/// acquire by `coordinator`'s gate, which holds every acquire from now on.
async fn acquire_gated(
    coordinator: &Unrenewing,
    node: &Node,
    tenant: TenantId,
) -> tokio::task::JoinHandle<Result<(), NodeError>> {
    coordinator.acquires_wait.store(true, Ordering::SeqCst);
    let opening = tokio::spawn({
        let node = node.clone();
        async move { node.tenant(&tenant).await.map(|_| ()) }
    });
    until("the opening at its acquire", || {
        coordinator.acquires_waiting.load(Ordering::SeqCst) > 0
    })
    .await;
    opening
}

/// Review of 31452e7, M1: a node that has shut down renews no lease. An
/// opening held in its reads of the store, its lease acquired, is not waited
/// for by shutdown, and once shutdown returns its lease is renewed no more: it
/// runs out at its TTL. Here it is held sizing what it has to replay.
#[tokio::test(start_paused = true)]
async fn a_stuck_opening_s_lease_is_renewed_no_more_once_shutdown_returns() {
    stuck_opening_s_lease(HeldIn::Sizing).await;
}

/// As above, held in `Writer::open`: sizing reads no segment file, and the
/// load does.
#[tokio::test(start_paused = true)]
async fn a_stuck_load_s_lease_is_renewed_no_more_once_shutdown_returns() {
    stuck_opening_s_lease(HeldIn::Load).await;
}

enum HeldIn {
    Sizing,
    Load,
}

async fn stuck_opening_s_lease(held_in: HeldIn) {
    let cluster = Cluster::new();
    let stuck = tenant("stuck");
    // For a load to read a segment, the tenant has to be flushed into one: a
    // shutdown flushes nothing.
    let first = match held_in {
        HeldIn::Sizing => cluster.node(),
        HeldIn::Load => cluster.node_with(1),
    };
    first.create_tenant(&stuck).await.unwrap();
    let held = first.tenant(&stuck).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    held.write(ten_notes(0)).await.unwrap();
    if let HeldIn::Load = held_in {
        until("the flush", || held.read(State::unflushed) == 0).await;
    }
    drop(held);
    first.shutdown().await;
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |settings| {
        settings.memory = None;
        // Whoever asked waits on: the opening is seen to go on by its caller.
        settings.open_answer_within = Duration::from_secs(24 * 60 * 60);
    });
    let opening = acquire_gated(&coordinator, &node, stuck).await;
    // Its reads take a day: it holds its lease.
    match held_in {
        HeldIn::Sizing => {
            *cluster.store.slow.lock().unwrap() = Some(Duration::from_secs(24 * 60 * 60));
        }
        HeldIn::Load => cluster.store.segments_stuck.store(true, Ordering::SeqCst),
    }
    coordinator.acquire_gate.add_permits(1);
    until("the opening's lease", || {
        coordinator.acquires_waiting.load(Ordering::SeqCst) == 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    if let HeldIn::Load = held_in {
        until("the load's read of a segment", || {
            cluster.store.segments_waited_for.load(Ordering::SeqCst) > 0
        })
        .await;
    }
    assert!(
        !given_up(&cluster, "stuck").await,
        "the opening holds no lease"
    );
    let loading = cluster.store.segments_waited_for.load(Ordering::SeqCst) > 0;
    assert_eq!(
        loading,
        matches!(held_in, HeldIn::Load),
        "where the opening is held"
    );
    let bound = RELEASE_WITHIN + Duration::from_secs(1);
    tokio::time::timeout(bound, node.shutdown())
        .await
        .expect("shutdown waited for the stuck opening");
    let renewed = coordinator.lease_renewals.load(Ordering::SeqCst);
    // The cluster's clock goes on with the node's, a second at a time.
    for _ in 0..(LEASE * 2).as_secs() {
        tokio::time::sleep(Duration::from_secs(1)).await;
        cluster.clock.advance(Duration::from_secs(1));
    }
    if opening.is_finished() {
        panic!("the opening ended: {:?}", opening.await);
    }
    assert_eq!(
        coordinator.lease_renewals.load(Ordering::SeqCst),
        renewed,
        "renewed after shutdown"
    );
    assert!(given_up(&cluster, "stuck").await, "its lease never ran out");
}

/// Wait until `holds`, at most 5 s, or fail saying `what` never came.
async fn until(what: &str, holds: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} never came"));
}

/// Review of b4ddefb, L1: a hold shutdown has lost is lost once. A merge
/// begun on a tenant's writer after shutdown, by a caller still holding the
/// tenant, its lease not yet given up, is not stopped, nor counted as
/// stopped by shutdown, when the tenant's renewal next wakes. Real time, on
/// a short lease, as a merge's build is held off the async threads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_begun_after_shutdown_is_not_stopped_again_by_renewal() {
    let lease = Duration::from_secs(3);
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |settings| {
        settings.memory = None;
        settings.lease = lease;
        settings.release_within = Duration::from_millis(100);
    });
    let name = tenant("merging");
    node.create_tenant(&name).await.unwrap();
    let held = node.tenant(&name).await.unwrap();
    let renewal = held.held_until() - lease + lease / 3;
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    // Its release unanswered: the lease is still the tenant's.
    coordinator
        .lease_releases_hang
        .store(true, Ordering::SeqCst);
    node.shutdown().await;
    let stopped = || node.merges().stopped.shutdown;
    assert_eq!(stopped(), 0, "{:?}", node.merges().stopped);
    let writer = held.writer().clone();
    for from in [10, 20, 30, 40] {
        writer.commit(ten_notes(from)).await.unwrap();
        writer.flush().await.unwrap();
    }
    // Held at the start of its build, where a stop finds it.
    let builds = node.merge_builds().clone();
    builds.hold(Some(vellev_storage::Holding::UntilStopped));
    let merging = tokio::spawn(async move { writer.merge().await });
    until("the merge after shutdown at its build", || {
        builds.held() > 0
    })
    .await;
    assert!(
        tokio::time::Instant::now() < renewal,
        "the merge came to build only after the renewal was due"
    );
    // Past the renewal, which asks for its lease in no time.
    tokio::time::sleep_until(renewal + lease / 6).await;
    let still_held = builds.held();
    builds.hold(None);
    assert_eq!(stopped(), 0, "{:?}", node.merges().stopped);
    assert_eq!(still_held, 1, "the merge after shutdown was stopped");
    let merged = tokio::time::timeout(Duration::from_secs(30), merging)
        .await
        .expect("the merge after shutdown never ended")
        .unwrap();
    assert!(matches!(merged, Ok(Some(_))), "{merged:?}");
}

/// Write `held` forty notes from `from`, ten at a time, and flush each ten.
async fn flushed_four(held: &Tenant, from: u64) {
    for at in (from..from + 40).step_by(10) {
        held.write(ten_notes(at)).await.unwrap();
        held.flush().await.unwrap();
    }
}

/// What [`lost_tenant_flushed_four`] makes.
struct LostTenant {
    cluster: Cluster,
    coordinator: Arc<Unrenewing>,
    node: Node,
    held: Arc<Tenant>,
    name: TenantId,
}

/// Tenant "lost", held on a node with a three-second lease whose renewals
/// its coordinator refuses once told to, and flushed four times.
async fn lost_tenant_flushed_four() -> LostTenant {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |settings| {
        settings.memory = None;
        settings.lease = Duration::from_secs(3);
    });
    let name = tenant("lost");
    node.create_tenant(&name).await.unwrap();
    let held = node.tenant(&name).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    flushed_four(&held, 10).await;
    LostTenant {
        cluster,
        coordinator,
        node,
        held,
        name,
    }
}

/// Wait until a write on `held` is refused: its hold is lost.
async fn until_lost(held: &Tenant) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while held.write(ten_notes(90)).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the refused renewal never lost the hold");
}

/// [`lost_tenant_flushed_four`], its hold lost as renewal is refused while
/// a request's compact is held at its merge's build: the merge is stopped,
/// and counted once as a lease lost. The stopped compact is refused as a
/// write is, and cleans nothing up. Merge builds are still held: the
/// caller lets them go.
async fn lost_with_its_merge_stopped() -> (Node, Arc<Tenant>, TenantId) {
    let LostTenant {
        cluster,
        coordinator,
        node,
        held,
        name,
    } = lost_tenant_flushed_four().await;
    // Held at the start of its build, where a stop finds it.
    let builds = node.merge_builds().clone();
    builds.hold(Some(vellev_storage::Holding::UntilStopped));
    let first = tokio::spawn({
        let held = held.clone();
        async move { held.compact(Duration::from_secs(60 * 60)).await }
    });
    until("the first merge at its build", || builds.held() > 0).await;
    let listed = cluster.store.listings.load(Ordering::SeqCst);
    coordinator.refusing.store(true, Ordering::SeqCst);
    until("the merge stopped by the refused renewal", || {
        node.merges().stopped == LEASE_LOST
    })
    .await;
    let answered = tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .expect("the stopped merge's request never ended")
        .unwrap();
    assert_eq!(
        cluster.store.listings.load(Ordering::SeqCst),
        listed,
        "the compact whose merge was stopped cleaned up"
    );
    assert!(
        matches!(answered, Err(NodeError::Storage(StorageError::Closed))),
        "the compact whose merge was stopped: {answered:?}"
    );
    (node, held, name)
}

/// Review of 038be00, M1: a hold is lost once, whoever finds it lost. Its
/// renewal refused, a node loses its hold on a tenant and stops a request's
/// merge, counted once. A merge begun after on the tenant's writer, by a
/// caller still holding the tenant, is neither stopped nor counted when the
/// tenant is next asked for and its hold is found lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_begun_once_a_hold_is_lost_is_not_stopped_as_it_is_found_lost() {
    let (node, held, name) = lost_with_its_merge_stopped().await;
    let builds = node.merge_builds().clone();
    let writer = held.writer().clone();
    let second = tokio::spawn(async move { writer.merge().await });
    until("the merge after the hold was lost at its build", || {
        builds.held() > 0
    })
    .await;
    assert_eq!(node.merges().stopped, LEASE_LOST);
    // The hold found lost as the tenant is asked for again.
    tokio::time::timeout(Duration::from_secs(5), node.tenant(&name))
        .await
        .expect("the tenant asked for again never opened")
        .expect("the tenant asked for again");
    let stopped = node.merges().stopped;
    let still_held = builds.held();
    builds.hold(None);
    assert_eq!(stopped, LEASE_LOST);
    assert_eq!(
        still_held, 1,
        "the merge after the hold was lost was stopped"
    );
    let merged = tokio::time::timeout(Duration::from_secs(30), second)
        .await
        .expect("the merge after the hold was lost never ended")
        .unwrap();
    // Not stopped, it went on to its commit, which the lease taken afresh
    // fenced.
    assert!(
        matches!(
            merged,
            Err(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
        ),
        "{merged:?}"
    );
}

/// Review of d8fb3ca, M1: once its hold is lost, a tenant does no more
/// work for a request that holds it still. A compact or a flush is refused
/// at once, as a write is, and the compact takes no turn among the node's
/// merge builds: nothing goes on building the tenant's data in memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_lost_refuses_a_request_s_compact_and_flush_as_a_write() {
    let (node, held, _) = lost_with_its_merge_stopped().await;
    let builds = node.merge_builds().clone();
    builds.hold(None);
    let turns = builds.turns_taken();
    let refused = |what: &str, outcome: Result<(), NodeError>| {
        assert!(
            matches!(outcome, Err(NodeError::Storage(StorageError::Closed))),
            "{what} on a lost hold: {outcome:?}"
        );
    };
    refused("a write", held.write(ten_notes(50)).await.map(drop));
    let compacted = tokio::time::timeout(
        Duration::from_secs(5),
        held.compact(Duration::from_secs(60 * 60)),
    )
    .await
    .expect("a compact on a lost hold never ended");
    assert_eq!(builds.turns_taken(), turns, "the compact took a merge turn");
    refused("a compact", compacted.map(drop));
    refused("a flush", held.flush().await.map(drop));
}

/// Review of 97abfe6, L1: a compact looks at the hold before each merge,
/// not only its first. The hold lost while its first merge waits to
/// commit, past where a stop ends it, the merge commits, and the next one,
/// with segments flushed meanwhile to merge, is refused: it takes no turn
/// among the node's merge builds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_lost_between_a_compact_s_merges_refuses_the_next() {
    let LostTenant {
        coordinator,
        node,
        held,
        ..
    } = lost_tenant_flushed_four().await;
    let gate = held.hold_merges_before_commit();
    let compacting = tokio::spawn({
        let held = held.clone();
        async move { held.compact(Duration::from_secs(60 * 60)).await }
    });
    tokio::time::timeout(Duration::from_secs(5), gate.reached.notified())
        .await
        .expect("the first merge never came to its commit");
    flushed_four(&held, 50).await;
    let builds = node.merge_builds().clone();
    let turns = builds.turns_taken();
    coordinator.refusing.store(true, Ordering::SeqCst);
    until_lost(&held).await;
    assert_eq!(node.merges().stopped, vellev_node::MergesStopped::default());
    held.writer().stop_holding_merges();
    gate.release.notify_one();
    let compacted = tokio::time::timeout(Duration::from_secs(30), compacting)
        .await
        .expect("the compact never ended")
        .unwrap();
    assert_eq!(builds.turns_taken(), turns, "the next merge took a turn");
    assert!(
        matches!(compacted, Err(NodeError::Storage(StorageError::Closed))),
        "{compacted:?}"
    );
}

/// Review of 93df871, L1, and DW-1083: a compact's clean looks at the hold
/// before each lot it deletes, not only before it cleans. With more files to
/// delete than one call does, the hold lost during the first lot, the clean
/// deletes no more once that lot is done, and the compact is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_lost_while_a_compact_cleans_ends_the_clean_after_its_lot() {
    let LostTenant {
        cluster,
        coordinator,
        held,
        name,
        ..
    } = lost_tenant_flushed_four().await;
    // Files no checkpoint names, older than the grace.
    let at_once = Writer::CLEANED_AT_ONCE;
    for n in 0..at_once + at_once / 2 {
        let key = format!("{name}/0/segment/{:020}-left-{n}.segment", 1);
        cluster
            .store
            .inner
            .put(&key, Bytes::from_static(b"left over"))
            .await
            .unwrap();
    }
    cluster.store.holding_a_delete.store(true, Ordering::SeqCst);
    let deleted = cluster.store.deletes.load(Ordering::SeqCst);
    let compacting = tokio::spawn({
        let held = held.clone();
        async move { held.compact(Duration::ZERO).await }
    });
    tokio::time::timeout(
        Duration::from_secs(5),
        cluster.store.delete_reached.notified(),
    )
    .await
    .expect("the compact never came to clean up");
    coordinator.refusing.store(true, Ordering::SeqCst);
    until_lost(&held).await;
    cluster.store.deletes_let_go.notify_one();
    let compacted = tokio::time::timeout(Duration::from_secs(30), compacting)
        .await
        .expect("the compact never ended")
        .unwrap();
    assert_eq!(
        cluster.store.deletes.load(Ordering::SeqCst) - deleted,
        Writer::CLEANED_IN_A_LOT,
        "the clean went on past its lot"
    );
    assert!(
        matches!(compacted, Err(NodeError::Storage(StorageError::Closed))),
        "{compacted:?}"
    );
}

/// Review of ab07a2e, L1: shutdown gives each tenant's lease up as its
/// opening resolves. One tenant still opening, its lease's acquire
/// unanswered, holds up no other tenant's release.
#[tokio::test(start_paused = true)]
async fn a_slow_opening_holds_up_no_other_release_at_shutdown() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |settings| {
        settings.memory = None;
    });
    let open = tenant("open");
    node.create_tenant(&open).await.unwrap();
    let held = node.tenant(&open).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    drop(held);
    let slow = tenant("slow");
    node.create_tenant(&slow).await.unwrap();
    let opening = acquire_gated(&coordinator, &node, slow).await;
    let shutting = tokio::spawn({
        let node = node.clone();
        async move { node.shutdown().await }
    });
    let released = tokio::time::timeout(RELEASE_WITHIN, async {
        while !given_up(&cluster, "open").await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(!opening.is_finished(), "the slow opening ended");
    coordinator.acquire_gate.add_permits(1);
    released.expect("a slow opening held up another tenant's release");
    tokio::time::timeout(RELEASE_WITHIN, shutting)
        .await
        .expect("shutdown outlasted its releases")
        .unwrap();
}

/// Review of ab07a2e, L1: shutdown waits for a tenant's opening only as
/// long as its releases go on. One whose lease's acquire is never answered
/// holds shutdown up no longer than [`RELEASE_WITHIN`].
#[tokio::test(start_paused = true)]
async fn an_opening_that_never_ends_holds_shutdown_up_no_longer_than_its_releases() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |settings| {
        settings.memory = None;
    });
    let stuck = tenant("stuck");
    node.create_tenant(&stuck).await.unwrap();
    let _opening = acquire_gated(&coordinator, &node, stuck).await;
    let bound = RELEASE_WITHIN + Duration::from_secs(1);
    tokio::time::timeout(bound, node.shutdown())
        .await
        .expect("an opening that never ended held shutdown up");
}

/// `name` made on `node` with ten notes with vectors, flushed if
/// `flushed`, and no longer used.
async fn written_to_let_go(node: &Node, name: &str, flushed: bool) {
    node.create_tenant(&tenant(name)).await.unwrap();
    let held = node.tenant(&tenant(name)).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    held.write(ten_with_vectors(0)).await.unwrap();
    if flushed {
        held.flush().await.unwrap();
    }
}

/// Whether another node can take `name`'s lease now: whether this one gave
/// it up, as the cluster's clock does not move for a lease to run out.
async fn given_up(cluster: &Cluster, name: &str) -> bool {
    let other = NodeId::generate("other");
    let acquired = cluster.coordinator.acquire(&key(name), &other, LEASE).await;
    matches!(acquired, Ok(Acquired::Lease { .. }))
}

/// Review of f800a51, M2: a tenant a sweep lets go with nothing to flush
/// gives its lease up at once, not once the slowest flush of its sweep
/// ends: another node waits on no lease nobody uses.
#[tokio::test(start_paused = true)]
async fn a_let_go_with_nothing_to_flush_is_released_while_another_flushes() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |_| {});
    written_to_let_go(&node, "idle", true).await;
    written_to_let_go(&node, "slow", false).await;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    cluster.store.fault(Some(("vectors", Fault::Gated)));
    let sweeping = node.sweep_now();
    tokio::pin!(sweeping);
    let released = async {
        while !given_up(&cluster, "idle").await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        () = &mut sweeping => panic!("the sweep ended with a flush held"),
        released = tokio::time::timeout(Duration::from_secs(10), released) => {
            released.expect("its lease was held while another tenant flushed");
        }
    }
    cluster.store.fault(None);
    cluster.store.gate.add_permits(1);
    let bound = LET_GO_FLUSH_WITHIN + RELEASE_WITHIN;
    tokio::time::timeout(bound, sweeping)
        .await
        .expect("the sweep outlasted its bound");
    let let_go = node.let_go();
    assert_eq!(
        (let_go.for_budget, let_go.flushes_skipped),
        (2, 0),
        "{let_go:?}"
    );
    assert!(
        given_up(&cluster, "slow").await,
        "the flushed tenant's lease"
    );
}

/// Review of f800a51, M2, as Desk asked: a flush that ends just short of
/// the flush deadline still has its release tried, and the release phase,
/// a release that hangs included, is over by the flush deadline and
/// [`RELEASE_WITHIN`] after it: the sweep stays within its 35 s.
#[tokio::test(start_paused = true)]
async fn a_release_after_a_flush_near_its_deadline_ends_within_the_sweep_s_bound() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |_| {});
    written_to_let_go(&node, "slow", false).await;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    cluster.store.fault(Some(("vectors", Fault::Gated)));
    coordinator
        .lease_releases_hang
        .store(true, Ordering::SeqCst);
    let asked = tokio::time::Instant::now();
    let sweeping = node.sweep_now();
    tokio::pin!(sweeping);
    let near = LET_GO_FLUSH_WITHIN - Duration::from_secs(1);
    tokio::select! {
        () = &mut sweeping => panic!("the sweep ended with its flush held"),
        () = tokio::time::sleep(near) => {}
    }
    cluster.store.fault(None);
    cluster.store.gate.add_permits(1);
    let bound = LET_GO_FLUSH_WITHIN + RELEASE_WITHIN;
    tokio::time::timeout_at(asked + bound, sweeping)
        .await
        .expect("the sweep outlasted its bound");
    let took = asked.elapsed();
    assert!(
        took >= near + RELEASE_WITHIN,
        "its release was not tried: {took:?}"
    );
    assert_eq!(node.let_go().flushes_skipped, 0, "{:?}", node.let_go());
}

/// M7-R5b: a let-go's flush cut in its commit closes its writer, which costs
/// nothing with the hold lost at once. The next opener finds every row,
/// whether the commit never landed, and it replays them, or landed unheard,
/// and it reads them from the head.
#[tokio::test(start_paused = true)]
async fn a_let_go_s_flush_cut_in_its_commit_costs_no_row() {
    for landed in [false, true] {
        let cluster = Cluster::new();
        let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
        let node = node_over_budget(&cluster, &coordinator, |settings| {
            // Longer than a commit is bounded to by the lease: only what a
            // sweep gives its flushes ends this one.
            settings.lease = Duration::from_secs(10 * 60);
        });
        let acme = tenant("acme");
        node.create_tenant(&acme).await.unwrap();
        let held = node.tenant(&acme).await.unwrap();
        held.write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        held.write(ten_notes(0)).await.unwrap();
        drop(held);
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        let unheard = match landed {
            true => &coordinator.hang_after_commit,
            false => &coordinator.unanswered_commits,
        };
        unheard.store(true, Ordering::SeqCst);
        let bound = LET_GO_FLUSH_WITHIN + Duration::from_secs(1);
        tokio::time::timeout(bound, node.sweep_now())
            .await
            .expect("the sweep was held past its bound by a commit unanswered");
        assert_eq!(node.let_go().flushes_skipped, 1, "landed: {landed}");
        assert_eq!(node.let_go().for_budget, 1, "landed: {landed}");
        unheard.store(false, Ordering::SeqCst);
        let opened = node.tenant(&acme).await.unwrap();
        assert_eq!(opened.read(count), 10, "rows lost, landed: {landed}");
        let replayed = opened.read(State::unflushed);
        assert_eq!(replayed, if landed { 0 } else { 10 }, "landed: {landed}");
    }
}

/// Review of f800a51, L1: a let-go of a tenant whose writer closed with its
/// hold intact is no superseded one: its rows replay unless the commit that
/// closed it landed, and its flush is counted as skipped. A write whose
/// caller went is committed all the same, and one never answered closes
/// the writer with no caller to lose the hold: it stays until the lease's
/// next renewal finds the writer closed.
#[tokio::test(start_paused = true)]
async fn a_let_go_of_a_tenant_whose_writer_closed_counts_a_skip() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_budget(&cluster, &coordinator, |_| {});
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let held = node.tenant(&acme).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    held.write(ten_notes(0)).await.unwrap();
    let writer = held.writer().clone();
    coordinator.unanswered_commits.store(true, Ordering::SeqCst);
    let gone = tokio::time::timeout(Duration::from_secs(1), held.write(ten_notes(10))).await;
    assert!(gone.is_err(), "the write was answered: {gone:?}");
    drop(held);
    tokio::time::timeout(Duration::from_secs(60), async {
        while !writer.is_closed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the writer never closed");
    coordinator
        .unanswered_commits
        .store(false, Ordering::SeqCst);
    drop(writer);
    node.sweep_now().await;
    let let_go = node.let_go();
    assert_eq!(
        (let_go.for_budget, let_go.flushes_skipped),
        (1, 1),
        "{let_go:?}"
    );
}

/// A flush under way keeps its tenant: it holds the building lock, which a
/// sweep takes before it takes out a tenant, and letting go of one mid-flush
/// would wait for it with no bound (node memory note, M7b).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_is_kept_while_its_flush_is_under_way() {
    let cluster = Cluster::new();
    let idle = Duration::from_millis(200);
    let node = cluster.node_from(Settings {
        flush_rows: 10,
        tenant_idle: idle,
        ..cluster.settings()
    });
    let acme = tenant("acme");
    drop(a_flush_held_part_way(&cluster, &node, &acme).await);
    tokio::time::sleep(idle + Duration::from_millis(100)).await;
    // The census is taken as a sweep begins: a second one finds what the
    // first let go. One let go mid-flush would wait for that flush, which
    // waits for this rule.
    let swept = async {
        node.sweep_now().await;
        node.sweep_now().await;
    };
    tokio::time::timeout(Duration::from_secs(5), swept)
        .await
        .expect("a sweep waited for a flush under way: let go mid-flush");
    assert_eq!(node.census().holding.writers, 1, "let go mid-flush");
    cluster.store.fault(None);
    cluster.store.gate.add_permits(1);
    // Bounded with the rest, as a sweep may wait for a flush.
    let let_go = async {
        while node.resident() > 0 {
            node.sweep_now().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), let_go)
        .await
        .expect("the tenant was never let go once its flush ended");
    assert_eq!(cluster.store.segments_written.load(Ordering::SeqCst), 1);
}

/// L5: a flush that failed leaves its backoff set, and maintenance, which
/// tries again as soon as that lets it, waits for it. With too few rows for
/// it to flush, as after a flush a request asked for, it never tries: its
/// wait would be over for good from its next round on, and round would
/// follow round with nothing between them.
#[test]
fn a_flush_failed_with_too_few_rows_to_try_again_keeps_nothing_busy() {
    ends_unless_something_spins(|| async {
        let cluster = Cluster::new();
        let coordinator = Arc::new(Unrenewing::slow(
            cluster.coordinator.clone(),
            Duration::ZERO,
        ));
        let node = node_flushing(&cluster, coordinator.clone(), LEASE);
        let acme = tenant("acme");
        node.create_tenant(&acme).await.unwrap();
        let held = node.tenant(&acme).await.unwrap();
        held.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
            .await
            .unwrap();
        cluster.store.fault(Some(("segment", Fault::Fails)));
        assert!(held.flush().await.is_err());
        cluster.store.fault(None);
        // Rounds a minute apart, as the node's settings have them.
        tokio::time::sleep(Duration::from_secs(5 * 60 + 1)).await;
        let rounds = coordinator.history_forgotten.load(Ordering::SeqCst);
        assert!(rounds <= 6, "{rounds} rounds in five minutes");
    });
}

#[tokio::test(start_paused = true)]
async fn a_tenant_is_held_while_its_node_lives_and_passes_to_another_when_it_dies() {
    let cluster = Cluster::new();
    let lease = Duration::from_millis(300);
    let node_with_lease = || {
        let settings = Settings {
            lease,
            ..Settings::new(NodeId::generate("node"))
        };
        Node::new(
            cluster.coordinator.clone(),
            cluster.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    };
    let (first, second) = (node_with_lease(), node_with_lease());
    first.create_tenant(&tenant("acme")).await.unwrap();
    let acme = first.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    for n in 0..5 {
        acme.write(vec![note(n, "fox", None)]).await.unwrap();
        cluster.clock.advance(lease * 2 / 3);
        tokio::time::sleep(lease / 2).await;
        assert!(
            matches!(
                second.tenant(&tenant("acme")).await,
                Err(NodeError::Elsewhere { .. })
            ),
            "renewed, so still held after {n} rounds"
        );
    }

    drop(acme);
    drop(first);
    cluster.clock.advance(lease * 2);
    let taken = second.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(taken.read(count), 5, "every acknowledged write is there");
    taken.write(vec![note(9, "hen", None)]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_node_notices_that_another_took_its_tenant() {
    let cluster = Cluster::new();
    let lease = Duration::from_millis(1_500);
    let node_with_lease = || {
        let settings = Settings {
            lease,
            ..Settings::new(NodeId::generate("node"))
        };
        Node::new(
            cluster.coordinator.clone(),
            cluster.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    };
    let (first, second) = (node_with_lease(), node_with_lease());
    first.create_tenant(&tenant("acme")).await.unwrap();
    let held = first.tenant(&tenant("acme")).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    cluster.clock.advance(lease * 2);
    let taken = second.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(taken.read(count), 1);

    let started = tokio::time::Instant::now();
    let mut noticed = None;
    for _ in 0..40 {
        if matches!(
            first.tenant(&tenant("acme")).await,
            Err(NodeError::Elsewhere { .. })
        ) {
            noticed = Some(started.elapsed());
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let noticed = noticed.expect("the first node still hands out the tenant it lost");
    assert!(
        noticed < lease * 2 / 3,
        "noticed at the next renewal, not when the hold ran out: {noticed:?}"
    );
    assert!(held.write(vec![note(2, "hen", None)]).await.is_err());
}

/// A coordinator whose renewals can be made to fail as a backend would,
/// and whose commits can be made never to be answered, as over a
/// connection that stopped answering without closing.
#[derive(Debug)]
struct Unrenewing {
    inner: Arc<MemoryCoordinator>,
    /// How many times what is committed was asked for.
    askings: AtomicUsize,
    /// What is committed is never answered.
    unread: AtomicBool,
    /// While true, releases of leases wait.
    lease_releases_held: tokio::sync::watch::Sender<bool>,
    failing: AtomicBool,
    /// Renewals of leases are refused, as a lease another node took is.
    refusing: AtomicBool,
    /// How long each renewal takes to be answered.
    slowly: Duration,
    unanswered_commits: AtomicBool,
    /// Commits land and then are never answered.
    hang_after_commit: AtomicBool,
    /// Told when a commit that is never answered has landed.
    landed: tokio::sync::Notify,
    /// Forgetting what is kept of a removed tenant fails.
    failing_forgets: AtomicBool,
    /// Asking who holds a tenant fails.
    holder_unread: AtomicBool,
    /// How many times forgetting it was asked for.
    forgets: AtomicUsize,
    /// How many times forgetting a tenant's old commits was asked for: once
    /// a round of its maintenance.
    history_forgotten: AtomicUsize,
    /// How many commits land with their answers lost.
    lose_answers: AtomicUsize,
    /// How many renewals of leases were asked for.
    lease_renewals: AtomicUsize,
    /// Commits that make a restore are refused, as by a lease since taken.
    refused_restores: AtomicBool,
    /// Whether the next claim on a backup is taken but its answer lost.
    losing_claim: AtomicBool,
    /// How long each claim on a backup takes to be answered once taken.
    claims_slowly: Duration,
    /// Told each time a claim on a backup is taken, before it is answered.
    claimed: tokio::sync::Notify,
    /// Whether renewals of claims on backups are answered as taken over.
    disowning: AtomicBool,
    /// How many claims on backups were renewed.
    renewals: AtomicUsize,
    /// Whether the tenant whose keys are next asked for, as a backup does
    /// before it copies, is first removed.
    removing: AtomicBool,
    /// Whether a tenant removed so is purged and made again.
    made_again: bool,
    /// The format announcing answers the cluster writes, if not the one it
    /// does, as when another node raised it just before.
    announced_format: Option<u16>,
    /// How many more renewals of claims on backups are answered; the rest
    /// go unanswered.
    renewals_answered: AtomicUsize,
    /// How many renewals of claims on backups are next to fail as a
    /// backend would.
    renewals_failing: AtomicUsize,
    /// Whether renewals of claims on backups are refused outright.
    renewals_refused: AtomicBool,
    /// How many renewals of a claim are answered before the rest are
    /// refused, if any are to be.
    renewals_refused_after: std::sync::Mutex<Option<usize>>,
    /// Once so many renewals have been asked for, each after finds the
    /// claim on a backup another's.
    disowned_after: std::sync::Mutex<Option<usize>>,
    /// Whether, once a claim has been found another's, asking which tenant
    /// of a name there is fails.
    unknown_once_disowned: AtomicBool,
    /// Whether each renewal and release of a claim on a backup first looks
    /// for the claim having lapsed meanwhile, by taking it with an id of
    /// no one's.
    watching: AtomicBool,
    /// Whether a claim on a backup was found lapsed while still in use.
    lapsed: AtomicBool,
    /// Whether the next commit makes renewals answer as if the claim on
    /// its tenant's backups were taken over, and takes `commits_slowly`.
    disowning_on_commit: AtomicBool,
    commits_slowly: Duration,
    /// What happens once, just after an adoption is next noted for a
    /// tenant, as a restore asked to adopt has it be before its commit.
    adoption_noted: Hook,
    /// Whether two adoptions of one tenant are raced: then how many were
    /// noted is counted, a signal is given once a second is, and a commit
    /// by the lease that noted it waits, as over a slow link, until an
    /// adoption is next given up, which is signalled too.
    adoptions_raced: AtomicBool,
    adoptions_noted: AtomicUsize,
    second_adoption_noted: tokio::sync::Notify,
    commit_waits_for_giving_up: std::sync::Mutex<Option<vellev_storage::coordinator::Generation>>,
    adoption_given_up: tokio::sync::Notify,
    /// How many claims to purge were let go.
    purge_releases: AtomicUsize,
    /// Whether every claim on a backup is taken and the answer saying so
    /// lost, however often it is asked for.
    claims_unheard: AtomicBool,
    /// Reading how long tenants have gone without a backup fails.
    failing_ages: AtomicBool,
    /// Whether letting a claim go, on a backup or to purge, waits, once it
    /// is asked for, which is signalled, until it is let through.
    releases_wait: AtomicBool,
    release_asked: tokio::sync::Notify,
    release_let_through: tokio::sync::Notify,
    /// How long each renewal of a claim on a backup or a purge that is
    /// answered takes to be.
    claim_renewals_slowly: Duration,
    /// Whether giving a lease up early goes unanswered.
    lease_releases_hang: AtomicBool,
    /// How many lease releases are being answered now, and the most that
    /// ever were at once.
    lease_releases_in_flight: AtomicUsize,
    most_lease_releases_in_flight: AtomicUsize,
    /// Whether commits fail as a backend would, none of them landing.
    commits_failing: AtomicBool,
    /// Whether the next look at what is committed waits for a permit from
    /// [`Self::committed_gate`], and then finds nothing.
    committed_vanishes: AtomicBool,
    /// How many looks have come to wait so.
    committed_waiting: AtomicUsize,
    committed_gate: tokio::sync::Semaphore,
    /// What happens once, just after a claim on a backup is next taken.
    backup_claimed: Hook,
    /// How many claims on backups were asked for.
    claims: AtomicUsize,
    /// Whether a lease's acquire waits for a permit from
    /// [`Self::acquire_gate`].
    acquires_wait: AtomicBool,
    /// How many acquires wait for a permit now.
    acquires_waiting: AtomicUsize,
    /// Permits for acquires to go on, none to begin with.
    acquire_gate: tokio::sync::Semaphore,
    /// Whether a lease's acquire panics, once it is let through the gate if
    /// it waits there.
    acquires_panic: AtomicBool,
    /// Whether asking what a request's restore came to waits for a permit
    /// from [`Self::restore_gate`]: a restore held before it takes any lock.
    restores_wait: AtomicBool,
    /// How many such asks wait now.
    restores_waiting: AtomicUsize,
    restore_gate: tokio::sync::Semaphore,
}

/// A call counted in flight until it ends, however it ends.
struct InFlight<'a>(&'a AtomicUsize);

impl<'a> InFlight<'a> {
    /// Counted in `now`, with the most at once kept in `most`.
    fn counted(now: &'a AtomicUsize, most: &AtomicUsize) -> Self {
        let at_once = now.fetch_add(1, Ordering::SeqCst) + 1;
        most.fetch_max(at_once, Ordering::SeqCst);
        Self(now)
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Unrenewing {
    /// One whose renewals each take `slowly` to be answered.
    fn slow(inner: Arc<MemoryCoordinator>, slowly: Duration) -> Self {
        Self {
            slowly,
            ..Self::new(inner)
        }
    }

    fn new(inner: Arc<MemoryCoordinator>) -> Self {
        Self {
            inner,
            askings: AtomicUsize::new(0),
            unread: AtomicBool::new(false),
            lease_releases_held: Default::default(),
            failing: AtomicBool::new(false),
            refusing: AtomicBool::new(false),
            history_forgotten: AtomicUsize::new(0),
            slowly: Duration::ZERO,
            losing_claim: AtomicBool::new(false),
            claims_slowly: Duration::ZERO,
            claimed: tokio::sync::Notify::new(),
            disowning: AtomicBool::new(false),
            renewals: AtomicUsize::new(0),
            removing: AtomicBool::new(false),
            made_again: false,
            announced_format: None,
            renewals_answered: AtomicUsize::new(usize::MAX),
            renewals_failing: AtomicUsize::new(0),
            renewals_refused: AtomicBool::new(false),
            renewals_refused_after: std::sync::Mutex::new(None),
            disowned_after: std::sync::Mutex::new(None),
            unknown_once_disowned: AtomicBool::new(false),
            watching: AtomicBool::new(false),
            lapsed: AtomicBool::new(false),
            disowning_on_commit: AtomicBool::new(false),
            commits_slowly: Duration::ZERO,
            adoption_noted: Hook::default(),
            adoptions_raced: AtomicBool::new(false),
            adoptions_noted: AtomicUsize::new(0),
            second_adoption_noted: tokio::sync::Notify::new(),
            commit_waits_for_giving_up: std::sync::Mutex::new(None),
            adoption_given_up: tokio::sync::Notify::new(),
            purge_releases: AtomicUsize::new(0),
            claims_unheard: AtomicBool::new(false),
            failing_ages: AtomicBool::new(false),
            releases_wait: AtomicBool::new(false),
            release_asked: tokio::sync::Notify::new(),
            release_let_through: tokio::sync::Notify::new(),
            claim_renewals_slowly: Duration::ZERO,
            lease_releases_hang: AtomicBool::new(false),
            lease_releases_in_flight: AtomicUsize::new(0),
            most_lease_releases_in_flight: AtomicUsize::new(0),
            commits_failing: AtomicBool::new(false),
            committed_vanishes: AtomicBool::new(false),
            committed_waiting: AtomicUsize::new(0),
            committed_gate: tokio::sync::Semaphore::new(0),
            backup_claimed: Hook::default(),
            claims: AtomicUsize::new(0),
            acquires_wait: AtomicBool::new(false),
            acquires_waiting: AtomicUsize::new(0),
            acquire_gate: tokio::sync::Semaphore::new(0),
            acquires_panic: AtomicBool::new(false),
            restores_wait: AtomicBool::new(false),
            restores_waiting: AtomicUsize::new(0),
            restore_gate: tokio::sync::Semaphore::new(0),
            unanswered_commits: AtomicBool::new(false),
            hang_after_commit: AtomicBool::new(false),
            landed: tokio::sync::Notify::new(),
            failing_forgets: AtomicBool::new(false),
            holder_unread: AtomicBool::new(false),
            forgets: AtomicUsize::new(0),
            lose_answers: AtomicUsize::new(0),
            refused_restores: AtomicBool::new(false),
            lease_renewals: AtomicUsize::new(0),
        }
    }

    /// What a renewal of a claim on a backup or a purge meets before it
    /// reaches the coordinator: failing, going unanswered, being refused or
    /// taking its time, as the knobs say.
    async fn renewal_let_through(&self) -> Result<(), CoordinatorError> {
        self.renewals.fetch_add(1, Ordering::SeqCst);
        let failing = self
            .renewals_failing
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        if failing.is_ok() {
            return Err(CoordinatorError::Backend("connection reset".into()));
        }
        let answered = self
            .renewals_answered
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        if answered.is_err() {
            tokio::time::sleep(Duration::from_secs(60 * 60)).await;
        }
        let asked = self.renewals.load(Ordering::SeqCst);
        let refused = self.renewals_refused.load(Ordering::SeqCst)
            || (*self.renewals_refused_after.lock().unwrap()).is_some_and(|after| asked > after);
        if refused {
            return Err(CoordinatorError::InvalidArgument("refused".into()));
        }
        tokio::time::sleep(self.claim_renewals_slowly).await;
        Ok(())
    }

    /// Note whether the claim on backing `tenant` up lapsed, if watching.
    async fn watch_lapse(&self, tenant: &TenantId) -> Result<(), CoordinatorError> {
        if !self.watching.load(Ordering::SeqCst) {
            return Ok(());
        }
        let probe = uuid::Uuid::new_v4();
        if self.inner.claim_backup(tenant, probe, None, LEASE).await? {
            self.lapsed.store(true, Ordering::SeqCst);
            self.inner.release_backup(tenant, probe, false).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Coordinator for Unrenewing {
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
        if self.acquires_wait.load(Ordering::SeqCst) {
            self.acquires_waiting.fetch_add(1, Ordering::SeqCst);
            let permit = self.acquire_gate.acquire().await.expect("acquire gate");
            permit.forget();
            self.acquires_waiting.fetch_sub(1, Ordering::SeqCst);
        }
        if self.acquires_panic.load(Ordering::SeqCst) {
            panic!("the coordinator's acquire panicked");
        }
        self.inner.acquire(key, holder, ttl).await
    }
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<Lease, CoordinatorError> {
        self.lease_renewals.fetch_add(1, Ordering::SeqCst);
        if self.failing.load(Ordering::SeqCst) {
            return Err(CoordinatorError::Backend("connection reset".into()));
        }
        if self.refusing.load(Ordering::SeqCst) {
            let taken = vellev_storage::coordinator::Generation(lease.generation.0 + 1);
            return Err(lease.fenced_by(taken));
        }
        tokio::time::sleep(self.slowly).await;
        self.inner.renew(lease, ttl).await
    }
    async fn release(&self, lease: &Lease) -> Result<(), CoordinatorError> {
        let _in_flight = InFlight::counted(
            &self.lease_releases_in_flight,
            &self.most_lease_releases_in_flight,
        );
        if self.lease_releases_hang.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let mut held = self.lease_releases_held.subscribe();
        held.wait_for(|held| !held).await.expect("its own sender");
        self.inner.release(lease).await
    }
    async fn commit(&self, lease: &Lease, commit: Commit) -> Result<Committed, CoordinatorError> {
        let waits = *self.commit_waits_for_giving_up.lock().unwrap() == Some(lease.generation);
        if waits {
            let given_up = self.adoption_given_up.notified();
            tokio::time::timeout(Duration::from_secs(60), given_up)
                .await
                .expect("an adoption is given up");
        }
        if self.disowning_on_commit.swap(false, Ordering::SeqCst) {
            self.disowning.store(true, Ordering::SeqCst);
            tokio::time::sleep(self.commits_slowly).await;
        }
        if self.commits_failing.load(Ordering::SeqCst) {
            return Err(CoordinatorError::Backend("connection reset".into()));
        }
        if self.unanswered_commits.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if commit.restore.is_some() && self.refused_restores.load(Ordering::SeqCst) {
            return Err(CoordinatorError::Fenced {
                key: lease.key.clone(),
                held: lease.generation,
                current: lease.generation,
            });
        }
        let committed = self.inner.commit(lease, commit).await?;
        if self.hang_after_commit.load(Ordering::SeqCst) {
            self.landed.notify_one();
            std::future::pending::<()>().await;
        }
        let lost = self
            .lose_answers
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        match lost {
            true => Err(CoordinatorError::Backend("connection reset".into())),
            false => Ok(committed),
        }
    }
    async fn holder(&self, key: &PartitionKey) -> Result<Option<NodeId>, CoordinatorError> {
        if self.holder_unread.load(Ordering::SeqCst) {
            return Err(CoordinatorError::Backend("connection reset".into()));
        }
        self.inner.holder(key).await
    }
    async fn committed(&self, key: &PartitionKey) -> Result<Option<Committed>, CoordinatorError> {
        self.askings.fetch_add(1, Ordering::SeqCst);
        if self.unread.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.committed_vanishes.swap(false, Ordering::SeqCst) {
            self.committed_waiting.fetch_add(1, Ordering::SeqCst);
            let permit = self.committed_gate.acquire().await;
            permit.expect("committed gate").forget();
            return Ok(None);
        }
        self.inner.committed(key).await
    }
    async fn committed_held(
        &self,
        key: &PartitionKey,
    ) -> Result<Option<(Committed, Option<NodeId>)>, CoordinatorError> {
        self.inner.committed_held(key).await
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
        self.inner.clean_below(lease, base, position).await
    }
    async fn shipping(
        &self,
        key: &PartitionKey,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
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
        self.inner.raise_ship_cap(key, incarnation, base, cap).await
    }
    async fn note_shipped(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        base: vellev_storage::coordinator::LogPosition,
        position: vellev_storage::coordinator::LogPosition,
    ) -> Result<vellev_storage::coordinator::Shipping, CoordinatorError> {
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
        self.inner
            .commits_after(key, incarnation, after, limit)
            .await
    }
    async fn commits_to_ship(
        &self,
        key: &PartitionKey,
        incarnation: vellev_storage::coordinator::Incarnation,
        base: vellev_storage::coordinator::LogPosition,
        seen: Option<vellev_storage::coordinator::LogPosition>,
        limit: usize,
    ) -> Result<Vec<vellev_storage::coordinator::RestorePoint>, CoordinatorError> {
        self.inner
            .commits_to_ship(key, incarnation, base, seen, limit)
            .await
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
        let format = self.inner.announce(node, versions).await?;
        Ok(self.announced_format.unwrap_or(format))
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
        if self.removing.swap(false, Ordering::SeqCst) {
            let key = PartitionKey {
                tenant: tenant.clone(),
                partition: Partition::DEFAULT,
            };
            self.inner.remove(&key).await?;
            if self.made_again {
                let purge = self
                    .inner
                    .claim_purge(tenant, Duration::ZERO, LEASE)
                    .await?;
                let purge = purge.expect("the tenant removed is to be purged");
                self.inner.purged(tenant, purge.id, REMEMBERED).await?;
                self.inner.register(&key).await?;
            }
        }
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
        self.history_forgotten.fetch_add(1, Ordering::SeqCst);
        self.inner.forget_history(key, window).await
    }

    async fn restored(
        &self,
        key: &PartitionKey,
        request: RequestId,
    ) -> Result<Option<Restored>, CoordinatorError> {
        if self.restores_wait.load(Ordering::SeqCst) {
            self.restores_waiting.fetch_add(1, Ordering::SeqCst);
            let permit = self.restore_gate.acquire().await.expect("restore gate");
            permit.forget();
            self.restores_waiting.fetch_sub(1, Ordering::SeqCst);
        }
        self.inner.restored(key, request).await
    }

    async fn forget_removed(
        &self,
        key: &PartitionKey,
        after: Option<Forgotten>,
        limit: usize,
    ) -> Result<Option<Forgotten>, CoordinatorError> {
        self.forgets.fetch_add(1, Ordering::SeqCst);
        if self.failing_forgets.load(Ordering::SeqCst) {
            return Err(CoordinatorError::Backend("connection reset".into()));
        }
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
        if self.failing_ages.load(Ordering::SeqCst) {
            return Err(CoordinatorError::Backend("connection reset".into()));
        }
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
        let after = *self.disowned_after.lock().unwrap();
        let disowned = after.is_some_and(|after| self.renewals.load(Ordering::SeqCst) > after);
        if disowned && self.unknown_once_disowned.load(Ordering::SeqCst) {
            return Err(CoordinatorError::Backend("connection reset".into()));
        }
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
        let noted = self.inner.adopt_on_commit(lease, adoption).await?;
        let raced = noted && self.adoptions_raced.load(Ordering::SeqCst);
        if raced && self.adoptions_noted.fetch_add(1, Ordering::SeqCst) == 1 {
            *self.commit_waits_for_giving_up.lock().unwrap() = Some(lease.generation);
            self.second_adoption_noted.notify_one();
        }
        self.adoption_noted.run().await;
        Ok(noted)
    }

    async fn adopt_no_more(&self, lease: &Lease) -> Result<(), CoordinatorError> {
        let given_up = self.inner.adopt_no_more(lease).await;
        self.adoption_given_up.notify_one();
        given_up
    }

    async fn claim_purge(
        &self,
        tenant: &TenantId,
        due: Duration,
        hold: Duration,
    ) -> Result<Option<vellev_storage::coordinator::PurgeClaim>, CoordinatorError> {
        let claimed = self.inner.claim_purge(tenant, due, hold).await?;
        tokio::time::sleep(self.claims_slowly).await;
        Ok(claimed)
    }

    async fn renew_purge(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
        hold: Duration,
    ) -> Result<bool, CoordinatorError> {
        self.renewal_let_through().await?;
        self.inner.renew_purge(tenant, claim, hold).await
    }

    async fn release_purge(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
    ) -> Result<(), CoordinatorError> {
        if self.releases_wait.load(Ordering::SeqCst) {
            self.release_asked.notify_one();
            self.release_let_through.notified().await;
        }
        self.purge_releases.fetch_add(1, Ordering::SeqCst);
        self.inner.release_purge(tenant, claim).await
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

    async fn reopen_purge(&self, tenant: &TenantId) -> Result<bool, CoordinatorError> {
        self.inner.reopen_purge(tenant).await
    }

    async fn claim_backup(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
        due: Option<Duration>,
        hold: Duration,
    ) -> Result<bool, CoordinatorError> {
        self.claims.fetch_add(1, Ordering::SeqCst);
        let taken = self.inner.claim_backup(tenant, claim, due, hold).await?;
        if taken {
            self.backup_claimed.run().await;
        }
        self.claimed.notify_one();
        tokio::time::sleep(self.claims_slowly).await;
        let unheard = self.claims_unheard.load(Ordering::SeqCst);
        if self.losing_claim.swap(false, Ordering::SeqCst) || unheard {
            return Err(CoordinatorError::Backend("connection reset".into()));
        }
        Ok(taken)
    }

    async fn renew_backup(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
        hold: Duration,
    ) -> Result<bool, CoordinatorError> {
        self.watch_lapse(tenant).await?;
        self.renewal_let_through().await?;
        let renewed = self.inner.renew_backup(tenant, claim, hold).await?;
        let asked = self.renewals.load(Ordering::SeqCst);
        let after = *self.disowned_after.lock().unwrap();
        let disowned = after.is_some_and(|after| asked > after);
        Ok(renewed && !disowned && !self.disowning.load(Ordering::SeqCst))
    }

    async fn release_backup(
        &self,
        tenant: &TenantId,
        claim: uuid::Uuid,
        made: bool,
    ) -> Result<(), CoordinatorError> {
        // As over a network: whoever asks waits for the answer.
        tokio::task::yield_now().await;
        if self.releases_wait.load(Ordering::SeqCst) {
            self.release_asked.notify_one();
            self.release_let_through.notified().await;
        }
        self.watch_lapse(tenant).await?;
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

#[tokio::test(start_paused = true)]
async fn a_tenant_whose_hold_could_not_be_renewed_in_time_is_opened_afresh() {
    let cluster = Cluster::new();
    let lease = Duration::from_millis(300);
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            lease,
            ..Settings::new(NodeId::generate("node"))
        },
    );
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    tokio::time::sleep(lease).await;
    let same = node.tenant(&tenant("acme")).await.unwrap();
    assert!(Arc::ptr_eq(&acme, &same), "renewed meanwhile");

    coordinator.failing.store(true, Ordering::SeqCst);
    tokio::time::sleep(lease + lease / 2).await;
    let afresh = node.tenant(&tenant("acme")).await.unwrap();
    assert!(
        !Arc::ptr_eq(&acme, &afresh),
        "its hold ran out, so it was opened again"
    );
    assert_eq!(afresh.read(count), 1);
}

fn node_leasing(cluster: &Cluster, coordinator: Arc<dyn Coordinator>, lease: Duration) -> Node {
    Node::new(
        coordinator,
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            lease,
            ..Settings::new(NodeId::generate("node"))
        },
    )
}

#[tokio::test]
async fn a_tenant_slow_to_load_is_held_throughout_and_not_handed_out_once_lost() {
    let cluster = Cluster::new();
    let lease = Duration::from_millis(300);
    let first = node_leasing(&cluster, cluster.coordinator.clone(), lease);
    first.create_tenant(&tenant("acme")).await.unwrap();
    let acme = first.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    acme.flush().await.unwrap();
    first.shutdown().await;

    *cluster.store.slow.lock().unwrap() = Some(lease / 2);
    let second = node_leasing(&cluster, cluster.coordinator.clone(), lease);
    let opened = second.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(opened.read(count), 1);
    let third = node_leasing(&cluster, cluster.coordinator.clone(), lease);
    assert!(
        matches!(
            third.tenant(&tenant("acme")).await,
            Err(NodeError::Elsewhere { .. })
        ),
        "renewed while it loaded, so still held"
    );
    assert!(Arc::ptr_eq(
        &opened,
        &second.tenant(&tenant("acme")).await.unwrap()
    ));
}

#[tokio::test(start_paused = true)]
async fn a_renewal_answered_slowly_still_keeps_the_hold() {
    let cluster = Cluster::new();
    let lease = Duration::from_millis(600);
    let coordinator = Arc::new(Unrenewing::slow(cluster.coordinator.clone(), lease / 3));
    let node = node_leasing(&cluster, coordinator, lease);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    tokio::time::sleep(lease * 2).await;
    let same = node.tenant(&tenant("acme")).await.unwrap();
    assert!(
        Arc::ptr_eq(&acme, &same),
        "each renewal is timed from when it was asked for"
    );
}

#[tokio::test(start_paused = true)]
async fn a_commit_left_unanswered_closes_the_writer_within_a_lease_and_another_node_takes_over() {
    let cluster = Cluster::new();
    let lease = Duration::from_secs(2);
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let first = node_leasing(&cluster, coordinator.clone(), lease);
    let second = node_leasing(&cluster, cluster.coordinator.clone(), lease);
    first.create_tenant(&tenant("acme")).await.unwrap();
    let held = first.tenant(&tenant("acme")).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    coordinator.unanswered_commits.store(true, Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    let failed = tokio::time::timeout(lease * 2, held.write(vec![note(2, "hen", None)]))
        .await
        .expect("the commit is given up")
        .unwrap_err();
    // Three tries of a quarter of the lease each, and the waits between.
    let tries = lease / 4 * 3 + Duration::from_millis(50 + 100);
    assert_eq!(started.elapsed(), tries);
    assert!(
        matches!(&failed, NodeError::Storage(error) if matches!(error.root(), StorageError::Coordinator(error) if error.is_retryable())),
        "{failed}"
    );
    assert!(!Arc::ptr_eq(
        &held,
        &first.tenant(&tenant("acme")).await.unwrap()
    ));

    cluster.clock.advance(lease * 2);
    let taken = second.tenant(&tenant("acme")).await.unwrap();
    taken.write(vec![note(3, "owl", None)]).await.unwrap();
    assert_eq!(taken.read(count), 2);
}

#[tokio::test(start_paused = true)]
async fn a_writer_closed_by_a_flush_given_up_part_way_is_read_from_no_more_nor_renewed() {
    let cluster = Cluster::new();
    let lease = Duration::from_millis(600);
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = node_leasing(&cluster, coordinator.clone(), lease);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let held = node.tenant(&tenant("acme")).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    // The checkpoint's upload never ends, and its caller stops waiting.
    cluster.store.fault(Some(("manifest", Fault::NeverAnswers)));
    assert!(tokio::time::timeout(lease / 6, held.flush()).await.is_err());
    cluster.store.fault(None);
    let strong = node
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .unwrap();
    assert!(strong.follows(), "a closed writer answers no strong read");

    tokio::time::sleep(lease).await;
    let renewed = coordinator.lease_renewals.load(Ordering::SeqCst);
    tokio::time::sleep(lease).await;
    assert_eq!(
        coordinator.lease_renewals.load(Ordering::SeqCst),
        renewed,
        "the hold is no longer renewed"
    );
    let reopened = node.tenant(&tenant("acme")).await.unwrap();
    assert!(!Arc::ptr_eq(&held, &reopened));
    reopened.write(vec![note(2, "hen", None)]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_writer_publishing_past_every_bound_on_its_steps_is_renewed_no_more() {
    let cluster = Cluster::new();
    let lease = Duration::from_millis(600);
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let transfers = Transfers {
        part_bytes: 1024 * 1024,
        request_within: Duration::from_millis(100),
    };
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            lease,
            transfers,
            ..Settings::new(NodeId::generate("node"))
        },
    );
    node.create_tenant(&tenant("acme")).await.unwrap();
    let held = node.tenant(&tenant("acme")).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    // The log's upload is never answered, and nothing gives it up: the
    // writer stays open, publishing for ever.
    cluster.store.fault(Some(("log", Fault::NeverAnswers)));
    let stuck = tokio::spawn({
        let held = held.clone();
        async move { held.write(vec![note(2, "hen", None)]).await }
    });
    // Well past every bound on what it began.
    tokio::time::sleep(Duration::from_secs(60 * 60)).await;
    let renewed = coordinator.lease_renewals.load(Ordering::SeqCst);
    tokio::time::sleep(lease * 2).await;
    assert_eq!(
        coordinator.lease_renewals.load(Ordering::SeqCst),
        renewed,
        "the hold is no longer renewed"
    );
    // The write is given up where it was, whether it was made unknown.
    let given_up = soon(stuck).await.unwrap().unwrap_err();
    assert!(
        matches!(&given_up, NodeError::Storage(StorageError::Shared(shared)) if matches!(**shared, StorageError::Closed)),
        "{given_up}"
    );
    cluster.store.fault(None);
    let reopened = node.tenant(&tenant("acme")).await.unwrap();
    assert!(!Arc::ptr_eq(&held, &reopened));
}

/// What `work` came to, failing the test rather than letting it hang if
/// that took an hour, which on a paused clock means it would never end.
async fn soon<T>(work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60 * 60), work)
        .await
        .expect("done within the hour")
}

#[tokio::test(start_paused = true)]
async fn a_restore_under_way_when_the_hold_is_lost_is_stopped_and_its_caller_told() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let kept = restorable(&node, &acme).await;
    let data = Arc::downgrade(node.tenant(&acme).await.unwrap().partition());

    // The upload of the segment gone back to is never answered.
    cluster.store.fault(Some(("segment", Fault::NeverAnswers)));
    let restoring = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move {
            node.restore(&acme, Point::Position(kept.position), RequestId::generate())
                .await
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!restoring.is_finished());
    node.shutdown().await;
    let stopped = soon(restoring).await.unwrap();
    assert!(matches!(stopped, Err(NodeError::Lost(_))), "{stopped:?}");
    assert!(data.upgrade().is_none(), "nothing holds the tenant's data");
}

#[tokio::test(start_paused = true)]
async fn a_tenant_given_up_again_and_again_leaves_none_of_its_data_in_memory() {
    let cluster = Cluster::new();
    let lease = Duration::from_millis(600);
    let node = node_leasing(&cluster, cluster.coordinator.clone(), lease);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let mut given_up = Vec::new();
    for round in 0..3 {
        let held = node.tenant(&tenant("acme")).await.unwrap();
        if round == 0 {
            held.write(vec![schema(EmbeddingProvider::None)])
                .await
                .unwrap();
        }
        // A write whose upload is never answered and never given up holds
        // the writer for good.
        cluster.store.fault(Some(("log", Fault::NeverAnswers)));
        let stuck = tokio::spawn({
            let held = held.clone();
            async move { held.write(vec![note(round, "owl", None)]).await }
        });
        tokio::time::sleep(Duration::from_secs(60 * 60)).await;
        assert!(soon(stuck).await.unwrap().is_err());
        cluster.store.fault(None);
        given_up.push(Arc::downgrade(held.partition()));
    }
    node.tenant(&tenant("acme")).await.unwrap();
    let live = given_up
        .iter()
        .filter(|data| data.upgrade().is_some())
        .count();
    assert_eq!(live, 0, "of {} given up", given_up.len());
}

#[tokio::test]
async fn a_strong_read_on_a_holder_whose_lease_another_took_reads_from_a_copy_before_any_write() {
    let cluster = Cluster::new();
    let (holding, other) = (cluster.node(), cluster.node());
    holding.create_tenant(&tenant("acme")).await.unwrap();
    let acme = holding.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    // Taken over, with nothing written since: only the generation says
    // the holder's lease is no longer its own.
    cluster.clock.advance(LEASE * 2);
    other.tenant(&tenant("acme")).await.unwrap();
    let strong = holding
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .unwrap();
    assert!(strong.follows());
}

#[tokio::test]
async fn a_tenant_dropped_while_its_history_cannot_be_forgotten_is_dropped_and_its_purge_forgets_it(
) {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        cluster.settings(),
    );
    node.create_tenant(&tenant("acme")).await.unwrap();
    node.tenant(&tenant("acme"))
        .await
        .unwrap()
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    // Its history is the purge's to forget, under the claim that purges
    // it: a purge that cannot forget it is not done, and is taken up
    // again once its claim has run out.
    coordinator.failing_forgets.store(true, Ordering::SeqCst);
    assert!(node.drop_tenant(&tenant("acme")).await.unwrap());
    assert_eq!(coordinator.forgets.load(Ordering::SeqCst), 0);
    node.purge_due().await.unwrap();
    let asked = coordinator.forgets.load(Ordering::SeqCst);
    assert!(asked > 0);
    assert!(
        node.create_tenant(&tenant("acme")).await.is_err(),
        "not purged while its history cannot be forgotten"
    );
    // Its files were deleted under the claim before it failed, so the
    // claim is left to run out, and nothing is asked again until it has.
    coordinator.failing_forgets.store(false, Ordering::SeqCst);
    node.purge_due().await.unwrap();
    assert_eq!(coordinator.forgets.load(Ordering::SeqCst), asked);
    cluster.clock.advance(hold() + Duration::from_secs(1));
    node.purge_due().await.unwrap();
    assert!(coordinator.forgets.load(Ordering::SeqCst) > asked);
    assert_eq!(
        coordinator.purge_releases.load(Ordering::SeqCst),
        0,
        "left to run out when it failed, and ended by the coordinator when done"
    );
    node.create_tenant(&tenant("acme")).await.unwrap();
    node.create_tenant(&tenant("acme")).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_strong_read_on_a_holder_behind_its_own_commit_reads_it_from_a_copy() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = node_leasing(&cluster, coordinator.clone(), LEASE);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let held = node.tenant(&tenant("acme")).await.unwrap();
    held.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    // The commit lands, and the writer waits on for its answer.
    coordinator.hang_after_commit.store(true, Ordering::SeqCst);
    let writing = tokio::spawn({
        let held = held.clone();
        async move { held.write(vec![note(2, "hen", None)]).await }
    });
    coordinator.landed.notified().await;
    let strong = node
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .unwrap();
    assert!(strong.follows());
    assert_eq!(counted(&strong), 2);
    writing.abort();
}

fn after(receipt: &vellev_storage::Receipt) -> Freshness {
    Freshness::After(receipt.incarnation, receipt.position)
}

fn counted(reader: &Reader) -> usize {
    reader.read(count)
}

#[tokio::test]
async fn a_reader_says_whether_anything_costly_was_done_to_give_it() {
    let cluster = Cluster::new();
    let (writing, reading) = (cluster.node(), cluster.reading_node());
    let calls = Arc::new(AtomicUsize::new(0));
    let url = embedding_server(calls.clone()).await;
    writing.create_tenant(&tenant("acme")).await.unwrap();
    let acme = writing.tenant(&tenant("acme")).await.unwrap();
    let first = acme
        .write(vec![
            schema(served_by(&url, "lengths")),
            note(1, "fox", None),
        ])
        .await
        .unwrap();
    let reader = |node: &Node, fresh: Freshness| {
        let node = node.clone();
        async move { node.reader(&tenant("acme"), fresh).await.unwrap() }
    };

    // On the node that holds the tenant, only a strong read asks the
    // coordinator anything.
    assert!(!reader(&writing, Freshness::Eventual).await.worked());
    assert!(!reader(&writing, after(&first)).await.worked());
    assert!(reader(&writing, Freshness::Strong).await.worked());

    // On another, the first read opens a copy; one after it finds the
    // copy there, and asks nothing while the copy is as fresh as asked.
    // Of two that come while there is none, the opening is one's, and
    // the other only waits for it.
    *cluster.store.slow.lock().unwrap() = Some(Duration::from_millis(50));
    let (opening, waiting) = tokio::join!(
        reader(&reading, Freshness::Eventual),
        reader(&reading, Freshness::Eventual)
    );
    *cluster.store.slow.lock().unwrap() = None;
    assert!(opening.follows() && waiting.follows());
    assert!(opening.worked() != waiting.worked(), "one of the two");
    assert!(!reader(&reading, Freshness::Eventual).await.worked());
    assert!(!reader(&reading, after(&first)).await.worked());
    assert!(reader(&reading, Freshness::Strong).await.worked());
    let second = acme.write(vec![note(2, "hen", None)]).await.unwrap();
    let caught_up = reader(&reading, after(&second)).await;
    assert!(
        caught_up.worked(),
        "the coordinator was asked how far to go"
    );
    assert!(!reader(&reading, after(&second)).await.worked());

    // A text the model is asked for is work; the same text again, whose
    // vector is kept, is not, nor is a blank one, which no model is asked.
    let embedded = calls.load(Ordering::SeqCst);
    let asking = reader(&writing, Freshness::Eventual).await;
    assert_eq!(asking.query_vector(&notes(), "  ").await.unwrap(), None);
    assert!(!asking.worked());
    asking.query_vector(&notes(), "red fox").await.unwrap();
    assert!(asking.worked());
    assert_eq!(calls.load(Ordering::SeqCst), embedded + 1);
    let again = reader(&writing, Freshness::Eventual).await;
    again.query_vector(&notes(), "red fox").await.unwrap();
    assert!(!again.worked());
    assert_eq!(calls.load(Ordering::SeqCst), embedded + 1);
    // One too long to be kept is asked for every time.
    let long = "x".repeat(2_000);
    for _ in 0..2 {
        let asking = reader(&writing, Freshness::Eventual).await;
        asking.query_vector(&notes(), &long).await.unwrap();
        assert!(asking.worked());
    }
}

#[tokio::test]
async fn a_copy_load_that_fails_fails_the_read_waiting_on_it_and_the_next_opens() {
    let cluster = Cluster::new();
    let (writing, reading) = (cluster.node(), cluster.reading_node());
    writing.create_tenant(&tenant("acme")).await.unwrap();
    let acme = writing.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let read = |node: &Node| {
        let node = node.clone();
        async move { node.reader(&tenant("acme"), Freshness::Eventual).await }
    };

    // Two reads come for a tenant not yet open, and the store fails the
    // first thing it is asked for: the load fails, and the read that
    // waited on it is told the same, rather than loading in its turn
    // (DW-1214).
    *cluster.store.slow.lock().unwrap() = Some(Duration::from_millis(50));
    cluster.store.failing_once.store(true, Ordering::SeqCst);
    let (one, other) = tokio::join!(read(&reading), read(&reading));
    *cluster.store.slow.lock().unwrap() = None;
    for told in [one, other] {
        assert!(matches!(told, Err(NodeError::LoadFailed(_))), "{told:?}");
    }
    assert_eq!(reading.copies(), 0);

    // The next opens the copy, and it is the one the node keeps: the read
    // after finds it there, and opens nothing.
    let opened = read(&reading).await.unwrap();
    assert!(opened.worked());
    assert_eq!(counted(&opened), 1);
    assert_eq!(reading.copies(), 1);
    let next = read(&reading).await.unwrap();
    assert!(!next.worked());
    assert_eq!(reading.copies(), 1);

    // An opening that fails with nobody waiting on it is let go of, and
    // the read after it opens afresh.
    let cold = cluster.reading_node();
    cluster.store.failing_once.store(true, Ordering::SeqCst);
    assert!(read(&cold).await.is_err());
    assert_eq!(cold.copies(), 0);
    assert!(read(&cold).await.unwrap().worked());
    assert_eq!(cold.copies(), 1);
}

#[tokio::test(start_paused = true)]
async fn tenants_due_a_backup_are_looked_for_unasked_unless_the_node_is_set_not_to() {
    let cluster = Cluster::new();
    let store: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let backing_up = |scheduled: bool| {
        cluster.node_from(Settings {
            backups: Some(store.clone()),
            backups_scheduled: scheduled,
            ..cluster.settings()
        })
    };
    let (asked_only, unasked) = (backing_up(false), backing_up(true));
    asked_only.create_tenant(&tenant("acme")).await.unwrap();
    noted(&asked_only, 1, "fox").await;
    let backups = || async { asked_only.backups(&tenant("acme")).await.unwrap().len() };

    // A node set not to looks at no moment of its own, however long it
    // runs, and backs up what is due when it is asked to.
    asked_only.backing_up();
    tokio::time::sleep(Duration::from_secs(60 * 60)).await;
    assert_eq!(backups().await, 0);
    asked_only.back_up_due().await.unwrap();
    assert_eq!(backups().await, 1);

    // As a node is set up unless told otherwise, it looks within ten
    // minutes of starting, and finds the tenant due again a day on.
    cluster.clock.advance(Duration::from_secs(25 * 60 * 60));
    unasked.backing_up();
    tokio::time::sleep(Duration::from_secs(11 * 60)).await;
    assert_eq!(backups().await, 2);
    assert!(Settings::new(NodeId::generate("node")).backups_scheduled);
}

#[tokio::test]
async fn another_node_answers_reads_as_fresh_as_asked_and_never_takes_the_tenant() {
    let cluster = Cluster::new();
    let (writing, reading) = (cluster.node(), cluster.reading_node());
    writing.create_tenant(&tenant("acme")).await.unwrap();
    let acme = writing.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    let first = reading
        .reader(&tenant("acme"), Freshness::Eventual)
        .await
        .unwrap();
    assert!(first.follows());
    assert_eq!(
        counted(&first),
        1,
        "a copy opened now has what is committed"
    );

    let receipt = acme.write(vec![note(2, "hen", None)]).await.unwrap();
    let eventual = reading
        .reader(&tenant("acme"), Freshness::Eventual)
        .await
        .unwrap();
    assert_eq!(counted(&eventual), 1, "eventual answers with what it has");
    let session = reading
        .reader(&tenant("acme"), after(&receipt))
        .await
        .unwrap();
    assert_eq!(counted(&session), 2, "session catches up to the write");

    acme.write(vec![note(3, "owl", None)]).await.unwrap();
    let older = reading
        .reader(&tenant("acme"), after(&receipt))
        .await
        .unwrap();
    assert_eq!(
        counted(&older),
        2,
        "a point already reached asks nothing more"
    );
    let strong = reading
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .unwrap();
    assert_eq!(counted(&strong), 3, "strong has everything committed");

    let own = writing
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .unwrap();
    assert!(!own.follows(), "the holder reads its own");
    acme.write(vec![note(4, "elk", None)]).await.unwrap();
    assert!(matches!(
        reading.tenant(&tenant("acme")).await,
        Err(NodeError::Elsewhere { .. })
    ));
    assert!(matches!(
        reading.reader(&tenant("gone"), Freshness::Strong).await,
        Err(NodeError::UnknownTenant(_))
    ));
}

#[tokio::test]
async fn a_tenant_dropped_and_created_again_never_holds_a_read_up() {
    let cluster = Cluster::new();
    let (writing, reading) = (cluster.node(), cluster.reading_node());
    writing.create_tenant(&tenant("acme")).await.unwrap();
    let acme = writing.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let mut old = acme.write(vec![note(1, "fox", None)]).await.unwrap();
    for n in 2..6 {
        old = acme.write(vec![note(n, "fox", None)]).await.unwrap();
    }
    let followed = reading.reader(&tenant("acme"), after(&old)).await.unwrap();
    assert_eq!(counted(&followed), 5);

    writing.drop_tenant(&tenant("acme")).await.unwrap();
    writing.purge_due().await.unwrap();
    writing.create_tenant(&tenant("acme")).await.unwrap();
    let acme = writing.tenant(&tenant("acme")).await.unwrap();
    let new = acme
        .write(vec![schema(EmbeddingProvider::None), note(9, "hen", None)])
        .await
        .unwrap();
    assert!(new.incarnation > old.incarnation);
    assert!(new.position < old.position);

    let fresh = cluster.reading_node();
    let answered = fresh.reader(&tenant("acme"), after(&old)).await.unwrap();
    assert_eq!(
        counted(&answered),
        1,
        "an older incarnation's point is behind the new one"
    );
    let moved = reading.reader(&tenant("acme"), after(&new)).await.unwrap();
    assert_eq!(counted(&moved), 1, "a copy of the old tenant is let go");
    assert!(moved.read(|state| state.get(&notes(), id(9)).is_some()));
}

#[tokio::test]
async fn a_node_whose_hold_ran_out_answers_a_session_read_from_the_new_writer() {
    let cluster = Cluster::new();
    let (stale, taking) = (cluster.node(), cluster.node());
    stale.create_tenant(&tenant("acme")).await.unwrap();
    let acme = stale.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    cluster.clock.advance(LEASE);
    let taken = taking.tenant(&tenant("acme")).await.unwrap();
    let receipt = taken.write(vec![note(2, "hen", None)]).await.unwrap();

    let read = stale
        .reader(&tenant("acme"), after(&receipt))
        .await
        .unwrap();
    assert!(read.follows(), "a writer behind the point is not trusted");
    assert_eq!(counted(&read), 2);
}

#[tokio::test]
async fn a_copy_left_unread_catches_up_through_merges_and_cleanup() {
    let cluster = Cluster::new();
    let writing = cluster.node_with(5);
    let reading = cluster.reading_node();
    writing.create_tenant(&tenant("acme")).await.unwrap();
    let acme = writing.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(0, "ant", None)])
        .await
        .unwrap();
    acme.flush().await.unwrap();
    let copy = reading
        .reader(&tenant("acme"), Freshness::Eventual)
        .await
        .unwrap();
    assert_eq!(counted(&copy), 1);

    for n in 1..=40 {
        acme.write(vec![note(n, "fox", None)]).await.unwrap();
        if n % 5 == 0 {
            acme.flush().await.unwrap();
        }
    }
    acme.write(vec![Mutation::Delete {
        collection: notes(),
        id: id(0),
        only_if_version: None,
    }])
    .await
    .unwrap();
    acme.compact(Duration::ZERO).await.unwrap();

    let strong = reading
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .unwrap();
    assert_eq!(counted(&strong), 40);
    assert!(strong.read(|state| state.get(&notes(), id(0)).is_none()));
}

#[tokio::test]
async fn how_old_a_tenants_files_are_is_told_by_the_clock_the_node_is_given() {
    let cluster = Cluster::new();
    // Not the coordinator's clock, by which the tenant's lease runs out.
    let hour = Duration::from_secs(60 * 60);
    let clock = Arc::new(ManualClock::starting_at(Utc::now()));
    let node = cluster.node_from(Settings {
        clock: clock.clone(),
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(0, "ant", None)])
        .await
        .unwrap();
    acme.flush().await.unwrap();
    acme.write(vec![note(1, "fox", None)]).await.unwrap();
    acme.flush().await.unwrap();

    assert_eq!(
        acme.compact(hour).await.unwrap(),
        0,
        "every file was written within the hour"
    );
    clock.advance(2 * hour);
    assert_eq!(
        acme.compact(hour).await.unwrap(),
        3,
        "both logs and the first checkpoint are two hours old by the node's clock"
    );
}

#[tokio::test]
async fn a_node_looking_after_a_tenant_keeps_its_files_for_the_grace_it_is_set_to() {
    let cluster = Cluster::new();
    let minutes = |n: u64| Duration::from_secs(n * 60);
    // The tenant is flushed at every write, and looked after once each
    // flush is made; nothing may be restored, so the grace is all its
    // files are kept for: thirty minutes, twice the least a node takes
    // (`LEAST_GRACE`), so that files kept for that least instead are gone
    // too soon. Not the coordinator's clock, by which the lease runs out.
    let clock = Arc::new(ManualClock::starting_at(Utc::now()));
    let node = cluster.node_from(Settings {
        flush_rows: 1,
        grace: minutes(30),
        clock: clock.clone(),
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    // Two writes, each flushed: the node looks the tenant over after each
    // flush and before the next, so by the second flush it has looked it
    // over as it stood at the first.
    let looked_after = |from: u64| {
        let acme = acme.clone();
        async move {
            for n in from..from + 2 {
                acme.write(vec![note(n, "fox", None)]).await.unwrap();
                for _ in 0..500 {
                    if acme.read(State::unflushed) == 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(acme.read(State::unflushed), 0, "flushed at every write");
            }
        }
    };
    let heads = || async {
        let mut keys = keys_under(cluster.store.as_ref(), "acme/").await;
        keys.retain(|key| key.ends_with(".log") || key.ends_with(".manifest"));
        keys
    };
    looked_after(0).await;
    let first = heads().await;
    assert!(first.len() >= 4, "{first:?}");

    clock.advance(minutes(20));
    looked_after(2).await;
    let kept = heads().await;
    assert!(
        first.iter().all(|key| kept.contains(key)),
        "twenty minutes old, and kept thirty: {first:?} of {kept:?}"
    );

    clock.advance(minutes(20));
    looked_after(4).await;
    let kept = heads().await;
    assert!(
        !first.iter().any(|key| kept.contains(key)),
        "forty minutes old, and nothing reaches them: {first:?} of {kept:?}"
    );
    assert_eq!(acme.read(count), 6);
}

#[tokio::test]
async fn a_point_past_anything_committed_is_refused_rather_than_waited_for() {
    let cluster = Cluster::new();
    let (writing, reading) = (cluster.node(), cluster.reading_node());
    writing.create_tenant(&tenant("acme")).await.unwrap();
    let acme = writing.tenant(&tenant("acme")).await.unwrap();
    let receipt = acme
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let beyond = Freshness::After(receipt.incarnation, LogPosition(receipt.position.0 + 5));
    assert!(matches!(
        reading.reader(&tenant("acme"), beyond).await,
        Err(NodeError::Ahead(_))
    ));
    assert!(matches!(
        writing.reader(&tenant("acme"), beyond).await,
        Err(NodeError::Ahead(_))
    ));
}

#[tokio::test]
async fn a_node_lets_its_copy_go_once_it_writes_the_tenant_itself() {
    let cluster = Cluster::new();
    let (writing, reading) = (cluster.node(), cluster.reading_node());
    writing.create_tenant(&tenant("acme")).await.unwrap();
    let acme = writing.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    reading
        .reader(&tenant("acme"), Freshness::Eventual)
        .await
        .unwrap();
    assert_eq!(reading.copies(), 1);
    cluster.clock.advance(LEASE);
    let taken = reading.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(reading.copies(), 0);
    assert_eq!(taken.read(count), 1);
    let strong = reading.reader(&tenant("acme"), Freshness::Strong).await;
    assert!(!strong.unwrap().follows());
}

#[tokio::test]
async fn copies_follow_on_their_own_and_are_let_go_when_idle_or_too_many() {
    let cluster = Cluster::new();
    let writing = cluster.node();
    let reading = cluster.node_from(Settings {
        follow_every: Duration::from_millis(10),
        follow_idle: Duration::from_millis(300),
        followers: 2,
        ..cluster.settings()
    });
    for name in ["a", "b", "c"] {
        writing.create_tenant(&tenant(name)).await.unwrap();
        let opened = writing.tenant(&tenant(name)).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
    }
    let a = reading
        .reader(&tenant("a"), Freshness::Eventual)
        .await
        .unwrap();
    assert_eq!(counted(&a), 0);
    writing
        .tenant(&tenant("a"))
        .await
        .unwrap()
        .write(vec![note(1, "fox", None)])
        .await
        .unwrap();
    let mut waited = Duration::ZERO;
    while counted(&a) == 0 && waited < Duration::from_secs(2) {
        tokio::time::sleep(Duration::from_millis(10)).await;
        waited += Duration::from_millis(10);
    }
    assert_eq!(
        counted(&a),
        1,
        "an eventual read sees a commit without asking"
    );

    for name in ["b", "c"] {
        reading
            .reader(&tenant(name), Freshness::Eventual)
            .await
            .unwrap();
    }
    assert_eq!(reading.copies(), 2, "the least recently used goes first");
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(reading.copies(), 0, "idle copies are let go");
}

#[tokio::test]
async fn a_strong_read_on_a_holder_of_a_tenant_since_recreated_reads_the_new_one() {
    let cluster = Cluster::new();
    let (holding, other) = (cluster.node(), cluster.node());
    holding.create_tenant(&tenant("acme")).await.unwrap();
    let acme = holding.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    other.drop_tenant(&tenant("acme")).await.unwrap();
    other.purge_due().await.unwrap();
    other.create_tenant(&tenant("acme")).await.unwrap();
    let eventual = holding
        .reader(&tenant("acme"), Freshness::Eventual)
        .await
        .unwrap();
    assert!(!eventual.follows(), "eventual takes what it has");
    let strong = holding
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .unwrap();
    assert!(strong.follows());
    assert!(strong.read(|state| state.collection(&notes()).is_none()));
}

#[tokio::test]
async fn a_strong_read_on_a_holder_whose_lease_was_taken_over_reads_the_new_writes() {
    let cluster = Cluster::new();
    let (holding, other) = (cluster.node(), cluster.node());
    holding.create_tenant(&tenant("acme")).await.unwrap();
    let acme = holding.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();

    // The database's clock runs ahead of the holder's: the lease is over
    // there while the holder, by its own clock, still has it.
    cluster.clock.advance(LEASE * 2);
    let taken = other.tenant(&tenant("acme")).await.unwrap();
    taken.write(vec![note(2, "hen", None)]).await.unwrap();

    let strong = holding
        .reader(&tenant("acme"), Freshness::Strong)
        .await
        .unwrap();
    assert!(strong.follows());
    assert_eq!(counted(&strong), 2);
}

#[tokio::test]
async fn a_node_registers_while_it_runs_and_will_not_serve_a_format_it_cannot_read() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let ours = node.versions();
    // A new cluster writes format 1, older than the newest this reads.
    let new = Versions { format: 1, ..ours };
    assert_eq!(node.cluster().await.unwrap(), new);
    node.ready().await.unwrap();

    node.announcing();
    let mut waited = Duration::ZERO;
    while cluster.coordinator.oldest().await.unwrap().is_none() && waited < Duration::from_secs(2) {
        tokio::time::sleep(Duration::from_millis(10)).await;
        waited += Duration::from_millis(10);
    }
    assert_eq!(cluster.coordinator.oldest().await.unwrap(), Some(ours));
    let older = Versions {
        protocol: ours.protocol - 1,
        ..ours
    };
    let other = NodeId::generate("older");
    cluster.coordinator.announce(&other, older).await.unwrap();
    assert_eq!(node.cluster().await.unwrap().protocol, older.protocol);
    cluster.coordinator.depart(&other).await.unwrap();

    node.shutdown().await;
    assert_eq!(
        cluster.coordinator.oldest().await.unwrap(),
        None,
        "a node that stops takes itself off"
    );

    let ahead = Cluster::new();
    let newest = ahead
        .coordinator
        .raise_format(ours.format + 1)
        .await
        .unwrap();
    assert_eq!(newest, ours.format + 1);
    assert!(matches!(
        ahead.node().ready().await,
        Err(NodeError::Outdated { .. })
    ));
}

#[tokio::test]
async fn a_node_that_announces_into_a_newer_format_is_no_longer_ready() {
    let cluster = Cluster::new();
    let reads = cluster.node().versions().format;
    let coordinator = Arc::new(Unrenewing {
        announced_format: Some(reads + 1),
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let node = node_leasing(&cluster, coordinator, LEASE);
    node.ready().await.unwrap();

    node.announcing();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        match node.ready().await {
            Err(NodeError::Outdated { cluster, .. }) => {
                assert_eq!(cluster, reads + 1);
                break;
            }
            other => assert!(
                std::time::Instant::now() < deadline,
                "still {other:?}, though the format read asking was newer"
            ),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    node.shutdown().await;
}

#[tokio::test]
async fn a_node_is_not_ready_until_object_storage_answers_and_does_not_ask_it_every_time() {
    let cluster = Cluster::new();
    let node = cluster.node();
    cluster.store.unreadable.store(true, Ordering::SeqCst);
    assert!(matches!(node.ready().await, Err(NodeError::Storage(_))));
    cluster.store.unreadable.store(false, Ordering::SeqCst);
    node.ready().await.unwrap();
    cluster.store.unreadable.store(true, Ordering::SeqCst);
    node.ready().await.unwrap();
}

#[tokio::test]
async fn an_idle_tenant_is_let_go_for_any_node_to_take_and_one_in_use_is_kept() {
    let cluster = Cluster::new();
    let first = cluster.node_from(Settings {
        tenant_idle: Duration::from_millis(100),
        ..cluster.settings()
    });
    first.sweeping();
    let second = cluster.node();
    for name in ["idle", "busy"] {
        first.create_tenant(&tenant(name)).await.unwrap();
        let opened = first.tenant(&tenant(name)).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
            .await
            .unwrap();
    }
    let in_use = first.tenant(&tenant("busy")).await.unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let taken = loop {
        match second.tenant(&tenant("idle")).await {
            Ok(taken) => break taken,
            Err(NodeError::Elsewhere { .. }) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("the idle tenant was not let go: {error}"),
        }
    };
    assert_eq!(taken.read(count), 1);
    assert_eq!(
        taken.read(State::unflushed),
        0,
        "flushed before it was let go"
    );
    assert!(
        matches!(
            second.tenant(&tenant("busy")).await,
            Err(NodeError::Elsewhere { .. })
        ),
        "a tenant someone is using is kept"
    );
    in_use.write(vec![note(2, "hen", None)]).await.unwrap();
}

#[tokio::test]
async fn a_tenant_asking_too_much_is_turned_away_and_others_are_not() {
    let cluster = Cluster::new();
    let node = cluster.node_from(Settings {
        queries_per_second: Some(5.0),
        writes_per_second: Some(10.0),
        ..cluster.settings()
    });
    for name in ["busy", "quiet"] {
        node.create_tenant(&tenant(name)).await.unwrap();
        let opened = node.tenant(&tenant(name)).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
    }
    for _ in 0..5 {
        node.reader(&tenant("busy"), Freshness::Eventual)
            .await
            .unwrap();
    }
    let limited = node
        .reader(&tenant("busy"), Freshness::Eventual)
        .await
        .unwrap_err();
    assert!(
        matches!(&limited, NodeError::Limited { wait, .. } if *wait <= Duration::from_millis(200)),
        "{limited}"
    );
    node.reader(&tenant("quiet"), Freshness::Eventual)
        .await
        .unwrap();

    let busy = node.tenant(&tenant("busy")).await.unwrap();
    busy.write((1..10).map(|n| note(n, "fox", None)).collect::<Vec<_>>())
        .await
        .unwrap();
    assert!(matches!(
        busy.write(vec![note(10, "hen", None)]).await,
        Err(NodeError::Limited { .. })
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    busy.write(vec![note(10, "hen", None)]).await.unwrap();
}

#[tokio::test]
async fn past_its_memory_budget_a_node_lets_go_of_the_least_recently_used() {
    let cluster = Cluster::new();
    let measure = cluster.node();
    measure.create_tenant(&tenant("sized")).await.unwrap();
    let sized = measure.tenant(&tenant("sized")).await.unwrap();
    let writes = || {
        let rows = (0..200).map(|n| note(n, &"a long title ".repeat(20), None));
        std::iter::once(schema(EmbeddingProvider::None))
            .chain(rows)
            .collect::<Vec<_>>()
    };
    sized.write(writes()).await.unwrap();
    let one = sized.read(State::resident);
    assert!(one > 100_000, "{one}");
    drop(sized);
    measure.shutdown().await;

    let node = cluster.node_from(Settings {
        memory: Some(one * 3 / 2),
        ..cluster.settings()
    });
    node.sweeping();
    let second = cluster.node();
    for name in ["oldest", "middle", "newest"] {
        node.create_tenant(&tenant(name)).await.unwrap();
        let opened = node.tenant(&tenant(name)).await.unwrap();
        opened.write(writes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let taken = |name: &'static str| {
        let second = &second;
        async move { second.tenant(&tenant(name)).await.is_ok() }
    };
    while !(taken("oldest").await && taken("middle").await) {
        assert!(std::time::Instant::now() < deadline, "nothing was let go");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        matches!(
            second.tenant(&tenant("newest")).await,
            Err(NodeError::Elsewhere { .. })
        ),
        "the most recently used is kept"
    );
}

#[tokio::test]
async fn many_tenants_are_held_within_the_memory_budget() {
    let cluster = Cluster::new();
    let rows = || {
        let rows = (0..100).map(|n| note(n, &"a long title ".repeat(20), None));
        std::iter::once(schema(EmbeddingProvider::None))
            .chain(rows)
            .collect::<Vec<_>>()
    };
    let sizing = cluster.node();
    sizing.create_tenant(&tenant("sizing")).await.unwrap();
    let opened = sizing.tenant(&tenant("sizing")).await.unwrap();
    opened.write(rows()).await.unwrap();
    let one = opened.read(State::resident);
    drop(opened);
    sizing.shutdown().await;

    let budget = one * 4;
    let node = cluster.node_from(Settings {
        memory: Some(budget),
        ..cluster.settings()
    });
    for n in 0..12 {
        let name = format!("t{n}");
        node.create_tenant(&tenant(&name)).await.unwrap();
        node.tenant(&tenant(&name))
            .await
            .unwrap()
            .write(rows())
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    node.create_tenant(&tenant("last")).await.unwrap();
    node.tenant(&tenant("last")).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while node.resident() > budget {
        assert!(
            std::time::Instant::now() < deadline,
            "{} held over a budget of {budget}",
            node.resident()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn a_tenant_flooding_a_node_is_turned_away_while_a_quiet_one_is_answered() {
    let cluster = Cluster::new();
    let node = cluster.node_from(Settings {
        queries_per_second: Some(20.0),
        ..cluster.settings()
    });
    for name in ["busy", "quiet"] {
        node.create_tenant(&tenant(name)).await.unwrap();
        let opened = node.tenant(&tenant(name)).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
    }
    let flood = (0..500).map(|_| {
        let node = node.clone();
        async move {
            node.reader(&tenant("busy"), Freshness::Eventual)
                .await
                .is_ok()
        }
    });
    let quiet = (0..10).map(|_| {
        let node = node.clone();
        async move {
            node.reader(&tenant("quiet"), Freshness::Eventual)
                .await
                .is_ok()
        }
    });
    let (flooded, answered) = tokio::join!(join_all(flood), join_all(quiet));
    assert!(
        flooded.iter().filter(|ok| **ok).count() <= 25,
        "the flood is held to its rate"
    );
    assert!(
        answered.iter().all(|ok| *ok),
        "the quiet tenant is answered"
    );
}

#[tokio::test]
async fn a_tenant_is_restored_to_a_point_in_its_window_and_readers_follow() {
    let cluster = Cluster::new();
    let (writing, reading) = (cluster.node(), cluster.reading_node());
    let acme = tenant("acme");
    writing.create_tenant(&acme).await.unwrap();
    let day = Duration::from_secs(24 * 60 * 60);
    assert!(writing.set_restore_window(&acme, Some(day)).await.unwrap());
    let opened = writing.tenant(&acme).await.unwrap();
    opened
        .write(vec![
            schema(EmbeddingProvider::None),
            note(1, "fox", None),
            note(2, "hen", None),
        ])
        .await
        .unwrap();
    let (window, points) = writing.restore_points(&acme).await.unwrap().unwrap();
    let (_, kept) = points.unwrap();
    assert_eq!(window, day);

    cluster.clock.advance(Duration::from_secs(60 * 60));
    let removed = opened
        .write(vec![Mutation::Delete {
            collection: notes(),
            id: id(1),
            only_if_version: None,
        }])
        .await
        .unwrap();
    assert_eq!(opened.read(count), 1);

    let half_an_hour_on = kept.at + chrono::Duration::minutes(30);
    let restored = writing
        .restore(&acme, Point::At(half_an_hour_on), RequestId::generate())
        .await
        .unwrap();
    assert_eq!(
        (restored.restore.from, restored.restore.from_at),
        (kept.position, kept.at)
    );
    assert!(restored.position > removed.position);
    assert_eq!(restored.incarnation, removed.incarnation);
    assert_eq!(opened.read(count), 2);
    let followed = reading
        .reader(
            &acme,
            Freshness::After(restored.incarnation, restored.position),
        )
        .await
        .unwrap();
    assert_eq!(
        counted(&followed),
        2,
        "a copy elsewhere follows the restore"
    );

    cluster.clock.advance(2 * day);
    assert!(matches!(
        writing
            .restore(&acme, Point::At(half_an_hour_on), RequestId::generate())
            .await,
        Err(NodeError::NoRestorePoint(_))
    ));
    let (_, latest) = writing
        .restore_points(&acme)
        .await
        .unwrap()
        .unwrap()
        .1
        .unwrap();
    let back_to = writing
        .restore(
            &acme,
            Point::Position(latest.position),
            RequestId::generate(),
        )
        .await
        .unwrap();
    assert_eq!(
        (back_to.restore.from, back_to.restore.from_at),
        (latest.position, latest.at),
        "how it stood when the window began is in reach"
    );
    assert_eq!(
        writing.restore_points(&tenant("nobody")).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn a_restore_from_a_backup_pruned_since_is_answered_as_it_was() {
    let cluster = Cluster::new();
    let store: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        ..cluster.settings()
    });
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let backup = node.back_up(&acme).await.unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();

    let request = RequestId::generate();
    let restored = node
        .restore_backup(&acme, backup.id, request)
        .await
        .unwrap();
    Backups::new(store).forget(&backup).await.unwrap();
    assert_eq!(
        node.restore_backup(&acme, backup.id, request)
            .await
            .unwrap(),
        restored
    );
    assert!(matches!(
        node.restore_backup(&acme, backup.id, RequestId::generate())
            .await,
        Err(NodeError::UnknownBackup(..))
    ));
}

/// A node with a backup store, and the shipping of its tenant's commits
/// done by hand: begun and shipped through what is committed.
async fn shipped_through(
    cluster: &Cluster,
    node: &Node,
    backup: &Arc<dyn Blobs>,
    tenant: &TenantId,
) -> vellev_storage::coordinator::LogPosition {
    use vellev_storage::shipper::{Batch, Begin, Shipper};
    let key = PartitionKey {
        tenant: tenant.clone(),
        partition: vellev_core::Partition(0),
    };
    let identity = cluster.coordinator.identity(tenant).await.unwrap().unwrap();
    let id = cluster.coordinator.cluster().await.unwrap();
    let shipper = Shipper::new(
        cluster.store.clone(),
        backup.clone(),
        cluster.coordinator.clone(),
        key.clone(),
        identity.lineage,
        id,
    );
    let committed = cluster.coordinator.committed(&key).await.unwrap().unwrap();
    if matches!(
        shipper.begin(committed.incarnation).await.unwrap(),
        Begin::NeedsFlush
    ) {
        node.tenant(tenant).await.unwrap().flush().await.unwrap();
        shipper.begin(committed.incarnation).await.unwrap();
    }
    let committed = cluster.coordinator.committed(&key).await.unwrap().unwrap();
    let batch = shipper
        .ship_batch(committed.incarnation, 1_000)
        .await
        .unwrap();
    assert!(
        matches!(batch, Batch::Shipped { stalled: None, .. }),
        "{batch:?}"
    );
    committed.log_position
}

fn shipping_cluster() -> (Cluster, Node, Arc<dyn Blobs>) {
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let node = cluster.node_from(Settings {
        backups: Some(backup.clone()),
        backups_scheduled: false,
        ..cluster.settings()
    });
    (cluster, node, backup)
}

#[tokio::test]
async fn a_tenant_is_put_back_from_what_was_shipped_to_a_position_or_the_latest() {
    let (cluster, node, backup) = shipping_cluster();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    let before = shipped_through(&cluster, &node, &backup, &acme).await;
    opened.write(vec![note(3, "owl", None)]).await.unwrap();
    let latest = shipped_through(&cluster, &node, &backup, &acme).await;
    assert!(latest > before);
    let present = |opened: &Arc<Tenant>| {
        opened.read(|state| [1, 2, 3].map(|n| state.get(&notes(), id(n)).is_some()))
    };
    assert_eq!(present(&opened), [true, true, true]);

    let restored = node
        .restore_shipped(&acme, ShippedPoint::Position(before), RequestId::generate())
        .await
        .unwrap();
    assert_eq!(restored.restored.restore.from, before);
    assert_eq!(restored.newest_shipped, Some(latest));
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(present(&opened), [true, true, false], "as it was then");

    // The latest is the one shipped last, which the restore itself is not.
    let restored = node
        .restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(restored.restored.restore.from, latest);
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(present(&opened), [true, true, true]);
}

#[tokio::test]
async fn a_restore_from_shipped_asked_again_is_answered_as_it_was() {
    let (cluster, node, backup) = shipping_cluster();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let before = shipped_through(&cluster, &node, &backup, &acme).await;
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    shipped_through(&cluster, &node, &backup, &acme).await;
    let request = RequestId::generate();
    let asked = ShippedPoint::Position(before);
    let first = node.restore_shipped(&acme, asked, request).await.unwrap();
    let again = node.restore_shipped(&acme, asked, request).await.unwrap();
    assert_eq!(again.restored, first.restored, "not made twice");
    assert_eq!(again.newest_shipped, None, "answered from its record");
    // The same request for another point is refused, as any is.
    let other = node
        .restore_shipped(&acme, ShippedPoint::Latest, request)
        .await;
    assert!(other.is_err(), "{other:?}");
    let other = node
        .restore_shipped(
            &acme,
            ShippedPoint::Position(vellev_storage::coordinator::LogPosition(before.0 + 1)),
            request,
        )
        .await;
    assert!(other.is_err(), "a point of another position: {other:?}");
}

#[tokio::test]
async fn a_restore_from_shipped_of_what_was_not_shipped_is_refused_and_changes_nothing() {
    let (cluster, node, backup) = shipping_cluster();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let shipped = shipped_through(&cluster, &node, &backup, &acme).await;
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    let position = |n: u64| vellev_storage::coordinator::LogPosition(shipped.0 + n);
    // One committed and not shipped, and one that never was.
    for asked in [position(1), position(50)] {
        let refused = node
            .restore_shipped(&acme, ShippedPoint::Position(asked), RequestId::generate())
            .await;
        assert!(refused.is_err(), "{asked:?}: {refused:?}");
    }
    let opened = node.tenant(&acme).await.unwrap();
    assert!(opened.read(|state| state.get(&notes(), id(2)).is_some()));
}

/// The position "acme" is committed to.
async fn committed_at(cluster: &Cluster) -> LogPosition {
    let committed = cluster.coordinator.committed(&key("acme")).await;
    committed.unwrap().unwrap().log_position
}

/// Restore `name` from elsewhere without opening it, as `by` says, to the
/// backup `kept` or to what was shipped up to `at`, accepting `accepting`
/// set aside: the commit that restored it, and what came of it.
async fn restored_without_opening(
    node: &Node,
    name: &TenantId,
    by: RestoreBy,
    kept: &Backup,
    at: LogPosition,
    request: RequestId,
    accepting: Option<(LogPosition, LogPosition)>,
) -> Result<(LogPosition, Option<WithoutOpening>), NodeError> {
    match by {
        RestoreBy::Point => unreachable!("restored from elsewhere only"),
        RestoreBy::Backup => node
            .restore_backup_without_opening(name, kept.id, request, accepting)
            .await
            .map(|(restored, without)| (restored.position, without)),
        RestoreBy::Shipped => node
            .restore_shipped_without_opening(name, ShippedPoint::Position(at), request, accepting)
            .await
            .map(|restored| (restored.restored.position, restored.without_opening)),
    }
}

/// The checkpoint "acme" is committed to, whose head is one.
async fn committed_checkpoint(cluster: &Cluster) -> Manifest {
    let committed = cluster.coordinator.committed(&key("acme")).await;
    let head = committed.unwrap().unwrap().manifest.unwrap().0;
    let bytes = cluster.store.get(&head).await.unwrap();
    match decode_head(&head, &bytes).unwrap() {
        Head::Manifest(manifest) => manifest,
        Head::Log(_) => panic!("{head} is no checkpoint"),
    }
}

/// "acme" backed up, shipped, and written to since, its node shut down.
struct Since {
    cluster: Cluster,
    backup: Arc<dyn Blobs>,
    kept: Backup,
    /// The position shipped.
    at: LogPosition,
    /// The request that made the collection "more", since.
    request: RequestId,
}

impl Since {
    async fn new() -> Self {
        let (cluster, first, backup) = shipping_cluster();
        let acme = tenant("acme");
        // A collection left out of backups needs a later format.
        let format = vellev_storage::format::LEFT_OUT_FORMAT;
        cluster.coordinator.raise_format(format).await.unwrap();
        first.ready().await.unwrap();
        created_with_notes(&first, &acme).await;
        written(&first, &acme, vec![note(1, "fox", None)])
            .await
            .unwrap();
        // A checkpoint, which the restore's is to follow.
        first.tenant(&acme).await.unwrap().flush().await.unwrap();
        let kept = first.back_up(&acme).await.unwrap();
        shipped_through(&cluster, &first, &backup, &acme).await;
        let at = committed_at(&cluster).await;
        let request = RequestId::generate();
        let opened = first.tenant(&acme).await.unwrap();
        opened.write(more(request)).await.unwrap();
        written(&first, &acme, vec![note(2, "hen", None)])
            .await
            .unwrap();
        timely("the first node's shutdown", first.shutdown()).await;
        Self {
            cluster,
            backup,
            kept,
            at,
            request,
        }
    }

    async fn node(&self) -> Node {
        let node = self.cluster.node_from(Settings {
            backups: Some(self.backup.clone()),
            backups_scheduled: false,
            ..self.cluster.settings()
        });
        node.ready().await.unwrap();
        node
    }

    /// The first position a restore `by` sets aside, and the last.
    async fn aside(&self, by: RestoreBy) -> (LogPosition, LogPosition) {
        let from = match by {
            RestoreBy::Backup => self.kept.partitions[0].position,
            RestoreBy::Point | RestoreBy::Shipped => self.at,
        };
        (LogPosition(from.0 + 1), committed_at(&self.cluster).await)
    }
}

/// A batch that makes the collection "more", as `request` asks.
fn more(request: RequestId) -> Batch {
    let Mutation::CreateCollection(mut collection) = schema(EmbeddingProvider::None) else {
        unreachable!("a schema makes a collection");
    };
    collection.name = CollectionName::new("more").unwrap();
    collection.backup = false;
    Batch {
        request: Some(request),
        mutations: vec![Mutation::CreateCollection(collection)],
    }
}

#[tokio::test]
async fn a_tenant_whose_replay_panics_is_restored_from_elsewhere_once_what_is_set_aside_is_named() {
    for by in [RestoreBy::Backup, RestoreBy::Shipped] {
        let since = Since::new().await;
        let (cluster, acme) = (&since.cluster, tenant("acme"));
        let aside = since.aside(by).await;
        cluster.store.logs_panicked.store(true, Ordering::SeqCst);
        let node = since.node().await;
        let opened = node.tenant(&acme).await;
        assert!(opened.is_err(), "{by:?}: it opens");

        let request = RequestId::generate();
        let short = (aside.0, LogPosition(aside.1 .0 - 1));
        let long = (aside.0, LogPosition(aside.1 .0 + 1));
        let restore = |accepting| {
            restored_without_opening(&node, &acme, by, &since.kept, since.at, request, accepting)
        };
        for accepting in [None, Some(short), Some(long)] {
            let refused = restore(accepting).await;
            assert!(
                matches!(
                    refused,
                    Err(NodeError::SetAsideUnnamed { first, last, .. }) if (first, last) == aside
                ),
                "{by:?}, accepting {accepting:?}: {refused:?}"
            );
        }
        assert_eq!(
            committed_at(cluster).await,
            aside.1,
            "{by:?}: refused, yet committed"
        );

        let (_, without) = restore(Some(aside)).await.unwrap();

        let without = without.unwrap();
        assert_eq!(without.set_aside, Some(aside), "{by:?}");
        assert!(without.unread > 0, "{by:?}");
        assert!(!without.checkpoint_unreached, "{by:?}");
        // No id a commit it could not read made is given again.
        let manifest = committed_checkpoint(cluster).await;
        assert!(manifest.next_collection_id > 1 << 20, "{by:?}");
        // The logs still panic: what was restored replays none of them.
        let opened = timely("the open after", node.tenant(&acme)).await.unwrap();
        assert!(opened.read(|state| state.get(&notes(), id(1)).is_some()));
        assert!(opened.read(|state| state.get(&notes(), id(2)).is_none()));
    }
}

#[tokio::test]
async fn a_restore_without_opening_keeps_ids_answers_and_the_chain_and_can_be_asked_again() {
    for by in [RestoreBy::Backup, RestoreBy::Shipped] {
        let since = Since::new().await;
        let (cluster, acme) = (&since.cluster, tenant("acme"));
        let aside = since.aside(by).await;
        let node = since.node().await;
        let request = RequestId::generate();
        let restore = |accepting| {
            restored_without_opening(&node, &acme, by, &since.kept, since.at, request, accepting)
        };

        let (position, without) = restore(Some(aside)).await.unwrap();

        assert_eq!(without.unwrap().unread, 0, "{by:?}");
        assert!(position > aside.1);
        let manifest = committed_checkpoint(cluster).await;
        // "notes" and "more" were made: neither id is given again.
        assert_eq!(manifest.next_collection_id, 2, "{by:?}");
        // "more" was made left out of backups, and stays noted as such.
        assert_eq!(manifest.left_out.len(), 1, "{by:?}");
        assert!(
            manifest
                .answered
                .iter()
                .any(|(_, answered)| answered.request == since.request),
            "{by:?}"
        );
        let prev = manifest.prev.expect("the checkpoint before");
        assert!(prev.contains("/manifest/"), "{by:?}: {prev}");
        // Asked again, it is answered as it was and not made twice.
        let again = restore(Some(aside)).await.unwrap();
        assert_eq!(again, (position, None), "{by:?}");
        // The same request accepting something else asks another restore.
        let other = restore(None).await;
        assert!(
            matches!(other, Err(NodeError::Reused { .. })),
            "{by:?}: {other:?}"
        );
        // A write answered before the restore is not made again by it.
        let opened = node.tenant(&acme).await.unwrap();
        opened.write(more(since.request)).await.unwrap();
        let name = CollectionName::new("more").unwrap();
        assert!(opened.read(|state| state.collection(&name).is_none()));
    }
}

#[tokio::test]
async fn a_restore_that_reaches_no_checkpoint_gives_out_no_id_made_after_what_it_restores() {
    let since = Since::new().await;
    let (cluster, acme) = (&since.cluster, tenant("acme"));
    let aside = since.aside(RestoreBy::Backup).await;
    cluster.store.logs_panicked.store(true, Ordering::SeqCst);
    let node = since.node().await;
    let restore = |kept: Backup, accepting| {
        let (node, acme) = (node.clone(), acme.clone());
        async move {
            // Past the millisecond the last restore gave ids out from.
            tokio::time::sleep(Duration::from_millis(2)).await;
            let request = RequestId::generate();
            node.restore_backup_without_opening(&acme, kept.id, request, Some(accepting))
                .await
                .unwrap()
                .1
                .unwrap()
        }
    };
    let first = restore(since.kept.clone(), aside).await;
    assert!(!first.checkpoint_unreached);
    cluster.store.logs_panicked.store(false, Ordering::SeqCst);
    // A backup whose ids are past those passed over once, and a collection
    // made after it, which takes the next of them.
    let kept = node.back_up(&acme).await.unwrap();
    let target = committed_checkpoint(cluster).await.next_collection_id;
    let opened = node.tenant(&acme).await.unwrap();
    opened.write(more(RequestId::generate())).await.unwrap();
    let from = kept.partitions[0].position;
    let aside = (LogPosition(from.0 + 1), committed_at(cluster).await);
    cluster.store.logs_panicked.store(true, Ordering::SeqCst);
    cluster
        .store
        .checkpoints_panicked
        .store(true, Ordering::SeqCst);

    let second = restore(kept, aside).await;

    assert!(second.checkpoint_unreached);
    cluster
        .store
        .checkpoints_panicked
        .store(false, Ordering::SeqCst);
    let manifest = committed_checkpoint(cluster).await;
    // "more" took the id `target`.
    assert!(manifest.next_collection_id > target + 1);
    assert_eq!(manifest.prev, None);

    // Once more, to the older backup, with what passed ids over unread:
    // the ids given out since are passed over too.
    let opened = node.tenant(&acme).await.unwrap();
    opened.write(more(RequestId::generate())).await.unwrap();
    let taken = manifest.next_collection_id;
    let from = since.kept.partitions[0].position;
    let aside = (LogPosition(from.0 + 1), committed_at(cluster).await);
    cluster.store.logs_panicked.store(true, Ordering::SeqCst);
    cluster
        .store
        .checkpoints_panicked
        .store(true, Ordering::SeqCst);
    restore(since.kept.clone(), aside).await;
    cluster
        .store
        .checkpoints_panicked
        .store(false, Ordering::SeqCst);
    let manifest = committed_checkpoint(cluster).await;
    assert!(manifest.next_collection_id > taken);
}

#[tokio::test]
async fn a_walk_back_to_the_first_commit_counts_as_whole_without_a_checkpoint() {
    let (cluster, first, backup) = shipping_cluster();
    let acme = tenant("acme");
    created_with_notes(&first, &acme).await;
    let kept = first.back_up(&acme).await.unwrap();
    written(&first, &acme, vec![note(1, "fox", None)])
        .await
        .unwrap();
    timely("the first node's shutdown", first.shutdown()).await;
    let committed = cluster.coordinator.committed(&key("acme")).await;
    let committed = committed.unwrap().unwrap();
    let head = committed.manifest.unwrap().0;
    assert!(head.ends_with(".log"), "{head}: never a checkpoint");
    *cluster.store.panicked_file.lock().unwrap() = Some(head);
    let node = cluster.node_from(Settings {
        backups: Some(backup),
        backups_scheduled: false,
        ..cluster.settings()
    });
    let from = kept.partitions[0].position;
    let aside = (LogPosition(from.0 + 1), committed.log_position);

    let (_, without) = node
        .restore_backup_without_opening(&acme, kept.id, RequestId::generate(), Some(aside))
        .await
        .unwrap();

    let without = without.unwrap();
    assert_eq!(without.unread, 1);
    assert!(!without.checkpoint_unreached);
}

#[tokio::test]
async fn a_restore_without_opening_is_refused_where_another_node_holds_the_tenant() {
    let since = Since::new().await;
    let acme = tenant("acme");
    let aside = since.aside(RestoreBy::Backup).await;
    let holder = since.node().await;
    let held = holder.tenant(&acme).await.unwrap();
    let other = since.node().await;

    // Twice: a refusal leaves nothing behind that would refuse the next.
    for _ in 0..2 {
        let refused = other
            .restore_backup_without_opening(
                &acme,
                since.kept.id,
                RequestId::generate(),
                Some(aside),
            )
            .await;
        assert!(
            matches!(refused, Err(NodeError::Elsewhere { .. })),
            "{refused:?}"
        );
    }
    held.write(vec![note(3, "owl", None)]).await.unwrap();
}

#[tokio::test]
async fn shipping_goes_on_past_a_restore_without_opening_and_can_bring_back_what_it_set_aside() {
    let since = Since::new().await;
    let (cluster, acme) = (&since.cluster, tenant("acme"));
    let aside = since.aside(RestoreBy::Backup).await;
    let node = cluster.node_from(Settings {
        backups: Some(since.backup.clone()),
        backups_scheduled: false,
        shipping: true,
        ..cluster.settings()
    });
    node.ready().await.unwrap();
    let before = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    assert!(before.base.is_some(), "{before:?}");
    restored_without_opening(
        &node,
        &acme,
        RestoreBy::Backup,
        &since.kept,
        since.at,
        RequestId::generate(),
        Some(aside),
    )
    .await
    .unwrap();
    let after = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    assert_eq!(
        after.base, before.base,
        "the run of shipping was based again"
    );

    shipped_through(cluster, &node, &since.backup, &acme).await;
    let forward = ShippedPoint::Position(aside.1);
    let restored = node
        .restore_shipped(&acme, forward, RequestId::generate())
        .await;

    restored.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    assert!(opened.read(|state| state.get(&notes(), id(2)).is_some()));
}

#[tokio::test]
async fn a_restore_without_opening_refused_leaves_the_tenant_this_node_serves_as_it_was() {
    for by in [RestoreBy::Backup, RestoreBy::Shipped] {
        let since = Since::new().await;
        let acme = tenant("acme");
        let node = since.node().await;
        let opened = node.tenant(&acme).await.unwrap();

        let refused = restored_without_opening(
            &node,
            &acme,
            by,
            &since.kept,
            since.at,
            RequestId::generate(),
            None,
        )
        .await;

        assert!(
            matches!(refused, Err(NodeError::SetAsideUnnamed { .. })),
            "{by:?}: {refused:?}"
        );
        opened.write(vec![note(3, "owl", None)]).await.unwrap();
    }
}

#[tokio::test]
async fn nothing_is_restored_from_shipped_where_there_is_no_backup_store() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let refused = node
        .restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
        .await;
    assert!(matches!(refused, Err(NodeError::NoBackups)), "{refused:?}");
}

#[tokio::test]
async fn every_tenant_is_backed_up_once_a_day_held_or_not() {
    let cluster = Cluster::new();
    let store: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let node = cluster.node_from(Settings {
        backups: Some(store),
        ..cluster.settings()
    });
    for name in ["acme", "beta", "gamma"] {
        node.create_tenant(&tenant(name)).await.unwrap();
    }
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let elsewhere = cluster.node();
    let beta = elsewhere.tenant(&tenant("beta")).await.unwrap();
    beta.write(vec![schema(EmbeddingProvider::None), note(1, "owl", None)])
        .await
        .unwrap();
    drop(beta);
    elsewhere.shutdown().await;
    let counts = || async {
        let mut counts = Vec::new();
        for name in ["acme", "beta", "gamma"] {
            counts.push(node.backups(&tenant(name)).await.unwrap().len());
        }
        counts
    };

    node.back_up_due().await.unwrap();
    assert_eq!(
        counts().await,
        [1, 1, 0],
        "beta, held by no node, too; gamma, holding nothing, not"
    );
    node.back_up_due().await.unwrap();
    assert_eq!(counts().await, [1, 1, 0], "not due again yet");
    cluster.clock.advance(Duration::from_secs(25 * 60 * 60));
    node.back_up_due().await.unwrap();
    assert_eq!(counts().await, [2, 2, 0]);
    assert!(matches!(
        node.back_up(&tenant("gamma")).await,
        Err(NodeError::Empty(_))
    ));
    assert!(matches!(
        cluster.node().back_up(&tenant("acme")).await,
        Err(NodeError::NoBackups)
    ));
}

#[tokio::test]
async fn the_daily_backups_claim_no_tenant_that_never_committed() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(Arc::new(SlowStore::new(Duration::ZERO))),
            ..cluster.settings()
        },
    );
    node.create_tenant(&tenant("gamma")).await.unwrap();
    node.back_up_due().await.unwrap();
    node.back_up_due().await.unwrap();
    assert_eq!(coordinator.claims.load(Ordering::SeqCst), 0);
    assert_eq!(node.backups(&tenant("gamma")).await.unwrap(), []);
}

/// A store each write to which takes `slowly`, and each read of a backed
/// up file `file_reads`; the next such read once told to `stalls` the
/// whole runtime first, as a paused VM would.
#[derive(Debug)]
struct SlowStore {
    inner: ObjectBlobs,
    slowly: Duration,
    file_reads: std::sync::Mutex<Duration>,
    stalls: AtomicBool,
    /// How long each delete of a backup's complete record takes.
    deletes: std::sync::Mutex<Duration>,
    /// How many writes have begun.
    begun: AtomicUsize,
}

impl SlowStore {
    fn new(slowly: Duration) -> Self {
        Self {
            inner: ObjectBlobs::new(Arc::new(InMemory::new())),
            slowly,
            file_reads: std::sync::Mutex::new(Duration::ZERO),
            stalls: AtomicBool::new(false),
            deletes: std::sync::Mutex::new(Duration::ZERO),
            begun: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl Blobs for SlowStore {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.begun.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.slowly).await;
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.contains("/data/") {
            let delay = *self.file_reads.lock().unwrap();
            tokio::time::sleep(delay).await;
            if self.stalls.swap(false, Ordering::SeqCst) {
                std::thread::sleep(STALL);
            }
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        if key.ends_with(".backup.json") {
            let delay = *self.deletes.lock().unwrap();
            tokio::time::sleep(delay).await;
        }
        self.inner.delete(key).await
    }
}

/// A node that backs tenants up to `backups` through `coordinator`, and
/// tenant acme made and written to by another node, since stopped, so
/// that none holds it open: a test may then pause the runtime's clock. The
/// node waits a day for the backup store, so that one slow to write, as a
/// test makes it to have work outlast a claim, is not given up on.
async fn backing_up_through(
    cluster: &Cluster,
    coordinator: Arc<Unrenewing>,
    backups: Arc<dyn Blobs>,
) -> Node {
    let node = |settings: Settings| {
        Node::new(
            coordinator.clone(),
            cluster.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    };
    let writing = node(cluster.settings());
    writing.create_tenant(&tenant("acme")).await.unwrap();
    let acme = writing.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    drop(acme);
    writing.shutdown().await;
    node(Settings {
        backups: Some(backups),
        request_bounds: RequestBounds {
            store: Duration::from_secs(24 * 60 * 60),
            ..RequestBounds::default()
        },
        ..cluster.settings()
    })
}

/// Whether nobody holds a claim on backing `tenant` up, found by taking one
/// and letting it go.
async fn unclaimed(coordinator: &MemoryCoordinator, tenant: &TenantId) -> bool {
    let probe = uuid::Uuid::new_v4();
    let taken = coordinator
        .claim_backup(tenant, probe, None, LEASE)
        .await
        .unwrap();
    coordinator
        .release_backup(tenant, probe, false)
        .await
        .unwrap();
    taken
}

#[tokio::test]
async fn a_backup_whose_claim_was_taken_unheard_is_made_and_lets_the_claim_go() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing {
        losing_claim: AtomicBool::new(true),
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let node = backing_up_through(
        &cluster,
        coordinator.clone(),
        Arc::new(SlowStore::new(Duration::ZERO)),
    )
    .await;
    let backup = node.back_up(&tenant("acme")).await.unwrap();
    assert!(
        !coordinator.losing_claim.load(Ordering::SeqCst),
        "the claim was taken, and the answer saying so lost"
    );
    assert_eq!(node.backups(&tenant("acme")).await.unwrap(), [backup]);
    assert!(unclaimed(&cluster.coordinator, &tenant("acme")).await);
}

#[tokio::test]
async fn a_claim_taken_for_a_caller_who_stopped_waiting_is_let_go() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing {
        claims_slowly: Duration::from_millis(200),
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let node = backing_up_through(
        &cluster,
        coordinator.clone(),
        Arc::new(SlowStore::new(Duration::ZERO)),
    )
    .await;
    let backing = tokio::spawn({
        let node = node.clone();
        async move { node.back_up(&tenant("acme")).await }
    });
    coordinator.claimed.notified().await;
    backing.abort();

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !unclaimed(&cluster.coordinator, &tenant("acme")).await {
        assert!(
            std::time::Instant::now() < deadline,
            "the claim is still held"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        node.backups(&tenant("acme")).await.unwrap().len(),
        1,
        "the backup asked for was made all the same"
    );
}

/// Time that passes as the runtime's does, paused or not, and further by
/// however long the machine is made to sleep through: as a coordinator's
/// clock, and as a claim's.
#[derive(Debug)]
struct RuntimeClock {
    start: chrono::DateTime<Utc>,
    origin: tokio::time::Instant,
    slept: std::sync::Mutex<Duration>,
}

impl RuntimeClock {
    fn new() -> Self {
        Self {
            start: Utc.with_ymd_and_hms(2026, 10, 5, 9, 0, 0).unwrap(),
            origin: tokio::time::Instant::now(),
            slept: std::sync::Mutex::new(Duration::ZERO),
        }
    }

    fn elapsed(&self) -> Duration {
        self.origin.elapsed() + *self.slept.lock().unwrap()
    }

    /// Move on by `slept`, as a machine suspended that long finds on waking.
    fn sleep_through(&self, slept: Duration) {
        *self.slept.lock().unwrap() += slept;
    }
}

impl Clock for RuntimeClock {
    fn now(&self) -> chrono::DateTime<Utc> {
        self.start + chrono::Duration::from_std(self.elapsed()).unwrap()
    }
}

impl ClaimClock for RuntimeClock {
    fn now(&self) -> Duration {
        self.elapsed()
    }
}

/// A coordinator whose claims run out by `clock`.
fn ticking_by(clock: Arc<RuntimeClock>) -> Arc<MemoryCoordinator> {
    Arc::new(MemoryCoordinator::new(clock))
}

/// A coordinator whose claims run out in the runtime's time.
fn ticking() -> Arc<MemoryCoordinator> {
    ticking_by(Arc::new(RuntimeClock::new()))
}

/// How long a node stalls in the tests that stall one: longer than the
/// claims they hold.
const STALL: Duration = Duration::from_millis(500);

/// Something a store does once, at a point a test picks.
#[derive(Default)]
struct Hook(std::sync::Mutex<Option<futures::future::BoxFuture<'static, ()>>>);

impl Hook {
    fn set(&self, hooked: impl std::future::Future<Output = ()> + Send + 'static) {
        *self.0.lock().unwrap() = Some(Box::pin(hooked));
    }

    fn is_set(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }

    /// Do it, if it is to be done, once.
    async fn run(&self) {
        let hooked = self.0.lock().unwrap().take();
        if let Some(hooked) = hooked {
            hooked.await;
        }
    }
}

impl std::fmt::Debug for Hook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hook")
    }
}

/// A backup store that counts the writes and deletes begun once another
/// could take the claim on acme's backups, and runs a hook before the next
/// delete of a complete record, as pruning makes, and another after the
/// next write of one lands; and, once told to, loses every backed up file
/// just after the next complete record is written, as a node that stalled
/// past its claim would delete those a newer backup reuses.
#[derive(Debug)]
struct Watched {
    inner: ObjectBlobs,
    coordinator: Arc<MemoryCoordinator>,
    late: AtomicUsize,
    deleting: Hook,
    written: Hook,
    losing_files: AtomicBool,
}

impl Watched {
    fn new(coordinator: Arc<MemoryCoordinator>) -> Self {
        Self {
            inner: ObjectBlobs::new(Arc::new(InMemory::new())),
            coordinator,
            late: AtomicUsize::new(0),
            deleting: Hook::default(),
            written: Hook::default(),
            losing_files: AtomicBool::new(false),
        }
    }

    /// Count a write or delete begun if another could take the claim now.
    async fn watched(&self) {
        if unclaimed(&self.coordinator, &tenant("acme")).await {
            self.late.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[async_trait]
impl Blobs for Watched {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.watched().await;
        self.inner.put(key, bytes).await?;
        if key.ends_with(".backup.json") {
            self.written.run().await;
            if self.losing_files.swap(false, Ordering::SeqCst) {
                let kept = self.inner.list("_backups/acme/").await?;
                for file in kept.iter().filter(|kept| kept.key.contains("/data/")) {
                    self.inner.delete(&file.key).await?;
                }
            }
        }
        Ok(())
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.watched().await;
        if key.ends_with(".backup.json") {
            self.deleting.run().await;
        }
        self.inner.delete(key).await
    }
}

/// Two backups of acme kept by one node, and another node that prunes
/// them, and with them all its backups, once it takes a third: both
/// backing up to `watched` through `coordinator`, under claims measured by
/// `claims` and `claimed` long.
async fn pruned_after(
    cluster: &Cluster,
    coordinator: Arc<MemoryCoordinator>,
    watched: Arc<Watched>,
    claims: Arc<RuntimeClock>,
    claimed: Duration,
) -> (Node, Backup, Backup) {
    let node = |backups_kept| {
        Node::new(
            coordinator.clone(),
            cluster.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                backups: Some(watched.clone()),
                backups_kept,
                backup_claim: claimed,
                claim_clock: claims.clone(),
                ..cluster.settings()
            },
        )
    };
    let (keeping, pruning) = (node(Duration::from_secs(60 * 60)), node(Duration::ZERO));
    keeping.create_tenant(&tenant("acme")).await.unwrap();
    let acme = keeping.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let first = keeping.back_up(&tenant("acme")).await.unwrap();
    let second = keeping.back_up(&tenant("acme")).await.unwrap();
    (pruning, first, second)
}

#[tokio::test]
async fn a_node_that_stalls_past_its_claim_deletes_nothing_more() {
    let cluster = Cluster::new();
    let coordinator = ticking();
    let watched = Arc::new(Watched::new(coordinator.clone()));
    let claims = Arc::new(RuntimeClock::new());
    let short = Duration::from_millis(300);
    let (pruning, first, second) =
        pruned_after(&cluster, coordinator, watched.clone(), claims, short).await;

    // Pruning forgets the first two; the node stalls as it deletes the
    // first, and starts no other delete once it could be another's.
    watched.deleting.set(async { std::thread::sleep(STALL) });
    let third = pruning.back_up(&tenant("acme")).await.unwrap();
    assert!(!watched.deleting.is_set(), "a delete stalled");
    assert_eq!(
        watched.late.load(Ordering::SeqCst),
        0,
        "no write or delete begins once another could take the claim"
    );
    let left = pruning.backups(&tenant("acme")).await.unwrap();
    assert_eq!(left, [second, third], "{first:?} went as the node stalled");
}

#[tokio::test]
async fn a_node_that_sleeps_past_its_claim_deletes_nothing_more() {
    let cluster = Cluster::new();
    let (wall, claims) = (Arc::new(RuntimeClock::new()), Arc::new(RuntimeClock::new()));
    let coordinator = ticking_by(wall.clone());
    let watched = Arc::new(Watched::new(coordinator.clone()));
    let (pruning, first, second) = pruned_after(
        &cluster,
        coordinator,
        watched.clone(),
        claims.clone(),
        hold(),
    )
    .await;

    // The machine is suspended as the first is deleted: the claim's clock
    // finds the claim past when it is taken for lost, and the coordinator,
    // which went on longer, past when it ran out.
    watched.deleting.set(async move {
        claims.sleep_through(hold() - hold() / 3);
        wall.sleep_through(hold() * 2);
    });
    let third = pruning.back_up(&tenant("acme")).await.unwrap();
    assert!(!watched.deleting.is_set(), "the machine slept");
    assert_eq!(
        watched.late.load(Ordering::SeqCst),
        0,
        "no write or delete begins once another could take the claim"
    );
    let left = pruning.backups(&tenant("acme")).await.unwrap();
    assert_eq!(left, [second, third], "{first:?} went as the machine slept");
}

#[tokio::test]
async fn a_backup_whose_files_another_deleted_once_it_was_written_is_made_whole() {
    let cluster = Cluster::new();
    let coordinator = ticking();
    let watched = Arc::new(Watched::new(coordinator.clone()));
    let claims = Arc::new(RuntimeClock::new());
    let (node, ..) = pruned_after(&cluster, coordinator, watched.clone(), claims, hold()).await;

    // A node that slept past its claim deletes, as unlisted when it looked,
    // every file the newest backup reuses, just after it is written.
    watched.losing_files.store(true, Ordering::SeqCst);
    let newest = node.back_up(&tenant("acme")).await.unwrap();
    assert!(
        !watched.losing_files.load(Ordering::SeqCst),
        "the files went"
    );
    for file in newest.files() {
        let kept = format!("{}{file}", files_of(&newest));
        watched.get(&kept).await.unwrap();
    }
    let elsewhere = Cluster::new();
    let restoring = elsewhere.node_from(Settings {
        backups: Some(watched.clone()),
        ..elsewhere.settings()
    });
    restoring
        .adopt_backup(&tenant("acme"), newest.id, true, RequestId::generate())
        .await
        .unwrap();
    let opened = restoring.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(opened.read(count), 1, "the newest backup restores");
}

#[tokio::test]
async fn a_backup_that_cannot_be_made_whole_is_forgotten_and_its_run_fails() {
    let cluster = Cluster::new();
    let coordinator = ticking();
    let watched = Arc::new(Watched::new(coordinator.clone()));
    let claims = Arc::new(RuntimeClock::new());
    let (node, first, second) =
        pruned_after(&cluster, coordinator, watched.clone(), claims, hold()).await;

    // Every file the newest backup reuses is deleted just after it is
    // written, and the tenant's own store has lost them by then too.
    let primary = cluster.store.clone();
    watched.written.set(async move {
        for file in primary.list("acme/").await.unwrap() {
            primary.delete(&file.key).await.unwrap();
        }
    });
    watched.losing_files.store(true, Ordering::SeqCst);
    let failed = node.back_up(&tenant("acme")).await;
    assert!(
        !watched.losing_files.load(Ordering::SeqCst),
        "the files went"
    );
    assert!(
        matches!(
            failed,
            Err(NodeError::Storage(StorageError::Missing { .. }))
        ),
        "{failed:?}"
    );
    assert_eq!(
        node.backups(&tenant("acme")).await.unwrap(),
        [first, second],
        "a backup lacking files is not listed, and nothing is pruned by it"
    );
}

#[tokio::test]
async fn a_backup_whose_claim_is_lost_once_it_is_written_is_made_or_forgotten_with_its_tenant() {
    let cluster = Cluster::new();
    let claims = Arc::new(RuntimeClock::new());
    let coordinator = ticking();
    let watched = Arc::new(Watched::new(coordinator.clone()));
    let (node, first, second) = pruned_after(
        &cluster,
        coordinator.clone(),
        watched.clone(),
        claims.clone(),
        hold(),
    )
    .await;

    // The claim is lost just after the complete record lands: the backup
    // is made all the same.
    let losing = claims.clone();
    watched.written.set(async move {
        losing.sleep_through(hold());
        tokio::task::yield_now().await;
    });
    let made = node.back_up(&tenant("acme")).await.unwrap();
    assert_eq!(
        node.backups(&tenant("acme")).await.unwrap(),
        [first, second, made],
        "made, though, its claim lost, nothing is pruned"
    );

    // The tenant is removed, and the claim lost, just after another lands:
    // that one is forgotten all the same.
    let removing = (claims, coordinator);
    watched.written.set(async move {
        removing.1.remove(&acme()).await.unwrap();
        removing.0.sleep_through(hold());
        tokio::task::yield_now().await;
    });
    let forgotten = node.back_up(&tenant("acme")).await;
    assert!(
        matches!(forgotten, Err(NodeError::UnknownTenant(_))),
        "{forgotten:?}"
    );
    let records = watched.inner.list("_backups/acme/").await.unwrap();
    let records = records.iter().filter(|kept| kept.key.ends_with(".json"));
    assert_eq!(
        records.count(),
        3,
        "the backup of the tenant removed is forgotten"
    );
}

/// The ids of `keys`, in order.
fn key_ids(keys: &[TenantKey]) -> Vec<uuid::Uuid> {
    let mut ids: Vec<uuid::Uuid> = keys.iter().map(|key| key.id).collect();
    ids.sort();
    ids
}

/// Where the files of `backup`, and of the others its cluster took of its
/// tenant, lie.
fn files_of(backup: &Backup) -> String {
    let Backup {
        tenant,
        lineage,
        cluster,
        ..
    } = backup;
    format!("_backups/{tenant}/data/{lineage}/{cluster}/")
}

/// Whether `key` is of what the cluster that took `backup` keeps of its
/// tenant.
fn kept_with(backup: &Backup, key: &str) -> bool {
    let Backup {
        tenant,
        lineage,
        cluster,
        ..
    } = backup;
    let records = format!("_backups/{tenant}/records/{lineage}/{cluster}/");
    key.starts_with(&records) || key.starts_with(&files_of(backup))
}

/// The default claim on a backup, as a node holds it unless told
/// otherwise.
fn hold() -> Duration {
    Settings::new(NodeId::generate("node")).backup_claim
}

/// That `took`, on a clock paused part way into a test, is `expected` but
/// for less than a second, far less than any step a claim takes.
fn took_about(took: Duration, expected: Duration, why: &str) {
    assert!(
        took >= expected && took < expected + Duration::from_secs(1),
        "{why}: took {took:?}, not {expected:?}"
    );
}

/// A coordinator whose claims run out in the runtime's time, watching for
/// one lapsing while in use, with `knobs` turned; a node backing up to a
/// store each write to which takes as long as two claims last, and the
/// time a backup of acme took and what it came to.
async fn backed_up_slowly(
    knobs: impl FnOnce(&mut Unrenewing),
) -> (Arc<Unrenewing>, Duration, Result<(), NodeError>) {
    let cluster = Cluster::new();
    let mut coordinator = Unrenewing {
        watching: AtomicBool::new(true),
        ..Unrenewing::new(ticking())
    };
    knobs(&mut coordinator);
    let coordinator = Arc::new(coordinator);
    let slowly = Arc::new(SlowStore::new(hold() * 2));
    let node = backing_up_through(&cluster, coordinator.clone(), slowly).await;
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let backed_up = node.back_up(&tenant("acme")).await.map(drop);
    (coordinator, started.elapsed(), backed_up)
}

#[tokio::test]
async fn a_backup_that_outlasts_its_claim_holds_it_throughout() {
    let (coordinator, took, backed_up) = backed_up_slowly(|_| {}).await;
    backed_up.unwrap();
    assert!(took >= hold() * 4, "took {took:?}");
    assert!(coordinator.renewals.load(Ordering::SeqCst) >= 9);
    assert!(
        !coordinator.lapsed.load(Ordering::SeqCst),
        "the claim was held until it was let go"
    );
}

#[tokio::test]
async fn a_renewal_that_failed_once_and_then_succeeded_keeps_the_claim() {
    let (coordinator, _, backed_up) =
        backed_up_slowly(|knobs| knobs.renewals_failing = AtomicUsize::new(1)).await;
    backed_up.unwrap();
    assert_eq!(coordinator.renewals_failing.load(Ordering::SeqCst), 0);
    assert!(!coordinator.lapsed.load(Ordering::SeqCst));
}

/// Whether a backup that `knobs` make lose its claim after `renewed`
/// renewals, each a third of a hold after the one before, stopped a third
/// of a hold before the claim would run out after the last of them, and so
/// before it did.
async fn stops_in_time(renewed: u32, knobs: impl FnOnce(&mut Unrenewing)) {
    let (coordinator, took, backed_up) = backed_up_slowly(knobs).await;
    assert!(
        matches!(backed_up, Err(NodeError::ClaimLost(_))),
        "{backed_up:?}"
    );
    let last_asked = hold() / 3 * renewed;
    took_about(
        took,
        last_asked + hold() - hold() / 3,
        "it stops at once, with a margin",
    );
    assert!(
        !coordinator.lapsed.load(Ordering::SeqCst),
        "the claim was let go before it ran out"
    );
}

#[tokio::test]
async fn a_backup_whose_renewals_go_unanswered_stops_before_its_claim_runs_out() {
    stops_in_time(0, |knobs| {
        // The renewal asked for again after the failure would still be
        // waited for past the time to stop, were it waited for in full.
        knobs.renewals_failing = AtomicUsize::new(1);
        knobs.renewals_answered = AtomicUsize::new(0);
    })
    .await;
}

#[tokio::test]
async fn a_backup_whose_renewals_go_unanswered_after_some_were_stops_by_the_last() {
    stops_in_time(2, |knobs| knobs.renewals_answered = AtomicUsize::new(2)).await;
}

#[tokio::test]
async fn a_backup_whose_renewals_keep_failing_stops_before_its_claim_runs_out() {
    stops_in_time(0, |knobs| {
        knobs.renewals_failing = AtomicUsize::new(usize::MAX)
    })
    .await;
}

#[tokio::test]
async fn a_backup_whose_renewal_is_refused_stops_at_once() {
    let (_, took, backed_up) =
        backed_up_slowly(|knobs| knobs.renewals_refused = AtomicBool::new(true)).await;
    assert!(
        matches!(backed_up, Err(NodeError::ClaimLost(_))),
        "{backed_up:?}"
    );
    took_about(took, hold() / 3, "at the first renewal");
}

#[tokio::test]
async fn a_backup_whose_claim_is_taken_over_stops_where_it_is() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing {
        disowning: AtomicBool::new(true),
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let slowly = Arc::new(SlowStore::new(hold() * 2));
    let node = backing_up_through(&cluster, coordinator.clone(), slowly).await;
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let stopped = node.back_up(&tenant("acme")).await;
    assert!(
        matches!(stopped, Err(NodeError::ClaimLost(_))),
        "{stopped:?}"
    );
    took_about(
        started.elapsed(),
        hold() / 3,
        "at the first renewal, which found it gone",
    );
    assert_eq!(node.backups(&tenant("acme")).await.unwrap(), []);
    assert!(unclaimed(&cluster.coordinator, &tenant("acme")).await);
}

#[tokio::test]
async fn pruning_stops_once_a_renewal_finds_the_claim_lost() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(Arc::new(SlowStore::new(Duration::ZERO))),
            backups_kept: Duration::ZERO,
            ..cluster.settings()
        },
    );
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let first = node.back_up(&tenant("acme")).await.unwrap();
    // The next renewal confirms the claim before the record; the one after,
    // before the first delete, finds it lost.
    let confirming = coordinator.renewals.load(Ordering::SeqCst) + 1;
    *coordinator.disowned_after.lock().unwrap() = Some(confirming);
    let second = node.back_up(&tenant("acme")).await.unwrap();
    assert_eq!(
        node.backups(&tenant("acme")).await.unwrap(),
        [first, second],
        "the older backup is not pruned without the claim"
    );
}

#[test]
fn a_grace_below_fifteen_minutes_or_three_requests_to_the_store_is_refused() {
    let seconds = Duration::from_secs;
    // A backup claim long enough for every store here, so that nothing
    // but the grace is refused.
    let graced = |grace, store| {
        Settings {
            grace,
            backup_claim: seconds(6 * 60 * 60),
            request_bounds: RequestBounds {
                store,
                coordinator: seconds(10),
            },
            ..Settings::new(NodeId::generate("node"))
        }
        .check()
    };
    let refusal = |checked: Result<(), NodeError>| match checked {
        Err(NodeError::Settings(problem)) => problem,
        other => panic!("not refused for its settings: {other:?}"),
    };
    let just_under = |floor: Duration| floor - Duration::from_millis(1);
    let unset = Settings::new(NodeId::generate("node"));
    assert_eq!(unset.grace, seconds(60 * 60));
    unset.check().unwrap();

    // As a node is set up unless told otherwise, three requests to the
    // store take less than fifteen minutes, and fifteen minutes it is: to
    // the millisecond.
    let floor = vellev_node::LEAST_GRACE;
    assert_eq!(floor, seconds(15 * 60));
    let store = RequestBounds::default().store;
    assert_eq!(store, seconds(187));
    assert_eq!(RequestBounds::default().least_grace(), floor);
    graced(floor, store).unwrap();
    graced(floor + seconds(1), store).unwrap();
    let refused = refusal(graced(just_under(floor), store));
    assert!(refused.contains("a grace of 899.999s"), "{refused}");
    assert!(refused.contains("at least 900s"), "{refused}");
    assert!(refusal(graced(floor - seconds(1), store)).contains("at least 900s"));
    assert!(refusal(graced(Duration::ZERO, store)).contains("at least 900s"));
    // However quick the store, no less.
    graced(floor, Duration::ZERO).unwrap();
    assert!(refusal(graced(just_under(floor), Duration::ZERO)).contains("at least 900s"));

    // A store given longer for a request moves the floor up with it, to
    // three times as long.
    graced(floor, seconds(300)).unwrap();
    assert!(refusal(graced(just_under(floor), seconds(300))).contains("at least 900s"));
    graced(seconds(903), seconds(301)).unwrap();
    let refused = refusal(graced(just_under(seconds(903)), seconds(301)));
    assert!(refused.contains("at least 903s"), "{refused}");
    assert!(refused.contains("object storage, 301s"), "{refused}");
    graced(seconds(1_200), seconds(400)).unwrap();
    let refused = refusal(graced(just_under(seconds(1_200)), seconds(400)));
    assert!(refused.contains("a grace of 1199.999s"), "{refused}");
    assert!(refused.contains("at least 1200s"), "{refused}");
    assert!(refusal(graced(floor, seconds(400))).contains("at least 1200s"));
    assert!(
        refusal(graced(seconds(60 * 60), seconds(1_201))).contains("at least 3603s"),
        "the grace a node has unless told otherwise is refused too, under a store that slow"
    );

    // With a backup claim that cannot be held either, it is the grace
    // that is spoken of, as by the binary.
    let both = Settings {
        grace: Duration::ZERO,
        backup_claim: seconds(60),
        ..Settings::new(NodeId::generate("node"))
    };
    let claim = both.request_bounds.claim_problem(both.backup_claim);
    assert!(claim.unwrap().contains("a backup claim of 60s"));
    let refused = refusal(both.check());
    assert!(refused.contains("a grace of 0ns"), "{refused}");
    assert!(!refused.contains("backup claim"), "{refused}");
}

/// A merge pool too small to give each build a thread could build nothing
/// on some slot, and a negative nice would ask for a priority above the
/// process's, which the image's user may not take and which a merge never
/// needs; a nice past 19 is lower than any there is (merge note, §9.2).
/// All are refused by the settings' check, saying why, not left to panic
/// as the node starts, and what the bench asks is the same.
#[test]
fn a_merge_pool_that_cannot_run_is_refused() {
    use vellev_node::MergePool;
    use vellev_storage::MERGE_BUILDS;
    let pooled = |merge_pool| {
        Settings {
            merge_pool,
            ..Settings::new(NodeId::generate("node"))
        }
        .check()
    };
    let refusal = |checked: Result<(), NodeError>| match checked {
        Err(NodeError::Settings(problem)) => problem,
        other => panic!("not refused for its settings: {other:?}"),
    };
    pooled(MergePool::Global).unwrap();
    for (threads, nice) in [(MERGE_BUILDS, 0), (MERGE_BUILDS, 19), (16, 5), (16, 10)] {
        pooled(MergePool::Own { threads, nice }).unwrap();
    }
    for threads in 0..MERGE_BUILDS {
        let refused = refusal(pooled(MergePool::Own { threads, nice: 0 }));
        assert!(refused.contains(&format!("{threads} threads")), "{refused}");
        assert!(
            refused.contains(&format!("{MERGE_BUILDS} builds")),
            "{refused}"
        );
    }
    for nice in [-1, -20] {
        let refused = refusal(pooled(MergePool::Own { threads: 16, nice }));
        assert!(refused.contains(&format!("a nice of {nice}")), "{refused}");
        assert!(refused.contains("above the process's"), "{refused}");
    }
    let refused = refusal(pooled(MergePool::Own {
        threads: 16,
        nice: 20,
    }));
    assert!(refused.contains("a nice of 20"), "{refused}");
    assert!(refused.contains("past 19"), "{refused}");
    assert!(!refused.contains("above"), "{refused}");
    // The count a node starts with decides, whatever derived it.
    let one_build = MergePool::Own {
        threads: 1,
        nice: 0,
    };
    assert_eq!(one_build.problem(1), None);
    assert!(one_build.problem(2).is_some());
}

#[test]
fn a_backup_claim_must_outlast_a_request_and_leave_time_to_renew_it() {
    let seconds = Duration::from_secs;
    let claimed = |backup_claim, store, coordinator| {
        Settings {
            backup_claim,
            request_bounds: RequestBounds { store, coordinator },
            ..Settings::new(NodeId::generate("node"))
        }
        .check()
    };
    let refused = |checked: Result<(), NodeError>| matches!(checked, Err(NodeError::Settings(_)));
    Settings::new(NodeId::generate("node")).check().unwrap();

    // Its margin, a third of it, must outlast a request to the store and
    // what the store is given to apply one the node gave up: to the
    // millisecond, with nothing to spare at the least.
    let landed = vellev_node::LANDED_AFTER;
    assert_eq!(landed, seconds(30));
    claimed(seconds(720), seconds(210), seconds(10)).unwrap();
    let just_under = seconds(720) - Duration::from_millis(3);
    assert!(refused(claimed(just_under, seconds(210), seconds(10))));
    assert!(refused(claimed(seconds(630), seconds(210), seconds(10))));
    // However quick the store, it is given that long.
    claimed(seconds(90), Duration::ZERO, Duration::from_millis(100)).unwrap();
    assert!(refused(claimed(
        Duration::from_millis(89_997),
        Duration::ZERO,
        Duration::from_millis(100)
    )));
    // The rest must leave time for every attempt to take or renew it:
    // three of a minute, and the waits between them.
    claimed(seconds(272), seconds(1), seconds(60)).unwrap();
    assert!(refused(claimed(seconds(270), seconds(1), seconds(60))));
    assert!(refused(claimed(
        MAX_BACKUP_HOLD + seconds(3),
        seconds(1),
        seconds(1)
    )));
}

/// A backup of acme, written to, in a store of its own that another
/// cluster made.
async fn backed_up_elsewhere() -> (Arc<SlowStore>, Backup) {
    let elsewhere = Cluster::new();
    let store = Arc::new(SlowStore::new(Duration::ZERO));
    let node = elsewhere.node_from(Settings {
        backups: Some(store.clone()),
        ..elsewhere.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    for _ in 0..2 {
        node.issue_key(&tenant("acme")).await.unwrap().unwrap();
    }
    let window = Some(Duration::from_secs(2 * 60 * 60));
    assert!(node
        .set_restore_window(&tenant("acme"), window)
        .await
        .unwrap());
    let backup = node.back_up(&tenant("acme")).await.unwrap();
    assert_eq!(backup.restore_window, window);
    (store, backup)
}

/// A node of `cluster` restoring from `backups` through `coordinator`,
/// under claims a third of a second long.
fn restoring_node(
    cluster: &Cluster,
    coordinator: Arc<Unrenewing>,
    backups: Arc<SlowStore>,
) -> Node {
    Node::new(
        coordinator,
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(backups),
            backup_claim: Duration::from_millis(300),
            ..cluster.settings()
        },
    )
}

/// That `kept`, the only backup of acme in `store`, a restore of which
/// `node` of `cluster` just failed, survives daily backups and pruning for
/// days, files and all, and restores once `hidden`, a file the restore
/// lacked, if any, is back.
async fn outlives_a_failed_restore(
    cluster: &Cluster,
    node: &Node,
    store: &Arc<SlowStore>,
    kept: &Backup,
    hidden: Option<(String, Bytes)>,
) {
    node.back_up_due().await.unwrap();
    for _ in 0..3 {
        cluster.clock.advance(Duration::from_secs(25 * 60 * 60));
        node.back_up_due().await.unwrap();
    }
    assert_eq!(
        node.backups(&tenant("acme")).await.unwrap(),
        std::slice::from_ref(kept),
        "no backup is taken of the tenant the restore left empty"
    );
    if let Some((hidden, bytes)) = hidden {
        store.put(&hidden, bytes).await.unwrap();
    }
    for file in kept.files() {
        let file = format!("{}{file}", files_of(kept));
        store.get(&file).await.unwrap();
    }
    node.adopt_backup(&tenant("acme"), kept.id, true, RequestId::generate())
        .await
        .unwrap();
    let opened = node.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(opened.read(count), 1);
    let keys = cluster.coordinator.keys(&tenant("acme")).await.unwrap();
    assert_eq!(
        key_ids(&keys),
        key_ids(&kept.keys),
        "asked again, it has the keys it had"
    );
}

/// A backup of acme elsewhere, with one of its files taken out of the
/// store, and what was taken out.
async fn backed_up_elsewhere_lacking_a_file() -> (Arc<SlowStore>, Backup, (String, Bytes)) {
    let (store, kept) = backed_up_elsewhere().await;
    let hidden = format!("{}{}", files_of(&kept), kept.files().next().unwrap());
    let bytes = store.get(&hidden).await.unwrap();
    store.delete(&hidden).await.unwrap();
    (store, kept, (hidden, bytes))
}

#[tokio::test]
async fn a_backup_outlives_a_restore_that_failed_and_the_days_after_it() {
    let (store, kept, hidden) = backed_up_elsewhere_lacking_a_file().await;
    let cluster = Cluster::new();
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        backups_kept: Duration::ZERO,
        ..cluster.settings()
    });
    let failed = node
        .adopt_backup(&tenant("acme"), kept.id, true, RequestId::generate())
        .await;
    assert!(
        matches!(
            failed,
            Err(NodeError::Storage(StorageError::BackupLacks { .. }))
        ),
        "{failed:?}"
    );
    outlives_a_failed_restore(&cluster, &node, &store, &kept, Some(hidden)).await;
}

#[tokio::test]
async fn a_backup_outlives_a_restore_the_coordinator_failed() {
    let (store, kept) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store.clone()),
            backups_kept: Duration::ZERO,
            ..cluster.settings()
        },
    );
    // Everything is fetched and the adoption noted, and the commit that
    // was to make it does not land: nothing of the backup is the tenant's.
    coordinator.commits_failing.store(true, Ordering::SeqCst);
    let failed = node
        .adopt_backup(&tenant("acme"), kept.id, true, RequestId::generate())
        .await;
    assert!(failed.is_err(), "{failed:?}");
    coordinator.commits_failing.store(false, Ordering::SeqCst);
    let now = cluster.coordinator.identity(&tenant("acme")).await.unwrap();
    let now = now.unwrap();
    assert!(!now.committed && now.lineage != kept.lineage, "{now:?}");
    assert_eq!(cluster.coordinator.keys(&tenant("acme")).await.unwrap(), []);
    let window = cluster.coordinator.restore_window(&tenant("acme")).await;
    assert_eq!(window.unwrap(), None);
    outlives_a_failed_restore(&cluster, &node, &store, &kept, None).await;
}

fn acme() -> PartitionKey {
    PartitionKey {
        tenant: tenant("acme"),
        partition: Partition::DEFAULT,
    }
}

#[tokio::test]
async fn a_restore_whose_claim_is_lost_while_it_fetches_files_stops_before_its_commit() {
    let (store, backup) = backed_up_elsewhere().await;
    *store.file_reads.lock().unwrap() = Duration::from_secs(2);
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing {
        disowning: AtomicBool::new(true),
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let node = restoring_node(&cluster, coordinator, store);
    let stopped = node
        .adopt_backup(&tenant("acme"), backup.id, true, RequestId::generate())
        .await;
    assert!(
        matches!(stopped, Err(NodeError::ClaimLost(_))),
        "{stopped:?}"
    );
    let committed = cluster.coordinator.committed(&acme()).await.unwrap();
    assert_eq!(
        committed.and_then(|committed| committed.manifest),
        None,
        "nothing was committed"
    );
    let probe = uuid::Uuid::new_v4();
    let day = Some(Duration::from_secs(24 * 60 * 60));
    assert!(
        cluster
            .coordinator
            .claim_backup(&tenant("acme"), probe, day, LEASE)
            .await
            .unwrap(),
        "a restore that failed is not noted as a backup of the tenant's own data"
    );
}

#[tokio::test]
async fn a_restore_whose_claim_runs_out_as_its_last_file_arrives_makes_no_commit() {
    let (store, backup) = backed_up_elsewhere().await;
    store.stalls.store(true, Ordering::SeqCst);
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = restoring_node(&cluster, coordinator, store.clone());
    let stopped = node
        .adopt_backup(&tenant("acme"), backup.id, true, RequestId::generate())
        .await;
    assert!(!store.stalls.load(Ordering::SeqCst), "the fetch stalled");
    assert!(
        matches!(stopped, Err(NodeError::ClaimLost(_))),
        "{stopped:?}"
    );
    let committed = cluster.coordinator.committed(&acme()).await.unwrap();
    assert_eq!(
        committed.and_then(|committed| committed.manifest),
        None,
        "nothing was committed"
    );
}

#[tokio::test]
async fn a_request_to_the_backup_store_is_given_up_once_it_took_as_long_as_one_may() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let bound = Duration::from_secs(2);
    let slowly: Arc<dyn Blobs> = Arc::new(SlowStore::new(bound * 30));
    backing_up_through(&cluster, coordinator, slowly.clone()).await;
    let node = cluster.node_from(Settings {
        backups: Some(slowly),
        request_bounds: RequestBounds {
            store: bound,
            ..RequestBounds::default()
        },
        ..cluster.settings()
    });
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let given_up = node.back_up(&tenant("acme")).await;
    assert!(
        matches!(given_up, Err(NodeError::Storage(StorageError::Blob { .. }))),
        "{given_up:?}"
    );
    took_about(started.elapsed(), bound, "the first write is given up");
    assert!(unclaimed(&cluster.coordinator, &tenant("acme")).await);
}

#[tokio::test]
async fn a_restore_whose_claim_is_lost_once_its_commit_began_runs_to_its_end() {
    let (store, backup) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing {
        disowning_on_commit: AtomicBool::new(true),
        commits_slowly: Duration::from_secs(1),
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let node = restoring_node(&cluster, coordinator.clone(), store);
    let restored = node
        .adopt_backup(&tenant("acme"), backup.id, true, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(restored.restore.from, backup.position());
    let position = restored.position;
    assert!(
        coordinator.disowning.load(Ordering::SeqCst),
        "the claim was lost while the commit ran"
    );
    let committed = cluster
        .coordinator
        .committed(&acme())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed.log_position, position);
    let opened = node.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(opened.read(count), 1);
}

/// The keys under `prefix` in `store`.
async fn listed(store: &Arc<dyn Blobs>, prefix: &str) -> Vec<String> {
    let listed = store.list(prefix).await.unwrap();
    listed.into_iter().map(|listed| listed.key).collect()
}

/// What backing up acme, written to, leaves in the backup store when the
/// tenant is removed, and with `made_again` made again, while it copies.
async fn backed_up_while_removed(made_again: bool) -> (Cluster, Node, Arc<dyn Blobs>) {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing {
        made_again,
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let store: Arc<dyn Blobs> = Arc::new(SlowStore::new(Duration::ZERO));
    let node = backing_up_through(&cluster, coordinator.clone(), store.clone()).await;
    coordinator.removing.store(true, Ordering::SeqCst);
    let refused = node.back_up(&tenant("acme")).await;
    assert!(
        matches!(refused, Err(NodeError::UnknownTenant(_))),
        "{refused:?}"
    );
    assert_eq!(node.backups(&tenant("acme")).await.unwrap(), []);
    let left = listed(&store, "_backups/acme/").await;
    assert!(
        !left.is_empty() && left.iter().all(|key| key.contains("/data/")),
        "its record is forgotten, and its files left where they lie: {left:?}"
    );
    (cluster, node, store)
}

#[tokio::test]
async fn a_backup_of_a_tenant_made_again_while_it_copied_leaves_its_files_to_the_look_over() {
    let (cluster, node, store) = backed_up_while_removed(true).await;
    assert!(unclaimed(&cluster.coordinator, &tenant("acme")).await);

    // The tenant made since is backed up beside what was left, and the
    // look over the one purged takes that and nothing of this one's.
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(2, "hen", None)])
        .await
        .unwrap();
    let own = node.back_up(&tenant("acme")).await.unwrap();
    cluster.clock.advance(LOOKED_OVER_EVERY);
    node.purge_due().await.unwrap();
    let left = listed(&store, "_backups/acme/").await;
    assert!(
        left.iter().all(|key| kept_with(&own, key)),
        "only its own is left: {left:?}"
    );
    assert_eq!(node.backups(&tenant("acme")).await.unwrap(), [own]);
}

#[tokio::test]
async fn a_backup_of_a_tenant_removed_while_it_copied_leaves_its_files_to_the_purge() {
    let (cluster, node, store) = backed_up_while_removed(false).await;
    cluster.clock.advance(hold());
    node.purge_due().await.unwrap();
    assert_eq!(listed(&store, "_backups/acme/").await, [] as [String; 0]);
}

#[tokio::test]
async fn every_node_drops_what_it_cached_of_a_purged_tenant_not_made_again() {
    let cluster = Cluster::new();
    let (purging, other) = (cluster.node(), cluster.node());
    for name in ["gone", "back"] {
        purging.create_tenant(&tenant(name)).await.unwrap();
        purging.drop_tenant(&tenant(name)).await.unwrap();
    }
    purging.purge_due().await.unwrap();
    purging.create_tenant(&tenant("back")).await.unwrap();
    cluster.store.forgotten.lock().unwrap().clear();

    other.purge_due().await.unwrap();
    other.purge_due().await.unwrap();
    assert_eq!(
        *cluster.store.forgotten.lock().unwrap(),
        ["gone/"],
        "once, and not of the tenant made again"
    );
}

#[tokio::test(start_paused = true)]
async fn a_restore_stopped_after_its_commit_landed_is_answered_as_made() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = node_leasing(&cluster, coordinator.clone(), LEASE);
    let acme = tenant("acme");
    let kept = restorable(&node, &acme).await;
    let point = Point::Position(kept.position);
    let committed = || async {
        let committed = cluster.coordinator.committed(&key("acme")).await;
        committed.unwrap().unwrap().log_position
    };
    let before = committed().await;

    // The restore's commit lands and its answer never comes; the node lets
    // the tenant go meanwhile.
    coordinator.hang_after_commit.store(true, Ordering::SeqCst);
    let request = RequestId::generate();
    let restoring = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move { node.restore(&acme, point, request).await }
    });
    soon(coordinator.landed.notified()).await;
    let landed = committed().await;
    assert!(landed > before, "the restore is committed");
    node.shutdown().await;
    let stopped = soon(restoring).await.unwrap().unwrap();
    assert_eq!(stopped.position, landed, "told as it was made");

    // Another node finds the tenant put back, and the request answered.
    let second = cluster.node();
    let opened = second.tenant(&acme).await.unwrap();
    assert_eq!(opened.read(count), 1);
    opened.write(vec![note(3, "owl", None)]).await.unwrap();
    assert_eq!(
        second.restore(&acme, point, request).await.unwrap(),
        stopped
    );
    assert_eq!(second.tenant(&acme).await.unwrap().read(count), 2);
}

/// Whether `failure` tells its caller that what it asked for may or may
/// not have been made.
fn unknown(failure: &NodeError) -> bool {
    matches!(failure, NodeError::Storage(StorageError::Shared(_)))
}

#[tokio::test(start_paused = true)]
async fn a_restore_whose_commit_is_never_answered_is_told_as_unknown_not_as_unmade() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let node = node_leasing(&cluster, coordinator.clone(), LEASE);
    let acme = tenant("acme");
    let kept = restorable(&node, &acme).await;
    let point = Point::Position(kept.position);
    let request = RequestId::generate();

    // Given up after every try of it: it was not made, which the node
    // cannot know of a commit it has no answer to.
    coordinator.unanswered_commits.store(true, Ordering::SeqCst);
    let given_up = soon(node.restore(&acme, point, request)).await.unwrap_err();
    assert!(unknown(&given_up), "{given_up:?}");
    assert!(matches!(
        &given_up,
        NodeError::Storage(failure)
            if matches!(failure.root(), StorageError::Coordinator(CoordinatorError::Backend(_)))
    ));

    // And stopped while it waits for the answer: unknown no less.
    let restoring = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move { node.restore(&acme, point, request).await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!restoring.is_finished());
    node.shutdown().await;
    let stopped = soon(restoring).await.unwrap().unwrap_err();
    assert!(unknown(&stopped), "{stopped:?}");

    // Asked again by its name it is made, once.
    let second = cluster.node();
    let restored = second.restore(&acme, point, request).await.unwrap();
    assert_eq!(
        second.restore(&acme, point, request).await.unwrap(),
        restored
    );
    assert_eq!(second.tenant(&acme).await.unwrap().read(count), 1);
}

/// A node that backs up to a store of its own, over a coordinator that
/// can be made to go wrong, with tenant acme backed up when it held one
/// note and holding two since.
async fn backed_up(cluster: &Cluster) -> (Node, Arc<Unrenewing>, Settings, uuid::Uuid) {
    let store: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let coordinator = Arc::new(Unrenewing::slow(
        cluster.coordinator.clone(),
        Duration::ZERO,
    ));
    let settings = Settings {
        backups: Some(store),
        ..cluster.settings()
    };
    let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        embedders,
        settings.clone(),
    );
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let backup = node.back_up(&acme).await.unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    (node, coordinator, settings, backup.id)
}

#[tokio::test]
async fn a_restore_from_a_backup_whose_commit_is_refused_says_so_and_lets_its_claim_go() {
    let cluster = Cluster::new();
    let (node, coordinator, _, backup) = backed_up(&cluster).await;
    let acme = tenant("acme");
    let request = RequestId::generate();

    coordinator.refused_restores.store(true, Ordering::SeqCst);
    let refused = node.restore_backup(&acme, backup, request).await;
    let refused = refused.unwrap_err();
    assert!(
        matches!(
            &refused,
            NodeError::Storage(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
        ),
        "told as it was refused: {refused:?}"
    );

    // Nothing holds the tenant's backups: it is restored at once when
    // asked again, and may be backed up.
    coordinator.refused_restores.store(false, Ordering::SeqCst);
    node.restore_backup(&acme, backup, request).await.unwrap();
    assert_eq!(node.tenant(&acme).await.unwrap().read(count), 1);
    node.back_up(&acme).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_restore_from_a_backup_stopped_under_way_lets_its_claim_go() {
    let cluster = Cluster::new();
    let (node, coordinator, settings, backup) = backed_up(&cluster).await;
    let acme = tenant("acme");
    let request = RequestId::generate();

    // The restore's commit is never answered, and the node lets the tenant
    // go while it waits.
    coordinator.unanswered_commits.store(true, Ordering::SeqCst);
    let restoring = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move { node.restore_backup(&acme, backup, request).await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!restoring.is_finished());
    node.shutdown().await;
    assert!(soon(restoring).await.unwrap().is_err());
    coordinator
        .unanswered_commits
        .store(false, Ordering::SeqCst);

    // The claim went with it, not hours later: another node restores the
    // tenant as soon as it is asked.
    let second = cluster.node_from(Settings {
        node: NodeId::generate("node"),
        ..settings
    });
    soon(second.restore_backup(&acme, backup, request))
        .await
        .unwrap();
    assert_eq!(second.tenant(&acme).await.unwrap().read(count), 1);
}

#[tokio::test(start_paused = true)]
async fn a_delete_by_filter_is_charged_for_every_object_it_deleted() {
    let cluster = Cluster::new();
    let node = cluster.node_from(Settings {
        writes_per_second: Some(100.0),
        ..cluster.settings()
    });
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let foxes: Vec<_> = (0..40).map(|n| note(n, "fox", None)).collect();
    opened.write(foxes).await.unwrap();

    // Let through as one write, of the 59 it may still make this second,
    // and then owing one for each of the forty it deleted.
    let every_fox = Mutation::DeleteWhere {
        limit: None,
        collection: notes(),
        filter: vellev_storage::Filter::Eq {
            property: "title".into(),
            value: json!("fox"),
        },
    };
    let deleted = opened.write(vec![every_fox]).await.unwrap();
    assert_eq!(deleted.outcomes, vec![vellev_storage::Outcome::Deleted(40)]);
    let hens: Vec<_> = (0..30).map(|n| note(n, "hen", None)).collect();
    let turned_away = opened.write(hens.clone()).await;
    assert!(
        matches!(turned_away, Err(NodeError::Limited { .. })),
        "{turned_away:?}"
    );
    opened.write(hens[..10].to_vec()).await.unwrap();
}

#[tokio::test]
async fn a_collection_the_node_cannot_embed_for_is_not_made_but_one_there_already_is_left_be() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.create_tenant(&tenant("acme")).await.unwrap();
    // A collection this build cannot run the model of, as a node of
    // another build would have made it: written straight to the store.
    let unrunnable = || schema(EmbeddingProvider::Local);
    let key = PartitionKey {
        tenant: tenant("acme"),
        partition: Partition::DEFAULT,
    };
    let other_build = NodeId::generate("node");
    let acquired = cluster.coordinator.acquire(&key, &other_build, LEASE);
    let Acquired::Lease { lease, committed } = acquired.await.unwrap() else {
        panic!("nobody holds the tenant yet");
    };
    let coordinator: Arc<dyn Coordinator> = cluster.coordinator.clone();
    let writer = Writer::open(cluster.store.clone(), coordinator, lease, &committed)
        .await
        .unwrap();
    writer.commit(vec![unrunnable()]).await.unwrap();
    cluster.clock.advance(LEASE);

    let acme = node.tenant(&tenant("acme")).await.unwrap();
    let again = acme.write(vec![unrunnable()]).await.unwrap();
    assert_eq!(
        again.outcomes,
        [Outcome::Unchanged],
        "made again as it is, it changes nothing"
    );
    let no_such_model = |refused: Result<_, NodeError>| matches!(refused, Err(NodeError::NoSuchModel(reason)) if reason == "stand-in cannot be run locally");
    let Mutation::CreateCollection(mut changed) = unrunnable() else {
        unreachable!("a schema makes a collection");
    };
    changed.embedding.query_prefix = None;
    let clash = acme.write(vec![Mutation::CreateCollection(changed)]).await;
    assert!(
        matches!(
            &clash,
            Err(NodeError::Storage(error))
                if matches!(error.root(), StorageError::CollectionExists(_))
        ),
        "made otherwise, it clashes with what is stored, whatever its model: {clash:?}"
    );
    let dropped_and_made = vec![Mutation::DropCollection(notes()), unrunnable()];
    assert!(
        no_such_model(acme.write(dropped_and_made).await),
        "dropped and made in one batch, it would be made, and is not"
    );
    let Mutation::CreateCollection(mut elsewhere) = unrunnable() else {
        unreachable!("a schema makes a collection");
    };
    elsewhere.name = CollectionName::new("others").unwrap();
    assert!(no_such_model(
        acme.write(vec![Mutation::CreateCollection(elsewhere.clone())])
            .await
    ));
    let others = CollectionName::new("others").unwrap();
    assert!(acme.read(|state| state.collection(&others).is_none()));
    assert!(acme.read(|state| state.collection(&notes()).is_some()));

    // In the collection that is there, it is this build that cannot run
    // the model, not the writer of an object who is at fault.
    let unembedded = acme.write(vec![note(1, "fox", None)]).await;
    assert!(
        matches!(
            &unembedded,
            Err(NodeError::Storage(error)) if matches!(
                error.root(),
                StorageError::Embedding { lasting: Some(vellev_core::ModelFault::Build), .. }
            )
        ),
        "{unembedded:?}"
    );

    // A request answered already is answered as it was, and what it is
    // sent with the second time is not looked at.
    let request = Some(vellev_core::RequestId::generate());
    let mut supplied = elsewhere.clone();
    supplied.embedding.provider = EmbeddingProvider::None;
    let made = acme
        .write(Batch {
            request,
            mutations: vec![Mutation::CreateCollection(supplied)],
        })
        .await
        .unwrap();
    assert_eq!(made.outcomes, [Outcome::Applied]);
    // Not the collection just made, which would clash, but one that is
    // not there and could not be made.
    elsewhere.name = CollectionName::new("third").unwrap();
    let again = acme
        .write(Batch {
            request,
            mutations: vec![Mutation::CreateCollection(elsewhere.clone())],
        })
        .await
        .unwrap();
    assert!(no_such_model(
        acme.write(vec![Mutation::CreateCollection(elsewhere)])
            .await
    ));
    assert_eq!(
        (again.position, again.outcomes),
        (made.position, made.outcomes)
    );
}
/// A backup store that runs a hook once just before the first backed up
/// file lands, its bytes read already, as a put in flight is, and another
/// once just before the first delete.
#[derive(Debug)]
struct Hooked {
    inner: ObjectBlobs,
    before_file: Hook,
    before_delete: Hook,
}

impl Hooked {
    fn new() -> Self {
        Self {
            inner: ObjectBlobs::new(Arc::new(InMemory::new())),
            before_file: Hook::default(),
            before_delete: Hook::default(),
        }
    }
}

#[async_trait]
impl Blobs for Hooked {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/data/") {
            self.before_file.run().await;
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.before_delete.run().await;
        self.inner.delete(key).await
    }
}

/// What is left in the backup store of a node reading tenants through
/// `blobs`, of acme: removed, and purged by another node once a backup
/// claim has run out, all while the node has the first file of a backup of
/// it on the way to the backup store, a stall that long its own clock does
/// not see. Returns the node and the backup store too.
async fn left_by_a_backup_outliving_the_purge(
    cluster: &Cluster,
    blobs: Arc<dyn Blobs>,
) -> (Node, Arc<dyn Blobs>, Vec<String>) {
    let store = Arc::new(Hooked::new());
    let settings = || Settings {
        backups: Some(store.clone()),
        ..cluster.settings()
    };
    let node = Node::new(
        cluster.coordinator.clone(),
        blobs,
        Arc::new(Embedders::new(EmbedSettings::default())),
        settings(),
    );
    let other = cluster.node_from(settings());
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    acme.flush().await.unwrap();
    acme.write(vec![note(2, "hen", None)]).await.unwrap();
    drop(acme);

    let clock = cluster.clock.clone();
    store.before_file.set(async move {
        other.drop_tenant(&tenant("acme")).await.unwrap();
        clock.advance(hold());
        other.purge_due().await.unwrap();
    });
    let backed_up = node.back_up(&tenant("acme")).await;
    assert!(!store.before_file.is_set(), "the purge ran mid-backup");
    assert!(backed_up.is_err(), "{backed_up:?}");
    assert!(
        cluster.store.list("acme/").await.unwrap().is_empty(),
        "the tenant's files were purged"
    );
    let store: Arc<dyn Blobs> = store;
    let left = listed(&store, "_backups/acme/").await;
    (node, store, left)
}

/// That a pass of `node`'s purging deletes what a backup left of acme in
/// `store` after its purge, and that acme can then be made again.
async fn is_purged_again(cluster: &Cluster, node: &Node, store: &Arc<dyn Blobs>) {
    node.purge_due().await.unwrap();
    assert!(
        !listed(store, "_backups/acme/").await.is_empty(),
        "purged a moment ago, it is not looked over yet"
    );
    cluster.clock.advance(LOOKED_OVER_EVERY);
    node.purge_due().await.unwrap();
    assert_eq!(
        listed(store, "_backups/acme/").await,
        [] as [String; 0],
        "removing a tenant removes everything kept of it"
    );
    assert!(cluster.store.list("acme/").await.unwrap().is_empty());
    node.create_tenant(&tenant("acme")).await.unwrap();
}

#[tokio::test]
async fn a_backup_that_outlives_its_tenants_purge_leaves_nothing_for_long() {
    let cluster = Cluster::new();
    let (node, store, left) =
        left_by_a_backup_outliving_the_purge(&cluster, cluster.store.clone()).await;
    assert_eq!(
        left.len(),
        1,
        "the file on its way when the purge ran: {left:?}"
    );
    is_purged_again(&cluster, &node, &store).await;
}

#[tokio::test]
async fn a_backup_fed_by_its_nodes_cache_after_its_tenants_purge_leaves_nothing_for_long() {
    let cluster = Cluster::new();
    let cache = tempfile::tempdir().unwrap();
    let cached = Arc::new(CachedBlobs::new(cluster.store.clone(), cache.path()));
    let (node, store, left) = left_by_a_backup_outliving_the_purge(&cluster, cached).await;
    assert!(
        left.len() > 1,
        "every file, read from the cache though the store had lost it: {left:?}"
    );
    is_purged_again(&cluster, &node, &store).await;
}

#[tokio::test]
async fn a_purge_is_done_only_once_it_finds_nothing_left() {
    let cluster = Cluster::new();
    let store = Arc::new(Hooked::new());
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    drop(acme);
    let backup = node.back_up(&tenant("acme")).await.unwrap();
    node.drop_tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(hold());

    // A file lands while the purge deletes what it found.
    let late = (store.clone(), format!("{}late", files_of(&backup)));
    store.before_delete.set(async move {
        late.0
            .inner
            .put(&late.1, Bytes::from("late"))
            .await
            .unwrap();
    });
    node.purge_due().await.unwrap();
    assert!(!store.before_delete.is_set(), "a file landed mid-purge");
    let store: Arc<dyn Blobs> = store;
    assert_eq!(listed(&store, "_backups/acme/").await, [] as [String; 0]);
    node.create_tenant(&tenant("acme")).await.unwrap();
}

#[tokio::test]
async fn a_tenant_is_not_purged_while_a_backup_of_it_could_hold_its_claim() {
    let cluster = Cluster::new();
    let store: Arc<dyn Blobs> = Arc::new(Hooked::new());
    let node = cluster.node_from(Settings {
        backups: Some(store),
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    node.drop_tenant(&tenant("acme")).await.unwrap();

    cluster.clock.advance(hold() - Duration::from_secs(1));
    node.purge_due().await.unwrap();
    assert!(
        node.create_tenant(&tenant("acme")).await.is_err(),
        "not purged yet"
    );
    cluster.clock.advance(Duration::from_secs(1));
    node.purge_due().await.unwrap();
    node.create_tenant(&tenant("acme")).await.unwrap();
}

#[tokio::test]
async fn a_purged_tenant_is_looked_over_again_now_and_then_while_it_is_not_made_again() {
    let cluster = Cluster::new();
    let node = cluster.node();
    for name in ["gone", "back"] {
        node.create_tenant(&tenant(name)).await.unwrap();
        node.drop_tenant(&tenant(name)).await.unwrap();
    }
    node.purge_due().await.unwrap();
    node.create_tenant(&tenant("back")).await.unwrap();
    node.purge_due().await.unwrap();

    for name in ["gone", "back"] {
        cluster
            .store
            .put(&format!("{name}/0/log/late"), Bytes::from("late"))
            .await
            .unwrap();
    }
    let left = || async {
        let mut left = Vec::new();
        for name in ["gone", "back"] {
            let files = cluster.store.list(&format!("{name}/")).await.unwrap();
            left.push(!files.is_empty());
        }
        left
    };
    node.purge_due().await.unwrap();
    assert_eq!(left().await, [true, true], "looked over a moment ago");

    cluster.clock.advance(LOOKED_OVER_EVERY);
    node.purge_due().await.unwrap();
    assert_eq!(
        left().await,
        [false, true],
        "what is left of the tenant made again is its own"
    );
    node.purge_due().await.unwrap();
    node.create_tenant(&tenant("gone")).await.unwrap();
}

/// A store of backups, in memory.
fn backup_store() -> Arc<dyn Blobs> {
    Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))
}

/// A node of `cluster` backing tenants up to `store`.
fn backing_up_to(cluster: &Cluster, store: Arc<dyn Blobs>) -> Node {
    cluster.node_from(Settings {
        backups: Some(store),
        ..cluster.settings()
    })
}

/// Note `n` written, as `title`, to acme as it is now on `node`, by a
/// schema made with it.
async fn noted(node: &Node, n: u64, title: &str) {
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(n, title, None)])
        .await
        .unwrap();
}

/// Which of notes 1 and 2 acme holds on `node`.
async fn notes_held(node: &Node) -> [bool; 2] {
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.read(|state| [1, 2].map(|n| state.get(&notes(), id(n)).is_some()))
}

#[tokio::test]
async fn a_tenant_made_again_under_a_name_neither_sees_restores_nor_inherits_the_one_before() {
    let cluster = Cluster::new();
    let store = backup_store();
    let node = backing_up_to(&cluster, store.clone());
    let acme = tenant("acme");
    // The acme before: one customer's.
    node.create_tenant(&acme).await.unwrap();
    noted(&node, 1, "old secret").await;
    let old_key = node.issue_key(&acme).await.unwrap().unwrap();
    let old = node.back_up(&acme).await.unwrap();
    // What a backup's writes, given up on or sent by a guest then paused,
    // land later: all of it, at worst.
    let mut late = Vec::new();
    for key in listed(&store, "_backups/acme/").await {
        late.push((key.clone(), store.get(&key).await.unwrap()));
    }
    node.drop_tenant(&acme).await.unwrap();
    cluster.clock.advance(hold());
    node.purge_due().await.unwrap();
    assert_eq!(listed(&store, "_backups/acme/").await, [] as [String; 0]);

    // The acme after: another customer's.
    node.create_tenant(&acme).await.unwrap();
    for (key, bytes) in late {
        store.put(&key, bytes).await.unwrap();
    }
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        std::slice::from_ref(&old),
        "never written to, it is shown what whoever runs the cluster may have it take up"
    );
    let refused = node
        .restore_backup(&acme, old.id, RequestId::generate())
        .await;
    assert!(
        matches!(refused, Err(NodeError::UnknownBackup(..))),
        "nor restored: {refused:?}"
    );
    assert_eq!(notes_held(&node).await, [false, false]);
    assert_eq!(node.keys(&acme).await.unwrap(), [], "nor are its keys");
    assert_eq!(node.key_tenant(&old_key.secret).await.unwrap(), None);

    // Written to, it is not taken for the one before whoever asks, and is
    // shown none but its own.
    noted(&node, 2, "new").await;
    assert_eq!(node.backups(&acme).await.unwrap(), []);
    let refused = node
        .adopt_backup(&acme, old.id, true, RequestId::generate())
        .await;
    assert!(matches!(refused, Err(NodeError::NotLost(_))), "{refused:?}");
    assert_eq!(notes_held(&node).await, [false, true]);
    assert_eq!(node.keys(&acme).await.unwrap(), []);
    let own = node.back_up(&acme).await.unwrap();
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        std::slice::from_ref(&own)
    );

    // And what landed late of the one before goes when it is looked over,
    // with nothing of this one's.
    cluster.clock.advance(LOOKED_OVER_EVERY);
    node.purge_due().await.unwrap();
    let left = listed(&store, "_backups/acme/").await;
    assert!(left.iter().all(|key| kept_with(&own, key)), "{left:?}");
    node.restore_backup(&acme, own.id, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(notes_held(&node).await, [false, true]);
}

#[tokio::test]
async fn a_cluster_that_lost_a_tenant_takes_it_up_again_from_a_backup_only_when_asked_to_adopt() {
    let (store, backup) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    let acme = tenant("acme");
    let identity = || async { cluster.coordinator.identity(&acme).await.unwrap() };
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        std::slice::from_ref(&backup),
        "what is kept under the name of a tenant it does not have"
    );
    let refused = node
        .restore_backup(&acme, backup.id, RequestId::generate())
        .await;
    assert!(
        matches!(refused, Err(NodeError::UnknownTenant(_))),
        "{refused:?}"
    );
    let refused = node
        .adopt_backup(&acme, uuid::Uuid::new_v4(), true, RequestId::generate())
        .await;
    assert!(
        matches!(refused, Err(NodeError::UnknownBackup(..))),
        "{refused:?}"
    );
    assert_eq!(identity().await, None, "no tenant is made unasked");

    let adopted = node
        .adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(adopted.restore.from, backup.position());
    let taken_up = identity().await.unwrap();
    assert_eq!(taken_up.lineage, backup.lineage);
    assert_eq!(notes_held(&node).await, [true, false]);
    let keys = node.keys(&acme).await.unwrap();
    assert_eq!(key_ids(&keys), key_ids(&backup.keys));
    assert_eq!(
        cluster.coordinator.restore_window(&acme).await.unwrap(),
        backup.restore_window
    );

    // It goes on as the tenant it was: it backs up under its lineage and
    // this cluster's id, and what either cluster took of it is its own.
    let next = node.back_up(&acme).await.unwrap();
    assert_eq!(next.lineage, backup.lineage);
    assert_ne!(next.cluster, backup.cluster);
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        [backup.clone(), next.clone()]
    );
    node.restore_backup(&acme, backup.id, RequestId::generate())
        .await
        .unwrap();
    // Written to, it takes nothing up again, its own or not: a restore of
    // its own keeps the keys it has now.
    let refused = node
        .adopt_backup(&acme, next.id, true, RequestId::generate())
        .await;
    assert!(matches!(refused, Err(NodeError::NotLost(_))), "{refused:?}");
}

/// DW-667: a backup holds the log written since the tenant's last
/// checkpoint, so that every write acknowledged before it comes back in a
/// fresh cluster, though nothing flushed it.
#[tokio::test]
async fn a_backup_of_a_tenant_not_flushed_since_its_last_writes_brings_them_back_in_a_fresh_cluster(
) {
    let (store, backup) = backed_up_elsewhere_with_a_segment().await;
    assert!(
        backup.files().any(|key| key.contains("/log/")),
        "the backup lists the log written since the segment: {:?}",
        backup.files().collect::<Vec<_>>()
    );
    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store);
    node.adopt_backup(&tenant("acme"), backup.id, true, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(
        notes_held(&node).await,
        [true, true],
        "the note flushed into the segment, and the one written after it"
    );
}

#[tokio::test]
async fn a_tenant_never_written_to_takes_up_a_backup_when_asked_and_not_while_its_name_is_purged() {
    let (store, backup) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    let acme = tenant("acme");
    // A tenant of the name here, another's, removed: its purge takes
    // nothing of the backup, which is of another lineage.
    node.create_tenant(&acme).await.unwrap();
    node.drop_tenant(&acme).await.unwrap();
    let refused = node
        .adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await;
    let Err(NodeError::Purging { wait, .. }) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(
        wait,
        hold() + cluster.settings().purges_looked_for_every,
        "until its purge is due, and a node next looks for purges"
    );
    cluster.clock.advance(hold() / 3);
    let refused = node.create_tenant(&acme).await;
    let Err(NodeError::Purging { wait, .. }) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(
        wait,
        hold() - hold() / 3 + cluster.settings().purges_looked_for_every
    );
    cluster.clock.advance(hold());
    node.purge_due().await.unwrap();
    cluster.clock.advance(LOOKED_OVER_EVERY);
    node.purge_due().await.unwrap();
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        std::slice::from_ref(&backup)
    );

    // Made, and never written to, it is shown what it may take up, and
    // takes it up only when asked to adopt it.
    node.create_tenant(&acme).await.unwrap();
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        std::slice::from_ref(&backup)
    );
    let refused = node
        .restore_backup(&acme, backup.id, RequestId::generate())
        .await;
    assert!(
        matches!(refused, Err(NodeError::UnknownBackup(..))),
        "{refused:?}"
    );
    assert_eq!(node.keys(&acme).await.unwrap(), []);
    node.adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(notes_held(&node).await, [true, false]);
    assert_eq!(
        key_ids(&node.keys(&acme).await.unwrap()),
        key_ids(&backup.keys)
    );
    // Looked over again, it is the tenant purged no longer: nothing goes.
    cluster.clock.advance(LOOKED_OVER_EVERY);
    node.purge_due().await.unwrap();
    assert_eq!(node.backups(&acme).await.unwrap(), [backup]);
}

/// A written acme of a cluster of its own, with one key, backed up to
/// `store`: the node, the key and the backup.
async fn another_acme_backed_up_to(
    store: &Arc<dyn Blobs>,
    n: u64,
    title: &str,
) -> (Node, vellev_node::Issued, Backup) {
    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, n, title).await;
    let key = node.issue_key(&tenant("acme")).await.unwrap().unwrap();
    let backup = node.back_up(&tenant("acme")).await.unwrap();
    (node, key, backup)
}

#[tokio::test]
async fn a_tenant_that_takes_up_another_backup_after_one_failed_has_nothing_of_the_first() {
    let store = backup_store();
    let (_, _, first) = another_acme_backed_up_to(&store, 1, "customer one").await;
    let (_, _, second) = another_acme_backed_up_to(&store, 2, "customer two").await;
    assert_ne!(first.lineage, second.lineage);
    // The first lacks a file: adopting it fails once all else is fetched.
    let hidden = format!("{}{}", files_of(&first), first.files().next().unwrap());
    store.delete(&hidden).await.unwrap();

    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    let acme = tenant("acme");
    let failed = node
        .adopt_backup(&acme, first.id, true, RequestId::generate())
        .await;
    assert!(
        matches!(
            failed,
            Err(NodeError::Storage(StorageError::BackupLacks { .. }))
        ),
        "{failed:?}"
    );
    let made = cluster.coordinator.identity(&acme).await.unwrap().unwrap();
    assert!(!made.committed, "{made:?}");
    assert!(![first.lineage, second.lineage].contains(&made.lineage));
    assert_eq!(node.keys(&acme).await.unwrap(), [], "no key of the first");
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        [first.clone(), second.clone()],
        "it is shown what it may still take up"
    );

    node.adopt_backup(&acme, second.id, true, RequestId::generate())
        .await
        .unwrap();
    let now = cluster.coordinator.identity(&acme).await.unwrap().unwrap();
    assert_eq!(now.lineage, second.lineage);
    assert_eq!(notes_held(&node).await, [false, true]);
    assert_eq!(
        key_ids(&node.keys(&acme).await.unwrap()),
        key_ids(&second.keys),
        "the keys of the one it took up, and of no other"
    );
}

#[tokio::test]
async fn removing_a_tenant_whose_adoption_failed_leaves_the_backups_it_was_to_take_up() {
    let (store, kept, _) = backed_up_elsewhere_lacking_a_file().await;
    let cluster = Cluster::new();
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        ..cluster.settings()
    });
    let acme = tenant("acme");
    assert!(node
        .adopt_backup(&acme, kept.id, true, RequestId::generate())
        .await
        .is_err());
    let before = keys_under(&store.inner, "_backups/acme/").await;

    // Removed, to start over: it is purged as the empty tenant it was.
    node.drop_tenant(&acme).await.unwrap();
    cluster.clock.advance(hold());
    node.purge_due().await.unwrap();
    cluster.clock.advance(LOOKED_OVER_EVERY);
    node.purge_due().await.unwrap();
    assert_eq!(keys_under(&store.inner, "_backups/acme/").await, before);
    assert_eq!(node.backups(&acme).await.unwrap(), [kept]);
}

#[tokio::test]
async fn a_cluster_that_adopted_a_tenant_and_removes_it_deletes_nothing_another_cluster_took() {
    let store = backup_store();
    let (live, _, taken_live) = another_acme_backed_up_to(&store, 1, "live").await;
    let theirs = listed(&store, "_backups/acme/").await;
    // A drill: another cluster, given the live one's backup store, adopts
    // the tenant, backs it up, and removes it again.
    let drill = Cluster::new();
    let node = backing_up_to(&drill, store.clone());
    let acme = tenant("acme");
    node.adopt_backup(&acme, taken_live.id, false, RequestId::generate())
        .await
        .unwrap();
    let acme_open = node.tenant(&acme).await.unwrap();
    acme_open.write(vec![note(2, "drill", None)]).await.unwrap();
    drop(acme_open);
    let taken_drill = node.back_up(&acme).await.unwrap();
    assert_eq!(taken_drill.lineage, taken_live.lineage);
    let all = listed(&store, "_backups/acme/").await;
    let ours = all.iter().filter(|key| !theirs.contains(key));
    assert!(ours.clone().count() > 1);
    assert!(
        ours.clone().all(|key| kept_with(&taken_drill, key)),
        "what it takes lies under its own id"
    );
    assert_eq!(
        live.backups(&acme).await.unwrap(),
        [taken_live.clone(), taken_drill]
    );

    node.drop_tenant(&acme).await.unwrap();
    drill.clock.advance(hold());
    node.purge_due().await.unwrap();
    drill.clock.advance(LOOKED_OVER_EVERY);
    node.purge_due().await.unwrap();
    assert_eq!(
        listed(&store, "_backups/acme/").await,
        theirs,
        "its own went, and nothing of the cluster's it adopted the tenant from"
    );
    assert_eq!(live.backups(&acme).await.unwrap(), [taken_live]);
}

#[tokio::test]
async fn a_backup_gives_the_tenant_that_adopts_it_its_keys_only_if_asked() {
    let store = backup_store();
    let (live, kept_key, backup) = another_acme_backed_up_to(&store, 1, "fox").await;
    let acme = tenant("acme");
    // Revoked since the backup was taken, which kept it.
    assert!(live.revoke_key(&acme, kept_key.key.id).await.unwrap());
    assert_eq!(key_ids(&backup.keys), [kept_key.key.id]);

    let without = backing_up_to(&Cluster::new(), store.clone());
    without
        .adopt_backup(&acme, backup.id, false, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(notes_held(&without).await, [true, false]);
    assert_eq!(without.keys(&acme).await.unwrap(), [], "none unasked");
    assert_eq!(without.key_tenant(&kept_key.secret).await.unwrap(), None);

    let with = backing_up_to(&Cluster::new(), store.clone());
    with.adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(key_ids(&with.keys(&acme).await.unwrap()), [kept_key.key.id]);
    assert_eq!(
        with.key_tenant(&kept_key.secret).await.unwrap(),
        Some(acme),
        "asked for, the keys the backup kept reach the tenant, one revoked since too"
    );
}

#[tokio::test]
async fn a_tenant_with_keys_of_its_own_takes_no_backup_up_until_they_are_revoked() {
    let (store, backup) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let own = node.issue_key(&acme).await.unwrap().unwrap();
    for with_keys in [false, true] {
        let refused = node
            .adopt_backup(&acme, backup.id, with_keys, RequestId::generate())
            .await;
        assert!(matches!(refused, Err(NodeError::Keyed(_))), "{refused:?}");
    }
    assert_eq!(notes_held(&node).await, [false, false]);
    assert_eq!(key_ids(&node.keys(&acme).await.unwrap()), [own.key.id]);

    assert!(node.revoke_key(&acme, own.key.id).await.unwrap());
    node.adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(
        key_ids(&node.keys(&acme).await.unwrap()),
        key_ids(&backup.keys),
        "exactly the keys asked for"
    );
    assert_eq!(node.key_tenant(&own.secret).await.unwrap(), None);
}

#[tokio::test]
async fn a_record_that_says_no_lineage_is_no_tenants_to_list_restore_take_up_or_purge() {
    let store = backup_store();
    let (_, _, backup) = another_acme_backed_up_to(&store, 1, "customer one").await;
    // As a release before tenants had lineages kept it: under the name
    // alone, saying neither lineage nor cluster.
    let mut before = serde_json::to_value(&backup).unwrap();
    for unsaid in ["lineage", "cluster"] {
        before.as_object_mut().unwrap().remove(unsaid);
    }
    for key in listed(&store, "_backups/acme/").await {
        store.delete(&key).await.unwrap();
    }
    let record = "_backups/acme/backups/00000000000000000001-before.backup.json";
    let before = Bytes::from(serde_json::to_vec(&before).unwrap());
    store.put(record, before).await.unwrap();

    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    let acme = tenant("acme");
    assert_eq!(node.backups(&acme).await.unwrap(), []);
    let refused = node
        .adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await;
    assert!(
        matches!(refused, Err(NodeError::UnknownBackup(..))),
        "{refused:?}"
    );
    node.create_tenant(&acme).await.unwrap();
    noted(&node, 2, "customer two").await;
    assert_eq!(node.backups(&acme).await.unwrap(), []);
    let refused = node
        .restore_backup(&acme, backup.id, RequestId::generate())
        .await;
    assert!(
        matches!(refused, Err(NodeError::UnknownBackup(..))),
        "{refused:?}"
    );
    node.drop_tenant(&acme).await.unwrap();
    cluster.clock.advance(hold());
    node.purge_due().await.unwrap();
    assert_eq!(listed(&store, "_backups/acme/").await, [record]);
}

/// The keys under `prefix` in `store`.
async fn keys_under(store: &dyn Blobs, prefix: &str) -> Vec<String> {
    let listed = store.list(prefix).await.unwrap();
    listed.into_iter().map(|listed| listed.key).collect()
}

/// Acme made on `node`, written to in a segment and since, and backed up.
async fn written_and_backed_up(node: &Node) -> Backup {
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(node, 1, "fox").await;
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.flush().await.unwrap();
    acme.write(vec![note(2, "hen", None)]).await.unwrap();
    drop(acme);
    node.back_up(&tenant("acme")).await.unwrap()
}

/// That a node purging acme which stalls, unseen by its own clock, past
/// its claim as it deletes from `stalled`, its tenants' store or its backup
/// store, while another purges the tenant and it is made again, written to
/// and backed up, deletes nothing of the tenant made again once it goes
/// on, and lists nothing more.
async fn outlasts_its_claim_stalled_in(stalled: &str) {
    let cluster = Cluster::new();
    let store = backup_store();
    let files = Listing::of(cluster.store.clone(), Duration::ZERO);
    let backups = Listing::of(store.clone(), Duration::ZERO);
    let node = Node::new(
        cluster.coordinator.clone(),
        files.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(backups.clone()),
            ..cluster.settings()
        },
    );
    let other = backing_up_to(&cluster, store.clone());
    written_and_backed_up(&node).await;
    node.drop_tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(hold());

    let made = Arc::new(std::sync::Mutex::new(None));
    let (clock, primary, kept_in) = (cluster.clock.clone(), cluster.store.clone(), store.clone());
    let (noting, listings) = (made.clone(), (files.clone(), backups.clone()));
    let deleting = match stalled {
        "files" => &files.deleting,
        _ => &backups.deleting,
    };
    deleting.set(async move {
        clock.advance(hold() + Duration::from_secs(1));
        other.purge_due().await.unwrap();
        written_and_backed_up(&other).await;
        other.shutdown().await;
        let live = keys_under(primary.as_ref(), "acme/").await;
        let kept = keys_under(kept_in.as_ref(), "_backups/acme/").await;
        *noting.lock().unwrap() = Some((live, kept));
        // What it listed before it stalled is no matter.
        for listing in [listings.0, listings.1] {
            listing.listed();
        }
    });
    node.purge_due().await.unwrap();
    assert!(!deleting.is_set(), "{stalled}: the purge stalled");
    let (live, kept) = made.lock().unwrap().take().unwrap();
    assert!(!live.is_empty() && !kept.is_empty());
    assert_eq!(
        keys_under(cluster.store.as_ref(), "acme/").await,
        live,
        "{stalled}: none of the files of the tenant made again went"
    );
    assert_eq!(
        keys_under(store.as_ref(), "_backups/acme/").await,
        kept,
        "{stalled}: nor any of its backups"
    );
    assert_eq!(
        (files.listed(), backups.listed()),
        (Vec::new(), Vec::new()),
        "{stalled}: its claim lost, the purge looked for nothing more to delete"
    );
    assert_eq!(notes_held(&cluster.node()).await, [true, true]);
}

#[tokio::test]
async fn a_purge_that_outlasts_its_claim_deletes_nothing_of_the_tenant_made_again() {
    outlasts_its_claim_stalled_in("files").await;
    outlasts_its_claim_stalled_in("backups").await;
}

#[tokio::test]
async fn a_look_over_stops_deleting_a_lineage_once_the_tenant_of_its_name_takes_it_up() {
    let cluster = Cluster::new();
    let store = Arc::new(Hooked::new());
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        ..cluster.settings()
    });
    let old = written_and_backed_up(&node).await;
    node.drop_tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(hold());
    node.purge_due().await.unwrap();
    assert!(keys_under(&store.inner, "_backups/acme/").await.is_empty());

    // A tenant of the name is made, and more than a batch of files lands
    // late for the one purged; as the first of them is deleted, the tenant
    // takes up the purged one's lineage, as one adopting its backup does.
    node.create_tenant(&tenant("acme")).await.unwrap();
    for n in 0..DELETED_AT_ONCE + 4 {
        let late = format!("{}late/{n}", files_of(&old));
        store.inner.put(&late, Bytes::from("late")).await.unwrap();
    }
    cluster.clock.advance(LOOKED_OVER_EVERY);
    let (coordinator, lineage) = (cluster.coordinator.clone(), old.lineage);
    store.before_delete.set(async move {
        let holder = NodeId::generate("adopting");
        let leased = coordinator.acquire(&acme(), &holder, LEASE).await.unwrap();
        let Acquired::Lease { lease, .. } = leased else {
            panic!("{leased:?}");
        };
        let adoption = Adoption {
            lineage,
            at: LogPosition(1),
            keys: Vec::new(),
            restore_window: None,
        };
        let noted = coordinator.adopt_on_commit(&lease, &adoption);
        assert!(noted.await.unwrap());
        let restored = Commit {
            after: None,
            log_position: LogPosition(1),
            manifest: Some(vellev_storage::coordinator::ManifestRef("restored".into())),
            restore: Some(vellev_storage::coordinator::Restore {
                request: RequestId::generate(),
                asked: [0; 32],
                from: LogPosition(0),
                from_at: chrono::Utc::now(),
            }),
            adopting: Some(lineage),
        };
        coordinator.commit(&lease, restored).await.unwrap();
        coordinator.release(&lease).await.unwrap();
    });
    node.purge_due().await.unwrap();
    assert!(!store.before_delete.is_set(), "the lineage was looked over");
    assert_eq!(
        keys_under(&store.inner, "_backups/acme/").await.len(),
        4,
        "the batch it was told it might delete went, and nothing after"
    );
}

#[tokio::test]
async fn a_purge_whose_machine_sleeps_past_its_claim_deletes_nothing_more_until_claimed_again() {
    let cluster = Cluster::new();
    let store = Arc::new(Hooked::new());
    let claims = Arc::new(RuntimeClock::new());
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        claim_clock: claims.clone(),
        ..cluster.settings()
    });
    written_and_backed_up(&node).await;
    let kept = keys_under(&store.inner, "_backups/acme/").await.len();
    assert!(kept > 2);
    node.drop_tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(hold());

    // Suspended as its first delete in the backup store is on its way: by
    // the claim's clock, woken, the claim is past when it is taken for
    // lost, though the coordinator would renew it still.
    store
        .before_delete
        .set(async move { claims.sleep_through(hold()) });
    node.purge_due().await.unwrap();
    assert!(!store.before_delete.is_set(), "the machine slept");
    assert_eq!(
        keys_under(&store.inner, "_backups/acme/").await.len(),
        kept - 1,
        "the delete on its way when it slept, and no other"
    );
    assert!(
        node.create_tenant(&tenant("acme")).await.is_err(),
        "its purge is not done"
    );

    // The claim, lost to the node, is not let go with the coordinator,
    // which holds it still: a delete was on its way when the machine
    // slept, and may land yet. Nobody purges the tenant until the claim
    // has run out, which is no sooner than that delete can land.
    node.purge_due().await.unwrap();
    assert_eq!(
        keys_under(&store.inner, "_backups/acme/").await.len(),
        kept - 1,
        "not taken up again at once"
    );
    assert!(node.create_tenant(&tenant("acme")).await.is_err());
    cluster.clock.advance(hold() + Duration::from_secs(1));
    node.purge_due().await.unwrap();
    assert!(keys_under(&store.inner, "_backups/acme/").await.is_empty());
    node.create_tenant(&tenant("acme")).await.unwrap();
}

/// A node backing up to `store`, which it waits a day for, through
/// `through`, which asks `coordinator`, under claims `backup_claim` long;
/// and acme, made and written to by another node since stopped, backed up
/// and removed a default claim ago, with the runtime's clock paused, which
/// is the coordinator's and the claims'.
async fn about_to_purge(
    coordinator: Arc<MemoryCoordinator>,
    through: Arc<Unrenewing>,
    store: Arc<SlowStore>,
    backup_claim: Duration,
) -> Node {
    let cluster = Cluster::new();
    let plainly = Arc::new(Unrenewing::new(coordinator));
    let before = backing_up_through(&cluster, plainly, store.clone()).await;
    before.back_up(&tenant("acme")).await.unwrap();
    before.drop_tenant(&tenant("acme")).await.unwrap();
    tokio::time::pause();
    tokio::time::advance(hold()).await;
    Node::new(
        through,
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store),
            backup_claim,
            request_bounds: RequestBounds {
                store: Duration::from_secs(24 * 60 * 60),
                ..RequestBounds::default()
            },
            ..cluster.settings()
        },
    )
}

#[tokio::test]
async fn a_purge_slower_than_its_claim_holds_it_throughout_and_is_done() {
    let coordinator = ticking();
    let store = Arc::new(SlowStore::new(Duration::ZERO));
    let through = Arc::new(Unrenewing::new(coordinator.clone()));
    let purging = about_to_purge(coordinator.clone(), through.clone(), store.clone(), hold());
    let node = purging.await;
    *store.deletes.lock().unwrap() = hold();

    // Another node asks to purge it all the while, and never may.
    let lapsed = Arc::new(AtomicBool::new(false));
    let asking = tokio::spawn({
        let (coordinator, lapsed) = (coordinator.clone(), lapsed.clone());
        async move {
            loop {
                tokio::time::sleep(hold() / 10).await;
                let acme = tenant("acme");
                let claimed = coordinator.claim_purge(&acme, Duration::ZERO, hold());
                if claimed.await.unwrap().is_some() {
                    lapsed.store(true, Ordering::SeqCst);
                }
            }
        }
    });
    let started = tokio::time::Instant::now();
    node.purge_due().await.unwrap();
    asking.abort();
    assert!(started.elapsed() >= hold(), "{:?}", started.elapsed());
    assert!(through.renewals.load(Ordering::SeqCst) >= 3);
    assert!(
        !lapsed.load(Ordering::SeqCst),
        "the claim was held until the purge was done"
    );
    assert!(keys_under(&store.inner, "_backups/acme/").await.is_empty());
    node.create_tenant(&tenant("acme")).await.unwrap();
}

#[tokio::test]
async fn a_purge_whose_claim_was_answered_slowly_and_is_not_renewed_stops_by_when_it_asked() {
    let coordinator = ticking();
    let store = Arc::new(SlowStore::new(Duration::ZERO));
    let through = Arc::new(Unrenewing {
        claims_slowly: Duration::from_secs(5),
        renewals_answered: AtomicUsize::new(0),
        ..Unrenewing::new(coordinator.clone())
    });
    // A claim so short that asking to renew it, again and again, outlasts
    // it: its renewal before it lists anything is waited for until the
    // claim is taken for lost, a margin before it runs out from when it
    // was asked for, not from when that was answered five seconds on.
    let short = Duration::from_secs(30);
    let node = about_to_purge(coordinator, through, store.clone(), short).await;
    let kept = keys_under(&store.inner, "_backups/acme/").await.len();
    let started = tokio::time::Instant::now();
    node.purge_due().await.unwrap();
    took_about(
        started.elapsed(),
        short - short / 3,
        "it stops a margin before the claim runs out",
    );
    assert_eq!(
        keys_under(&store.inner, "_backups/acme/").await.len(),
        kept,
        "nothing was deleted without the claim"
    );
}

#[tokio::test]
async fn a_claim_answered_slowly_is_held_from_when_it_was_asked_for() {
    stops_in_time(0, |knobs| {
        knobs.claims_slowly = Duration::from_secs(5);
        knobs.renewals_answered = AtomicUsize::new(0);
    })
    .await;
}

#[tokio::test]
async fn a_claim_whose_renewal_is_answered_slowly_is_held_from_when_that_was_asked_for() {
    stops_in_time(1, |knobs| {
        knobs.claim_renewals_slowly = Duration::from_secs(5);
        knobs.renewals_answered = AtomicUsize::new(1);
    })
    .await;
}

#[tokio::test]
async fn a_claim_renewed_slowly_before_a_delete_is_held_from_when_that_was_asked_for() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing {
        claim_renewals_slowly: Duration::from_secs(5),
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let store = Arc::new(SlowStore::new(Duration::ZERO));
    backing_up_through(&cluster, coordinator.clone(), store.clone()).await;
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store.clone()),
            backups_kept: Duration::ZERO,
            request_bounds: RequestBounds {
                store: Duration::from_secs(24 * 60 * 60),
                ..RequestBounds::default()
            },
            ..cluster.settings()
        },
    );
    let first = node.back_up(&tenant("acme")).await.unwrap();

    // The next backup prunes the first: the claim is renewed before the
    // record is written and again before the delete, each answered five
    // seconds after it was asked, and never again; and the delete takes
    // longer than the claim lasts.
    tokio::time::pause();
    *store.deletes.lock().unwrap() = hold() * 2;
    coordinator.renewals_answered.store(2, Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    let second = node.back_up(&tenant("acme")).await.unwrap();
    took_about(
        started.elapsed(),
        Duration::from_secs(5) + hold() - hold() / 3,
        "pruning stops a margin before the claim, renewed when asked, runs out",
    );
    *store.deletes.lock().unwrap() = Duration::ZERO;
    assert_eq!(
        node.backups(&tenant("acme")).await.unwrap(),
        [first, second]
    );
}

/// DW-1244: a backup asks the coordinator for its claim before it records
/// itself complete, and one that cannot, the coordinator failing or not
/// answering as `knobs` say, fails and records nothing.
async fn not_recorded_unconfirmed(knobs: impl FnOnce(&Unrenewing)) {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let store = Arc::new(SlowStore::new(Duration::ZERO));
    let node = backing_up_through(&cluster, coordinator.clone(), store.clone()).await;
    tokio::time::pause();
    knobs(&coordinator);

    let ended = node.back_up(&tenant("acme")).await;

    assert!(ended.is_err(), "{ended:?}");
    let records = store.list("_backups/acme/records/").await.unwrap();
    assert!(records.is_empty(), "{records:?}");
}

#[tokio::test]
async fn a_backup_whose_confirmation_fails_is_not_recorded_as_complete() {
    not_recorded_unconfirmed(|coordinator| {
        coordinator
            .renewals_failing
            .store(usize::MAX, Ordering::SeqCst);
    })
    .await;
}

#[tokio::test]
async fn a_backup_whose_confirmation_goes_unanswered_is_not_recorded_as_complete() {
    not_recorded_unconfirmed(|coordinator| {
        coordinator.renewals_answered.store(0, Ordering::SeqCst);
    })
    .await;
}

/// The confirmation finds the claim another's, and whether the tenant was
/// removed cannot be asked: the claim lost is what is said.
#[tokio::test]
async fn a_claim_found_lost_is_said_when_a_removal_cannot_be_checked() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let store = Arc::new(SlowStore::new(Duration::ZERO));
    let node = backing_up_through(&cluster, coordinator.clone(), store.clone()).await;
    let asked = coordinator.renewals.load(Ordering::SeqCst);
    *coordinator.disowned_after.lock().unwrap() = Some(asked);
    coordinator
        .unknown_once_disowned
        .store(true, Ordering::SeqCst);

    let ended = node.back_up(&tenant("acme")).await;

    assert!(matches!(ended, Err(NodeError::ClaimLost(_))), "{ended:?}");
    let records = store.list("_backups/acme/records/").await.unwrap();
    assert!(records.is_empty(), "{records:?}");
}

/// A store one kind of request to which, once told, takes `long`.
#[derive(Debug)]
struct Unanswering {
    inner: Arc<dyn Blobs>,
    request: &'static str,
    long: Duration,
    told: AtomicBool,
}

impl Unanswering {
    fn to(request: &'static str, inner: Arc<dyn Blobs>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            request,
            long: hold() * 10,
            told: AtomicBool::new(false),
        })
    }

    async fn asked(&self, request: &str) {
        if request == self.request && self.told.load(Ordering::SeqCst) {
            tokio::time::sleep(self.long).await;
        }
    }
}

#[async_trait]
impl Blobs for Unanswering {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.asked("put").await;
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.asked("get").await;
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.asked("list").await;
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.asked("delete").await;
        self.inner.delete(key).await
    }
}

/// How long a node waits for object storage in the tests that have it give
/// a request up.
const GIVEN_UP: Duration = Duration::from_secs(2);

/// The settings of a node of `cluster` that gives a request to object
/// storage up after [`GIVEN_UP`], backing up to `backups`.
fn giving_up(cluster: &Cluster, backups: Arc<dyn Blobs>) -> Settings {
    Settings {
        backups: Some(backups),
        backups_kept: Duration::ZERO,
        request_bounds: RequestBounds {
            store: GIVEN_UP,
            ..RequestBounds::default()
        },
        ..cluster.settings()
    }
}

/// Acme made on a node of `cluster` and written to, by a node since
/// stopped, so that the runtime's clock may be paused.
async fn written_by_a_node_since_stopped(cluster: &Cluster) {
    let writing = cluster.node();
    writing.create_tenant(&tenant("acme")).await.unwrap();
    noted(&writing, 1, "fox").await;
    writing.shutdown().await;
}

fn unanswered<T: std::fmt::Debug>(asked: &Result<T, NodeError>) -> bool {
    matches!(asked, Err(NodeError::Storage(StorageError::Blob { .. })))
}

#[tokio::test]
async fn a_read_a_listing_and_a_delete_in_the_backup_store_are_each_given_up_in_their_bound() {
    for request in ["get", "list", "delete"] {
        let cluster = Cluster::new();
        written_by_a_node_since_stopped(&cluster).await;
        let store = Unanswering::to(request, backup_store());
        let node = cluster.node_from(giving_up(&cluster, store.clone()));
        node.back_up(&tenant("acme")).await.unwrap();

        tokio::time::pause();
        store.told.store(true, Ordering::SeqCst);
        let started = tokio::time::Instant::now();
        if request == "delete" {
            // Two deletes, each given up: of the pending record, and of
            // the first backup's, pruned.
            node.back_up(&tenant("acme")).await.unwrap();
            took_about(started.elapsed(), GIVEN_UP * 2, request);
        } else {
            let listed = node.backups(&tenant("acme")).await;
            assert!(unanswered(&listed), "{request}: {listed:?}");
            // A read is given as long as the store client gives a range,
            // which it asks for twice; a listing as long as a write.
            let bound = match request {
                "get" => GIVEN_UP * 2,
                _ => GIVEN_UP,
            };
            took_about(started.elapsed(), bound, request);
        }
        tokio::time::resume();
    }
}

#[tokio::test]
async fn a_purge_gives_a_request_to_the_tenants_store_up_as_one_to_the_backup_store() {
    for request in ["list", "delete"] {
        let cluster = Cluster::new();
        written_by_a_node_since_stopped(&cluster).await;
        let primary = Unanswering::to(request, cluster.store.clone());
        let node = Node::new(
            cluster.coordinator.clone(),
            primary.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            giving_up(&cluster, backup_store()),
        );
        node.drop_tenant(&tenant("acme")).await.unwrap();
        cluster.clock.advance(hold());

        tokio::time::pause();
        primary.told.store(true, Ordering::SeqCst);
        let started = tokio::time::Instant::now();
        node.purge_due().await.unwrap();
        took_about(started.elapsed(), GIVEN_UP, request);
        assert!(
            !cluster.store.list("acme/").await.unwrap().is_empty(),
            "{request}: the purge failed, and is left to a later pass"
        );
        tokio::time::resume();
    }
}

#[tokio::test]
async fn a_restore_whose_machine_sleeps_as_its_adoption_is_noted_commits_and_takes_nothing() {
    let (store, backup) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let claims = Arc::new(RuntimeClock::new());
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store),
            claim_clock: claims.clone(),
            ..cluster.settings()
        },
    );
    let acme = tenant("acme");
    coordinator
        .adoption_noted
        .set(async move { claims.sleep_through(hold()) });
    let stopped = node
        .adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await;
    assert!(!coordinator.adoption_noted.is_set(), "the machine slept");
    assert!(
        matches!(stopped, Err(NodeError::ClaimLost(_))),
        "{stopped:?}"
    );
    let own = cluster.coordinator.identity(&acme).await.unwrap().unwrap();
    assert!(!own.committed && own.lineage != backup.lineage, "{own:?}");
    assert_eq!(cluster.coordinator.keys(&acme).await.unwrap(), []);
    assert_eq!(
        cluster.coordinator.restore_window(&acme).await.unwrap(),
        None
    );

    // The adoption is given up with the restore: written to after, the
    // tenant is itself.
    noted(&node, 2, "its own").await;
    let now = cluster.coordinator.identity(&acme).await.unwrap().unwrap();
    assert_eq!((now.lineage, now.committed), (own.lineage, true));
    assert_eq!(cluster.coordinator.keys(&acme).await.unwrap(), []);
}

#[tokio::test]
async fn a_node_backs_tenants_up_and_purges_those_removed_now_and_then_once_told_to() {
    let cluster = Cluster::new();
    let often = Duration::from_millis(20);
    let node = cluster.node_from(Settings {
        backups: Some(backup_store()),
        backups_looked_for_every: often,
        purges_looked_for_every: often,
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, 1, "fox").await;
    node.create_tenant(&tenant("gone")).await.unwrap();
    node.drop_tenant(&tenant("gone")).await.unwrap();
    cluster.clock.advance(hold());

    node.backing_up();
    node.purging();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let backed_up = node.backups(&tenant("acme")).await.unwrap().len() == 1;
        let purged = cluster
            .coordinator
            .purges(Duration::ZERO, REMEMBERED)
            .await
            .unwrap();
        if backed_up && purged.due.is_empty() && purged.lately == [tenant("gone")] {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "backed up: {backed_up}; purges: {purged:?}"
        );
        tokio::time::sleep(often).await;
    }
    node.shutdown().await;
}

/// DW-688: a node told to stop while a scheduled backup is being written
/// ended with the backup still running on a task nothing stopped, its
/// claim held and its uploads cut off when the process went.
#[tokio::test]
async fn a_node_stopped_in_a_scheduled_backup_has_it_made_and_its_claim_let_go_by_the_time_it_has_stopped(
) {
    let cluster = Cluster::new();
    let often = Duration::from_millis(20);
    let store = Arc::new(SlowStore::new(Duration::from_millis(150)));
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        backups_looked_for_every: often,
        release_within: Duration::from_secs(30),
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, 1, "fox").await;
    cluster.clock.advance(hold());
    node.backing_up();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while store.begun.load(Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline, "no backup began");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    node.shutdown().await;

    assert_eq!(
        node.backups(&tenant("acme")).await.unwrap().len(),
        1,
        "the backup begun is made by the time the node has stopped"
    );
    let begun = store.begun.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        store.begun.load(Ordering::SeqCst),
        begun,
        "nothing is written once it has stopped"
    );
    assert!(unclaimed(&cluster.coordinator, &tenant("acme")).await);
}

/// A backup that outlasts the time a node has to stop is cut off, and the
/// node has not stopped until its claim is let go, so that another node may
/// take the tenant up at once.
#[tokio::test]
async fn a_scheduled_backup_that_outlasts_the_stop_is_aborted_and_the_node_stops_once_its_claim_is_let_go(
) {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let store = Arc::new(SlowStore::new(Duration::from_secs(60 * 60)));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store.clone()),
            backups_looked_for_every: Duration::from_millis(20),
            release_within: Duration::from_millis(200),
            request_bounds: RequestBounds {
                store: Duration::from_secs(24 * 60 * 60),
                ..RequestBounds::default()
            },
            ..cluster.settings()
        },
    );
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, 1, "fox").await;
    cluster.clock.advance(hold());
    node.backing_up();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while store.begun.load(Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline, "no backup began");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    coordinator.releases_wait.store(true, Ordering::SeqCst);

    let stopping = {
        let node = node.clone();
        tokio::spawn(async move { node.shutdown().await })
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        coordinator.release_asked.notified(),
    )
    .await
    .expect("the claim of the backup aborted is let go");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !stopping.is_finished(),
        "the node stopped with the claim not yet let go"
    );

    coordinator.release_let_through.notify_one();
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .expect("the node stops once the claim is let go")
        .unwrap();
    assert!(
        unclaimed(&cluster.coordinator, &tenant("acme")).await,
        "the claim is let go by the time the node has stopped"
    );
}

/// An object store whose uploads in parts take their time to abort: as
/// long as `ABORT_TAKES`, after which the abort is made on `inner`.
#[derive(Debug)]
struct SlowAbort<S>(S);

const ABORT_TAKES: Duration = Duration::from_millis(150);

impl<S: object_store::ObjectStore> std::fmt::Display for SlowAbort<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SlowAbort({})", self.0)
    }
}

#[derive(Debug)]
struct SlowAborting(Box<dyn object_store::MultipartUpload>);

#[async_trait]
impl object_store::MultipartUpload for SlowAborting {
    fn put_part(&mut self, data: object_store::PutPayload) -> object_store::UploadPart {
        self.0.put_part(data)
    }
    async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
        self.0.complete().await
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        tokio::time::sleep(ABORT_TAKES).await;
        self.0.abort().await
    }
}

#[async_trait]
impl<S: object_store::ObjectStore> object_store::ObjectStore for SlowAbort<S> {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.0.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        let upload = self.0.put_multipart_opts(location, opts).await?;
        Ok(Box::new(SlowAborting(upload)))
    }
    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.0.get_opts(location, options).await
    }
    async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
        self.0.delete(location).await
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.0.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.0.copy(from, to).await
    }
    async fn copy_if_not_exists(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.0.copy_if_not_exists(from, to).await
    }
}

/// The uploads of a backup aborted past the stop are aborted at the store,
/// and answered, by the time the node has stopped: no part of one is left
/// in it.
#[tokio::test]
async fn a_backup_aborted_by_the_stop_leaves_no_upload_in_the_store() {
    let cluster = Cluster::new();
    let dir = tempfile::tempdir().unwrap();
    let local = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let aborts = vellev_storage::blobs::Aborts::default();
    let stalled = SlowAbort(ThrottledStore::new(
        local,
        ThrottleConfig {
            wait_put_per_call: Duration::from_secs(60 * 60),
            ..ThrottleConfig::default()
        },
    ));
    let store: Arc<dyn Blobs> = Arc::new(
        ObjectBlobs::new(Arc::new(stalled))
            .transferring(vellev_storage::blobs::Transfers {
                part_bytes: 16,
                request_within: Duration::from_secs(60 * 60),
            })
            .aborting(aborts.clone()),
    );
    let node = cluster.node_from(Settings {
        backups: Some(store),
        aborts: aborts.clone(),
        backups_looked_for_every: Duration::from_millis(20),
        release_within: Duration::from_secs(1),
        request_bounds: RequestBounds {
            store: Duration::from_secs(24 * 60 * 60),
            ..RequestBounds::default()
        },
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, 1, "fox").await;
    cluster.clock.advance(hold());
    node.backing_up();
    let staged = || {
        walk(dir.path())
            .into_iter()
            .filter(|path| path.to_string_lossy().contains('#'))
            .count()
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while staged() == 0 {
        assert!(std::time::Instant::now() < deadline, "no upload began");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    node.shutdown().await;

    assert_eq!(staged(), 0, "an upload's parts are left in the store");
    assert_eq!(aborts.pending(), 0, "an abort is still on its way");
}

fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            found.extend(walk(&path));
        }
        found.push(path);
    }
    found
}

#[tokio::test]
async fn a_listing_of_the_backup_store_is_given_up_by_how_long_an_answer_takes_not_the_whole() {
    let cluster = Cluster::new();
    written_by_a_node_since_stopped(&cluster).await;
    let slow = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let node = cluster.node_from(Settings {
        backups_kept: Duration::from_secs(24 * 60 * 60),
        ..giving_up(&cluster, Arc::new(ObjectBlobs::new(slow.clone())))
    });
    for _ in 0..3 {
        node.back_up(&tenant("acme")).await.unwrap();
    }

    // Each of its three records is listed sooner than a request is given
    // up, and all of them later.
    tokio::time::pause();
    slow.config_mut(|config| config.wait_list_per_entry = GIVEN_UP * 2 / 3);
    let started = tokio::time::Instant::now();
    assert_eq!(node.backups(&tenant("acme")).await.unwrap().len(), 3);
    assert!(started.elapsed() >= GIVEN_UP * 2, "{:?}", started.elapsed());
    slow.config_mut(|config| config.wait_list_per_entry = GIVEN_UP * 2);
    let listed = node.backups(&tenant("acme")).await;
    assert!(unanswered(&listed), "{listed:?}");
}

/// Object storage that notes each listing asked of it, and takes `latency`
/// to answer one; and does what a test has it do before a delete.
#[derive(Debug)]
struct Listing {
    inner: Arc<dyn Blobs>,
    latency: Duration,
    listed: std::sync::Mutex<Vec<String>>,
    under_way: AtomicUsize,
    most_under_way: AtomicUsize,
    /// What happens once, just before the next delete.
    deleting: Hook,
}

impl Listing {
    fn of(inner: Arc<dyn Blobs>, latency: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner,
            latency,
            listed: std::sync::Mutex::default(),
            under_way: AtomicUsize::new(0),
            most_under_way: AtomicUsize::new(0),
            deleting: Hook::default(),
        })
    }

    /// The prefixes listed since last asked.
    fn listed(&self) -> Vec<String> {
        std::mem::take(&mut self.listed.lock().unwrap())
    }
}

#[async_trait]
impl Blobs for Listing {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.listed.lock().unwrap().push(prefix.to_string());
        let under_way = self.under_way.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_under_way.fetch_max(under_way, Ordering::SeqCst);
        tokio::time::sleep(self.latency).await;
        self.under_way.fetch_sub(1, Ordering::SeqCst);
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.deleting.run().await;
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn thousands_of_purged_tenants_are_looked_over_once_each_between_nodes_and_many_together() {
    const PURGED: usize = 5_000;
    const LATENCY: Duration = Duration::from_millis(50);
    /// A listing of a tenant's files, and three of what is kept of it: its
    /// records, its files, and what was shipped (DW-668).
    const LISTINGS: usize = 4;
    let cluster = Cluster::new();
    let coordinator = &cluster.coordinator;
    let purged: Vec<PartitionKey> = (0..PURGED)
        .map(|n| PartitionKey {
            tenant: tenant(&format!("purged-{n:04}")),
            partition: Partition::DEFAULT,
        })
        .collect();
    for key in &purged {
        coordinator.register(key).await.unwrap();
        coordinator.remove(key).await.unwrap();
        let claimed = coordinator.claim_purge(&key.tenant, Duration::ZERO, LEASE);
        let claim = claimed.await.unwrap().unwrap();
        let done = coordinator.purged(&key.tenant, claim.id, REMEMBERED);
        done.await.unwrap();
    }
    let primary = Listing::of(cluster.store.clone(), LATENCY);
    let backups = Listing::of(backup_store(), LATENCY);
    let node = || {
        Node::new(
            cluster.coordinator.clone(),
            primary.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                backups: Some(backups.clone()),
                ..cluster.settings()
            },
        )
    };
    let (one, other) = (node(), node());
    tokio::time::pause();
    let pass = || async {
        let started = tokio::time::Instant::now();
        let (one, other) = tokio::join!(one.purge_due(), other.purge_due());
        one.and(other).unwrap();
        (started.elapsed(), primary.listed(), backups.listed().len())
    };

    let (took, ..) = pass().await;
    assert_eq!(took, Duration::ZERO, "purged a moment ago, none is due");
    cluster.clock.advance(LOOKED_OVER_EVERY);
    let (took, mut files, kept) = pass().await;
    files.sort();
    let each: Vec<String> = purged
        .iter()
        .map(|key| format!("{}/", key.tenant))
        .collect();
    assert_eq!(files, each, "each looked over by one node, once");
    assert_eq!(kept, PURGED * (LISTINGS - 1));
    let one_at_a_time = LATENCY * (PURGED * LISTINGS) as u32;
    let together = primary.most_under_way.load(Ordering::SeqCst);
    eprintln!(
        "{PURGED} purged tenants looked over by two nodes: {} listings in {took:?} at \
         {LATENCY:?} each, {together} tenants at once at most; {one_at_a_time:?} one at a time",
        PURGED * LISTINGS
    );
    assert!(took < one_at_a_time / 20, "{took:?}");
    assert!((2..=64).contains(&together), "{together}");

    let (took, files, kept) = pass().await;
    assert_eq!((took, files.len(), kept), (Duration::ZERO, 0, 0));
}

/// A tenants' store that does what a test has it do once, just after a
/// file of `kind` is written.
#[derive(Debug)]
struct Written {
    inner: Arc<dyn Blobs>,
    kind: &'static str,
    then: Hook,
}

#[async_trait]
impl Blobs for Written {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await?;
        if key.contains(self.kind) {
            self.then.run().await;
        }
        Ok(())
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await?;
        if key.contains(self.kind) {
            self.then.run().await;
        }
        Ok(())
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_restore_whose_machine_sleeps_once_its_last_file_is_written_makes_no_commit() {
    let (store, backup) = backed_up_elsewhere_with_a_segment().await;
    let cluster = Cluster::new();
    let claims = Arc::new(RuntimeClock::new());
    // A segment's copy is the last of its files to go up, and the backup
    // has one segment.
    let primary = Arc::new(Written {
        inner: cluster.store.clone(),
        kind: "/segment/",
        then: Hook::default(),
    });
    let node = Node::new(
        cluster.coordinator.clone(),
        primary.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store),
            claim_clock: claims.clone(),
            ..cluster.settings()
        },
    );
    primary
        .then
        .set(async move { claims.sleep_through(hold()) });
    let stopped = node
        .adopt_backup(&tenant("acme"), backup.id, true, RequestId::generate())
        .await;
    assert!(!primary.then.is_set(), "the machine slept");
    assert!(
        matches!(stopped, Err(NodeError::ClaimLost(_))),
        "{stopped:?}"
    );
    let committed = cluster.coordinator.committed(&acme()).await.unwrap();
    assert_eq!(
        committed.and_then(|committed| committed.manifest),
        None,
        "nothing was committed"
    );
}

#[tokio::test]
async fn a_restore_asked_of_a_tenant_since_made_again_restores_nothing_into_the_new_one() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(backup_store()),
            ..cluster.settings()
        },
    );
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    noted(&node, 1, "the one before").await;
    let backup = node.back_up(&acme).await.unwrap();

    // The backup is found to be the tenant's own; before the restore holds
    // its claim the tenant is removed, purged and made again.
    let inner = cluster.coordinator.clone();
    coordinator.backup_claimed.set(async move {
        let key = self::acme();
        assert!(inner.remove(&key).await.unwrap());
        let purge = inner.claim_purge(&key.tenant, Duration::ZERO, LEASE).await;
        let purge = purge.unwrap().unwrap();
        inner
            .purged(&key.tenant, purge.id, REMEMBERED)
            .await
            .unwrap();
        inner.register(&key).await.unwrap();
    });
    let refused = node
        .restore_backup(&acme, backup.id, RequestId::generate())
        .await;
    assert!(!coordinator.backup_claimed.is_set(), "it was made again");
    assert!(
        matches!(refused, Err(NodeError::UnknownBackup(..))),
        "{refused:?}"
    );
    let now = cluster.coordinator.committed(&self::acme()).await.unwrap();
    assert_eq!(now.and_then(|now| now.manifest), None, "nothing restored");
}

#[tokio::test]
async fn an_adoption_given_up_by_a_node_whose_lease_ran_out_leaves_anothers_to_be_made() {
    let (store, backup) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node_through = || {
        Node::new(
            coordinator.clone(),
            cluster.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                backups: Some(store.clone()),
                ..cluster.settings()
            },
        )
    };
    let (stalled, other) = (node_through(), node_through());
    let acme = tenant("acme");
    // The first node notes its adoption, then stalls past its lease and
    // its claim by the coordinator's clock. Meanwhile the other takes the
    // tenant, notes an adoption of its own under the new lease, and is
    // about to commit; its commit is slow to arrive, and lands only once
    // the first node, going on, has had its restore refused and given up
    // the adoption it noted. That is nothing to the other's.
    coordinator.adoptions_raced.store(true, Ordering::SeqCst);
    let (sending, adopting_elsewhere) = tokio::sync::oneshot::channel();
    let (clock, through) = (cluster.clock.clone(), coordinator.clone());
    let (elsewhere, taken) = (other.clone(), backup.id);
    coordinator.adoption_noted.set(async move {
        clock.advance(hold() + Duration::from_secs(1));
        let adopting = tokio::spawn(async move {
            let request = RequestId::generate();
            elsewhere
                .adopt_backup(&tenant("acme"), taken, true, request)
                .await
        });
        let second = through.second_adoption_noted.notified();
        tokio::time::timeout(Duration::from_secs(60), second)
            .await
            .expect("the other node notes its adoption");
        assert!(sending.send(adopting).is_ok());
    });
    let stale = stalled
        .adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await;
    assert!(stale.is_err(), "{stale:?}");
    assert!(!coordinator.adoption_noted.is_set());
    let adopted = adopting_elsewhere.await.unwrap().await.unwrap().unwrap();
    assert_eq!(adopted.restore.from, backup.position());
    let now = cluster.coordinator.identity(&acme).await.unwrap().unwrap();
    assert!(now.committed, "{now:?}");
    assert_eq!(
        now.lineage, backup.lineage,
        "the tenant is the one the backup is of"
    );
    let keys = cluster.coordinator.keys(&acme).await.unwrap();
    assert_eq!(
        key_ids(&keys),
        key_ids(&backup.keys),
        "with the keys asked for"
    );
    assert_eq!(
        cluster.coordinator.restore_window(&acme).await.unwrap(),
        backup.restore_window,
        "and its window"
    );
    assert_eq!(notes_held(&other).await, [true, false]);
}

#[tokio::test]
async fn a_request_to_adopt_made_again_the_other_way_about_keys_is_told_it_is_reused() {
    let (store, backup) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    let acme = tenant("acme");
    let request = RequestId::generate();
    let adopted = node
        .adopt_backup(&acme, backup.id, false, request)
        .await
        .unwrap();
    let again = node.adopt_backup(&acme, backup.id, false, request).await;
    assert_eq!(again.unwrap(), adopted, "as it was");
    let other_way = node.adopt_backup(&acme, backup.id, true, request).await;
    assert!(
        matches!(other_way, Err(NodeError::Reused { .. })),
        "{other_way:?}"
    );
    assert_eq!(node.keys(&acme).await.unwrap(), [], "and it gives no key");
}

#[tokio::test]
async fn a_purge_forgets_a_tenants_history_only_under_a_claim_renewed_just_before() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        cluster.settings(),
    );
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, 1, "fox").await;
    let files = keys_under(cluster.store.as_ref(), "acme/").await.len();
    assert!(files > 0);
    node.drop_tenant(&tenant("acme")).await.unwrap();

    // The purge renews its claim before it lists the tenant's files, before
    // each batch it deletes, before it lists again and finds none, and
    // then before the first batch of history it forgets: that renewal is
    // refused, and nothing is forgotten.
    let before_forgetting = 2 + files.div_ceil(DELETED_AT_ONCE);
    coordinator.renewals.store(0, Ordering::SeqCst);
    *coordinator.renewals_refused_after.lock().unwrap() = Some(before_forgetting);
    node.purge_due().await.unwrap();
    assert_eq!(
        coordinator.renewals.load(Ordering::SeqCst),
        before_forgetting + 1,
        "the renewal just before forgetting was asked for and refused"
    );
    assert_eq!(coordinator.forgets.load(Ordering::SeqCst), 0);
    assert!(
        node.create_tenant(&tenant("acme")).await.is_err(),
        "the purge is not done"
    );
    assert_eq!(
        coordinator.purge_releases.load(Ordering::SeqCst),
        0,
        "deletes were sent under the claim: it is left to run out"
    );

    // Renewed, once the claim has run out and is taken again, it forgets,
    // and the purge is done.
    *coordinator.renewals_refused_after.lock().unwrap() = None;
    cluster.clock.advance(hold() + Duration::from_secs(1));
    node.purge_due().await.unwrap();
    assert!(coordinator.forgets.load(Ordering::SeqCst) > 0);
    node.create_tenant(&tenant("acme")).await.unwrap();
}

#[tokio::test]
async fn a_look_over_of_a_tenant_that_took_its_purged_lineage_up_again_lists_nothing() {
    let cluster = Cluster::new();
    let backups = Listing::of(backup_store(), Duration::ZERO);
    let node = cluster.node_from(Settings {
        backups: Some(backups.clone()),
        ..cluster.settings()
    });
    let old = written_and_backed_up(&node).await;
    node.drop_tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(hold());
    node.purge_due().await.unwrap();
    assert!(keys_under(backups.inner.as_ref(), "_backups/acme/")
        .await
        .is_empty());

    // A tenant of the name is made and takes the purged lineage up, as one
    // adopting a backup of it another cluster took would; then a file
    // lands late under that lineage, as one of a backup this cluster began
    // before the purge might. It is the tenant's own now, and the look
    // over leaves it be without so much as a listing.
    node.create_tenant(&tenant("acme")).await.unwrap();
    let holder = NodeId::generate("adopting");
    let leased = cluster
        .coordinator
        .acquire(&acme(), &holder, LEASE)
        .await
        .unwrap();
    let Acquired::Lease { lease, .. } = leased else {
        panic!("{leased:?}");
    };
    let adoption = Adoption {
        lineage: old.lineage,
        at: LogPosition(1),
        keys: Vec::new(),
        restore_window: None,
    };
    let noted = cluster.coordinator.adopt_on_commit(&lease, &adoption);
    assert!(noted.await.unwrap());
    let restored = Commit {
        after: None,
        log_position: LogPosition(1),
        manifest: Some(vellev_storage::coordinator::ManifestRef("restored".into())),
        restore: Some(vellev_storage::coordinator::Restore {
            request: RequestId::generate(),
            asked: [0; 32],
            from: LogPosition(0),
            from_at: chrono::Utc::now(),
        }),
        adopting: Some(old.lineage),
    };
    cluster.coordinator.commit(&lease, restored).await.unwrap();
    cluster.coordinator.release(&lease).await.unwrap();
    let late = format!("{}late", files_of(&old));
    backups.inner.put(&late, Bytes::from("late")).await.unwrap();
    backups.listed();

    cluster.clock.advance(LOOKED_OVER_EVERY);
    node.purge_due().await.unwrap();
    assert_eq!(backups.listed(), [] as [String; 0]);
    assert_eq!(
        keys_under(backups.inner.as_ref(), "_backups/acme/").await,
        [late]
    );
}

#[tokio::test]
async fn a_tenant_restored_or_taken_up_is_as_due_a_backup_as_before() {
    let (store, backup) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    let acme = tenant("acme");
    node.adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        std::slice::from_ref(&backup)
    );

    // Taken up, the tenant has no backup by this cluster: it is backed up
    // the next time backups due are looked for, not a day on.
    node.back_up_due().await.unwrap();
    let kept = node.backups(&acme).await.unwrap();
    assert_eq!(kept.len(), 2, "{kept:?}");
    let own = &kept[1];
    assert_ne!(own.cluster, backup.cluster);

    // Restored from one of its own just before its next backup is due, it
    // is due it still: a restore is no backup.
    let every = Settings::new(NodeId::generate("node")).backup_every;
    cluster.clock.advance(every - Duration::from_secs(60));
    node.restore_backup(&acme, own.id, RequestId::generate())
        .await
        .unwrap();
    cluster.clock.advance(Duration::from_secs(61));
    node.back_up_due().await.unwrap();
    assert_eq!(node.backups(&acme).await.unwrap().len(), 3);
}

/// A database made for one test, dropped with it however the test ends:
/// from a runtime of its own on another thread, as the test's own cannot
/// be blocked on from within it.
struct ScratchDatabase {
    admin: String,
    name: String,
}

impl ScratchDatabase {
    /// One made through `admin`, the URL of a database that is there.
    async fn made_through(admin: &str) -> Self {
        assert_eq!(
            tokio::runtime::Handle::current().runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread,
            "dropping a database blocks the test's thread, so its tasks need another"
        );
        let name = format!(
            "vellev_scratch_{}_{}",
            Utc::now().timestamp(),
            uuid::Uuid::new_v4().simple()
        );
        let making = sqlx::PgPool::connect(admin).await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&making)
            .await
            .unwrap();
        making.close().await;
        Self {
            admin: admin.to_string(),
            name,
        }
    }

    fn url(&self) -> String {
        let (head, _) = self.admin.rsplit_once('/').unwrap();
        format!("{head}/{}", self.name)
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        let (admin, name) = (self.admin.clone(), self.name.clone());
        let dropped = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime to drop the database with");
            runtime.block_on(async {
                let admin = sqlx::PgPool::connect(&admin).await?;
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
                )))
                .execute(&admin)
                .await
                .map(|_| ())
            })
        })
        .join();
        if !matches!(dropped, Ok(Ok(()))) {
            eprintln!("could not drop the scratch database {}", self.name);
        }
    }
}

/// A login under way when a test's database is dropped, as a task its node
/// left behind can have: Postgres drops no database while it waits for the
/// answer to a login, for up to its `authentication_timeout`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_login_under_way_does_not_hold_up_the_drop_of_a_database() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Ok(url) = std::env::var("VELLEV_TEST_DATABASE_URL") else {
        eprintln!("VELLEV_TEST_DATABASE_URL is not set; skipping a Postgres node test");
        return;
    };
    let database = ScratchDatabase::made_through(&url).await;
    let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
    let mut login = tokio::net::TcpStream::connect((options.get_host(), options.get_port()))
        .await
        .unwrap();
    let asked = format!("user\0{}\0\0", options.get_username());
    login.write_i32(8 + asked.len() as i32).await.unwrap();
    login.write_i32(3 << 16).await.unwrap();
    login.write_all(asked.as_bytes()).await.unwrap();
    // The kind of the answer, its length, and what it asks for: 0 is nothing.
    assert_eq!(login.read_u8().await.unwrap(), b'R');
    login.read_i32().await.unwrap();
    assert_ne!(login.read_i32().await.unwrap(), 0, "no password asked for");
    tokio::spawn(async move {
        // Long enough for the drop to have begun, on a slow runner too.
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(login);
    });

    let began = std::time::Instant::now();
    drop(database);
    let took = began.elapsed();
    assert!(took < Duration::from_secs(30), "{took:?}");
}

/// The adoption path end to end on the Postgres coordinator, as the node
/// tests otherwise run it on the memory one alone: adopt with keys, the
/// request made again answered as it was and the other way refused,
/// back up under the lineage, restore its own, refuse a second adoption,
/// and purge only what this cluster took. Skipped without
/// `VELLEV_TEST_DATABASE_URL`, on a scratch database of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn adoption_runs_end_to_end_on_postgres() {
    let Ok(url) = std::env::var("VELLEV_TEST_DATABASE_URL") else {
        eprintln!("VELLEV_TEST_DATABASE_URL is not set; skipping a Postgres node test");
        return;
    };
    // Dropped with the test, passed or failed, once all that follows is.
    let database = ScratchDatabase::made_through(&url).await;
    let scratch = database.url();
    let (store, backup) = backed_up_elsewhere().await;
    let coordinator = Arc::new(
        vellev_storage::coordinator::PostgresCoordinator::connect(
            &scratch,
            8,
            Duration::from_secs(5),
        )
        .await
        .unwrap(),
    );
    let node = Node::new(
        coordinator.clone(),
        Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store.clone()),
            lease: LEASE,
            restore_window: Duration::ZERO,
            grace: Duration::ZERO,
            purge_after: Duration::ZERO,
            ..Settings::new(NodeId::generate("pg"))
        },
    );
    let acme = tenant("acme");
    let request = RequestId::generate();
    let adopted = node
        .adopt_backup(&acme, backup.id, true, request)
        .await
        .unwrap();
    assert_eq!(adopted.restore.from, backup.position());
    let now = coordinator.identity(&acme).await.unwrap().unwrap();
    assert_eq!((now.lineage, now.committed), (backup.lineage, true));
    let keys = node.keys(&acme).await.unwrap();
    assert_eq!(key_ids(&keys), key_ids(&backup.keys));
    assert_eq!(
        coordinator.restore_window(&acme).await.unwrap(),
        backup.restore_window
    );
    assert_eq!(notes_held(&node).await, [true, false]);

    // Asked again: as it was; the other way: reused.
    let again = node.adopt_backup(&acme, backup.id, true, request).await;
    assert_eq!(again.unwrap(), adopted);
    let other = node.adopt_backup(&acme, backup.id, false, request).await;
    assert!(matches!(other, Err(NodeError::Reused { .. })), "{other:?}");

    // A second adoption is refused; its own backups and restores work.
    let refused = node
        .adopt_backup(&acme, backup.id, false, RequestId::generate())
        .await;
    assert!(matches!(refused, Err(NodeError::NotLost(_))), "{refused:?}");
    let next = node.back_up(&acme).await.unwrap();
    assert_eq!(next.lineage, backup.lineage);
    assert_ne!(next.cluster, backup.cluster);
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        [backup.clone(), next.clone()]
    );
    noted(&node, 2, "later").await;
    node.restore_backup(&acme, backup.id, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(notes_held(&node).await, [true, false]);

    // Removed and purged, once the purge is due: what this cluster took
    // goes, and what the other took stays.
    node.drop_tenant(&acme).await.unwrap();
    let on_scratch = sqlx::PgPool::connect(&scratch).await.unwrap();
    sqlx::query("UPDATE vellev.purges SET requested_at = requested_at - interval '1 day'")
        .execute(&on_scratch)
        .await
        .unwrap();
    on_scratch.close().await;
    node.purge_due().await.unwrap();
    let left = node.backups(&acme).await.unwrap();
    assert_eq!(left, std::slice::from_ref(&backup), "{left:?}");
    node.shutdown().await;
}

#[tokio::test]
async fn a_node_whose_lease_went_before_it_noted_its_adoption_notes_nothing_for_the_next() {
    let (store, backup) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node_through = || {
        Node::new(
            coordinator.clone(),
            cluster.store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                backups: Some(store.clone()),
                ..cluster.settings()
            },
        )
    };
    let fetching = Arc::new(Fetching {
        inner: cluster.store.clone(),
        before_put: Hook::default(),
    });
    let stalled = Node::new(
        coordinator.clone(),
        fetching.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store.clone()),
            ..cluster.settings()
        },
    );
    let other = node_through();
    let acme = tenant("acme");
    // The node stalls past its lease as it fetches the backup's files, with
    // the adoption still to be noted; another node takes the tenant
    // meanwhile. The adoption is asked for under the lease the node holds,
    // which is no more, and so refused: not under the lease current now,
    // which is the other node's and asked for nothing.
    let (clock, elsewhere) = (cluster.clock.clone(), other.clone());
    fetching.before_put.set(async move {
        clock.advance(LEASE + Duration::from_secs(1));
        drop(elsewhere.tenant(&tenant("acme")).await.unwrap());
    });
    let lost = stalled
        .adopt_backup(&acme, backup.id, true, RequestId::generate())
        .await;
    assert!(!fetching.before_put.is_set(), "the machine slept");
    // Told as the hold lost, or as the noting refused under the lease the
    // node held, whichever it meets first.
    let fenced = |failure: &NodeError| match failure {
        NodeError::Storage(StorageError::Coordinator(refused)) => {
            matches!(refused, CoordinatorError::Fenced { .. })
        }
        _ => false,
    };
    assert!(
        matches!(&lost, Err(NodeError::Lost(_))) || lost.as_ref().is_err_and(fenced),
        "{lost:?}"
    );

    // The other node writes the tenant as the tenant it is: nothing noted
    // stands in its way, and nothing of the backup is taken.
    noted(&other, 1, "its own").await;
    let now = cluster.coordinator.identity(&acme).await.unwrap().unwrap();
    assert!(now.committed && now.lineage != backup.lineage, "{now:?}");
    assert_eq!(cluster.coordinator.keys(&acme).await.unwrap(), []);
}

/// A tenant's store that does what a test has it do once, just before the
/// next write into it: as a restore fetching a backup's files back makes.
#[derive(Debug)]
struct Fetching {
    inner: Arc<Store>,
    before_put: Hook,
}

#[async_trait]
impl Blobs for Fetching {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.before_put.run().await;
        self.inner.put(key, bytes).await
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.before_put.run().await;
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_restore_says_when_what_it_went_back_to_was_as_its_source_says_on_a_clock_however_fine() {
    let cluster = Cluster::new();
    // A clock to the nanosecond, as a Linux machine's is.
    cluster.clock.advance(Duration::from_nanos(123_456_789));
    let node = backing_up_to(&cluster, backup_store());
    let acme = tenant("acme");
    restorable(&node, &acme).await;
    let (_, points) = node.restore_points(&acme).await.unwrap().unwrap();
    let (_, latest) = points.unwrap();
    let request = RequestId::generate();
    let restored = node
        .restore(&acme, Point::Position(latest.position), request)
        .await
        .unwrap();
    assert_eq!(
        (restored.restore.from, restored.restore.from_at),
        (latest.position, latest.at),
        "the time the restore point says"
    );
    let again = node
        .restore(&acme, Point::Position(latest.position), request)
        .await
        .unwrap();
    assert_eq!(again, restored, "and the same asked again, from the record");

    let backup = node.back_up(&acme).await.unwrap();
    let from_backup = node
        .restore_backup(&acme, backup.id, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(from_backup.restore.from_at, backup.taken_at);
}

/// A tenants' store that goes wrong as a test has it: the delete of one
/// file given up unanswered, once, and remembered, to be landed late; a file
/// written with every delete, as by a node still writing; listings that
/// fail; a delete that never answers, once it is said to have been sent,
/// and remembered, to be landed late. It remembers every key it was
/// given.
#[derive(Debug)]
struct Troubled {
    inner: Arc<Store>,
    giving_up_on: std::sync::Mutex<Option<String>>,
    given_up: std::sync::Mutex<Vec<String>>,
    refilling: AtomicBool,
    refilled: AtomicUsize,
    lists_fail: AtomicBool,
    deletes_hang: AtomicBool,
    delete_sent: tokio::sync::Notify,
    hung: std::sync::Mutex<Vec<String>>,
    put: std::sync::Mutex<Vec<String>>,
}

impl Troubled {
    fn over(inner: Arc<Store>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            giving_up_on: std::sync::Mutex::new(None),
            given_up: std::sync::Mutex::default(),
            refilling: AtomicBool::new(false),
            refilled: AtomicUsize::new(0),
            lists_fail: AtomicBool::new(false),
            deletes_hang: AtomicBool::new(false),
            delete_sent: tokio::sync::Notify::new(),
            hung: std::sync::Mutex::default(),
            put: std::sync::Mutex::default(),
        })
    }
}

#[async_trait]
impl Blobs for Troubled {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.put.lock().unwrap().push(key.to_string());
        self.inner.put(key, bytes).await
    }
    /// Noted as a write whole is.
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.put.lock().unwrap().push(key.to_string());
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        if self.lists_fail.load(Ordering::SeqCst) {
            return Err(StorageError::Blob {
                key: prefix.to_string(),
                source: "connection reset".into(),
            });
        }
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        let given_up = {
            let mut giving_up_on = self.giving_up_on.lock().unwrap();
            let it = giving_up_on.as_deref() == Some(key);
            it.then(|| giving_up_on.take()).is_some()
        };
        if given_up {
            self.given_up.lock().unwrap().push(key.to_string());
            return Err(vellev_storage::blobs::unanswered(
                key,
                Duration::from_secs(187),
            ));
        }
        if self.deletes_hang.load(Ordering::SeqCst) {
            self.hung.lock().unwrap().push(key.to_string());
            self.delete_sent.notify_one();
            std::future::pending::<()>().await;
        }
        if self.refilling.load(Ordering::SeqCst) {
            let n = self.refilled.fetch_add(1, Ordering::SeqCst);
            let late = format!("acme/late/{n}");
            self.inner.put(&late, Bytes::from("late")).await?;
        }
        self.inner.delete(key).await
    }
}

/// Acme with a segment and more, backed up by another cluster to a store
/// of backups, which is returned with the backup.
async fn backed_up_elsewhere_with_a_segment() -> (Arc<dyn Blobs>, Backup) {
    let elsewhere = Cluster::new();
    let store = backup_store();
    let source = backing_up_to(&elsewhere, store.clone());
    let backup = written_and_backed_up(&source).await;
    assert!(backup.files().any(|key| key.contains("/segment/")));
    (store, backup)
}

/// A node of `cluster` through `coordinator`, keeping tenants in `blobs`
/// and backing up to `backups`.
fn node_over(
    cluster: &Cluster,
    coordinator: Arc<Unrenewing>,
    blobs: Arc<dyn Blobs>,
    backups: Arc<dyn Blobs>,
) -> Node {
    Node::new(
        coordinator,
        blobs,
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(backups),
            ..cluster.settings()
        },
    )
}

#[tokio::test]
async fn a_delete_given_up_by_a_purge_that_failed_lands_before_the_name_can_be_taken_again() {
    let (store, backup) = backed_up_elsewhere_with_a_segment().await;
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let blobs = Troubled::over(cluster.store.clone());
    let node = node_over(&cluster, coordinator.clone(), blobs.clone(), store.clone());
    let acme = tenant("acme");
    let adopt = || async {
        node.adopt_backup(&acme, backup.id, false, RequestId::generate())
            .await
    };
    adopt().await.unwrap();
    let purged = acme_keys(cluster.store.as_ref()).await;
    node.drop_tenant(&acme).await.unwrap();
    cluster.clock.advance(hold());

    // The purge's delete of the tenant's segment is given up unanswered:
    // the purge fails, with that delete's fate unknown.
    let segment = purged.iter().find(|key| key.contains("/segment/"));
    *blobs.giving_up_on.lock().unwrap() = segment.cloned();
    node.purge_due().await.unwrap();
    let given_up = blobs.given_up.lock().unwrap().clone();
    assert_eq!(given_up.len(), 1, "one delete was given up");
    assert!(keys_under(cluster.store.as_ref(), "acme/")
        .await
        .contains(&given_up[0]));

    // Its claim is not let go, so nothing purges the tenant, and the name
    // cannot be taken, by a tenant made afresh or one taken up again, for
    // as long as that delete may still land.
    node.purge_due().await.unwrap();
    assert_eq!(coordinator.purge_releases.load(Ordering::SeqCst), 0);
    assert!(keys_under(cluster.store.as_ref(), "acme/")
        .await
        .contains(&given_up[0]));
    assert!(node.create_tenant(&acme).await.is_err());
    let refused = adopt().await;
    assert!(
        matches!(refused, Err(NodeError::Purging { .. })),
        "{refused:?}"
    );

    // It lands. Only once the claim has run out is the tenant purged, and
    // then its lineage taken up again from the same backup (DW-680, T5),
    // under keys of its own: none the tenant purged had, so that no delete
    // of one of those, however late it lands, takes anything from it.
    cluster.store.delete(&given_up[0]).await.unwrap();
    cluster.clock.advance(hold() + Duration::from_secs(1));
    node.purge_due().await.unwrap();
    assert!(keys_under(cluster.store.as_ref(), "acme/").await.is_empty());
    adopt().await.unwrap();
    let adopted = acme_keys(cluster.store.as_ref()).await;
    let again: Vec<&String> = adopted.intersection(&purged).collect();
    assert!(again.is_empty(), "the tenant taken up again has {again:?}");
    node.shutdown().await;
    cluster.clock.advance(LEASE + Duration::from_secs(1));
    let fresh = backing_up_to(&cluster, store.clone());
    assert_eq!(notes_held(&fresh).await, [true, true]);
    fresh.back_up(&acme).await.unwrap();
}

#[tokio::test]
async fn a_purge_that_gave_up_on_a_tenant_still_written_to_lets_its_claim_go_at_once() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let blobs = Troubled::over(cluster.store.clone());
    let node = node_over(&cluster, coordinator.clone(), blobs.clone(), backup_store());
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, 1, "fox").await;
    node.drop_tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(hold());

    // A file lands with every delete, so every pass finds more: the purge
    // gives up for now, every delete it sent answered.
    blobs.refilling.store(true, Ordering::SeqCst);
    node.purge_due().await.unwrap();
    assert!(blobs.refilled.load(Ordering::SeqCst) > 0);
    assert!(!keys_under(cluster.store.as_ref(), "acme/").await.is_empty());
    assert!(node.create_tenant(&tenant("acme")).await.is_err());
    assert_eq!(
        coordinator.purge_releases.load(Ordering::SeqCst),
        1,
        "let go, for the next pass to go on"
    );
    blobs.refilling.store(false, Ordering::SeqCst);
    node.purge_due().await.unwrap();
    assert!(keys_under(cluster.store.as_ref(), "acme/").await.is_empty());
    node.create_tenant(&tenant("acme")).await.unwrap();
    assert_eq!(
        coordinator.purge_releases.load(Ordering::SeqCst),
        1,
        "done, its claim was ended by the coordinator: there was none to let go"
    );
}

#[tokio::test]
async fn a_purge_that_failed_before_it_sent_any_delete_lets_its_claim_go_at_once() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let blobs = Troubled::over(cluster.store.clone());
    let node = node_over(&cluster, coordinator.clone(), blobs.clone(), backup_store());
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, 1, "fox").await;
    node.drop_tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(hold());

    blobs.lists_fail.store(true, Ordering::SeqCst);
    let kept = keys_under(cluster.store.as_ref(), "acme/").await;
    node.purge_due().await.unwrap();
    assert_eq!(keys_under(cluster.store.as_ref(), "acme/").await, kept);
    // The claim is let go on a task of its own, which is given its turn.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(coordinator.purge_releases.load(Ordering::SeqCst), 1);
    blobs.lists_fail.store(false, Ordering::SeqCst);
    node.purge_due().await.unwrap();
    assert!(keys_under(cluster.store.as_ref(), "acme/").await.is_empty());
    node.create_tenant(&tenant("acme")).await.unwrap();
}

#[tokio::test]
async fn a_purge_stopped_with_a_delete_on_its_way_leaves_its_claim_to_run_out() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let blobs = Troubled::over(cluster.store.clone());
    let node = node_over(&cluster, coordinator.clone(), blobs.clone(), backup_store());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    noted(&node, 1, "fox").await;
    node.drop_tenant(&acme).await.unwrap();
    cluster.clock.advance(hold());

    // Whoever runs the purge is stopped, as a node shutting down stops its
    // tasks, once a delete has been sent and before it is answered.
    blobs.deletes_hang.store(true, Ordering::SeqCst);
    tokio::select! {
        biased;
        () = blobs.delete_sent.notified() => {}
        purged = node.purge_due() => panic!("{purged:?}"),
    }
    blobs.deletes_hang.store(false, Ordering::SeqCst);
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(coordinator.purge_releases.load(Ordering::SeqCst), 0);
    let claimed = cluster
        .coordinator
        .claim_purge(&acme, Duration::ZERO, hold());
    assert!(claimed.await.unwrap().is_none(), "held still");
    node.purge_due().await.unwrap();
    assert!(node.create_tenant(&acme).await.is_err());

    cluster.clock.advance(hold() + Duration::from_secs(1));
    node.purge_due().await.unwrap();
    assert!(keys_under(cluster.store.as_ref(), "acme/").await.is_empty());
    node.create_tenant(&acme).await.unwrap();
}

/// Acme on a node over a troubled store: notes 1 and 2 written, with
/// `vector` if any, note 1 in a segment, and backed up; then notes 3 to 5
/// written, a checkpoint made after each, so that once the tenant is
/// compacted, which merges its four segments first, every file the backup
/// lists lies below its newest checkpoint, which lists none of them, and
/// goes. The node is returned with
/// its cluster, its tenants' store and the backup.
async fn backed_up_and_merged_past(
    vector: Option<Vec<f32>>,
) -> (Cluster, Arc<dyn Blobs>, Arc<Troubled>, Node, Backup) {
    let cluster = Cluster::new();
    let store = backup_store();
    let blobs = Troubled::over(cluster.store.clone());
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over(&cluster, coordinator, blobs.clone(), store.clone());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let tenant = node.tenant(&acme).await.unwrap();
    let written = |n, title| note(n, title, vector.clone());
    tenant
        .write(vec![schema(EmbeddingProvider::None), written(1, "fox")])
        .await
        .unwrap();
    tenant.flush().await.unwrap();
    tenant.write(vec![written(2, "hen")]).await.unwrap();
    let backup = node.back_up(&acme).await.unwrap();
    for (n, title) in [(3, "owl"), (4, "elk"), (5, "bee")] {
        tenant.write(vec![written(n, title)]).await.unwrap();
        tenant.flush().await.unwrap();
    }
    drop(tenant);
    (cluster, store, blobs, node, backup)
}

/// The one file of `kind` the backup lists, by the directory it lies in.
fn listed_of_kind(backup: &Backup, kind: &str) -> String {
    let mut listed = backup
        .files()
        .filter(|key| key.contains(&format!("/{kind}/")));
    let file = listed.next().cloned();
    assert!(listed.next().is_none(), "the backup lists one {kind} file");
    file.unwrap_or_else(|| panic!("the backup lists no {kind} file"))
}

/// Every segment, index and vectors file the checkpoint acme is committed
/// at names, and the logs it replays.
async fn named_by_the_head(cluster: &Cluster) -> Vec<String> {
    let committed = cluster.coordinator.committed(&key("acme")).await.unwrap();
    let head = committed.and_then(|committed| committed.manifest).unwrap();
    let frame = cluster.store.get(&head.0).await.unwrap();
    let Ok(Head::Manifest(checkpoint)) = decode_head(&head.0, &frame) else {
        panic!("a restore commits a checkpoint, and {head:?} is none");
    };
    let segments = checkpoint.segments.into_iter();
    let named = segments.flat_map(|segment| [Some(segment.key), segment.index, segment.vectors]);
    named.flatten().chain(checkpoint.replay).collect()
}

/// Acme restored from `backup` on `node`, which must succeed, and seen to
/// have put no key the backup lists and to name none: DW-680's rule, that
/// nothing comes in from outside a tenant's store under the key it had.
/// Before DW-680 it did both, and a delete of one of those keys sent before
/// the restore, and landing after it, took it from under the head.
async fn restored_under_no_key_the_backup_lists(
    cluster: &Cluster,
    blobs: &Troubled,
    node: &Node,
    backup: &Backup,
) {
    let had = blobs.put.lock().unwrap().len();
    node.restore_backup(&tenant("acme"), backup.id, RequestId::generate())
        .await
        .unwrap();
    let listed: Vec<&String> = backup.files().collect();
    let put = blobs.put.lock().unwrap()[had..].to_vec();
    let put: Vec<&String> = put.iter().filter(|key| listed.contains(key)).collect();
    let named = named_by_the_head(cluster).await;
    let named: Vec<&String> = named.iter().filter(|key| listed.contains(key)).collect();
    assert!(
        put.is_empty() && named.is_empty(),
        "DW-680 K4: a restore from a backup put {put:?} and its head names {named:?}, \
         keys the backup lists"
    );
}

/// DW-680, T1: a clean gives up the delete of the one file of `kind` the
/// backup lists; the tenant is restored from that backup, which it took
/// itself, and the delete lands. A node with nothing of its own opens the
/// tenant and holds every note the backup held, and the tenant is backed
/// up again. With `rule`, the restore is first seen to keep DW-680's rule.
async fn a_delete_given_up_lands_after_a_restore_from_the_tenants_own_backup(
    kind: &str,
    vector: Option<Vec<f32>>,
    rule: bool,
) {
    let (cluster, store, blobs, node, backup) = backed_up_and_merged_past(vector).await;
    let acme = tenant("acme");
    let file = listed_of_kind(&backup, kind);
    *blobs.giving_up_on.lock().unwrap() = Some(file.clone());
    let cleaned = node.tenant(&acme).await.unwrap();
    let cleaned = cleaned.compact(Duration::ZERO).await;
    assert!(cleaned.is_err(), "the clean was told a delete was lost");
    assert_eq!(*blobs.given_up.lock().unwrap(), std::slice::from_ref(&file));
    assert!(keys_under(cluster.store.as_ref(), "acme/")
        .await
        .contains(&file));

    if rule {
        restored_under_no_key_the_backup_lists(&cluster, &blobs, &node, &backup).await;
    } else {
        node.restore_backup(&acme, backup.id, RequestId::generate())
            .await
            .unwrap();
    }
    cluster.store.delete(&file).await.unwrap();
    node.shutdown().await;
    cluster.clock.advance(LEASE + Duration::from_secs(1));
    let fresh = backing_up_to(&cluster, store);
    assert_eq!(notes_held(&fresh).await, [true, true]);
    let held = fresh.tenant(&acme).await.unwrap();
    assert!(held.read(|state| state.get(&notes(), id(3)).is_none()));
    fresh.back_up(&acme).await.unwrap();
}

#[tokio::test]
async fn a_late_delete_of_a_checkpoint_a_backup_lists_spares_the_tenant_restored_from_it() {
    a_delete_given_up_lands_after_a_restore_from_the_tenants_own_backup("manifest", None, false)
        .await;
}

#[tokio::test]
async fn a_late_delete_of_a_log_a_backup_lists_spares_the_tenant_restored_from_it() {
    a_delete_given_up_lands_after_a_restore_from_the_tenants_own_backup("log", None, false).await;
}

/// The reported bug: before DW-680 the restore found the segment there
/// still, wrote nothing, and committed a checkpoint that named it; the
/// delete then took it, and no node with nothing of its own could open the
/// tenant.
#[tokio::test]
async fn a_late_delete_of_a_segment_a_backup_lists_spares_the_tenant_restored_from_it() {
    a_delete_given_up_lands_after_a_restore_from_the_tenants_own_backup("segment", None, true)
        .await;
}

#[tokio::test]
async fn a_late_delete_of_a_vectors_file_a_backup_lists_spares_the_tenant_restored_from_it() {
    let vector = Some(vec![1.0, 0.5]);
    a_delete_given_up_lands_after_a_restore_from_the_tenants_own_backup("vectors", vector, true)
        .await;
}

/// DW-680, T2: a clean's minute runs out with its deletes sent and none
/// answered, and it returns as if all were well. The tenant is restored
/// from its own backup, and the deletes land.
#[tokio::test(start_paused = true)]
async fn deletes_a_clean_stopped_waiting_for_land_after_a_restore_from_the_tenants_own_backup() {
    let (cluster, store, blobs, node, backup) = backed_up_and_merged_past(None).await;
    let acme = tenant("acme");
    blobs.deletes_hang.store(true, Ordering::SeqCst);
    let cleaned = node.tenant(&acme).await.unwrap();
    let cleaned = cleaned.compact(Duration::ZERO).await;
    assert_eq!(cleaned.unwrap(), 0, "a pass that ran out of time");
    blobs.deletes_hang.store(false, Ordering::SeqCst);
    let hung = blobs.hung.lock().unwrap().clone();
    let segment = listed_of_kind(&backup, "segment");
    assert!(hung.contains(&segment), "{hung:?}");
    let kept = keys_under(cluster.store.as_ref(), "acme/").await;
    assert!(hung.iter().all(|key| kept.contains(key)), "{hung:?}");

    restored_under_no_key_the_backup_lists(&cluster, &blobs, &node, &backup).await;
    for key in &hung {
        cluster.store.delete(key).await.unwrap();
    }
    node.shutdown().await;
    cluster.clock.advance(LEASE + Duration::from_secs(1));
    let fresh = backing_up_to(&cluster, store);
    assert_eq!(notes_held(&fresh).await, [true, true]);
    fresh.back_up(&acme).await.unwrap();
}

#[tokio::test]
async fn a_claim_none_of_whose_answers_was_heard_is_let_go() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing {
        claims_unheard: AtomicBool::new(true),
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let node = backing_up_through(&cluster, coordinator.clone(), backup_store()).await;
    let failed = node.back_up(&tenant("acme")).await;
    assert!(failed.is_err(), "{failed:?}");
    assert!(coordinator.claims.load(Ordering::SeqCst) > 1, "asked again");
    // Taken, each time, for all the node heard: so it is let go, and
    // another may take it at once rather than a claim later.
    assert!(unclaimed(&cluster.coordinator, &tenant("acme")).await);
}

#[tokio::test]
async fn a_claim_whose_holder_stops_waiting_as_it_is_let_go_is_let_go_all_the_same() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let blobs = Troubled::over(cluster.store.clone());
    let node = node_over(&cluster, coordinator.clone(), blobs.clone(), backup_store());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    noted(&node, 1, "fox").await;
    node.drop_tenant(&acme).await.unwrap();
    cluster.clock.advance(hold());

    // A purge gives up on a tenant still written to and lets its claim go,
    // the coordinator slow to answer; whoever ran the purge is stopped
    // just then, as a node shutting down stops its tasks.
    blobs.refilling.store(true, Ordering::SeqCst);
    coordinator.releases_wait.store(true, Ordering::SeqCst);
    tokio::select! {
        biased;
        () = coordinator.release_asked.notified() => {}
        purged = node.purge_due() => panic!("{purged:?}"),
    }
    let claimed = || async {
        let claimed = cluster
            .coordinator
            .claim_purge(&acme, Duration::ZERO, hold());
        claimed.await.unwrap()
    };
    assert!(claimed().await.is_none(), "held until it is let go");
    coordinator.releases_wait.store(false, Ordering::SeqCst);
    coordinator.release_let_through.notify_one();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        claimed().await.is_some(),
        "let go on a task of its own, which ran to its end"
    );
}

#[tokio::test]
async fn a_purge_that_failed_with_only_a_backups_delete_sent_leaves_its_claim_to_run_out_too() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let backups = Troubled::over(Cluster::new().store.clone());
    let node = node_over(
        &cluster,
        coordinator.clone(),
        cluster.store.clone(),
        backups.clone(),
    );
    let acme = tenant("acme");
    written_and_backed_up(&node).await;
    node.drop_tenant(&acme).await.unwrap();
    cluster.clock.advance(hold());

    // A first purge deletes the tenant's files and fails listing its
    // backups; its claim, files deleted under it, runs out.
    backups.lists_fail.store(true, Ordering::SeqCst);
    node.purge_due().await.unwrap();
    assert!(keys_under(cluster.store.as_ref(), "acme/").await.is_empty());
    backups.lists_fail.store(false, Ordering::SeqCst);
    cluster.clock.advance(hold() + Duration::from_secs(1));

    // The next finds no file of the tenant's to delete, and has a delete
    // of one of its backups' given up: sent under the claim all the same,
    // to a store whose files a tenant of the lineage would take the names
    // of again.
    let kept = keys_under(backups.inner.as_ref(), "_backups/acme/").await;
    *backups.giving_up_on.lock().unwrap() = kept.first().cloned();
    node.purge_due().await.unwrap();
    assert_eq!(backups.given_up.lock().unwrap().len(), 1);
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(coordinator.purge_releases.load(Ordering::SeqCst), 0);
    node.purge_due().await.unwrap();
    assert!(node.create_tenant(&acme).await.is_err());

    cluster.clock.advance(hold() + Duration::from_secs(1));
    node.purge_due().await.unwrap();
    assert!(keys_under(backups.inner.as_ref(), "_backups/acme/")
        .await
        .is_empty());
    node.create_tenant(&acme).await.unwrap();
}

/// A store each delete of which, of a key holding `only` if that is given,
/// waits out a backoff on the runtime's timers before the request goes, as
/// the store's client does between two tries. The first such runs a hook
/// before it waits, and every delete sent once that hook has run is
/// counted.
#[derive(Debug)]
struct Backoff {
    inner: Arc<dyn Blobs>,
    only: Option<&'static str>,
    before_backoff: Hook,
    hooked: AtomicBool,
    sent_since: AtomicUsize,
}

impl Backoff {
    fn over(inner: Arc<dyn Blobs>, only: Option<&'static str>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            only,
            before_backoff: Hook::default(),
            hooked: AtomicBool::new(false),
            sent_since: AtomicUsize::new(0),
        })
    }

    /// Have the machine be suspended for a claim's hold, as `claims` counts
    /// it, while the next delete is parked on its backoff: by another task,
    /// which on the one thread these tests run on has its turn only once
    /// the delete has parked. So the clock moves between two polls of the
    /// delete, as it does over a suspend, and not within one.
    fn suspended_while_parked(&self, claims: Arc<RuntimeClock>) {
        self.before_backoff.set(async move {
            tokio::spawn(async move { claims.sleep_through(hold()) });
        });
    }
}

#[async_trait]
impl Blobs for Backoff {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        if self.only.is_none_or(|only| key.contains(only)) {
            tokio::time::sleep(Duration::from_millis(25)).await;
            if self.before_backoff.is_set() {
                self.before_backoff.run().await;
                self.hooked.store(true, Ordering::SeqCst);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        if self.hooked.load(Ordering::SeqCst) {
            self.sent_since.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_machine_suspended_between_two_tries_of_a_delete_sends_nothing_once_woken() {
    let cluster = Cluster::new();
    let inner = backup_store();
    let store = Backoff::over(inner.clone(), None);
    let claims = Arc::new(RuntimeClock::new());
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        claim_clock: claims.clone(),
        ..cluster.settings()
    });
    written_and_backed_up(&node).await;
    let kept = keys_under(inner.as_ref(), "_backups/acme/").await.len();
    assert!(kept > 2);
    node.drop_tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(hold());

    // The machine is suspended past the claim while a purge's delete in
    // the backups waits out a backoff inside the store's client. Woken,
    // the client's own timer fires and takes the delete up again: the
    // claim's clock is asked before it is, and nothing is sent.
    store.suspended_while_parked(claims);
    node.purge_due().await.unwrap();
    assert!(!store.before_backoff.is_set(), "the machine slept");
    assert_eq!(store.sent_since.load(Ordering::SeqCst), 0);
    assert_eq!(
        keys_under(inner.as_ref(), "_backups/acme/").await.len(),
        kept,
        "nothing was deleted once the claim had run out by its own clock"
    );
    assert!(node.create_tenant(&tenant("acme")).await.is_err());
}

#[tokio::test]
async fn a_machine_suspended_between_two_tries_of_a_tenants_file_delete_sends_nothing_once_woken() {
    let cluster = Cluster::new();
    let blobs = Backoff::over(cluster.store.clone(), None);
    let claims = Arc::new(RuntimeClock::new());
    let node = Node::new(
        cluster.coordinator.clone(),
        blobs.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(backup_store()),
            claim_clock: claims.clone(),
            ..cluster.settings()
        },
    );
    written_and_backed_up(&node).await;
    let kept = keys_under(cluster.store.as_ref(), "acme/").await.len();
    assert!(kept > 2);
    node.drop_tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(hold());

    // The same, in the tenants' store, where a file deleted late is not
    // put back by anything.
    blobs.suspended_while_parked(claims);
    node.purge_due().await.unwrap();
    assert!(!blobs.before_backoff.is_set(), "the machine slept");
    assert_eq!(blobs.sent_since.load(Ordering::SeqCst), 0);
    assert_eq!(
        keys_under(cluster.store.as_ref(), "acme/").await.len(),
        kept
    );
    assert!(node.create_tenant(&tenant("acme")).await.is_err());
}

#[tokio::test]
async fn a_machine_suspended_between_two_tries_of_a_prune_sends_nothing_once_woken() {
    let cluster = Cluster::new();
    let inner = backup_store();
    let day = Duration::from_secs(24 * 60 * 60);
    let claims = Arc::new(RuntimeClock::new());
    let plain = cluster.node_from(Settings {
        backups: Some(inner.clone()),
        backups_kept: day,
        clock: cluster.clock.clone(),
        ..cluster.settings()
    });
    let acme = tenant("acme");
    let first = written_and_backed_up(&plain).await;
    cluster.clock.advance(Duration::from_secs(60 * 60));
    noted(&plain, 3, "owl").await;
    let second = plain.back_up(&acme).await.unwrap();
    drop(plain);
    cluster.clock.advance(LEASE + Duration::from_secs(1));

    // Under a claim on a tenant's backups, in pruning: the machine is
    // suspended past the claim while the delete of an old backup's record
    // waits between two tries. Nothing is pruned once it wakes, and the
    // backup made is the run's outcome all the same.
    let store = Backoff::over(inner.clone(), Some(".backup.json"));
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        backups_kept: day,
        clock: cluster.clock.clone(),
        claim_clock: claims.clone(),
        ..cluster.settings()
    });
    cluster.clock.advance(2 * day);
    noted(&node, 4, "elk").await;
    let before = keys_under(inner.as_ref(), "_backups/acme/").await;
    store.suspended_while_parked(claims);
    let third = node.back_up(&acme).await.unwrap();
    assert!(
        !store.before_backoff.is_set(),
        "the machine slept in pruning"
    );
    assert_eq!(store.sent_since.load(Ordering::SeqCst), 0);
    let after = keys_under(inner.as_ref(), "_backups/acme/").await;
    let gone: Vec<_> = before.iter().filter(|key| !after.contains(key)).collect();
    assert!(gone.is_empty(), "{gone:?}");
    assert_eq!(node.backups(&acme).await.unwrap(), [first, second, third]);
}

#[tokio::test]
async fn backups_are_taken_and_pruned_by_the_clock_the_node_is_given() {
    let cluster = Cluster::new();
    let store = backup_store();
    let day = Duration::from_secs(24 * 60 * 60);
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        backups_kept: day,
        clock: cluster.clock.clone(),
        ..cluster.settings()
    });
    let acme = tenant("acme");
    let first = written_and_backed_up(&node).await;
    assert_eq!(first.taken_at, cluster.clock.now(), "by the node's clock");

    // An hour on by that clock, whatever the machine's says, which is days
    // past it: the first is kept, a day not being up.
    cluster.clock.advance(Duration::from_secs(60 * 60));
    noted(&node, 3, "owl").await;
    let second = node.back_up(&acme).await.unwrap();
    assert_eq!(
        node.backups(&acme).await.unwrap(),
        [first.clone(), second.clone()]
    );

    // Two days on, both are older than a day, and the newest of them is
    // kept all the same, with the one taken now.
    cluster.clock.advance(2 * day);
    noted(&node, 4, "elk").await;
    let third = node.back_up(&acme).await.unwrap();
    assert_eq!(node.backups(&acme).await.unwrap(), [third]);
}

#[tokio::test]
async fn a_backup_lacking_a_file_stays_listed_and_says_which_when_it_is_restored_from() {
    let elsewhere = Cluster::new();
    let store = backup_store();
    let source = backing_up_to(&elsewhere, store.clone());
    let backup = written_and_backed_up(&source).await;
    let acme = tenant("acme");
    let kept = keys_under(store.as_ref(), "_backups/acme/").await;
    let lost = kept
        .iter()
        .find(|key| key.contains("/data/") && key.contains("/segment/"))
        .unwrap()
        .clone();
    store.delete(&lost).await.unwrap();

    // Nothing looks whether a backup's files are there until it is
    // restored from: it is listed still.
    assert_eq!(
        source.backups(&acme).await.unwrap(),
        std::slice::from_ref(&backup)
    );

    // A cluster without the file is told which backup lacks which file,
    // and takes nothing of it.
    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    // The same request is made again once the backup is mended: a refusal is
    // not an answer to be given again, for either way of restoring.
    let (adopting, restoring) = (RequestId::generate(), RequestId::generate());
    let refused = node.adopt_backup(&acme, backup.id, false, adopting).await;
    let Err(NodeError::Storage(StorageError::BackupLacks {
        tenant,
        backup: lacking,
        file,
    })) = refused
    else {
        panic!("{refused:?}");
    };
    assert_eq!((tenant, lacking), (acme.clone(), backup.id));
    // The key the backup lists it by, whole: the backup's own prefix and
    // that, and no other file whose name ends alike.
    assert_eq!(lost, format!("{}{file}", files_of(&backup)));
    let now = cluster.coordinator.identity(&acme).await.unwrap().unwrap();
    assert!(!now.committed && now.lineage != backup.lineage, "{now:?}");

    // Nor does the cluster that took it, which has the file still, restore
    // from it: a restore copies every file it needs from the backup, none
    // from the tenant's store (DW-680). Its next backup puts the file
    // back, as it mends any backup whose file it still has, and then both
    // restore from it.
    let refused = source.restore_backup(&acme, backup.id, restoring).await;
    assert!(
        matches!(
            refused,
            Err(NodeError::Storage(StorageError::BackupLacks { .. }))
        ),
        "{refused:?}"
    );
    source.back_up(&acme).await.unwrap();
    assert!(keys_under(store.as_ref(), "_backups/acme/")
        .await
        .contains(&lost));
    source
        .restore_backup(&acme, backup.id, restoring)
        .await
        .unwrap();
    node.adopt_backup(&acme, backup.id, false, adopting)
        .await
        .unwrap();
    assert_eq!(notes_held(&node).await, [true, true]);
}

/// DW-681 trigger D through a node, F2b: a tenant's restore window made
/// longer. A node cleans with the window and its grace on top; the first
/// clean, with one hour in all, deletes below the newest checkpoint, the
/// one before it among them. Once the window is longer, the next clean
/// keeps more: it finds files young by four hours below that checkpoint,
/// walks back past it to the one deleted, and is to succeed all the same.
/// Today it fails, and every round after it, until every file is older
/// than four hours.
#[tokio::test]
async fn a_node_cleans_after_the_tenants_window_was_made_longer() {
    let cluster = Cluster::new();
    let hour = Duration::from_secs(60 * 60);
    let clock = Arc::new(ManualClock::starting_at(Utc::now()));
    let node = cluster.node_from(Settings {
        clock: clock.clone(),
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(0, "ant", None)])
        .await
        .unwrap();
    acme.flush().await.unwrap();
    acme.write(vec![note(1, "fox", None)]).await.unwrap();
    acme.flush().await.unwrap();
    clock.advance(2 * hour);
    assert!(acme.compact(hour).await.unwrap() > 0);
    if let Err(error) = acme.compact(4 * hour).await {
        panic!("DW-681: a clean failed with nothing in its way: {error}");
    }
}
/// Every key acme has in `store`.
async fn acme_keys(store: &dyn Blobs) -> std::collections::BTreeSet<String> {
    keys_under(store, "acme/").await.into_iter().collect()
}

/// DW-680, T4: a node's clean sends its deletes and hears nothing, the
/// lease runs out and a second node takes the tenant up and restores it
/// from its own backup, and only then do the deletes the first node sent
/// land. A third node, with nothing of its own, opens the tenant and holds
/// every note the backup held.
#[tokio::test]
async fn deletes_a_deposed_node_sent_land_after_another_restores_the_tenant_from_its_backup() {
    let (cluster, store, blobs, first, backup) = backed_up_and_merged_past(None).await;
    let acme = tenant("acme");
    blobs.deletes_hang.store(true, Ordering::SeqCst);
    let cleaning = tokio::spawn({
        let first = first.clone();
        let acme = acme.clone();
        async move {
            first
                .tenant(&acme)
                .await
                .unwrap()
                .compact(Duration::ZERO)
                .await
        }
    });
    let sent = tokio::time::timeout(Duration::from_secs(30), blobs.delete_sent.notified());
    sent.await.expect("the clean sends its deletes");
    let hung = blobs.hung.lock().unwrap().clone();
    assert!(
        hung.contains(&listed_of_kind(&backup, "segment")),
        "{hung:?}"
    );

    cluster.clock.advance(LEASE + Duration::from_secs(1));
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let second = node_over(&cluster, coordinator, blobs.clone(), store.clone());
    restored_under_no_key_the_backup_lists(&cluster, &blobs, &second, &backup).await;

    // The first node's clean is stopped where it is, and what it sent
    // lands.
    cleaning.abort();
    blobs.deletes_hang.store(false, Ordering::SeqCst);
    for key in &hung {
        cluster.store.delete(key).await.unwrap();
    }
    first.shutdown().await;
    second.shutdown().await;
    cluster.clock.advance(LEASE + Duration::from_secs(1));
    let third = backing_up_to(&cluster, store);
    assert_eq!(notes_held(&third).await, [true, true]);
    third.back_up(&acme).await.unwrap();
}

/// DW-680, T6: a restore from a backup whose claim is lost while it copies
/// the backup's files commits nothing: the tenant reads as it did, takes
/// writes again, and keeps none of what was copied.
#[tokio::test]
async fn a_restore_whose_claim_is_lost_while_it_copies_leaves_the_tenant_as_it_was() {
    let cluster = Cluster::new();
    let store = Arc::new(SlowStore::new(Duration::ZERO));
    let writing = cluster.node_from(Settings {
        backups: Some(store.clone()),
        ..cluster.settings()
    });
    let backup = written_and_backed_up(&writing).await;
    noted(&writing, 3, "owl").await;
    writing.shutdown().await;
    cluster.clock.advance(LEASE + Duration::from_secs(1));

    *store.file_reads.lock().unwrap() = Duration::from_secs(2);
    let coordinator = Arc::new(Unrenewing {
        disowning: AtomicBool::new(true),
        ..Unrenewing::new(cluster.coordinator.clone())
    });
    let node = restoring_node(&cluster, coordinator, store.clone());
    let tenant_id = tenant("acme");
    let opened = node.tenant(&tenant_id).await.unwrap();
    let before = cluster.coordinator.committed(&acme()).await.unwrap();
    let had = acme_keys(cluster.store.as_ref()).await;
    drop(opened);

    let stopped = node
        .restore_backup(&tenant_id, backup.id, RequestId::generate())
        .await;
    assert!(
        matches!(stopped, Err(NodeError::ClaimLost(_))),
        "{stopped:?}"
    );
    assert_eq!(
        cluster.coordinator.committed(&acme()).await.unwrap(),
        before
    );
    let opened = node.tenant(&tenant_id).await.unwrap();
    assert!(opened.read(|state| state.get(&notes(), id(3)).is_some()));
    opened.write(vec![note(4, "elk", None)]).await.unwrap();
    let started = std::time::Instant::now();
    loop {
        let now = acme_keys(cluster.store.as_ref()).await;
        let restored: Vec<&String> = now
            .difference(&had)
            .filter(|key| key.contains("-restored."))
            .collect();
        if restored.is_empty() {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "copies kept: {restored:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// DW-680, T7: a backup one of whose files the backup store no longer
/// has is refused, saying which backup and which file, and nothing is
/// committed.
#[tokio::test]
async fn a_restore_from_a_backup_lacking_a_file_says_which_and_commits_nothing() {
    let (store, kept, (hidden, _)) = backed_up_elsewhere_lacking_a_file().await;
    let cluster = Cluster::new();
    let node = cluster.node_from(Settings {
        backups: Some(store),
        ..cluster.settings()
    });
    let failed = node
        .adopt_backup(&tenant("acme"), kept.id, true, RequestId::generate())
        .await;
    match failed {
        Err(NodeError::Storage(StorageError::BackupLacks { backup, file, .. })) => {
            assert_eq!(backup, kept.id);
            assert_eq!(hidden, format!("{}{file}", files_of(&kept)));
        }
        other => panic!("{other:?}"),
    }
    let committed = cluster.coordinator.committed(&acme()).await.unwrap();
    assert_eq!(committed.and_then(|committed| committed.manifest), None);
}

/// DW-680, T9: a backup taken of a tenant restored from a backup lists the
/// files the restore copied, and another cluster that takes it up reads
/// the tenant as it was.
#[tokio::test]
async fn a_backup_of_a_tenant_restored_from_one_travels_to_another_cluster() {
    let store = backup_store();
    let cluster = Cluster::new();
    let node = backing_up_to(&cluster, store.clone());
    let first = written_and_backed_up(&node).await;
    noted(&node, 3, "owl").await;
    let acme = tenant("acme");
    node.restore_backup(&acme, first.id, RequestId::generate())
        .await
        .unwrap();
    let second = node.back_up(&acme).await.unwrap();
    assert!(second.files().any(|key| key.contains("-restored.")));
    assert!(second
        .files()
        .all(|key| !first.files().any(|had| had == key) || key.contains("/manifest/")));

    let elsewhere = Cluster::new();
    let adopting = backing_up_to(&elsewhere, store);
    adopting
        .adopt_backup(&acme, second.id, false, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(notes_held(&adopting).await, [true, true]);
    let held = adopting.tenant(&acme).await.unwrap();
    assert!(held.read(|state| state.get(&notes(), id(3)).is_none()));
}

/// A store whose next file put a part at a time, once told, waits until
/// let go, and says when it does.
#[derive(Debug)]
struct Copying {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
    waiting: tokio::sync::Notify,
    go_on: tokio::sync::Notify,
}

#[async_trait]
impl Blobs for Copying {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.waiting.notify_one();
            self.go_on.notified().await;
        }
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// DW-680, T10: writes are refused from the start of a restore from a
/// backup, while it copies the backup's files, and taken again once it is
/// made; reads are served throughout.
#[tokio::test]
async fn writes_are_refused_while_a_restore_copies_a_backups_files_and_reads_served() {
    let cluster = Cluster::new();
    let copying = Arc::new(Copying {
        inner: cluster.store.clone(),
        armed: AtomicBool::new(false),
        waiting: tokio::sync::Notify::new(),
        go_on: tokio::sync::Notify::new(),
    });
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over(&cluster, coordinator, copying.clone(), backup_store());
    let backup = written_and_backed_up(&node).await;
    noted(&node, 3, "owl").await;
    let acme = tenant("acme");
    let opened = node.tenant(&acme).await.unwrap();

    copying.armed.store(true, Ordering::SeqCst);
    let restoring = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move {
            node.restore_backup(&acme, backup.id, RequestId::generate())
                .await
        }
    });
    let copied = tokio::time::timeout(Duration::from_secs(30), copying.waiting.notified());
    copied
        .await
        .expect("the restore copies a file into the tenant's store");
    let refused = opened.write(vec![note(4, "elk", None)]).await;
    assert!(
        matches!(&refused, Err(NodeError::Storage(StorageError::Restoring))),
        "{refused:?}"
    );
    assert!(opened.read(|state| state.get(&notes(), id(3)).is_some()));

    copying.go_on.notify_one();
    restoring.await.unwrap().unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    assert!(opened.read(|state| state.get(&notes(), id(3)).is_none()));
    opened.write(vec![note(4, "elk", None)]).await.unwrap();
}

/// DW-680, T11: two callers asking for one restore, the first of whose
/// tries fails with nothing recorded: the second waits for it, and then
/// makes a try of its own, once. Neither makes the restore's work twice.
#[tokio::test]
async fn two_callers_of_one_restore_each_make_it_at_most_once() {
    let cluster = Cluster::new();
    let store = Arc::new(SlowStore::new(Duration::ZERO));
    let writing = cluster.node_from(Settings {
        backups: Some(store.clone()),
        ..cluster.settings()
    });
    let backup = written_and_backed_up(&writing).await;
    writing.shutdown().await;
    cluster.clock.advance(LEASE + Duration::from_secs(1));

    *store.file_reads.lock().unwrap() = Duration::from_millis(200);
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store.clone()),
            ..cluster.settings()
        },
    );
    let acme = tenant("acme");
    node.tenant(&acme).await.unwrap();
    let claims = coordinator.claims.load(Ordering::SeqCst);
    // The first try's copies fail to go up.
    cluster.store.fault(Some(("segment", Fault::FailsOnce)));
    let request = RequestId::generate();
    let ask = || {
        let (node, acme) = (node.clone(), acme.clone());
        tokio::spawn(async move { node.restore_backup(&acme, backup.id, request).await })
    };
    let first = ask();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second = ask();
    let (first, second) = (first.await.unwrap(), second.await.unwrap());
    assert!(first.is_err(), "{first:?}");
    second.unwrap();
    assert_eq!(
        coordinator.claims.load(Ordering::SeqCst) - claims,
        2,
        "one try each"
    );
}

/// DW-680, T11, the bound: callers of one restore whose every try fails
/// with nothing recorded wait for one another's tries in turn, and one
/// that has waited for three is told a restore is running rather than
/// making a try of its own: of five callers, one at least is told so.
#[tokio::test]
async fn a_caller_of_a_restore_waits_for_three_others_tries_at_most() {
    let cluster = Cluster::new();
    let store = Arc::new(SlowStore::new(Duration::ZERO));
    let writing = cluster.node_from(Settings {
        backups: Some(store.clone()),
        ..cluster.settings()
    });
    let backup = written_and_backed_up(&writing).await;
    writing.shutdown().await;
    cluster.clock.advance(LEASE + Duration::from_secs(1));

    *store.file_reads.lock().unwrap() = Duration::from_millis(100);
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(store),
            ..cluster.settings()
        },
    );
    let acme = tenant("acme");
    node.tenant(&acme).await.unwrap();
    let claims = coordinator.claims.load(Ordering::SeqCst);
    cluster.store.failing.store(true, Ordering::SeqCst);
    let request = RequestId::generate();
    let callers: Vec<_> = (0..5)
        .map(|_| {
            let (node, acme) = (node.clone(), acme.clone());
            tokio::spawn(async move { node.restore_backup(&acme, backup.id, request).await })
        })
        .collect();
    let mut told = Vec::new();
    for caller in callers {
        told.push(caller.await.unwrap());
    }
    cluster.store.failing.store(false, Ordering::SeqCst);
    let running = told
        .iter()
        .filter(|told| matches!(told, Err(NodeError::Restoring(_))))
        .count();
    // Each caller made one try or was told a restore is running; the
    // fifth to try would have waited for four.
    let tries = coordinator.claims.load(Ordering::SeqCst) - claims;
    assert_eq!(tries + running, 5, "{told:?}");
    assert!(tries <= 4 && running >= 1, "{tries} tries: {told:?}");
}

/// Every vectors file under `dir`, by its path there, with the file it is
/// on its disk.
#[cfg(unix)]
fn vectors_files(dir: &std::path::Path) -> Vec<(String, u64)> {
    use std::os::unix::fs::MetadataExt;
    let mut found = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(at) = dirs.pop() {
        for entry in std::fs::read_dir(&at).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|x| x == "vectors") {
                let name = path.strip_prefix(dir).unwrap().display().to_string();
                found.push((name, std::fs::metadata(&path).unwrap().ino()));
            }
        }
    }
    found
}

/// DW-680: a node restoring a tenant from its own backup restores through
/// the store its writers are given, the cache itself, with nothing between
/// that does not pass on [`Blobs::link_local`]: each vectors file of a
/// segment the live state holds is given to its copy's new key as a link
/// of the copy on local disk, not fetched again.
#[cfg(unix)]
#[tokio::test]
async fn a_node_restoring_a_tenant_from_its_own_backup_links_its_vectors_on_local_disk() {
    let cluster = Cluster::new();
    let cache = tempfile::tempdir().unwrap();
    let cached = Arc::new(CachedBlobs::new(cluster.store.clone(), cache.path()));
    let node = Node::new(
        cluster.coordinator.clone(),
        cached,
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(backup_store()),
            ..cluster.settings()
        },
    );
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let tenant_now = node.tenant(&acme).await.unwrap();
    tenant_now
        .write(vec![
            schema(EmbeddingProvider::None),
            note(1, "fox", Some(vec![1.0, 0.0])),
            note(2, "hen", Some(vec![0.0, 1.0])),
        ])
        .await
        .unwrap();
    tenant_now.flush().await.unwrap();
    drop(tenant_now);
    let backup = node.back_up(&acme).await.unwrap();
    let before = vectors_files(cache.path());
    assert!(!before.is_empty(), "the tenant's vectors are on local disk");

    node.restore_backup(&acme, backup.id, RequestId::generate())
        .await
        .unwrap();

    let after = vectors_files(cache.path());
    let restored: Vec<_> = after
        .iter()
        .filter(|(name, _)| name.contains("-restored."))
        .collect();
    assert_eq!(restored.len(), before.len(), "{after:?}");
    for (name, inode) in restored {
        assert!(
            before.iter().any(|(_, old)| old == inode),
            "{name} is a copy of its own, not a link"
        );
    }
    assert_eq!(notes_held(&node).await, [true, true]);
}

/// DW-680, T3: the node's own upkeep of the tenant cleans it, and its
/// deletes are sent and not answered; the node's hold on the tenant is
/// lost, which stops the upkeep where it is. The tenant is restored from
/// its own backup, and only then do the deletes land. A node with nothing
/// of its own opens the tenant and holds every note the backup held.
#[tokio::test(start_paused = true)]
async fn deletes_sent_by_upkeep_stopped_by_a_lost_hold_land_after_a_restore_from_the_backup() {
    let cluster = Cluster::new();
    let store = backup_store();
    let blobs = Troubled::over(cluster.store.clone());
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over(&cluster, coordinator.clone(), blobs.clone(), store.clone());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let tenant = node.tenant(&acme).await.unwrap();
    tenant
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    tenant.flush().await.unwrap();
    tenant.write(vec![note(2, "hen", None)]).await.unwrap();
    let backup = node.back_up(&acme).await.unwrap();
    for (n, title) in [(3, "owl"), (4, "elk"), (5, "bee")] {
        tenant.write(vec![note(n, title, None)]).await.unwrap();
        tenant.flush().await.unwrap();
    }

    // The upkeep comes round once a minute, merges and cleans, and hangs
    // on the deletes it sends.
    blobs.deletes_hang.store(true, Ordering::SeqCst);
    let sent = tokio::time::timeout(Duration::from_secs(5 * 60), blobs.delete_sent.notified());
    sent.await.expect("the upkeep sends its deletes");
    let segment = listed_of_kind(&backup, "segment");
    tokio::time::sleep(Duration::from_millis(10)).await;
    let hung = blobs.hung.lock().unwrap().clone();
    assert!(hung.contains(&segment), "{hung:?}");

    // The hold is lost: its renewals fail until it runs out, which stops
    // the upkeep where it is, its deletes sent.
    coordinator.failing.store(true, Ordering::SeqCst);
    tokio::time::sleep(LEASE * 2).await;
    coordinator.failing.store(false, Ordering::SeqCst);
    cluster.clock.advance(LEASE + Duration::from_secs(1));
    let opened = node.tenant(&acme).await.unwrap();
    assert!(!Arc::ptr_eq(&tenant, &opened), "the hold was lost");
    drop((tenant, opened));
    blobs.deletes_hang.store(false, Ordering::SeqCst);

    restored_under_no_key_the_backup_lists(&cluster, &blobs, &node, &backup).await;
    for key in &hung {
        cluster.store.delete(key).await.unwrap();
    }
    node.shutdown().await;
    cluster.clock.advance(LEASE + Duration::from_secs(1));
    let fresh = backing_up_to(&cluster, store);
    assert_eq!(notes_held(&fresh).await, [true, true]);
    fresh.back_up(&acme).await.unwrap();
}

/// Settings for a node of `cluster` that serves these tenants and no other.
fn serving(cluster: &Cluster, tenants: &[&str]) -> Settings {
    Settings {
        served: Served::Only(tenants.iter().map(|name| tenant(name)).collect()),
        ..cluster.settings()
    }
}

/// The cluster's store as one node reaches it, keeping every key that node
/// read.
#[derive(Debug)]
struct ReadsKept {
    inner: Arc<Store>,
    got: std::sync::Mutex<Vec<String>>,
}

impl ReadsKept {
    fn new(inner: Arc<Store>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            got: std::sync::Mutex::default(),
        })
    }

    /// How many of the keys this node read are under `prefix`.
    fn got_under(&self, prefix: &str) -> usize {
        let got = self.got.lock().unwrap();
        got.iter().filter(|key| key.starts_with(prefix)).count()
    }
}

#[async_trait]
impl Blobs for ReadsKept {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.got.lock().unwrap().push(key.to_string());
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.got.lock().unwrap().push(prefix.to_string());
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
    async fn forget_local(&self, prefix: &str) -> vellev_storage::Result<()> {
        self.inner.forget_local(prefix).await
    }
}

/// The node that serves `code`, holding it with one note written, and a
/// node that serves `memories` only, limited to one query a second for
/// each tenant and reaching the store through `watched`.
async fn code_held_elsewhere(cluster: &Cluster, watched: Arc<ReadsKept>) -> (Node, Node) {
    let code = cluster.node_from(serving(cluster, &["code"]));
    code.create_tenant(&tenant("code")).await.unwrap();
    let opened = code.tenant(&tenant("code")).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    opened.flush().await.unwrap();
    let memories = Node::new(
        cluster.coordinator.clone(),
        watched,
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            queries_per_second: Some(1.0),
            ..serving(cluster, &["memories"])
        },
    );
    (code, memories)
}

fn not_served<T: std::fmt::Debug>(answer: Result<T, NodeError>, name: &str) -> bool {
    matches!(&answer, Err(NodeError::NotServedHere { tenant: refused }) if *refused == tenant(name))
}

#[tokio::test]
async fn a_node_never_opens_a_tenant_it_does_not_serve_nor_takes_its_lease() {
    let cluster = Cluster::new();
    let memories = cluster.node_from(serving(&cluster, &["memories"]));
    memories.create_tenant(&tenant("code")).await.unwrap();
    let generation = || async {
        let committed = cluster.coordinator.committed(&key("code")).await.unwrap();
        committed.unwrap().generation
    };
    let before = generation().await;

    let refused = memories.tenant(&tenant("code")).await;
    assert!(not_served(refused, "code"));
    assert!(!memories.serves(&tenant("code")));
    assert!(memories.serves(&tenant("memories")));
    assert_eq!(generation().await, before, "no lease taken");
    assert!(cluster.store.list("code/").await.unwrap().is_empty());
    assert_eq!(memories.resident(), 0, "nothing held");

    // The node that serves it takes it at once: nobody holds it.
    let code = cluster.node_from(serving(&cluster, &["code"]));
    let opened = code.tenant(&tenant("code")).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    // And while it does, the other is refused as before, not told who.
    assert!(not_served(memories.tenant(&tenant("code")).await, "code"));
    assert!(not_served(
        memories
            .restore(
                &tenant("code"),
                Point::At(Utc::now()),
                RequestId::generate()
            )
            .await,
        "code"
    ));
}

#[tokio::test]
async fn a_read_of_a_tenant_the_node_does_not_serve_opens_no_copy_and_is_not_counted() {
    let cluster = Cluster::new();
    let watched = ReadsKept::new(cluster.store.clone());
    let (code, memories) = code_held_elsewhere(&cluster, watched.clone()).await;
    for fresh in [Freshness::Eventual, Freshness::Strong, Freshness::Eventual] {
        let refused = memories.reader(&tenant("code"), fresh).await;
        assert!(not_served(refused, "code"), "not turned away as too many");
    }
    assert_eq!(memories.copies(), 0, "no copy followed");
    assert_eq!(watched.got_under("code/"), 0, "nothing of it fetched");
    assert_eq!(memories.resident(), 0, "nothing held");

    // A tenant it serves is read, and counted, as ever.
    memories.create_tenant(&tenant("memories")).await.unwrap();
    let opened = memories.tenant(&tenant("memories")).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    memories
        .reader(&tenant("memories"), Freshness::Eventual)
        .await
        .unwrap();
    let limited = memories
        .reader(&tenant("memories"), Freshness::Eventual)
        .await;
    assert!(matches!(limited, Err(NodeError::Limited { .. })));
    // And the tenant it does not serve is read where it is served.
    let read = code.reader(&tenant("code"), Freshness::Strong).await;
    assert_eq!(read.unwrap().read(count), 1);
}

#[tokio::test]
async fn a_node_serving_one_tenant_refuses_every_other_each_way() {
    let cluster = Cluster::new();
    let memories = cluster.node_from(serving(&cluster, &["memories"]));
    memories.create_tenant(&tenant("memories")).await.unwrap();
    let opened = memories.tenant(&tenant("memories")).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "owl", None)])
        .await
        .unwrap();
    opened.flush().await.unwrap();
    drop(opened);
    memories.shutdown().await;

    let watched = ReadsKept::new(cluster.store.clone());
    let code = Node::new(
        cluster.coordinator.clone(),
        watched.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        serving(&cluster, &["code"]),
    );
    let generation = cluster
        .coordinator
        .committed(&key("memories"))
        .await
        .unwrap()
        .unwrap()
        .generation;
    for fresh in [Freshness::Eventual, Freshness::Strong] {
        let refused = code.reader(&tenant("memories"), fresh).await;
        assert!(not_served(refused, "memories"));
    }
    assert!(not_served(
        code.tenant(&tenant("memories")).await,
        "memories"
    ));
    assert_eq!(code.copies(), 0);
    assert_eq!(watched.got_under("memories/"), 0, "nothing of it fetched");
    let committed = cluster.coordinator.committed(&key("memories")).await;
    assert_eq!(
        committed.unwrap().unwrap().generation,
        generation,
        "no lease taken"
    );

    // The node that serves it takes it up again at once.
    let again = cluster.node_from(serving(&cluster, &["memories"]));
    assert_eq!(
        again.tenant(&tenant("memories")).await.unwrap().read(count),
        1
    );
}

#[tokio::test]
async fn a_node_takes_up_no_backup_of_a_tenant_it_does_not_serve() {
    let (store, kept) = backed_up_elsewhere().await;
    let cluster = Cluster::new();
    let memories = cluster.node_from(Settings {
        backups: Some(store.clone()),
        ..serving(&cluster, &["memories"])
    });
    let refused = memories
        .adopt_backup(&tenant("acme"), kept.id, true, RequestId::generate())
        .await;
    assert!(
        not_served(refused, "acme"),
        "refused before anything is done"
    );
    let identity = cluster.coordinator.identity(&tenant("acme")).await.unwrap();
    assert!(identity.is_none(), "the tenant was not made");
    assert!(cluster.store.list("acme/").await.unwrap().is_empty());

    // A node that serves it takes it up.
    let acme = cluster.node_from(Settings {
        backups: Some(store),
        ..serving(&cluster, &["acme"])
    });
    acme.adopt_backup(&tenant("acme"), kept.id, true, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(acme.tenant(&tenant("acme")).await.unwrap().read(count), 1);
}

#[tokio::test]
async fn a_node_backs_up_only_the_tenants_it_serves() {
    let cluster = Cluster::new();
    let backups: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let node_of = |tenants: &[&str]| {
        cluster.node_from(Settings {
            backups: Some(backups.clone()),
            ..serving(&cluster, tenants)
        })
    };
    let (memories, code) = (node_of(&["memories"]), node_of(&["code"]));
    for (node, name) in [(&memories, "memories"), (&code, "code")] {
        node.create_tenant(&tenant(name)).await.unwrap();
        let opened = node.tenant(&tenant(name)).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
            .await
            .unwrap();
    }
    let every = cluster.node_from(Settings {
        backups: Some(backups.clone()),
        ..cluster.settings()
    });
    let counts = || async {
        let mut counts = Vec::new();
        for name in ["memories", "code"] {
            counts.push(every.backups(&tenant(name)).await.unwrap().len());
        }
        counts
    };

    memories.back_up_due().await.unwrap();
    assert_eq!(counts().await, [1, 0], "code is not memories' to back up");
    assert!(not_served(memories.back_up(&tenant("code")).await, "code"));
    assert_eq!(counts().await, [1, 0]);
    code.back_up_due().await.unwrap();
    assert_eq!(counts().await, [1, 1]);

    // A node serving every tenant backs every one up, as ever.
    cluster.clock.advance(Duration::from_secs(25 * 60 * 60));
    every.back_up_due().await.unwrap();
    assert_eq!(counts().await, [2, 2]);
}

#[tokio::test]
async fn a_node_serves_every_tenant_unless_told_otherwise() {
    let cluster = Cluster::new();
    assert_eq!(cluster.settings().served, Served::Every);
    let node = cluster.node();
    for name in ["code", "memories"] {
        assert!(node.serves(&tenant(name)));
        node.create_tenant(&tenant(name)).await.unwrap();
        let opened = node.tenant(&tenant(name)).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
            .await
            .unwrap();
        let reading = cluster.reading_node();
        let read = reading.reader(&tenant(name), Freshness::Strong).await;
        assert_eq!(read.unwrap().read(count), 1);
        assert_eq!(reading.copies(), 1);
    }
}

/// A tenant flushed every `flush_rows` rows, whose failed flushes are
/// tried again no sooner than `backoff`, doubling.
fn backlogging(cluster: &Cluster, flush_rows: usize, backoff: Duration) -> Node {
    cluster.node_from(Settings {
        flush_rows,
        flush_backoff: backoff,
        ..cluster.settings()
    })
}

/// Writes rows `from..to` one at a time, until one is refused.
async fn written_until_refused(tenant: &Tenant, from: u64, to: u64) -> (u64, Option<NodeError>) {
    for n in from..to {
        let row = note(n, "row", Some(vec![n as f32, 1.0]));
        if let Err(refused) = tenant.write(vec![row]).await {
            return (n, Some(refused));
        }
    }
    (to, None)
}

/// Track 2, V1: a flush that fails is not kept in memory instead, so the
/// rows wait for one that does. A tenant does not take more than four
/// flushes' worth meanwhile: writes past that are refused, saying when to
/// try again, until a flush goes through.
#[tokio::test]
async fn writes_are_refused_while_four_flushes_of_rows_wait_and_taken_once_one_goes_through() {
    let cluster = Cluster::new();
    let node = backlogging(&cluster, 10, Duration::from_millis(20));
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.fault(Some(("vectors", Fault::Fails)));
    let (refused_at, refused) = written_until_refused(&acme, 0, 100).await;
    assert_eq!(refused_at, 40, "four flushes' worth taken, then refused");
    let wait = match refused {
        Some(NodeError::Backlogged { wait, .. }) => wait,
        other => panic!("{other:?}"),
    };
    assert!(
        wait > Duration::ZERO && wait <= Duration::from_secs(60),
        "{wait:?}"
    );
    assert_eq!(
        acme.read(State::unflushed),
        40,
        "nothing taken past the backlog"
    );
    // The flush that failed is counted by the tenant's maintenance, on a
    // task of its own: once it has been tried, not by the time the backlog
    // refuses a write, which a busy machine can reach first.
    let counted = std::time::Instant::now() + Duration::from_secs(10);
    while node.flushing().failed == 0 {
        assert!(
            std::time::Instant::now() < counted,
            "no failed flush counted within 10 s"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(node.flushing().unflushed_rows, 40);
    assert!(node.flushing().unflushed_bytes > 0);

    cluster.store.fault(None);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match acme.write(vec![note(1_000, "after", None)]).await {
            Ok(_) => break,
            Err(NodeError::Backlogged { wait, .. }) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(wait.min(Duration::from_millis(50))).await;
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(acme.read(State::unflushed) < 40);
    assert!(node.flushing().backlogged >= 1);
}

/// Failed flushes are not tried back to back: each waits twice as long as
/// the one before, however hard writes ask for one. On tokio's paused
/// clock, so the times are exact.
#[tokio::test(start_paused = true)]
async fn failed_flushes_are_tried_again_further_and_further_apart() {
    let cluster = Cluster::new();
    let backoff = Duration::from_millis(100);
    let node = backlogging(&cluster, 2, backoff);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.fault(Some(("vectors", Fault::Fails)));
    let started = tokio::time::Instant::now();
    let mut n = 0;
    // Asking all the while: each write past the threshold asks for one.
    while started.elapsed() < Duration::from_millis(1_400) {
        let _ = acme
            .write(vec![note(n % 8, "row", Some(vec![1.0, 1.0]))])
            .await;
        n += 1;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Tried at about 0, 0.1, 0.3 and 0.7 seconds, the next not before
    // 1.5. Back to back, they would have been tried about as often as
    // written to.
    let tried = cluster.store.vectors_written.lock().unwrap().clone();
    assert_eq!(tried.len(), 4, "{tried:?}");
    for (k, pair) in tried.windows(2).enumerate() {
        let gap = pair[1] - pair[0];
        let least = backoff * 2u32.pow(k as u32);
        assert!(
            gap >= least && gap <= least + Duration::from_millis(10),
            "try {} came {gap:?} after the one before, not {least:?}",
            k + 2
        );
    }
    assert_eq!(node.flushing().failed, tried.len() as u64);
}

/// A failed flush is tried again once its backoff lets it, with no write
/// asking for one: the rows do not wait in memory for the tenant's next
/// write, nor for its next looking after, an hour off by default.
#[tokio::test(start_paused = true)]
async fn a_failed_flush_is_tried_again_with_no_write_asking() {
    let cluster = Cluster::new();
    let node = backlogging(&cluster, 2, Duration::from_millis(100));
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.fault(Some(("vectors", Fault::Fails)));
    for n in 0..3 {
        acme.write(vec![note(n, "row", Some(vec![1.0, 1.0]))])
            .await
            .unwrap();
    }
    while node.flushing().failed == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    cluster.store.fault(None);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(acme.read(State::unflushed), 0, "flushed on its own");
    assert_eq!(node.flushing().failed, 1);
}

/// A flush however it is asked for, as by a caller, counts as the node's
/// own do: one that fails is counted, and its backoff is the node's.
#[tokio::test]
async fn a_flush_asked_for_by_a_caller_that_fails_is_counted() {
    let cluster = Cluster::new();
    let node = backlogging(&cluster, 1_000, Duration::from_secs(60));
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![
        schema(EmbeddingProvider::None),
        note(1, "row", Some(vec![1.0, 1.0])),
    ])
    .await
    .unwrap();
    cluster.store.fault(Some(("vectors", Fault::Fails)));
    acme.flush().await.unwrap_err();
    assert_eq!(node.flushing().failed, 1);
    cluster.store.fault(None);
    acme.flush().await.unwrap();
    assert_eq!(node.flushing().failed, 1);
    assert_eq!(acme.read(State::unflushed), 0);
}

/// A backlog below the rows a tenant is flushed at would refuse every
/// write before a flush is ever asked for: such settings are refused.
#[test]
fn settings_with_a_backlog_below_a_flush_are_refused() {
    let with = |flush_rows, backlog_rows, flush_backoff| Settings {
        flush_rows,
        backlog_rows,
        flush_backoff,
        ..Settings::new(NodeId::generate("node"))
    };
    let second = Duration::from_secs(1);
    assert!(Settings::new(NodeId::generate("node")).check().is_ok());
    assert_eq!(with(10, None, second).backlog_problem(), None);
    assert_eq!(with(10, Some(10), second).backlog_problem(), None);
    for refused in [
        with(10, Some(9), second),
        with(10, Some(0), second),
        with(10, None, Duration::ZERO),
    ] {
        assert!(
            matches!(refused.check(), Err(NodeError::Settings(_))),
            "{:?} {:?}",
            refused.backlog_rows,
            refused.flush_backoff
        );
    }
}

/// Review B of #177, L7: a sweep that may flush no tenant at once as it
/// lets them go would skip every flush. Such settings are refused.
#[test]
fn settings_that_flush_no_tenant_let_go_are_refused() {
    let at_once = |let_go_flushes_at_once| Settings {
        let_go_flushes_at_once,
        ..Settings::new(NodeId::generate("node"))
    };
    assert!(at_once(1).check().is_ok());
    let refused = at_once(0).check();
    assert!(
        matches!(refused, Err(NodeError::Settings(_))),
        "{refused:?}"
    );
}

/// A sweep that may give up no lease at once would give up none: every
/// tenant let go would keep its lease until it ran out. Such settings are
/// refused.
#[test]
fn settings_that_release_no_lease_at_once_are_refused() {
    let at_once = |releases_at_once| Settings {
        releases_at_once,
        ..Settings::new(NodeId::generate("node"))
    };
    assert!(at_once(1).check().is_ok());
    let refused = at_once(0).check();
    assert!(
        matches!(refused, Err(NodeError::Settings(_))),
        "{refused:?}"
    );
}

/// A sweep given no time for its let-go flushes would skip every one, as
/// its deadline has passed before the first begins. Such settings are
/// refused.
#[test]
fn settings_that_give_let_go_flushes_no_time_are_refused() {
    let within = |let_go_flush_within| Settings {
        let_go_flush_within,
        ..Settings::new(NodeId::generate("node"))
    };
    assert!(within(Duration::from_millis(1)).check().is_ok());
    let refused = within(Duration::ZERO).check();
    assert!(
        matches!(refused, Err(NodeError::Settings(_))),
        "{refused:?}"
    );
}

/// A sweep given no time for its releases would send none. Such settings
/// are refused.
#[test]
fn settings_that_give_releases_no_time_are_refused() {
    let within = |release_within| Settings {
        release_within,
        ..Settings::new(NodeId::generate("node"))
    };
    assert!(within(Duration::from_millis(1)).check().is_ok());
    let refused = within(Duration::ZERO).check();
    assert!(
        matches!(refused, Err(NodeError::Settings(_))),
        "{refused:?}"
    );
}

/// Review of 79b8103, L4: a time for let-go flushes or releases so long that
/// a sweep's deadline overflows the clock would panic in the sweep. Such
/// settings are refused, a day allowed.
#[test]
fn settings_that_give_let_go_flushes_or_releases_endless_time_are_refused() {
    let day = Duration::from_secs(24 * 60 * 60);
    let given = |let_go_flush_within, release_within| Settings {
        let_go_flush_within,
        release_within,
        ..Settings::new(NodeId::generate("node"))
    };
    assert!(given(day, day).check().is_ok());
    for (flushes, releases) in [
        (Duration::MAX, RELEASE_WITHIN),
        (LET_GO_FLUSH_WITHIN, Duration::MAX),
    ] {
        let refused = given(flushes, releases).check();
        assert!(
            matches!(refused, Err(NodeError::Settings(_))),
            "{flushes:?}, {releases:?}: {refused:?}"
        );
    }
}

/// More flushes or releases at once than a semaphore can hold would panic
/// in the sweep that makes one. Such settings are refused, the most it can
/// hold allowed.
#[test]
fn settings_that_do_more_at_once_than_a_sweep_can_count_are_refused() {
    let most = tokio::sync::Semaphore::MAX_PERMITS;
    let flushes = |let_go_flushes_at_once| Settings {
        let_go_flushes_at_once,
        ..Settings::new(NodeId::generate("node"))
    };
    let releases = |releases_at_once| Settings {
        releases_at_once,
        ..Settings::new(NodeId::generate("node"))
    };
    assert!(flushes(most).check().is_ok());
    assert!(releases(most).check().is_ok());
    for refused in [flushes(most + 1), releases(most + 1)] {
        let refused = refused.check();
        assert!(
            matches!(refused, Err(NodeError::Settings(_))),
            "{refused:?}"
        );
    }
}

/// Track 2, V3: a property embedded but not stored is new in format 2.
/// A node refuses a schema with one until the cluster writes format 2,
/// which it does once every node registered reads it and the nodes are
/// allowed to write it (`max_format`): until then the release before,
/// which reads format 1 alone, may read anything written.
#[tokio::test]
async fn an_unstored_property_is_refused_until_the_cluster_writes_format_2() {
    let cluster = Cluster::new();
    let url = embedding_server(Arc::new(AtomicUsize::new(0))).await;
    let unstored = || {
        let Mutation::CreateCollection(mut schema) = schema(served_by(&url, "lengths")) else {
            unreachable!()
        };
        schema
            .properties
            .push(Property::new("body", DataType::Text).unstored());
        schema.embedding.properties.push("body".into());
        Mutation::CreateCollection(schema)
    };

    let node = cluster.node();
    node.announcing();
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    let refused = acme.write(vec![unstored()]).await;
    assert!(
        matches!(&refused, Err(NodeError::Storage(StorageError::InvalidMutation(why))) if why.contains("format 2")),
        "{refused:?}"
    );
    acme.write(vec![schema(served_by(&url, "lengths"))])
        .await
        .unwrap();
    node.shutdown().await;

    let raised = cluster.node_from(Settings {
        max_format: 2,
        ..cluster.settings()
    });
    raised.announcing();
    raised.create_tenant(&tenant("beta")).await.unwrap();
    let beta = raised.tenant(&tenant("beta")).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        match beta.write(vec![unstored()]).await {
            Ok(_) => break,
            Err(NodeError::Storage(StorageError::InvalidMutation(_)))
                if std::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => panic!("{other:?}"),
        }
    }
    raised.shutdown().await;
}

/// Track 2, V3: once any node raises the cluster's format, every node
/// writes it, whatever its own `max_format`. A node left at the default
/// that takes over a tenant given an unstored property checkpoints it, as
/// format 2, rather than fail every flush; and it takes such a property
/// itself.
#[tokio::test]
async fn a_node_writes_the_format_the_cluster_writes_whatever_its_own_max() {
    let cluster = Cluster::new();
    let url = embedding_server(Arc::new(AtomicUsize::new(0))).await;
    let unstored = || {
        let Mutation::CreateCollection(mut schema) = schema(served_by(&url, "lengths")) else {
            unreachable!()
        };
        schema
            .properties
            .push(Property::new("body", DataType::Text).unstored());
        schema.embedding.properties.push("body".into());
        Mutation::CreateCollection(schema)
    };
    // Written until it goes through, as the node sees the cluster's rise.
    async fn taken(tenant: &Tenant, mutation: Mutation) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            match tenant.write(vec![mutation.clone()]).await {
                Ok(_) => return,
                Err(NodeError::Storage(StorageError::InvalidMutation(_)))
                    if std::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                other => panic!("{other:?}"),
            }
        }
    }

    let raised = cluster.node_from(Settings {
        max_format: 2,
        ..cluster.settings()
    });
    raised.announcing();
    raised.create_tenant(&tenant("acme")).await.unwrap();
    let acme = raised.tenant(&tenant("acme")).await.unwrap();
    taken(&acme, unstored()).await;
    let page = |n: u64| Mutation::Upsert {
        collection: notes(),
        id: id(n),
        properties: json!({ "title": "t", "n": n, "body": "never kept" })
            .as_object()
            .unwrap()
            .clone(),
        vector: None,
        only_if_version: None,
    };
    acme.write(vec![page(1)]).await.unwrap();
    drop(acme);
    raised.shutdown().await;

    let default = cluster.node();
    default.announcing();
    // Taken once the node sees the cluster's rise.
    default.create_tenant(&tenant("beta")).await.unwrap();
    let beta = default.tenant(&tenant("beta")).await.unwrap();
    taken(&beta, unstored()).await;
    let acme = default.tenant(&tenant("acme")).await.unwrap();
    // Held in memory, to be checkpointed with the unstored schema.
    acme.write(vec![page(2)]).await.unwrap();
    assert!(acme.read(State::unflushed) > 0);
    acme.flush().await.unwrap();
    assert_eq!(acme.read(State::unflushed), 0);
    default.shutdown().await;
}

/// Writes rows `from..to` in batches of `batch`, each with a vector.
async fn written_in_batches(tenant: &Tenant, from: u64, to: u64, batch: u64) {
    let mut n = from;
    while n < to {
        let rows: Vec<Mutation> = (n..(n + batch).min(to))
            .map(|n| note(n, "row", Some(vec![n as f32, 1.0])))
            .collect();
        tenant.write(rows).await.unwrap();
        n += batch;
    }
}

/// Waits for the node to report every tenant it writes settled, and says
/// whether it did within `within`.
async fn settled_within(node: &Node, within: Duration) -> bool {
    let deadline = std::time::Instant::now() + within;
    while std::time::Instant::now() < deadline {
        if node.unsettled() == 0 {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

/// Bench signals: a tenant with nothing written has nothing to flush or
/// merge.
#[tokio::test]
async fn a_tenant_with_nothing_written_is_settled() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    assert_eq!(node.unsettled(), 0, "no tenant open");
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    assert_eq!(node.unsettled(), 0);
    node.shutdown().await;
}

/// Bench signals: rows fewer than a flush stay in memory, searched
/// exactly; that is the tenant at rest, not one waiting.
#[tokio::test]
async fn rows_below_a_flush_leave_a_tenant_settled() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    written_in_batches(&acme, 0, 9, 3).await;
    assert_eq!(acme.read(State::unflushed), 9);
    assert_eq!(node.unsettled(), 0);
    node.shutdown().await;
}

/// Bench signals: a tenant whose rows reach a flush is unsettled from the
/// write that reaches it until the flush and every merge after it are
/// done; then compacting again merges nothing.
#[tokio::test]
async fn a_tenant_is_unsettled_until_its_flushes_and_merges_are_done() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    for round in 0..=6u64 {
        // The flush's segment waits at the store until let through, so
        // what is reported meanwhile is seen, not raced.
        cluster.store.fault(Some(("vectors", Fault::Gated)));
        written_in_batches(&acme, round * 10, round * 10 + 10, 10).await;
        assert_eq!(node.unsettled(), 1, "round {round}: due from the write on");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(node.unsettled(), 1, "round {round}: under way");
        cluster.store.fault(None);
        cluster.store.gate.add_permits(1);
        assert!(
            settled_within(&node, Duration::from_secs(10)).await,
            "round {round}"
        );
        assert_eq!(acme.read(State::unflushed), 0);
    }
    let segments = acme.read(|state| state.segments().count());
    acme.compact(Duration::ZERO).await.unwrap();
    assert_eq!(
        acme.read(|state| state.segments().count()),
        segments,
        "nothing left to merge once settled"
    );
    node.shutdown().await;
}

/// Bench signals: a flush is under way until the node has noted it for its
/// merges, not only until its rows are out of memory: held in between, the
/// tenant is not settled, and nor is it if whoever asked for the flush stops
/// waiting there (DW-1016).
#[tokio::test]
async fn a_tenant_stays_unsettled_between_a_flushs_checkpoint_and_its_merges() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let gate = acme.writer().hold_checkpoints_once_adopted();

    // The flush the node makes itself.
    written_in_batches(&acme, 0, 10, 10).await;
    gate.reached.notified().await;
    assert_eq!(acme.read(State::unflushed), 0, "its rows are out of memory");
    assert_eq!(node.unsettled(), 1, "its merges are still to be looked at");
    gate.release.notify_one();
    assert!(settled_within(&node, Duration::from_secs(10)).await);

    // One asked for, and given up on there.
    written_in_batches(&acme, 10, 15, 5).await;
    tokio::select! {
        biased;
        flushed = acme.flush() => panic!("held at its checkpoint, not {flushed:?}"),
        () = gate.reached.notified() => {}
    }
    // Dropped there, with nothing run since.
    assert_eq!(acme.read(State::unflushed), 0);
    assert_eq!(node.unsettled(), 1, "made, and no round since");
    assert!(
        settled_within(&node, Duration::from_secs(10)).await,
        "no round was asked for"
    );
    node.shutdown().await;
}

/// Bench signals: a flush under way is not settled, however long it takes.
#[tokio::test]
async fn a_tenant_whose_flush_never_answers_stays_unsettled() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.fault(Some(("vectors", Fault::NeverAnswers)));
    written_in_batches(&acme, 0, 10, 10).await;
    assert!(!settled_within(&node, Duration::from_millis(500)).await);
    assert_eq!(node.unsettled(), 1);
}

/// Bench signals: a flush that failed leaves its rows due to flush.
#[tokio::test]
async fn a_tenant_whose_flush_failed_stays_unsettled() {
    let cluster = Cluster::new();
    let node = backlogging(&cluster, 10, Duration::from_millis(20));
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.fault(Some(("vectors", Fault::Fails)));
    written_in_batches(&acme, 0, 10, 10).await;
    assert!(!settled_within(&node, Duration::from_millis(500)).await);
    assert!(node.flushing().failed >= 1);
    cluster.store.fault(None);
    assert!(settled_within(&node, Duration::from_secs(10)).await);
    assert_eq!(acme.read(State::unflushed), 0);
    node.shutdown().await;
}

/// Bench signals: a flush that went through, whose merging and cleaning
/// up then failed, may still have a merge due.
#[tokio::test]
async fn a_tenant_whose_round_failed_after_its_flush_stays_unsettled() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    cluster.store.unreadable.store(true, Ordering::SeqCst);
    written_in_batches(&acme, 0, 10, 10).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while acme.read(State::unflushed) > 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(acme.read(State::unflushed), 0, "the flush went through");
    assert!(!settled_within(&node, Duration::from_millis(500)).await);
    cluster.store.unreadable.store(false, Ordering::SeqCst);
    node.shutdown().await;
}

/// The segments the tenants a node writes hold, by whether they have a
/// clustered index, with their rows: so that a run meant to exercise the
/// clustered index can tell that it did.
#[tokio::test]
async fn the_segments_a_node_holds_are_counted_with_their_rows() {
    let cluster = Cluster::new();
    let node = cluster.node_with(10);
    assert_eq!(node.segments(), vellev_node::Segments::default());
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    written_in_batches(&acme, 0, 10, 10).await;
    assert!(settled_within(&node, Duration::from_secs(10)).await);
    written_in_batches(&acme, 10, 15, 5).await;
    acme.flush().await.unwrap();
    let held = node.segments();
    let rows: u64 = acme.read(|state| state.segments().map(|segment| segment.rows).sum());
    assert_eq!(held.clustered, 0, "{held:?}");
    assert_eq!(held.plain, acme.read(|state| state.segments().count()));
    assert_eq!(held.plain_rows, rows);
    assert_eq!(rows, 15);
}

fn older(node: &Node) -> Versions {
    let ours = node.versions();
    Versions {
        protocol: ours.protocol - 1,
        ..ours
    }
}

/// DW-672: no restore is made while a node that does not count restores
/// runs, since it would change what a collection holds under an identity
/// that says it did not.
#[tokio::test(start_paused = true)]
async fn no_restore_is_made_while_a_node_of_an_older_release_runs() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let point = Point::Position(restorable(&node, &acme).await.position);
    let old = NodeId::generate("old");
    cluster
        .coordinator
        .announce(&old, older(&node))
        .await
        .unwrap();

    let refused = node.restore(&acme, point, RequestId::generate()).await;
    match refused {
        Err(NodeError::OlderNode { node: named, .. }) => assert_eq!(named, old),
        other => panic!("{other:?}"),
    }
    assert!(
        refused_nothing(&node, &acme).await,
        "nothing was put back by a refused restore"
    );

    // Gone, it is made.
    cluster.coordinator.depart(&old).await.unwrap();
    node.restore(&acme, point, RequestId::generate())
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_node_of_an_older_release_not_heard_from_lately_blocks_no_restore() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let point = Point::Position(restorable(&node, &acme).await.position);
    let crashed = NodeId::generate("crashed");
    cluster
        .coordinator
        .announce(&crashed, older(&node))
        .await
        .unwrap();
    // Its row stays a day; a restore does not wait for that.
    cluster.clock.advance(LEASE * 4);
    node.restore(&acme, point, RequestId::generate())
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_node_rolled_back_to_an_older_release_blocks_restores_again() {
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let point = Point::Position(restorable(&node, &acme).await.position);
    let rolled = NodeId::generate("rolled");
    cluster
        .coordinator
        .announce(&rolled, node.versions())
        .await
        .unwrap();
    // Same name, the release before announcing.
    cluster
        .coordinator
        .announce(&rolled, older(&node))
        .await
        .unwrap();
    assert!(matches!(
        node.restore(&acme, point, RequestId::generate()).await,
        Err(NodeError::OlderNode { .. })
    ));
}

/// Whether the tenant still holds what it did before any restore.
async fn refused_nothing(node: &Node, tenant: &TenantId) -> bool {
    let opened = node.tenant(tenant).await.unwrap();
    opened.read(|state| state.epoch().restores) == 0
}

#[tokio::test]
async fn backups_are_thinned_by_the_tiers_given_and_by_age_alone_without_them() {
    let hour = Duration::from_secs(60 * 60);
    let tiered = |tiers: Vec<vellev_storage::backups::Tier>| async move {
        let cluster = Cluster::new();
        let node = cluster.node_from(Settings {
            backups: Some(backup_store()),
            // Far longer than the run: only the tiers can drop one.
            backups_kept: 100 * 24 * hour,
            backup_tiers: tiers,
            clock: cluster.clock.clone(),
            ..cluster.settings()
        });
        let acme = tenant("acme");
        written_and_backed_up(&node).await;
        cluster.clock.advance(2 * hour);
        noted(&node, 3, "owl").await;
        node.back_up(&acme).await.unwrap();
        cluster.clock.advance(2 * hour);
        noted(&node, 4, "elk").await;
        let third = node.back_up(&acme).await.unwrap();
        (node.backups(&acme).await.unwrap(), third)
    };
    let (all, _) = tiered(Vec::new()).await;
    assert_eq!(all.len(), 3, "with no tiers, age alone");
    // A tier that keeps every backup for an hour and none after.
    let (left, third) = tiered(vec![vellev_storage::backups::Tier {
        until: hour,
        every: Duration::ZERO,
    }])
    .await;
    assert_eq!(left, [third], "the newest alone is left");
}

/// A store that refuses the kinds of request it is told to.
#[derive(Debug)]
struct Refusing {
    inner: ObjectBlobs,
    puts: AtomicBool,
    deletes: AtomicBool,
}

impl Refusing {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: ObjectBlobs::new(Arc::new(InMemory::new())),
            puts: AtomicBool::new(false),
            deletes: AtomicBool::new(false),
        })
    }

    fn refused(key: &str) -> StorageError {
        StorageError::Blob {
            key: key.to_string(),
            source: "connection reset".into(),
        }
    }
}

#[async_trait]
impl Blobs for Refusing {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if self.puts.load(Ordering::SeqCst) {
            return Err(Self::refused(key));
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        if self.deletes.load(Ordering::SeqCst) {
            return Err(Self::refused(key));
        }
        self.inner.delete(key).await
    }
}

/// A node backing tenants up to `backups` through `coordinator`, and as many
/// tenants as `names` has, each written to.
async fn backing_up_tenants(
    cluster: &Cluster,
    coordinator: Arc<Unrenewing>,
    backups: Arc<dyn Blobs>,
    names: usize,
) -> Node {
    let node = Node::new(
        coordinator,
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(backups),
            backups_kept: Duration::ZERO,
            ..cluster.settings()
        },
    );
    for n in 0..names {
        let name = tenant(&format!("t{n:02}"));
        node.create_tenant(&name).await.unwrap();
        let opened = node.tenant(&name).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
            .await
            .unwrap();
    }
    node
}

#[tokio::test]
async fn the_overdue_are_counted_of_every_tenant_and_only_the_worst_are_named() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let tenants = WORST_BACKUPS + 2;
    let node = backing_up_tenants(&cluster, coordinator, Refusing::new(), tenants).await;
    assert!(node.backup_report().ages.is_none(), "none read yet");
    node.back_up_due().await.unwrap();
    node.read_backup_ages().await.unwrap();
    let ages = node.backup_report().ages.unwrap();
    assert_eq!(
        (ages.tenants, ages.overdue),
        (tenants as u64, 0),
        "{ages:?}"
    );
    assert_eq!(ages.worst.len(), WORST_BACKUPS);

    // Past twice the day a tenant is to be backed up in.
    cluster.clock.advance(Duration::from_secs(49 * 60 * 60));
    node.read_backup_ages().await.unwrap();
    let ages = node.backup_report().ages.unwrap();
    assert_eq!(
        (ages.tenants, ages.overdue),
        (tenants as u64, tenants as u64),
        "the two not named among the worst are counted too: {ages:?}"
    );
    assert_eq!(ages.worst.len(), WORST_BACKUPS);

    node.back_up(&tenant("t00")).await.unwrap();
    node.read_backup_ages().await.unwrap();
    let ages = node.backup_report().ages.unwrap();
    assert_eq!(ages.overdue, tenants as u64 - 1, "{ages:?}");
    assert!(
        ages.worst.iter().all(|(name, _)| *name != tenant("t00")),
        "{ages:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn what_was_read_of_the_ages_is_aged_by_the_time_since() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = backing_up_tenants(&cluster, coordinator.clone(), Refusing::new(), 1).await;
    node.back_up_due().await.unwrap();
    node.read_backup_ages().await.unwrap();
    let read = node.backup_report().ages.unwrap().worst[0].1;
    tokio::time::advance(Duration::from_secs(600)).await;
    let later = node.backup_report().ages.unwrap().worst[0].1;
    assert_eq!(later - read, Duration::from_secs(600));
    coordinator.failing_ages.store(true, Ordering::SeqCst);
    assert!(node.read_backup_ages().await.is_err());
    let kept = node.backup_report().ages.unwrap().worst[0].1;
    assert_eq!(kept, later, "a read that failed leaves what was read");
}

#[tokio::test(start_paused = true)]
async fn a_pass_reports_how_long_it_took_and_how_long_its_longest_backup_did() {
    let cluster = Cluster::new();
    let slowly = Duration::from_secs(2);
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = backing_up_through(&cluster, coordinator, Arc::new(SlowStore::new(slowly))).await;
    assert_eq!(node.backup_report().last_pass, None);
    node.back_up_due().await.unwrap();
    let report = node.backup_report();
    let (pass, longest) = (report.last_pass.unwrap(), report.longest_backup.unwrap());
    assert!(
        longest >= 2 * slowly,
        "a backup writes more than one file: {longest:?}"
    );
    assert!(pass >= longest, "{pass:?} {longest:?}");

    // Nothing is due the next time, so the pass is quick and made no backup.
    node.back_up_due().await.unwrap();
    let report = node.backup_report();
    assert!(report.last_pass.unwrap() < slowly, "{report:?}");
    assert_eq!(report.longest_backup, None, "{report:?}");
}

#[tokio::test]
async fn a_failed_claim_backup_and_prune_and_a_failed_read_of_ages_are_each_counted_by_stage() {
    let cluster = Cluster::new();
    let failures = |node: &Node| BackupStage::ALL.map(|stage| node.backup_report().failures(stage));
    let (claim, backup, prune, ages) = (
        BackupStage::Claim,
        BackupStage::Backup,
        BackupStage::Prune,
        BackupStage::Ages,
    );
    let at = |stage: BackupStage| BackupStage::ALL.iter().position(|s| *s == stage).unwrap();

    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let store = Refusing::new();
    let node = backing_up_tenants(&cluster, coordinator.clone(), store.clone(), 1).await;
    assert_eq!(failures(&node), [0; BackupStage::ALL.len()]);

    coordinator.claims_unheard.store(true, Ordering::SeqCst);
    node.back_up_due().await.unwrap();
    coordinator.claims_unheard.store(false, Ordering::SeqCst);
    let counted = failures(&node);
    assert_eq!(counted[at(claim)], 1, "{counted:?}");
    assert_eq!(counted.iter().sum::<u64>(), 1, "{counted:?}");

    store.puts.store(true, Ordering::SeqCst);
    node.back_up_due().await.unwrap();
    store.puts.store(false, Ordering::SeqCst);
    let counted = failures(&node);
    assert_eq!(counted[at(backup)], 1, "{counted:?}");
    assert_eq!(counted.iter().sum::<u64>(), 2, "{counted:?}");

    node.back_up(&tenant("t00")).await.unwrap();
    store.deletes.store(true, Ordering::SeqCst);
    node.back_up(&tenant("t00")).await.unwrap();
    store.deletes.store(false, Ordering::SeqCst);
    let counted = failures(&node);
    assert_eq!(
        counted[at(prune)],
        1,
        "the older backup is not deleted: {counted:?}"
    );
    assert_eq!(counted.iter().sum::<u64>(), 3, "{counted:?}");

    coordinator.failing_ages.store(true, Ordering::SeqCst);
    assert!(node.read_backup_ages().await.is_err());
    assert_eq!(failures(&node)[at(ages)], 1);
}

// ---- Shipping (DW-668): the node ships what it serves ---------------------

/// A backup store that can be made to fail every write.
#[derive(Debug)]
struct Flaky {
    inner: ObjectBlobs,
    failing: AtomicBool,
}

impl Flaky {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: ObjectBlobs::new(Arc::new(InMemory::new())),
            failing: AtomicBool::new(false),
        })
    }

    fn check(&self, key: &str) -> vellev_storage::Result<()> {
        match self.failing.load(Ordering::SeqCst) {
            true => Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            }),
            false => Ok(()),
        }
    }
}

#[async_trait]
impl Blobs for Flaky {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.check(key)?;
        self.inner.put(key, bytes).await
    }
    async fn put_new(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> vellev_storage::Result<vellev_storage::blobs::Created> {
        self.check(key)?;
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.check(key)?;
        self.inner.put_parts(key, parts).await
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
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

fn shipping_node(cluster: &Cluster, backup: Arc<Flaky>, on: bool) -> Node {
    cluster.node_from(Settings {
        backups: Some(backup),
        backups_scheduled: false,
        shipping: on,
        clock: cluster.clock.clone(),
        ..cluster.settings()
    })
}

async fn written_acme(node: &Node) -> Arc<Tenant> {
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    acme
}

fn acme_key() -> PartitionKey {
    PartitionKey {
        tenant: tenant("acme"),
        partition: vellev_core::Partition(0),
    }
}

#[tokio::test]
async fn shipping_is_off_unless_set() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let node = shipping_node(&cluster, backup.clone(), false);
    written_acme(&node).await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    assert_eq!((shipping.hold_from, shipping.base), (None, None));
    assert_eq!(backup.list("").await.unwrap(), []);
    assert_eq!(node.shipping_report().lag, None);
}

#[tokio::test]
async fn a_tenant_the_node_holds_is_flushed_begun_and_shipped_up_to_what_is_committed() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let node = shipping_node(&cluster, backup.clone(), true);
    let acme = written_acme(&node).await;
    // Nothing but logs yet: it is to be flushed, by the node that holds it.
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    assert!(shipping.base.is_some(), "{shipping:?}");
    let committed = cluster
        .coordinator
        .committed(&acme_key())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(shipping.shipped, Some(committed.log_position));
    assert!(!backup.list("").await.unwrap().is_empty());

    // More is written and shipped on, and the lag is what it waited.
    acme.write(vec![note(2, "owl", None)]).await.unwrap();
    let committed = cluster
        .coordinator
        .committed(&acme_key())
        .await
        .unwrap()
        .unwrap();
    node.ship_due().await.unwrap();
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    assert_eq!(shipping.shipped, Some(committed.log_position));
    let report = node.shipping_report();
    assert_eq!(
        (report.lag, report.behind),
        (Some(Duration::ZERO), 0),
        "{report:?}"
    );
}

#[tokio::test]
async fn a_backup_store_that_fails_leaves_writes_alone_and_shows_as_lag() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let node = shipping_node(&cluster, backup.clone(), true);
    let acme = written_acme(&node).await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();

    backup.failing.store(true, Ordering::SeqCst);
    acme.write(vec![note(2, "owl", None)]).await.unwrap();
    cluster.clock.advance(Duration::from_secs(7));
    acme.write(vec![note(3, "hen", None)])
        .await
        .expect("a write is not delayed or failed by shipping");
    node.ship_due().await.unwrap();
    let report = node.shipping_report();
    assert_eq!(report.behind, 1, "{report:?}");
    assert!(
        report.lag.is_some_and(|lag| lag >= Duration::from_secs(7)),
        "{report:?}"
    );
    assert!(report.failed >= 1, "{report:?}");

    backup.failing.store(false, Ordering::SeqCst);
    node.ship_due().await.unwrap();
    let report = node.shipping_report();
    assert_eq!(
        (report.lag, report.behind),
        (Some(Duration::ZERO), 0),
        "{report:?}"
    );
}

#[tokio::test]
async fn nothing_ships_while_a_node_of_a_release_before_the_guards_is_registered() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let node = shipping_node(&cluster, backup.clone(), true);
    written_acme(&node).await;
    let old = vellev_core::NodeId::generate("old");
    cluster
        .coordinator
        .announce(
            &old,
            Versions {
                format: 1,
                protocol: 1,
            },
        )
        .await
        .unwrap();
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    assert_eq!((shipping.hold_from, shipping.base), (None, None));
    cluster.coordinator.depart(&old).await.unwrap();
    node.begin_shipping().await.unwrap();
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    assert!(shipping.base.is_some());
}

#[tokio::test]
async fn a_tenant_nobody_holds_is_not_opened_to_be_flushed_and_is_counted_as_waiting() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let writing = shipping_node(&cluster, Flaky::new(), false);
    written_acme(&writing).await;
    writing.shutdown().await;
    let node = shipping_node(&cluster, backup.clone(), true);
    node.begin_shipping().await.unwrap();
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    let flushed = shipping.base.is_some();
    let report = node.shipping_report();
    // A tenant let go was flushed on the way out, and bases at once; one not
    // is left waiting, and never opened by this node.
    assert!(
        flushed || report.waiting_for_flush == 1,
        "{shipping:?} {report:?}"
    );
    assert_eq!(node.opens().writers, 0, "never opened to be flushed");
}

#[tokio::test]
async fn lag_is_not_told_while_shipping_is_paused_by_an_older_node() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let node = shipping_node(&cluster, backup.clone(), true);
    written_acme(&node).await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    assert_eq!(node.shipping_report().lag, Some(Duration::ZERO));
    let old = vellev_core::NodeId::generate("old");
    cluster
        .coordinator
        .announce(
            &old,
            Versions {
                format: 1,
                protocol: 1,
            },
        )
        .await
        .unwrap();
    node.ship_due().await.unwrap();
    assert_eq!(
        node.shipping_report().lag,
        None,
        "a paused node says nothing, not what it last said"
    );
}

#[tokio::test]
async fn a_stalled_run_still_counts_in_the_lag() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let node = shipping_node(&cluster, backup.clone(), true);
    let acme = written_acme(&node).await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    let base = shipping.base.unwrap().position;
    acme.write(vec![note(2, "owl", None)]).await.unwrap();
    cluster.clock.advance(Duration::from_secs(40));
    cluster
        .coordinator
        .stall_shipping(
            &acme_key(),
            shipping.incarnation,
            base,
            shipping.shipped,
            shipping.shipped,
            "fork",
        )
        .await
        .unwrap();
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let report = node.shipping_report();
    assert_eq!(report.stalled, 1, "{report:?}");
    assert!(
        report.lag.is_some_and(|lag| lag >= Duration::from_secs(40)),
        "a stalled run's commits wait: {report:?}"
    );
}

#[tokio::test]
async fn what_was_shipped_of_a_removed_tenant_is_purged_with_the_rest() {
    let (cluster, node, backup) = shipping_cluster();
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    node.tenant(&acme)
        .await
        .unwrap()
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    shipped_through(&cluster, &node, &backup, &acme).await;
    assert!(
        !listed(&backup, "_backups/acme/ship/").await.is_empty(),
        "something was shipped"
    );

    assert!(node.drop_tenant(&acme).await.unwrap());
    cluster.clock.advance(hold());
    node.purge_due().await.unwrap();
    assert_eq!(listed(&backup, "_backups/acme/").await, [] as [String; 0]);
}

#[tokio::test]
async fn a_tenant_whose_primary_files_are_lost_is_put_back_from_what_was_shipped_and_shipping_goes_on(
) {
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let settings = || Settings {
        backups: Some(backup.clone()),
        backups_scheduled: false,
        shipping: true,
        ..cluster.settings()
    };
    let node = cluster.node_from(settings());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    let shipped = shipped_through(&cluster, &node, &backup, &acme).await;
    // Committed, and never shipped: lost with the store.
    opened.write(vec![note(3, "owl", None)]).await.unwrap();
    let committed = cluster
        .coordinator
        .committed(&acme_key())
        .await
        .unwrap()
        .unwrap();
    assert!(committed.log_position > shipped);
    drop(opened);
    node.shutdown().await;
    for listed in cluster.store.list("").await.unwrap() {
        cluster.store.delete(&listed.key).await.unwrap();
    }

    let node = cluster.node_from(settings());
    assert!(
        node.tenant(&acme).await.is_err(),
        "what is committed is not there"
    );
    let present = |opened: &Arc<Tenant>| {
        opened.read(|state| [1, 2, 3, 4].map(|n| state.get(&notes(), id(n)).is_some()))
    };
    let request = RequestId::generate();
    let made = node
        .restore_shipped(&acme, ShippedPoint::Latest, request)
        .await
        .unwrap();
    assert_eq!(made.restored.restore.from, shipped);
    assert_eq!(made.restored.position.0, committed.log_position.0 + 1);
    assert_eq!(made.newest_shipped, Some(shipped));
    // What was committed beyond what was shipped is told, first to last.
    assert_eq!(
        made.lost,
        Some((
            vellev_storage::coordinator::LogPosition(shipped.0 + 1),
            committed.log_position
        ))
    );
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(present(&opened), [true, true, false, false], "as shipped");

    // Shipping starts over at the restore's checkpoint, over the gap.
    let key = acme_key();
    let shipping = cluster.coordinator.shipping(&key).await.unwrap();
    assert_eq!(
        shipping.base.map(|base| base.checkpoint_at),
        Some(made.restored.position)
    );
    assert_eq!(shipping.stalled, None);
    opened.write(vec![note(4, "elk", None)]).await.unwrap();
    let through = shipped_through(&cluster, &node, &backup, &acme).await;
    assert!(through > made.restored.position);
    let latest = node
        .restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(latest.restored.restore.from, through);
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(present(&opened), [true, true, false, true]);

    // A position in the gap was committed and lost: it is not a point.
    let gap = vellev_storage::coordinator::LogPosition(shipped.0 + 1);
    let refused = node
        .restore_shipped(&acme, ShippedPoint::Position(gap), RequestId::generate())
        .await;
    assert!(
        matches!(
            &refused,
            Err(NodeError::Storage(StorageError::NotShipped { reason }))
                if reason.contains("committed and lost")
        ),
        "{refused:?}"
    );
    // A restore of a tenant whose files are there loses nothing: it says so
    // by saying nothing.
    assert_eq!(latest.lost, None);
    // Asked again, the first is answered as it was and shipping untouched.
    let again = node
        .restore_shipped(&acme, ShippedPoint::Latest, request)
        .await
        .unwrap();
    assert_eq!(again.restored, made.restored);
}

/// A restore from what was shipped where the primary's files were lost,
/// made by a node that does not ship, as one whose node stopped before the
/// run was based again: the restore is recorded, and the run is still
/// based where it was. Returns the cluster, the backup, the request, what
/// it answered, and the partition's key.
async fn a_restore_made_before_the_run_was_based_again() -> (
    Cluster,
    Arc<dyn Blobs>,
    RequestId,
    vellev_storage::coordinator::Restored,
) {
    let (cluster, backup) = a_primary_lost_after_shipping().await;
    let settings = |shipping: bool| Settings {
        backups: Some(backup.clone()),
        backups_scheduled: false,
        shipping,
        ..cluster.settings()
    };
    let acme = tenant("acme");
    let request = RequestId::generate();
    let node = cluster.node_from(settings(false));
    let made = node
        .restore_shipped(&acme, ShippedPoint::Latest, request)
        .await
        .unwrap();
    node.shutdown().await;
    (cluster, backup, request, made.restored)
}

/// A tenant shipped through two commits and written one more, whose
/// primary store was then lost: its coordinator and backup store are as
/// they were.
async fn a_primary_lost_after_shipping() -> (Cluster, Arc<dyn Blobs>) {
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let settings = |shipping: bool| Settings {
        backups: Some(backup.clone()),
        backups_scheduled: false,
        shipping,
        ..cluster.settings()
    };
    let node = cluster.node_from(settings(true));
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    shipped_through(&cluster, &node, &backup, &acme).await;
    opened.write(vec![note(3, "owl", None)]).await.unwrap();
    drop(opened);
    node.shutdown().await;
    for listed in cluster.store.list("").await.unwrap() {
        cluster.store.delete(&listed.key).await.unwrap();
    }
    (cluster, backup)
}

#[tokio::test]
async fn a_restore_asked_again_bases_a_run_stopped_by_a_head_lost_below_it_and_no_other() {
    for case in [
        "not stopped",
        "stopped for another reason",
        "stopped by a head at the restore's own position",
        "stopped by a head lost below it",
    ] {
        let (cluster, backup, request, restored) =
            a_restore_made_before_the_run_was_based_again().await;
        let key = acme_key();
        let now = restored.incarnation;
        let before = cluster.coordinator.shipping(&key).await.unwrap();
        let base = before.base.clone().expect("a run was begun");
        assert!(
            base.checkpoint_at < restored.position,
            "{case}: not yet based"
        );
        let head_at = |at: vellev_storage::coordinator::LogPosition| {
            let (coordinator, key) = (cluster.coordinator.clone(), key.clone());
            async move {
                let rows = coordinator
                    .commits_after(
                        &key,
                        now,
                        vellev_storage::coordinator::LogPosition(at.0 - 1),
                        1,
                    )
                    .await
                    .unwrap();
                assert_eq!(rows[0].position, at);
                rows[0].head.0.clone()
            }
        };
        let why = match case {
            "not stopped" => None,
            "stopped for another reason" => Some(
                "fork: the link at position 3 is of another commit, differing in sum".to_string(),
            ),
            "stopped by a head at the restore's own position" => Some(format!(
                "{} is committed and not in the primary store",
                head_at(restored.position).await
            )),
            _ => Some(format!(
                "{} is committed and not in the primary store",
                head_at(vellev_storage::coordinator::LogPosition(
                    base.checkpoint_at.0 + 1
                ))
                .await
            )),
        };
        if let Some(why) = &why {
            cluster
                .coordinator
                .stall_shipping(
                    &key,
                    now,
                    base.position,
                    before.shipped,
                    before.shipped,
                    why,
                )
                .await
                .unwrap();
        }
        let node = cluster.node_from(Settings {
            backups: Some(backup.clone()),
            backups_scheduled: false,
            shipping: true,
            ..cluster.settings()
        });
        let acme = tenant("acme");
        let again = node
            .restore_shipped(&acme, ShippedPoint::Latest, request)
            .await
            .unwrap();
        assert_eq!(again.restored, restored, "{case}: answered as it was");
        assert_eq!(again.lost, None, "{case}: not told again");
        let after = cluster.coordinator.shipping(&key).await.unwrap();
        let based = case == "stopped by a head lost below it";
        match based {
            true => {
                let base = after.base.expect("a base");
                assert_eq!(
                    base.checkpoint_at, restored.position,
                    "{case}: at the restore's"
                );
                assert_eq!(after.stalled, None, "{case}");
            }
            false => {
                assert_eq!(after.base, before.base, "{case}: left as it was");
                assert_eq!(after.stalled.is_some(), why.is_some(), "{case}");
            }
        }
        node.shutdown().await;
    }
}

/// A backup store whose reads of a link wait, once armed, until they are
/// let go: a restore held part way.
#[derive(Debug)]
struct Parked {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
    entered: tokio::sync::Semaphore,
    gate: tokio::sync::Semaphore,
}

impl Parked {
    fn over(inner: Arc<dyn Blobs>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            armed: AtomicBool::new(false),
            entered: tokio::sync::Semaphore::new(0),
            gate: tokio::sync::Semaphore::new(0),
        })
    }
}

#[async_trait]
impl Blobs for Parked {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> vellev_storage::Result<vellev_storage::blobs::Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.contains("/links/") && self.armed.load(Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.gate.acquire().await.expect("gate").forget();
        }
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
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_tenant_being_put_back_is_not_opened_by_a_read_and_its_restore_finishes() {
    let (cluster, backup) = a_primary_lost_after_shipping().await;
    let parked = Parked::over(backup);
    let store: Arc<dyn Blobs> = parked.clone();
    let node = cluster.node_from(Settings {
        backups: Some(store),
        backups_scheduled: false,
        shipping: true,
        ..cluster.settings()
    });
    let acme = tenant("acme");
    parked.armed.store(true, Ordering::SeqCst);
    let restoring = {
        let (node, acme) = (node.clone(), acme.clone());
        tokio::spawn(async move {
            node.restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
                .await
        })
    };
    // Held at its first read of what was shipped, with the lease taken.
    parked.entered.acquire().await.unwrap().forget();
    // A read, or a write, or a second restore, of the tenant meanwhile: told
    // a restore is running, and the lease the restore holds is not taken.
    for _ in 0..3 {
        let read = node.tenant(&acme).await;
        assert!(
            matches!(read, Err(NodeError::Restoring(_))),
            "{:?}",
            read.err()
        );
    }
    let second = node
        .restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
        .await;
    assert!(
        matches!(second, Err(NodeError::Restoring(_))),
        "{:?}",
        second.err()
    );
    parked.armed.store(false, Ordering::SeqCst);
    parked.gate.add_permits(1_000);
    let made = restoring
        .await
        .unwrap()
        .expect("the restore was not disturbed");
    assert!(made.lost.is_some());
    // Let go of: the tenant opens as any, with what was put back.
    let opened = node.tenant(&acme).await.unwrap();
    assert!(opened.read(|state| state.get(&notes(), id(1)).is_some()));
}

#[tokio::test]
async fn a_restore_of_a_lost_tenant_whose_caller_went_away_lets_go_of_the_tenant() {
    let (cluster, backup) = a_primary_lost_after_shipping().await;
    let parked = Parked::over(backup);
    let store: Arc<dyn Blobs> = parked.clone();
    let node = cluster.node_from(Settings {
        backups: Some(store),
        backups_scheduled: false,
        shipping: true,
        ..cluster.settings()
    });
    let acme = tenant("acme");
    parked.armed.store(true, Ordering::SeqCst);
    let restoring = {
        let (node, acme) = (node.clone(), acme.clone());
        tokio::spawn(async move {
            node.restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
                .await
        })
    };
    parked.entered.acquire().await.unwrap().forget();
    // The caller goes away: a client that hung up, or a timeout.
    restoring.abort();
    assert!(restoring.await.unwrap_err().is_cancelled());
    parked.armed.store(false, Ordering::SeqCst);
    parked.gate.add_permits(1_000);
    // The tenant is let go of, by what was left behind, and put back by
    // another try: it is not left told a restore is running for good.
    let mut made = None;
    for _ in 0..200 {
        match node
            .restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
            .await
        {
            Err(NodeError::Restoring(_)) => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            other => {
                made = Some(other);
                break;
            }
        }
    }
    let made = made.expect("the tenant was let go of").expect("restored");
    assert!(made.lost.is_some());
    assert!(node.tenant(&acme).await.is_ok());
}

/// A node over `coordinator` for the tenant "acme" of
/// [`a_primary_lost_after_shipping`], which is put back from what `backup`
/// holds of its shipped history. Not `restoring_node`: that one restores from
/// a slow store under claims of a third of a second, and these tests hold
/// nothing in the store.
fn node_over_a_lost_primary(
    cluster: &Cluster,
    backup: &Arc<dyn Blobs>,
    coordinator: &Arc<Unrenewing>,
) -> Node {
    Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            backups: Some(backup.clone()),
            backups_scheduled: false,
            shipping: true,
            ..cluster.settings()
        },
    )
}

/// A restore of "acme" from what was shipped, on a task of its own, held
/// where the opening that puts the tenant back asks for its lease. The first
/// opening, which finds the files lost, is let through the gate; the second,
/// which opens the tenant as lost, waits there, with the tenant marked as
/// being put back and the restore yet to begin.
async fn restore_held_at_the_opening_as_lost_after_the_first_let_through(
    coordinator: &Unrenewing,
    node: &Node,
) -> tokio::task::JoinHandle<Result<ShippedRestored, NodeError>> {
    coordinator.acquires_wait.store(true, Ordering::SeqCst);
    coordinator.acquire_gate.add_permits(1);
    let restoring = tokio::spawn({
        let node = node.clone();
        async move {
            node.restore_shipped(&tenant("acme"), ShippedPoint::Latest, RequestId::generate())
                .await
        }
    });
    until("the opening as lost at its lease call", || {
        node.leases().acquired == 1 && coordinator.acquires_waiting.load(Ordering::SeqCst) > 0
    })
    .await;
    restoring
}

/// What has to hold once an opening as lost has ended without going through,
/// whatever ended it, with the lease calls let go on: the tenant is no longer
/// marked as being put back, so that a second restore is accepted rather than
/// told one runs, finishes, and leaves the tenant to open as any other with
/// what was put back. Nothing is waited for: the mark is taken off as the
/// opening ends.
async fn a_second_restore_is_accepted(coordinator: &Unrenewing, node: &Node, ended: &str) {
    coordinator.acquires_wait.store(false, Ordering::SeqCst);
    // Where the opening was made to panic; where it was stopped, as it is.
    coordinator.acquires_panic.store(false, Ordering::SeqCst);
    let acme = tenant("acme");
    let second = timely(
        "the second restore",
        node.restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate()),
    )
    .await;
    let made = second.unwrap_or_else(|error| {
        panic!("{ended}: the second restore was not accepted, the tenant left marked as put back: {error:?}")
    });
    assert!(
        made.lost.is_some(),
        "{ended}: the files were not found lost"
    );
    let opened = timely("the open after", node.tenant(&acme)).await.unwrap();
    assert!(opened.read(|state| state.get(&notes(), id(1)).is_some()));
}

/// The caller of a restore goes away, a client that hung up or a timeout,
/// while the opening as lost asks for its lease: as the opening is dropped
/// the tenant is let go of, and a second restore is accepted and finishes.
/// [`a_restore_of_a_lost_tenant_whose_caller_went_away_lets_go_of_the_tenant`]
/// stops a restore later, once the tenant is open.
#[tokio::test]
async fn a_restore_of_a_lost_tenant_stopped_at_its_lease_call_lets_go_of_the_tenant() {
    let (cluster, backup) = a_primary_lost_after_shipping().await;
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_a_lost_primary(&cluster, &backup, &coordinator);
    let restoring =
        restore_held_at_the_opening_as_lost_after_the_first_let_through(&coordinator, &node).await;
    restoring.abort();
    assert!(restoring.await.unwrap_err().is_cancelled());
    a_second_restore_is_accepted(&coordinator, &node, "the caller went away").await;
}

/// The opening as lost panics, at its lease call: as it unwinds the tenant is
/// let go of, and a second restore is accepted and finishes.
#[tokio::test]
async fn a_restore_of_a_lost_tenant_whose_opening_panics_lets_go_of_the_tenant() {
    let (cluster, backup) = a_primary_lost_after_shipping().await;
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_over_a_lost_primary(&cluster, &backup, &coordinator);
    let restoring =
        restore_held_at_the_opening_as_lost_after_the_first_let_through(&coordinator, &node).await;
    coordinator.acquires_panic.store(true, Ordering::SeqCst);
    coordinator.acquire_gate.add_permits(1);
    let ended = timely("the restore", restoring).await;
    assert!(
        ended.is_err_and(|ended| ended.is_panic()),
        "the opening did not panic"
    );
    a_second_restore_is_accepted(&coordinator, &node, "the opening panicked").await;
}

#[tokio::test]
async fn a_tenant_whose_primary_files_are_lost_is_put_back_from_a_backup() {
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let settings = || Settings {
        backups: Some(backup.clone()),
        backups_scheduled: false,
        ..cluster.settings()
    };
    let node = cluster.node_from(settings());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let taken = node.back_up(&acme).await.unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    drop(opened);
    node.shutdown().await;
    for listed in cluster.store.list("").await.unwrap() {
        cluster.store.delete(&listed.key).await.unwrap();
    }

    let node = cluster.node_from(settings());
    assert!(node.tenant(&acme).await.is_err());
    node.restore_backup(&acme, taken.id, RequestId::generate())
        .await
        .unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    let present = opened.read(|state| [1, 2].map(|n| state.get(&notes(), id(n)).is_some()));
    assert_eq!(present, [true, false], "as the backup took it");
    opened.write(vec![note(3, "owl", None)]).await.unwrap();
}

#[tokio::test]
async fn a_restore_from_a_backup_asked_again_bases_a_run_stopped_by_a_head_lost_below_it() {
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let settings = |shipping: bool| Settings {
        backups: Some(backup.clone()),
        backups_scheduled: false,
        shipping,
        ..cluster.settings()
    };
    let node = cluster.node_from(settings(true));
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    shipped_through(&cluster, &node, &backup, &acme).await;
    let taken = node.back_up(&acme).await.unwrap();
    opened.write(vec![note(3, "owl", None)]).await.unwrap();
    drop(opened);
    node.shutdown().await;
    for listed in cluster.store.list("").await.unwrap() {
        cluster.store.delete(&listed.key).await.unwrap();
    }
    // Made by a node that does not ship, as by one that stopped before the
    // run was based again.
    let request = RequestId::generate();
    let node = cluster.node_from(settings(false));
    let restored = node.restore_backup(&acme, taken.id, request).await.unwrap();
    node.shutdown().await;
    let key = acme_key();
    let before = cluster.coordinator.shipping(&key).await.unwrap();
    let base = before.base.clone().expect("a run was begun");
    assert!(base.checkpoint_at < restored.position);
    let rows = cluster
        .coordinator
        .commits_after(&key, restored.incarnation, base.checkpoint_at, 1)
        .await
        .unwrap();
    cluster
        .coordinator
        .stall_shipping(
            &key,
            restored.incarnation,
            base.position,
            before.shipped,
            before.shipped,
            &format!(
                "{} is committed and not in the primary store",
                rows[0].head.0
            ),
        )
        .await
        .unwrap();
    // Asked again by a node that ships: answered as it was, and based.
    let node = cluster.node_from(settings(true));
    let again = node.restore_backup(&acme, taken.id, request).await.unwrap();
    assert_eq!(again, restored);
    let after = cluster.coordinator.shipping(&key).await.unwrap();
    assert_eq!(
        after.base.map(|base| base.checkpoint_at),
        Some(restored.position)
    );
    assert_eq!(after.stalled, None);
    node.shutdown().await;
}

/// A primary store that can be killed: from then on every request fails,
/// as a bucket that is gone, or the machine under it, does.
#[derive(Debug)]
struct Killable {
    inner: Arc<dyn Blobs>,
    dead: AtomicBool,
}

impl Killable {
    fn check(&self, key: &str) -> vellev_storage::Result<()> {
        match self.dead.load(Ordering::SeqCst) {
            true => Err(StorageError::Blob {
                key: key.into(),
                source: "the store is gone".into(),
            }),
            false => Ok(()),
        }
    }
}

#[async_trait]
impl Blobs for Killable {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.check(key)?;
        self.inner.put(key, bytes).await
    }
    async fn put_new(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> vellev_storage::Result<vellev_storage::blobs::Created> {
        self.check(key)?;
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.check(key)?;
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.check(key)?;
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.check(prefix)?;
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.check(prefix)?;
        self.inner.list_from(prefix, after, limit).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.check(key)?;
        self.inner.delete(key).await
    }
}

/// The kill test of DW-668: the primary store is killed while a tenant is
/// written to, and the tenant is put back from the backup store into a
/// store that has nothing, by a node that has nothing of the old one. What
/// is lost is counted: the writes acknowledged since the last sweep that
/// shipped, which is what the lag says and no more.
#[tokio::test]
async fn killing_the_primary_store_mid_write_loses_only_what_was_not_shipped() {
    const SWEEP_EVERY: u64 = 5;
    const WRITES: u64 = 23;
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let primary = Arc::new(Killable {
        inner: cluster.store.clone(),
        dead: AtomicBool::new(false),
    });
    let settings = || Settings {
        backups: Some(backup.clone()),
        backups_scheduled: false,
        shipping: true,
        ..cluster.settings()
    };
    let embedders = || Arc::new(Embedders::new(EmbedSettings::default()));
    let node = Node::new(
        cluster.coordinator.clone(),
        primary.clone(),
        embedders(),
        settings(),
    );
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    // Shipping begins at a checkpoint, and then runs as it does under load.
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let mut shipped_at = 1;
    let mut acknowledged = vec![1];
    for n in 2..=WRITES {
        cluster.clock.advance(Duration::from_secs(1));
        opened.write(vec![note(n, "hen", None)]).await.unwrap();
        acknowledged.push(n);
        if n % SWEEP_EVERY == 0 {
            node.ship_due().await.unwrap();
            shipped_at = n;
        }
    }
    assert_eq!(shipped_at, 20, "the last sweep that shipped");
    let committed_at_kill = cluster
        .coordinator
        .committed(&acme_key())
        .await
        .unwrap()
        .unwrap()
        .log_position;

    // The store dies, and a write is in flight: it is not acknowledged.
    primary.dead.store(true, Ordering::SeqCst);
    let unlucky = opened.write(vec![note(WRITES + 1, "owl", None)]).await;
    assert!(unlucky.is_err(), "not acknowledged: {unlucky:?}");
    drop(opened);
    node.shutdown().await;

    // A node with a store of nothing, which has none of the old one's.
    let fresh: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let node = Node::new(cluster.coordinator.clone(), fresh, embedders(), settings());
    assert!(node.tenant(&acme).await.is_err(), "nothing is there");
    let made = node
        .restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
        .await
        .unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    let kept: Vec<u64> = acknowledged
        .iter()
        .copied()
        .filter(|n| opened.read(|state| state.get(&notes(), id(*n)).is_some()))
        .collect();
    let lost: Vec<u64> = acknowledged
        .iter()
        .copied()
        .filter(|n| !kept.contains(n))
        .collect();
    eprintln!(
        "kill test: {} writes acknowledged, {} kept, {} lost ({:?}); shipped through {:?}, \
         the lost span {} s at one write a second",
        acknowledged.len(),
        kept.len(),
        lost.len(),
        lost,
        made.newest_shipped,
        lost.len()
    );
    // The restore tells which positions went: the writes after the one
    // shipped, as commits, by their positions.
    let told = made.lost.expect("the lost positions are told");
    assert_eq!(
        Some(told.0 .0),
        made.newest_shipped.map(|shipped| shipped.0 + 1)
    );
    // Exactly the commits since the last that shipped, to the last that was
    // committed when the store died: one commit to a write.
    assert_eq!(told.1, committed_at_kill);
    assert_eq!(told.1 .0 - told.0 .0 + 1, lost.len() as u64);
    assert_eq!(kept, (1..=shipped_at).collect::<Vec<_>>());
    assert_eq!(
        lost,
        (shipped_at + 1..=WRITES).collect::<Vec<_>>(),
        "exactly what was acknowledged since the last shipped commit"
    );
    assert!(
        opened.read(|state| state.get(&notes(), id(WRITES + 1)).is_none()),
        "what was never acknowledged is not there"
    );
    // The tenant is whole again: it takes writes, and they are shipped.
    opened
        .write(vec![note(WRITES + 2, "elk", None)])
        .await
        .unwrap();
    node.ship_due().await.unwrap();
    assert_eq!(node.shipping_report().stalled, 0);
}

/// A test, or a handler, that awaits a restore holds its future, and in an
/// unoptimised build one with many awaits runs out of a thread's stack when
/// each carries tens of kilobytes: the state of a restore is on the heap.
#[tokio::test]
async fn a_restore_does_not_carry_its_state_in_the_future_of_its_caller() {
    const MOST: usize = 1024;
    let cluster = Cluster::new();
    let node = cluster.node();
    let acme = tenant("acme");
    let backup = node.restore_backup(&acme, uuid::Uuid::new_v4(), RequestId::generate());
    let adopt = node.adopt_backup(&acme, uuid::Uuid::new_v4(), true, RequestId::generate());
    let shipped = node.restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate());
    for (name, size) in [
        ("restore_backup", std::mem::size_of_val(&backup)),
        ("adopt_backup", std::mem::size_of_val(&adopt)),
        ("restore_shipped", std::mem::size_of_val(&shipped)),
    ] {
        assert!(size <= MOST, "{name}: {size} bytes");
    }
}

/// A node that ships, every ten seconds: a commit not shipped for three
/// sweeps is behind.
fn shipping_every_ten_seconds(cluster: &Cluster, backup: &Arc<dyn Blobs>, shipping: bool) -> Node {
    cluster.node_from(Settings {
        backups: Some(backup.clone()),
        backups_scheduled: false,
        shipping,
        ship_every: Duration::from_secs(10),
        clock: cluster.clock.clone(),
        ..cluster.settings()
    })
}

#[tokio::test]
async fn what_shipping_a_tenant_is_doing_is_told_as_it_goes() {
    use vellev_node::ShippingState::{Behind, Bootstrapping, Ok as Fine};
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let node = shipping_every_ten_seconds(&cluster, &backup, true);
    let acme = tenant("acme");
    let unknown = node.shipping_status(&acme).await;
    assert!(
        matches!(unknown, Err(NodeError::UnknownTenant(_))),
        "{unknown:?}"
    );

    // Nothing committed: nothing to ship.
    node.create_tenant(&acme).await.unwrap();
    let status = node.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Fine);
    assert_eq!(
        (status.committed, status.shipped, status.lag),
        (None, None, None)
    );

    // Committed, and shipping not begun.
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    let status = node.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Bootstrapping);
    assert!(status.committed.is_some());
    assert_eq!(
        (status.shipped, status.begins, status.lag),
        (None, None, None)
    );

    // Begun and shipped: nothing waits.
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let status = node.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Fine);
    assert_eq!(status.shipped, status.committed);
    assert_eq!(status.lag, Some(Duration::ZERO));
    assert!(status.begins.is_some());
    let shipped_at = status.shipped_at.expect("when the shipped commit was made");

    // A commit waits: how long it has, and the shipped one is as it was.
    cluster.clock.advance(Duration::from_secs(1));
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    cluster.clock.advance(Duration::from_secs(5));
    let status = node.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Fine, "within a few sweeps");
    assert!(status.committed > status.shipped);
    assert_eq!(status.lag, Some(Duration::from_secs(5)));
    assert_eq!(status.shipped_at, Some(shipped_at));

    // Three sweeps and more: behind.
    cluster.clock.advance(Duration::from_secs(25));
    let status = node.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Behind);
    assert_eq!(status.lag, Some(Duration::from_secs(30)));

    // Caught up.
    node.ship_due().await.unwrap();
    let status = node.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Fine);
    assert_eq!(status.shipped, status.committed);
    assert_eq!(status.lag, Some(Duration::ZERO));
    assert!(status.shipped_at > Some(shipped_at));
}

#[tokio::test]
async fn a_stalled_run_is_told_with_its_reason_and_how_long_its_commits_have_waited() {
    use vellev_node::ShippingState::Stalled;
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let node = shipping_every_ten_seconds(&cluster, &backup, true);
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();
    cluster.clock.advance(Duration::from_secs(7));
    let before = node.shipping_status(&acme).await.unwrap();
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    let base = shipping.base.expect("begun");
    cluster
        .coordinator
        .stall_shipping(
            &acme_key(),
            shipping.incarnation,
            base.position,
            shipping.shipped,
            shipping.shipped,
            "fork: the link at position 3 is of another commit",
        )
        .await
        .unwrap();
    let status = node.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Stalled);
    assert_eq!(
        status.stalled.as_deref(),
        Some("fork: the link at position 3 is of another commit")
    );
    assert_eq!(status.shipped, before.shipped);
    assert_eq!(status.lag, Some(Duration::from_secs(7)));
}

#[tokio::test]
async fn a_tenant_made_anew_is_not_told_as_shipped_or_stalled_by_what_its_name_was_before() {
    use vellev_node::ShippingState::{Bootstrapping, Stalled};
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let node = shipping_every_ten_seconds(&cluster, &backup, true);
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    let base = shipping.base.expect("begun");
    cluster
        .coordinator
        .stall_shipping(
            &acme_key(),
            shipping.incarnation,
            base.position,
            shipping.shipped,
            shipping.shipped,
            "fork: of the one before",
        )
        .await
        .unwrap();
    assert_eq!(node.shipping_status(&acme).await.unwrap().state, Stalled);

    node.drop_tenant(&acme).await.unwrap();
    cluster.clock.advance(hold());
    node.purge_due().await.unwrap();
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(9, "hen", None)])
        .await
        .unwrap();
    let status = node.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Bootstrapping, "{status:?}");
    assert_eq!(
        (status.shipped, status.stalled.as_deref(), status.begins),
        (None, None, None),
        "{status:?}"
    );
}

#[tokio::test]
async fn shipping_is_told_as_off_where_the_node_does_not_ship_and_as_paused_while_an_older_node_runs(
) {
    use vellev_node::ShippingState::{Off, Paused};
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let acme = tenant("acme");
    let shipping = shipping_every_ten_seconds(&cluster, &backup, true);
    shipping.create_tenant(&acme).await.unwrap();
    let opened = shipping.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    shipping.begin_shipping().await.unwrap();
    shipping.ship_due().await.unwrap();

    // An older node registered: no shipping, as no link is written it cannot read.
    let old = NodeId::generate("old");
    cluster
        .coordinator
        .announce(&old, older(&shipping))
        .await
        .unwrap();
    let status = shipping.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Paused);
    assert!(status.shipped.is_some(), "what was shipped is still told");
    cluster.coordinator.depart(&old).await.unwrap();

    // A node that does not ship says so, with what is committed.
    let not = shipping_every_ten_seconds(&cluster, &backup, false);
    let status = not.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, Off);
    assert!(status.committed.is_some());

    // But a stall is for an operator whichever node is asked, and a node
    // that does not ship tells it.
    let run = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    cluster
        .coordinator
        .stall_shipping(
            &acme_key(),
            run.incarnation,
            run.base.expect("begun").position,
            run.shipped,
            run.shipped,
            "fork: of another",
        )
        .await
        .unwrap();
    let status = not.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, vellev_node::ShippingState::Stalled);
    assert_eq!(status.stalled.as_deref(), Some("fork: of another"));
    // Paused while stalled is still stalled.
    cluster
        .coordinator
        .announce(&old, older(&shipping))
        .await
        .unwrap();
    let status = shipping.shipping_status(&acme).await.unwrap();
    assert_eq!(status.state, vellev_node::ShippingState::Stalled);
}

/// DW-1085: a node looks for tenants due a backup often enough for the
/// interval, by that and not by a setting of its own.
#[test]
fn a_node_looks_for_backups_a_tenth_of_the_interval_but_never_less_often_than_before_nor_under_thirty_seconds(
) {
    let looking = |backup_every: Duration| {
        Settings {
            backup_every,
            ..Settings::new(NodeId::generate("node"))
        }
        .looked_for_every()
    };
    let secs = Duration::from_secs;
    assert_eq!(looking(secs(900)), secs(90));
    // Daily, and a week: as before, every ten minutes.
    assert_eq!(looking(secs(24 * 60 * 60)), secs(600));
    assert_eq!(looking(secs(7 * 24 * 60 * 60)), secs(600));
    // The longest a tenth is of: the ten minutes there were.
    assert_eq!(looking(secs(6_000)), secs(600));
    assert_eq!(looking(secs(6_001)), secs(600));
    // Not under thirty seconds, however short the interval.
    assert_eq!(looking(secs(120)), secs(30));
    assert_eq!(looking(secs(5)), secs(30));
    // What a test or an operator sets, if less, goes.
    let set = Settings {
        backup_every: secs(900),
        backups_looked_for_every: Duration::from_millis(20),
        ..Settings::new(NodeId::generate("node"))
    };
    assert_eq!(set.looked_for_every(), Duration::from_millis(20));
}

/// DW-1085: tenants backed up every 15 minutes are, to within what a look
/// adds, not every 20 as a look every 10 minutes made them.
#[tokio::test(start_paused = true)]
async fn tenants_backed_up_every_fifteen_minutes_are_backed_up_about_every_fifteen_minutes() {
    let cluster = Cluster::new();
    let every = Duration::from_secs(900);
    let node = cluster.node_from(Settings {
        backups: Some(backup_store()),
        backup_every: every,
        backup_claim: Duration::from_secs(660),
        backups_scheduled: true,
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, 1, "fox").await;
    node.backing_up();

    // Time goes by a second at a time, the cluster's clock with the node's.
    let step = Duration::from_secs(1);
    let began = cluster.clock.now();
    let mut seen = 0;
    let mut made = Vec::new();
    for _ in 0..4_000 {
        tokio::time::sleep(step).await;
        cluster.clock.advance(step);
        let now = node.backups(&tenant("acme")).await.unwrap().len();
        if now > seen {
            seen = now;
            made.push((cluster.clock.now() - began).to_std().unwrap());
        }
        if made.len() == 3 {
            break;
        }
    }
    node.shutdown().await;
    assert_eq!(made.len(), 3, "backups made at {made:?}");
    for pair in made.windows(2) {
        let gap = pair[1] - pair[0];
        // Never before due; and no later than a look and a second or two.
        assert!(gap >= every - Duration::from_secs(2), "{gap:?} in {made:?}");
        assert!(
            gap <= every + Duration::from_secs(90 + 5),
            "{gap:?} in {made:?}: a look every ten minutes makes it twenty"
        );
    }
}

/// DW-1085: a pass over the tenants that made a backup is not forgotten by
/// the passes that follow it, which find nothing due and take no time: an
/// alert on how long a pass takes has the ten minutes it had when the node
/// looked every ten, whatever the interval. The last pass is as it was.
#[tokio::test(start_paused = true)]
async fn how_long_a_pass_that_made_a_backup_took_is_told_for_ten_minutes_though_passes_that_follow_it_take_none(
) {
    let cluster = Cluster::new();
    let store = Arc::new(SlowStore::new(Duration::from_secs(20)));
    let node = cluster.node_from(Settings {
        backups: Some(store),
        backup_every: Duration::from_secs(900),
        backup_claim: Duration::from_secs(660),
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    noted(&node, 1, "fox").await;
    assert_eq!(node.backup_report().longest_recent_pass, None);

    node.back_up_due().await.unwrap();
    let busy = node.backup_report();
    let took = busy.last_pass.unwrap();
    assert!(took >= Duration::from_secs(20), "{busy:?}");
    assert_eq!(busy.longest_recent_pass, Some(took), "{busy:?}");

    // Passes after it, a look at a time, find nothing due.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_secs(90)).await;
        node.back_up_due().await.unwrap();
        let report = node.backup_report();
        assert!(
            report.last_pass < Some(Duration::from_secs(1)),
            "{report:?}"
        );
        assert_eq!(report.longest_backup, None, "as it was: {report:?}");
        assert_eq!(report.longest_recent_pass, Some(took), "within ten minutes");
    }

    // Past ten minutes it is forgotten.
    tokio::time::sleep(Duration::from_secs(300)).await;
    node.back_up_due().await.unwrap();
    let later = node.backup_report();
    assert!(
        later.longest_recent_pass < Some(Duration::from_secs(1)),
        "{later:?}"
    );
}

/// A backup store that counts the writes of files under way at once.
#[derive(Debug)]
struct Crowded {
    inner: ObjectBlobs,
    now: std::sync::atomic::AtomicUsize,
    most: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl Blobs for Crowded {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        use std::sync::atomic::Ordering::SeqCst;
        if !key.contains("/data/") {
            return self.inner.put(key, bytes).await;
        }
        self.most
            .fetch_max(self.now.fetch_add(1, SeqCst) + 1, SeqCst);
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.now.fetch_sub(1, SeqCst);
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// The places files are copied in are the node's: tenants backed up together
/// share four, and do not have four each.
#[tokio::test]
async fn the_backups_of_every_tenant_copy_in_the_nodes_four_places() {
    let cluster = Cluster::new();
    let store = Arc::new(Crowded {
        inner: ObjectBlobs::new(Arc::new(InMemory::new())),
        now: Default::default(),
        most: Default::default(),
    });
    let node = cluster.node_from(Settings {
        backups: Some(store.clone()),
        ..cluster.settings()
    });
    let tenants: Vec<_> = (0..8).map(|n| tenant(&format!("t{n}"))).collect();
    for name in &tenants {
        node.create_tenant(name).await.unwrap();
        let held = node.tenant(name).await.unwrap();
        held.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
            .await
            .unwrap();
        held.flush().await.unwrap();
    }

    let backups = tenants.iter().map(|name| node.back_up(name));
    for made in futures::future::join_all(backups).await {
        made.unwrap();
    }
    assert_eq!(store.most.load(std::sync::atomic::Ordering::SeqCst), 4);
}

async fn contents(store: &Arc<Flaky>) -> Vec<(String, Bytes)> {
    let mut all = Vec::new();
    for listed in store.list("").await.unwrap() {
        all.push((listed.key.clone(), store.get(&listed.key).await.unwrap()));
    }
    all.sort();
    all
}

fn planning_node(cluster: &Cluster, backup: Arc<Flaky>, log_plan: Option<Duration>) -> Node {
    cluster.node_from(Settings {
        backups: Some(backup),
        backups_scheduled: false,
        shipping: true,
        log_plan,
        log_plan_every: Duration::from_secs(300),
        clock: cluster.clock.clone(),
        ..cluster.settings()
    })
}

#[tokio::test]
async fn the_log_plan_is_off_unless_set() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let node = planning_node(&cluster, backup.clone(), None);
    written_acme(&node).await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let before = contents(&backup).await;
    node.log_plan_up();
    assert!(!node.log_plan_started(), "no task is started");
    assert!(!node.log_plan_on());
    assert!(!node.log_plan_next().await.unwrap(), "nothing is planned");
    assert_eq!(node.log_plan_report().plans, 0);
    assert_eq!(contents(&backup).await, before);
}

#[tokio::test]
async fn settings_refuse_a_log_plan_that_cannot_work() {
    let base = || Settings {
        shipping: true,
        backups: Some(Flaky::new() as Arc<dyn Blobs>),
        ..Settings::new(NodeId::generate("node"))
    };
    let day = base().backup_every;
    let ok = Settings {
        log_plan: Some(day * 2),
        ..base()
    };
    assert!(ok.check().is_ok(), "{:?}", ok.check().err());
    for (why, settings) in [
        (
            "shipping off",
            Settings {
                shipping: false,
                ..ok.clone()
            },
        ),
        (
            "no backup store",
            Settings {
                backups: None,
                ..ok.clone()
            },
        ),
        (
            "below twice the time between backups",
            Settings {
                log_plan: Some(day),
                ..ok.clone()
            },
        ),
        (
            "planned too often",
            Settings {
                log_plan_every: Duration::from_secs(299),
                ..ok.clone()
            },
        ),
    ] {
        assert!(settings.check().is_err(), "{why}");
    }
}

#[tokio::test]
async fn a_plan_that_finds_a_floor_is_reported_and_writes_nothing() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let day = Settings::new(NodeId::generate("node")).backup_every;
    let node = planning_node(&cluster, backup.clone(), Some(day * 2));
    let acme = written_acme(&node).await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    // Two logs, then a checkpoint over them: the logs lie below it.
    acme.write(vec![note(2, "owl", None)]).await.unwrap();
    acme.write(vec![note(3, "hen", None)]).await.unwrap();
    acme.flush().await.unwrap();
    node.ship_due().await.unwrap();
    // Twenty days on, past the restore window, more is written and shipped:
    // the checkpoint is old enough to be the floor.
    cluster
        .clock
        .advance(Duration::from_secs(20 * 24 * 60 * 60));
    acme.write(vec![note(4, "elk", None)]).await.unwrap();
    node.ship_due().await.unwrap();
    let before = contents(&backup).await;
    assert!(node.log_plan_next().await.unwrap());
    let report = node.log_plan_report();
    assert_eq!((report.tenants, report.complete), (1, 1), "{report:?}");
    assert_eq!(report.stopped.values().sum::<u64>(), 0, "{report:?}");
    assert!(report.candidate_links >= 2, "{report:?}");
    assert!(report.candidate_bytes > 0, "{report:?}");
    assert_eq!(contents(&backup).await, before, "nothing was written");
}

#[tokio::test]
async fn a_log_plan_reports_and_writes_and_claims_nothing() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let day = Settings::new(NodeId::generate("node")).backup_every;
    let node = planning_node(&cluster, backup.clone(), Some(day * 2));
    written_acme(&node).await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    let before = contents(&backup).await;
    let shipping = cluster.coordinator.shipping(&acme_key()).await.unwrap();
    assert!(node.log_plan_on());
    assert!(node.log_plan_next().await.unwrap(), "a tenant was planned");
    let report = node.log_plan_report();
    assert_eq!(report.plans, 1, "{report:?}");
    // A single checkpoint, no older than the window: nothing to find.
    assert_eq!(report.stopped["nothing_old_enough"], 1, "{report:?}");
    assert_eq!(report.candidate_links, 0);
    assert_eq!(contents(&backup).await, before, "nothing was written");
    assert_eq!(
        cluster.coordinator.shipping(&acme_key()).await.unwrap(),
        shipping,
        "the coordinator's run is as it was"
    );
    // No claim was taken: a node may take the backup claim at once.
    let other = planning_node(&cluster, backup.clone(), None);
    other.back_up(&tenant("acme")).await.expect("not claimed");
}

/// A real backup, taken while the head is a log, lists the logs after its
/// checkpoint by the keys they have in the tenant's store, and holds its own
/// copy of them; the plan lists the same logs as candidates, and is not
/// stopped by it.
#[tokio::test]
async fn a_real_backup_taken_while_the_head_is_a_log_does_not_stop_the_plan() {
    let cluster = Cluster::new();
    let backup = Flaky::new();
    let day = Settings::new(NodeId::generate("node")).backup_every;
    let node = planning_node(&cluster, backup.clone(), Some(day * 2));
    let acme = written_acme(&node).await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    acme.write(vec![note(2, "owl", None)]).await.unwrap();
    acme.write(vec![note(3, "hen", None)]).await.unwrap();
    // The head is a log, and the backup lists the logs after the checkpoint.
    let taken = node.back_up(&tenant("acme")).await.unwrap();
    assert!(
        taken
            .partitions
            .iter()
            .any(|taken| taken.files.iter().any(|file| file.contains("/log/"))),
        "the record lists the logs: {taken:?}"
    );
    acme.flush().await.unwrap();
    node.ship_due().await.unwrap();
    cluster
        .clock
        .advance(Duration::from_secs(20 * 24 * 60 * 60));
    acme.write(vec![note(4, "elk", None)]).await.unwrap();
    node.ship_due().await.unwrap();
    assert!(node.log_plan_next().await.unwrap());
    let report = node.log_plan_report();
    assert_eq!(report.stopped["backup_needs"], 0, "{report:?}");
    assert_eq!(report.stopped.values().sum::<u64>(), 0, "{report:?}");
    assert!(report.candidate_links >= 2, "{report:?}");
}

/// Until `done`, a second of the runtime's clock at a time, at most `within`
/// seconds of them.
async fn within_seconds(within: u64, done: impl Fn() -> bool) {
    for _ in 0..within {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("not done within {within} s");
}

/// A clean of a long chain that keeps running out of time is tried again
/// between rounds, and holds up neither its own tenant's flushes nor another
/// tenant (DW-1171).
#[tokio::test(start_paused = true)]
async fn a_clean_that_keeps_timing_out_holds_nothing_up() {
    let cluster = Cluster::new();
    // Written by a node since gone, with no flush and so no clean, so that
    // the node looked at here has read nothing of the chain.
    let writing = cluster.node();
    writing.create_tenant(&tenant("acme")).await.unwrap();
    writing.create_tenant(&tenant("other")).await.unwrap();
    for name in ["acme", "other"] {
        let written = writing.tenant(&tenant(name)).await.unwrap();
        written
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
    }
    let written = writing.tenant(&tenant("acme")).await.unwrap();
    for n in 0..600 {
        written.write(vec![note(n, "fox", None)]).await.unwrap();
    }
    drop(written);
    writing.shutdown().await;

    // Rounds an hour apart, so that what is listed between them is a clean
    // tried again.
    let node = cluster.node_from(Settings {
        flush_rows: 1_000,
        restore_window: Duration::from_secs(24 * 60 * 60),
        ..cluster.settings()
    });
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    let other = node.tenant(&tenant("other")).await.unwrap();
    // Some 600 logs with no checkpoint under them, 16 at once, 19 s each:
    // many calls of a minute, each getting further.
    *cluster.store.slow_under.lock().unwrap() = Some(("acme/", Duration::from_secs(19)));
    let segments = || cluster.store.segments_written.load(Ordering::SeqCst);
    let listings = || cluster.store.listings.load(Ordering::SeqCst);
    let many = |from: u64| -> Vec<Mutation> {
        (from..from + 1_000).map(|n| note(n, "hen", None)).collect()
    };
    // The first round, an hour in, with nothing flushed: its clean runs out
    // of time.
    let listed = listings();
    within_seconds(3_700, || listings() > listed).await;
    let listed = listings();
    tokio::time::sleep(Duration::from_secs(10 * 60)).await;
    assert!(listings() >= listed + 3, "the clean was not tried again");

    // Just into a try, which its listing shows: the other tenant's flush,
    // and its own, come at once.
    let listed = listings();
    within_seconds(200, || listings() > listed).await;
    for tenant in [&other, &acme] {
        let before = segments();
        tenant.write(many(10_000)).await.unwrap();
        within_seconds(5, || segments() > before).await;
    }
    node.shutdown().await;
}

/// DW-1171: a clean cut short while deleting is not taken for a tenant
/// cleaned up.
#[tokio::test(start_paused = true)]
async fn a_clean_cut_short_while_deleting_is_not_counted_done() {
    let cluster = Cluster::new();
    // A window, so that the node's own rounds delete none of what this
    // test is to: `compact` is given none.
    let node = cluster.node_from(Settings {
        restore_window: Duration::from_secs(24 * 60 * 60),
        ..cluster.settings()
    });
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    for n in 0..60 {
        acme.write(vec![note(n, "fox", None)]).await.unwrap();
    }
    acme.flush().await.unwrap();
    tokio::time::sleep(Duration::from_secs(100)).await;
    *cluster.store.slow_deleting.lock().unwrap() = Some(Duration::from_secs(25));
    let deleted = acme.compact(Duration::ZERO).await.unwrap();
    assert!(deleted > 0, "nothing was there to delete");
    assert!(acme.cleaned_ago() >= Duration::from_secs(100));

    *cluster.store.slow_deleting.lock().unwrap() = None;
    assert!(acme.compact(Duration::ZERO).await.unwrap() > 0);
    assert!(acme.cleaned_ago() < Duration::from_secs(1));
    node.shutdown().await;
}

/// DW-1214. A copy's poller whose look finds it should let the copy go, after
/// a writer has taken the copy out, goes on: the writer may give up and put
/// it back, and it must then still be followed.
#[tokio::test]
async fn a_copy_put_back_is_followed_though_its_poller_meant_to_let_it_go() {
    let cluster = Cluster::new();
    let acme = tenant("acme");
    let first = cluster.node();
    first.create_tenant(&acme).await.unwrap();
    let written = first.tenant(&acme).await.unwrap();
    written
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    drop(written);
    first.shutdown().await;
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let settings = Settings {
        warm: None,
        copy_waited_for_from: Some(0),
        copy_let_go_within: Duration::from_secs(1),
        reads_held_off_for: Duration::from_millis(100),
        follow_every: Duration::from_millis(20),
        follow_idle: Duration::from_secs(4),
        ..cluster.settings()
    };
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        settings,
    );
    let held = node.reader(&acme, Freshness::Eventual).await.unwrap();
    coordinator.committed_vanishes.store(true, Ordering::SeqCst);
    until("the poller's look", || {
        coordinator.committed_waiting.load(Ordering::SeqCst) == 1
    })
    .await;
    let opening = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move { node.tenant(&acme).await.map(|_| ()) }
    });
    until("the copy taken out", || node.copies() == 0).await;
    coordinator.committed_gate.add_permits(1);
    let refused = opening.await.unwrap();
    assert!(
        matches!(refused, Err(NodeError::CopyHeld { .. })),
        "{refused:?}"
    );
    assert_eq!(node.copies(), 1, "the copy was not put back");
    drop(held);
    // Only its poller lets an idle copy go.
    // This wait must outlast `follow_idle`, which `until` hardly does.
    tokio::time::timeout(Duration::from_secs(20), async {
        while node.copies() != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the idle copy was never let go");
}

/// Two nodes of a cluster that keep marks of its database (DW-997), over a
/// coordinator a test can have refuse a commit or lose its answer. No timed
/// round is started: rounds are run by hand.
struct Marking {
    cluster: Cluster,
    coordinator: Arc<Unrenewing>,
    a: Node,
    b: Node,
    probes: AtomicUsize,
}

impl Marking {
    async fn new() -> Self {
        let cluster = Cluster::new();
        let coordinator = Arc::new(Unrenewing::slow(
            cluster.coordinator.clone(),
            Duration::ZERO,
        ));
        let backups: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let node = || {
            Node::new(
                coordinator.clone(),
                cluster.store.clone(),
                Arc::new(Embedders::new(EmbedSettings::default())),
                Settings {
                    marks: Some(cluster.store.clone()),
                    backups: Some(backups.clone()),
                    ..cluster.settings()
                },
            )
        };
        let (a, b) = (node(), node());
        let marking = Self {
            cluster,
            coordinator,
            a,
            b,
            probes: AtomicUsize::new(0),
        };
        marking.no_alarm().await;
        marking
    }

    /// A round and a check on each node find the database sound. The check
    /// is the one an acquire makes, of a tenant made for it.
    async fn no_alarm(&self) {
        for node in [&self.a, &self.b] {
            assert_eq!(node.mark_round().await, Marked::Sound);
            let probe = self.probes.fetch_add(1, Ordering::SeqCst);
            let probe = tenant(&format!("probe-{probe}"));
            node.create_tenant(&probe).await.unwrap();
            node.tenant(&probe).await.unwrap();
            assert_eq!(node.ending(), None);
            assert!(!node.database_behind());
        }
        // Sound by the marks, which are being put: not for want of any.
        let (mark, _) = self.cluster.coordinator.mark().await.unwrap().unwrap();
        let listed = self.cluster.store.list("_database-mark/").await.unwrap();
        let greatest = format!("/{mark:020}");
        assert!(listed.iter().any(|file| file.key.ends_with(&greatest)));
    }

    /// `acme` on the first node, with one note written.
    async fn acme(&self) -> Arc<Tenant> {
        let acme = tenant("acme");
        self.a.create_tenant(&acme).await.unwrap();
        let opened = self.a.tenant(&acme).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
            .await
            .unwrap();
        opened
    }
}

/// The control for what follows: these nodes do notice a mark past their
/// database's.
#[tokio::test]
async fn the_marking_nodes_do_notice_a_database_behind() {
    let marking = Marking::new().await;
    let cluster = marking.cluster.coordinator.cluster().await.unwrap();
    let name = format!("_database-mark/{cluster}/{:020}", 1_u64 << 40);
    marking
        .cluster
        .store
        .put(&name, Bytes::new())
        .await
        .unwrap();
    for (node, probe) in [(&marking.a, "behind-a"), (&marking.b, "behind-b")] {
        // By the check an acquire makes, and then by a round.
        node.create_tenant(&tenant(probe)).await.unwrap();
        let refused = node.tenant(&tenant(probe)).await;
        assert!(
            matches!(refused, Err(NodeError::DatabaseBehind)),
            "{refused:?}"
        );
        assert_eq!(node.mark_round().await, Marked::Behind);
    }
}

/// DW-997: a commit that fails raises no alarm. One refused as fenced is the
/// taken-over lease's, below.
#[tokio::test(start_paused = true)]
async fn a_failed_commit_raises_no_alarm_about_the_database() {
    let marking = Marking::new().await;
    let opened = marking.acme().await;
    let failing = &marking.coordinator.commits_failing;
    failing.store(true, Ordering::SeqCst);
    assert!(opened.write(vec![note(2, "hen", None)]).await.is_err());
    marking.no_alarm().await;
    failing.store(false, Ordering::SeqCst);
    marking.no_alarm().await;
}

/// DW-997: nor does a commit that lands with its answer lost.
#[tokio::test(start_paused = true)]
async fn a_commit_whose_answer_is_lost_raises_no_alarm_about_the_database() {
    let marking = Marking::new().await;
    let opened = marking.acme().await;
    marking.coordinator.lose_answers.store(1, Ordering::SeqCst);
    // What the caller is told is not what is asked here.
    let _ = opened.write(vec![note(2, "hen", None)]).await;
    assert_eq!(marking.coordinator.lose_answers.load(Ordering::SeqCst), 0);
    marking.no_alarm().await;
}

/// DW-997: nor does a restore from a backup that staged its copies and was
/// then refused.
#[tokio::test]
async fn a_restore_given_up_after_staging_raises_no_alarm_about_the_database() {
    let marking = Marking::new().await;
    let opened = marking.acme().await;
    let acme = tenant("acme");
    opened.flush().await.unwrap();
    let backup = marking.a.back_up(&acme).await.unwrap();
    opened.write(vec![note(2, "hen", None)]).await.unwrap();

    let refusing = &marking.coordinator.refused_restores;
    refusing.store(true, Ordering::SeqCst);
    let files = || async { marking.cluster.store.list("acme/").await.unwrap().len() };
    let before = files().await;
    let refused = marking
        .a
        .restore_backup(&acme, backup.id, RequestId::generate())
        .await;
    assert!(refused.is_err(), "{refused:?}");
    assert!(files().await > before, "copies were staged and left");
    marking.no_alarm().await;
}

/// DW-997: nor does a flush that fails at its manifest.
#[tokio::test]
async fn a_failed_flush_raises_no_alarm_about_the_database() {
    let marking = Marking::new().await;
    let opened = marking.acme().await;
    let store = &marking.cluster.store;
    store.fault(Some(("manifest", Fault::Refused)));
    assert!(opened.flush().await.is_err());
    store.fault(None);
    marking.no_alarm().await;
    let reopened = marking.a.tenant(&tenant("acme")).await.unwrap();
    reopened.write(vec![note(2, "hen", None)]).await.unwrap();
    marking.no_alarm().await;
}

/// DW-997: nor does a lease run out and taken by another node, the first
/// never told to stop and still writing.
#[tokio::test]
async fn a_lease_taken_over_without_a_shutdown_raises_no_alarm_about_the_database() {
    let marking = Marking::new().await;
    let opened = marking.acme().await;
    marking.cluster.clock.advance(LEASE * 2);
    let theirs = marking.b.tenant(&tenant("acme")).await.unwrap();
    theirs.write(vec![note(2, "hen", None)]).await.unwrap();
    let refused = opened.write(vec![note(3, "owl", None)]).await.unwrap_err();
    assert!(
        matches!(&refused, NodeError::Storage(error) if matches!(
            error.root(),
            StorageError::Coordinator(CoordinatorError::Fenced { .. })
        )),
        "{refused:?}"
    );
    marking.no_alarm().await;
    assert_eq!(theirs.read(count), 2);
}

/// DW-997: nor do those in any order. Each seed is one fixed order.
#[tokio::test]
async fn a_random_run_of_ordinary_failures_raises_no_alarm_about_the_database() {
    let mut done = [0_u32; 7];
    let mut written = 0_u32;
    for seed in 1..=8_u64 {
        let marking = Marking::new().await;
        marking.acme().await;
        let nodes = [&marking.a, &marking.b];
        let acme = tenant("acme");
        let mut random = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        for step in 0..40_u64 {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let node = nodes[usize::try_from(random % 2).unwrap()];
            let what = usize::try_from((random >> 8) % 7).unwrap();
            // The steps chosen: one on a node that cannot open the tenant
            // reaches no fault.
            done[what] += 1;
            let write = || async {
                match node.tenant(&acme).await {
                    Ok(opened) => opened
                        .write(vec![note(step + 2, "hen", None)])
                        .await
                        .is_ok(),
                    Err(_) => false,
                }
            };
            match what {
                0 => written += u32::from(write().await),
                1 => {
                    let failing = &marking.coordinator.commits_failing;
                    failing.store(true, Ordering::SeqCst);
                    write().await;
                    failing.store(false, Ordering::SeqCst);
                }
                2 => {
                    marking.coordinator.lose_answers.store(1, Ordering::SeqCst);
                    write().await;
                    marking.coordinator.lose_answers.store(0, Ordering::SeqCst);
                }
                3 => {
                    if let Ok(opened) = node.tenant(&acme).await {
                        let store = &marking.cluster.store;
                        store.fault(Some(("manifest", Fault::Refused)));
                        let _ = opened.flush().await;
                        store.fault(None);
                    }
                }
                4 => marking.cluster.clock.advance(LEASE * 2),
                // Every write of the store fails, the mark's among them.
                5 => {
                    let failing = &marking.cluster.store.failing;
                    failing.store(true, Ordering::SeqCst);
                    let found = node.mark_round().await;
                    assert!(matches!(found, Marked::Unread(_)), "{found:?}");
                    failing.store(false, Ordering::SeqCst);
                }
                _ => assert_eq!(node.mark_round().await, Marked::Sound),
            }
            for node in nodes {
                assert_eq!(node.mark_round().await, Marked::Sound, "{seed}/{step}");
                assert_eq!(node.ending(), None, "{seed}/{step}: {what}");
            }
        }
        marking.no_alarm().await;
    }
    assert!(done.iter().all(|times| *times > 0), "{done:?}");
    assert!(written > 0, "writes did go through between the failures");
}

/// A restore that shares the opening of a tenant whose files are lost, and
/// is told it failed, still puts the tenant back.
#[tokio::test]
async fn a_restore_that_shared_a_failed_opening_puts_back_lost_files() {
    let cluster = Cluster::new();
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let settings = || Settings {
        backups: Some(backup.clone()),
        backups_scheduled: false,
        shipping: true,
        ..cluster.settings()
    };
    let node = cluster.node_from(settings());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    drop(opened);
    node.shutdown().await;
    for file in cluster.store.list("acme/").await.unwrap() {
        cluster.store.delete(&file.key).await.unwrap();
    }

    let node = cluster.node_from(settings());
    node.hold_openings(OpeningHeld::Waiting);
    let opening = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move { node.tenant(&acme).await.map(|_| ()) }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let restoring = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move {
            node.restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    node.hold_openings(OpeningHeld::Not);
    let failed = opening.await.unwrap();
    assert!(
        matches!(failed, Err(NodeError::OpenFailed(_))),
        "the opening was not shared: {failed:?}"
    );
    restoring.await.unwrap().unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    assert!(opened.read(|state| state.get(&notes(), id(1)).is_some()));
}

/// Held by each test that repairs an index: a node makes one repair at a
/// time, so that one test's would be another's to wait for.
static REPAIRING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A segment loaded without its damaged index file is given one again by the
/// node's own round, with nothing asking the writer to.
#[tokio::test]
async fn a_round_gives_a_segment_the_index_file_it_lost() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let settings = |flush_rows| Settings {
        flush_rows,
        clustered_above: 4_000,
        ..cluster.settings()
    };
    let node = cluster.node_from(settings(50_000));
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let rows: Vec<u64> = (1..=4_100).collect();
    for batch in rows.chunks(500) {
        let row = |&n: &u64| note(n, "fox", Some(vec![(n as f32).cos(), (n as f32).sin()]));
        let batch: Vec<Mutation> = batch.iter().map(row).collect();
        opened.write(batch).await.unwrap();
    }
    opened.flush().await.unwrap();
    drop(opened);
    node.shutdown().await;

    let files = cluster.store.list("").await.unwrap();
    let indexes: Vec<_> = files
        .iter()
        .filter(|file| file.key.ends_with(".index"))
        .collect();
    assert!(!indexes.is_empty(), "no clustered index was made");
    for index in indexes {
        let mut bytes = cluster.store.get(&index.key).await.unwrap().to_vec();
        bytes[5] = 0xff;
        let damaged = Bytes::from(bytes);
        cluster.store.put(&index.key, damaged).await.unwrap();
    }

    // Few rows to a flush, so that the small segments made here are never
    // merged with the large one, which would index it afresh.
    let node = cluster.node_from(settings(100));
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(node.segments().index_missing, 1);
    // As many rows as make the node flush of itself, each flush having a
    // round run; one finds another tenant's pass under way and leaves the
    // repair to the next. Thirty such are fewer rows than the large segment's.
    for from in (5_000..8_000).step_by(100) {
        let rows: Vec<Mutation> = (from..from + 100)
            .map(|n| note(n, "owl", Some(vec![1.0, 0.0])))
            .collect();
        opened.write(rows).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        if node.segments().index_missing == 0 {
            return;
        }
    }
    panic!(
        "no round gave the segment its index file: {} rows passes, a repair waiting {:?}",
        opened.rows_passes(),
        opened.writer().index_repair_waits(),
    );
}

/// Settings under which a few thousand rows get a clustered index.
fn indexing(cluster: &Cluster, flush_rows: usize) -> Settings {
    Settings {
        flush_rows,
        clustered_above: 4_000,
        ..cluster.settings()
    }
}

/// Rows `rows` of notes with vectors, written to `held`; the position of the
/// last write.
async fn rows_written(held: &Tenant, rows: std::ops::Range<u64>) -> LogPosition {
    let rows: Vec<u64> = rows.collect();
    let mut position = None;
    for batch in rows.chunks(500) {
        let row = |&n: &u64| note(n, "fox", Some(vec![(n as f32).cos(), (n as f32).sin()]));
        let batch: Vec<Mutation> = batch.iter().map(row).collect();
        position = Some(held.write(batch).await.unwrap().position);
    }
    position.expect("some rows")
}

/// [`until`] for what waits on an index build, which takes a debug build
/// longer than that gives.
async fn until_repaired(what: &str, holds: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(45), async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} never came"));
}

/// Damage every index file `cluster` holds; returns how many.
async fn damage_indexes(cluster: &Cluster) -> usize {
    let files = cluster.store.list("").await.unwrap();
    let mut damaged = 0;
    for index in files.iter().filter(|file| file.key.ends_with(".index")) {
        let mut bytes = cluster.store.get(&index.key).await.unwrap().to_vec();
        *bytes.last_mut().unwrap() ^= 0xff;
        cluster
            .store
            .put(&index.key, Bytes::from(bytes))
            .await
            .unwrap();
        damaged += 1;
    }
    damaged
}

/// Settings whose timed rounds are an hour apart, so that no test waits one
/// out.
fn rounds_an_hour_apart(cluster: &Cluster, flush_rows: usize) -> Settings {
    Settings {
        restore_window: Duration::from_secs(24 * 60 * 60),
        ..indexing(cluster, flush_rows)
    }
}

/// A tenant of `cluster`, shut down with one segment whose index file is
/// damaged.
async fn lacking_an_index(cluster: &Cluster) -> TenantId {
    let node = cluster.node_from(rounds_an_hour_apart(cluster, 50_000));
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    rows_written(&opened, 1..4_101).await;
    opened.flush().await.unwrap();
    drop(opened);
    node.shutdown().await;
    assert_eq!(damage_indexes(cluster).await, 1);
    acme
}

/// Move the runtime's clock on by `by`, and leave it running.
async fn moved_on(by: Duration) {
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}

/// A repair put off, as one that failed, is made when its wait ends, on a
/// tenant nothing more is written to.
#[tokio::test]
async fn a_repair_put_off_is_made_once_its_wait_ends_with_nothing_more_written() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let acme = lacking_an_index(&cluster).await;

    let node = cluster.node_from(rounds_an_hour_apart(&cluster, 100));
    let opened = node.tenant(&acme).await.unwrap();
    opened.writer().panic_merges_in_build(true);
    let rounds = opened.rounds_ended();
    // A flush, for a round, whose repair fails.
    rows_written(&opened, 5_000..5_100).await;
    until_repaired("the round with the failed repair", || {
        opened.writer().index_repairs_given_up() == 1 && opened.rounds_ended() > rounds
    })
    .await;
    opened.writer().panic_merges_in_build(false);
    assert_eq!(node.segments().index_missing, 1);

    moved_on(Duration::from_secs(61)).await;
    until_repaired("a round when the wait ended", || {
        node.segments().index_missing == 0
    })
    .await;
}

/// A tenant opened with an index file missing already is given it with nothing
/// written, a wait after the opening and not at once: so that one opened over
/// and over does not try a repair that fails at each opening.
#[tokio::test]
async fn a_tenant_opened_lacking_an_index_is_given_it_after_a_wait_not_at_once() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let acme = lacking_an_index(&cluster).await;

    let node = cluster.node_from(rounds_an_hour_apart(&cluster, 50_000));
    let opened = node.tenant(&acme).await.unwrap();
    // A repair begun before the wait is over would fail, and be counted.
    opened.writer().panic_merges_in_build(true);
    assert_eq!(node.segments().index_missing, 1);
    moved_on(Duration::from_secs(30)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        opened.writer().index_repairs_given_up(),
        0,
        "tried too soon"
    );
    opened.writer().panic_merges_in_build(false);

    moved_on(Duration::from_secs(31)).await;
    until_repaired("a round a wait after the opening", || {
        node.segments().index_missing == 0
    })
    .await;
}

/// A tenant restored past two damaged index files is given both again with
/// nothing written to it and no timed round due: the restore asks for a
/// round, and each repair that leaves one missing asks for the next.
#[tokio::test]
async fn an_idle_restored_tenant_is_given_every_index_it_lost() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let node = cluster.node_from(indexing(&cluster, 50_000));
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    assert!(node
        .set_restore_window(&acme, Some(Duration::from_secs(60 * 60)))
        .await
        .unwrap());
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    rows_written(&opened, 1..4_101).await;
    opened.flush().await.unwrap();
    rows_written(&opened, 4_101..8_201).await;
    opened.flush().await.unwrap();
    let last = rows_written(&opened, 8_201..8_202).await;
    drop(opened);
    node.shutdown().await;
    assert_eq!(damage_indexes(&cluster).await, 2, "an index for each flush");

    // Its timed rounds are a minute apart.
    let node = cluster.node_from(indexing(&cluster, 50_000));
    node.tenant(&acme).await.unwrap();
    assert_eq!(node.segments().index_missing, 2);
    node.restore(&acme, Point::Position(last), RequestId::generate())
        .await
        .unwrap();
    until_repaired("an index file for every segment", || {
        node.segments().index_missing == 0
    })
    .await;
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(opened.rounds_asked_for_indexes(), 1);
    // The two flushed, repaired where they were, and the row written after
    // them, which the first repair's commit flushed.
    assert_eq!(
        opened.read(|state| state.segments().map(|s| s.rows).collect::<Vec<_>>()),
        [4_100, 4_100, 1],
        "merged, so that nothing was repaired"
    );
}

/// A restore that leaves no index file missing asks for no round.
#[tokio::test]
async fn a_restore_with_no_index_missing_asks_for_no_round() {
    let cluster = Cluster::new();
    let node = cluster.node_from(indexing(&cluster, 50_000));
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    assert!(node
        .set_restore_window(&acme, Some(Duration::from_secs(60 * 60)))
        .await
        .unwrap());
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let last = rows_written(&opened, 1..101).await;
    opened.flush().await.unwrap();
    node.restore(&acme, Point::Position(last), RequestId::generate())
        .await
        .unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(opened.rounds_asked_for_indexes(), 0);
}

/// A tenant restored from a backup whose index file is damaged is given one
/// with nothing written to it and no timed round due.
#[tokio::test]
async fn a_tenant_restored_from_a_backup_is_given_the_index_it_lost() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let backups: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let settings = || Settings {
        backups: Some(backups.clone()),
        backups_scheduled: false,
        ..indexing(&cluster, 50_000)
    };
    let node = cluster.node_from(settings());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    rows_written(&opened, 1..4_101).await;
    opened.flush().await.unwrap();
    let backup = node.back_up(&acme).await.unwrap();
    let kept = backups.list("").await.unwrap();
    let kept: Vec<_> = kept
        .iter()
        .filter(|file| file.key.ends_with(".index"))
        .collect();
    assert_eq!(kept.len(), 1, "no index was backed up");
    let mut bytes = backups.get(&kept[0].key).await.unwrap().to_vec();
    *bytes.last_mut().unwrap() ^= 0xff;
    backups.put(&kept[0].key, Bytes::from(bytes)).await.unwrap();

    node.restore_backup(&acme, backup.id, RequestId::generate())
        .await
        .unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(opened.rounds_asked_for_indexes(), 1);
    until_repaired("the restored segment was given no index", || {
        node.segments().index_missing == 0
    })
    .await;
}

/// A tenant restored from what was shipped, its index file damaged there,
/// is given one with nothing written to it and no timed round due.
#[tokio::test]
async fn a_tenant_restored_from_what_was_shipped_is_given_the_index_it_lost() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let backups: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let settings = || Settings {
        backups: Some(backups.clone()),
        backups_scheduled: false,
        shipping: true,
        ..indexing(&cluster, 50_000)
    };
    let node = cluster.node_from(settings());
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    rows_written(&opened, 1..4_101).await;
    opened.flush().await.unwrap();
    node.begin_shipping().await.unwrap();
    rows_written(&opened, 4_101..4_102).await;
    node.ship_due().await.unwrap();
    let shipped = backups.list("").await.unwrap();
    let shipped: Vec<_> = shipped
        .iter()
        .filter(|file| file.key.ends_with(".index"))
        .collect();
    assert_eq!(shipped.len(), 1, "no index was shipped");
    let mut bytes = backups.get(&shipped[0].key).await.unwrap().to_vec();
    *bytes.last_mut().unwrap() ^= 0xff;
    backups
        .put(&shipped[0].key, Bytes::from(bytes))
        .await
        .unwrap();

    node.restore_shipped(&acme, ShippedPoint::Latest, RequestId::generate())
        .await
        .unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    assert_eq!(opened.rounds_asked_for_indexes(), 1);
    until_repaired("the restored segment was given no index", || {
        node.segments().index_missing == 0
    })
    .await;
}

/// A tenant whose round finds another's repair under way is woken when that
/// ends, with nothing written and no timed round due.
#[tokio::test]
async fn a_tenant_waiting_for_a_repair_is_woken_when_it_ends() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let node = cluster.node_from(indexing(&cluster, 50_000));
    let (acme, beta) = (tenant("acme"), tenant("beta"));
    for id in [&acme, &beta] {
        node.create_tenant(id).await.unwrap();
        let opened = node.tenant(id).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        rows_written(&opened, 1..4_101).await;
        opened.flush().await.unwrap();
    }
    node.shutdown().await;
    assert_eq!(damage_indexes(&cluster).await, 2);

    let node = cluster.node_from(indexing(&cluster, 100));
    let first = node.tenant(&acme).await.unwrap();
    let gate = first.writer().hold_index_repairs();
    rows_written(&first, 5_000..5_100).await;
    tokio::time::timeout(Duration::from_secs(30), gate.reached.notified())
        .await
        .expect("no repair was begun");
    // A flush, for a round, which finds the repair taken.
    let other = node.tenant(&beta).await.unwrap();
    rows_written(&other, 5_000..5_100).await;
    until_repaired("the other tenant's wait for the repair", || {
        vellev_node::tenants_waiting_for_index_repair() == 1
    })
    .await;
    assert_eq!(node.segments().index_missing, 2);
    gate.release.notify_one();
    until_repaired("a wake for the tenant that waited", || {
        node.segments().index_missing == 0
    })
    .await;
}

/// A tenant woken for the repair whose round ends before it comes to take it
/// does not hold back those waiting behind it.
#[tokio::test]
async fn a_tenant_woken_that_makes_no_repair_passes_the_turn_on() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let node = cluster.node_from(indexing(&cluster, 50_000));
    let tenants = [tenant("acme"), tenant("beta"), tenant("gamma")];
    for id in &tenants {
        node.create_tenant(id).await.unwrap();
        let opened = node.tenant(id).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        rows_written(&opened, 1..4_101).await;
        opened.flush().await.unwrap();
    }
    node.shutdown().await;
    assert_eq!(damage_indexes(&cluster).await, 3);

    let node = cluster.node_from(indexing(&cluster, 100));
    let first = node.tenant(&tenants[0]).await.unwrap();
    let gate = first.writer().hold_index_repairs();
    rows_written(&first, 5_000..5_100).await;
    tokio::time::timeout(Duration::from_secs(30), gate.reached.notified())
        .await
        .expect("no repair was begun");
    // A flush each, for a round that finds the repair taken, in this order.
    let second = node.tenant(&tenants[1]).await.unwrap();
    rows_written(&second, 5_000..5_100).await;
    until_repaired("the second's wait for the repair", || {
        vellev_node::tenants_waiting_for_index_repair() == 1
    })
    .await;
    let third = node.tenant(&tenants[2]).await.unwrap();
    rows_written(&third, 5_000..5_100).await;
    until_repaired("the third's wait for the repair", || {
        vellev_node::tenants_waiting_for_index_repair() == 2
    })
    .await;
    assert_eq!(node.segments().index_missing, 3);
    second.writer().spare_merges();
    gate.release.notify_one();
    let lacking = |held: &Tenant| held.writer().partition().figures().index_missing;
    until_repaired("a wake for the tenant behind", || lacking(&third) == 0).await;
    assert_eq!(lacking(&second), 1);
}

/// A tenant whose round comes to the repair while another's has it gives up
/// the place a repair of its own kept in the queue of merge builds, and so
/// does one with nothing left to repair.
#[tokio::test]
async fn a_round_that_makes_no_repair_gives_up_the_place_kept_for_one() {
    let _alone = REPAIRING.lock().await;
    // The repair taken by another; then, nothing left missing.
    for taken in [true, false] {
        let cluster = Cluster::new();
        let node = cluster.node_from(indexing(&cluster, 50_000));
        let (acme, gamma) = (tenant("acme"), tenant("gamma"));
        for id in [&acme, &gamma] {
            node.create_tenant(id).await.unwrap();
            let opened = node.tenant(id).await.unwrap();
            opened
                .write(vec![schema(EmbeddingProvider::None)])
                .await
                .unwrap();
        }
        let opened = node.tenant(&acme).await.unwrap();
        // Rows of another collection, so that dropping the notes later
        // leaves the segment less than half dead, with no merge due.
        let other = CollectionName::new("other").unwrap();
        let Mutation::CreateCollection(mut made) = schema(EmbeddingProvider::None) else {
            unreachable!("a collection is made");
        };
        made.name = other.clone();
        opened
            .write(vec![Mutation::CreateCollection(made)])
            .await
            .unwrap();
        let others = |from: u64, to: u64| -> Vec<Mutation> {
            (from..to)
                .map(|n| Mutation::Upsert {
                    collection: other.clone(),
                    id: id(n),
                    properties: json!({ "title": "owl", "n": n })
                        .as_object()
                        .unwrap()
                        .clone(),
                    vector: None,
                    only_if_version: None,
                })
                .collect()
        };
        for from in (10_000..16_000).step_by(500) {
            opened.write(others(from, from + 500)).await.unwrap();
        }
        rows_written(&opened, 1..4_101).await;
        opened.flush().await.unwrap();
        drop(opened);
        node.shutdown().await;
        assert_eq!(damage_indexes(&cluster).await, 1);

        let node = cluster.node_from(Settings {
            merge_builds: Some(1),
            ..indexing(&cluster, 100)
        });
        // Another tenant's merge, held with the node's one turn.
        let merging = node.tenant(&gamma).await.unwrap();
        let merge = merging.hold_merges_at_plan();
        for (flushes, from) in (1..).zip((0..400).step_by(100)) {
            let rows = (from..from + 100).map(|n| note(n, "owl", None));
            merging.write(rows.collect::<Vec<_>>()).await.unwrap();
            until_repaired("a flush", || {
                merging.writer().partition().figures().unmerged == flushes
            })
            .await;
        }
        tokio::time::timeout(Duration::from_secs(30), merge.reached.notified())
            .await
            .expect("no merge was planned");

        let opened = node.tenant(&acme).await.unwrap();
        opened.write(others(20_000, 20_100)).await.unwrap();
        until_repaired("a queued repair", || node.merge_builds().asking() == 1).await;
        // A flush due, and held at its segment's write, so that the queued
        // repair gives way and no round follows yet.
        cluster.store.fault(Some(("segment", Fault::Gated)));
        opened.write(others(20_100, 20_200)).await.unwrap();
        let held = vellev_node::hold_index_repair_turn().await;
        assert_eq!(node.merge_builds().asking(), 1, "no place was kept");
        let held = match taken {
            true => Some(held),
            false => {
                opened
                    .write(vec![Mutation::DropCollection(notes())])
                    .await
                    .unwrap();
                drop(held);
                None
            }
        };
        cluster.store.fault(None);
        cluster.store.gate.add_permits(100);
        until_repaired("the giving up of the place", || {
            node.merge_builds().asking() == 0
        })
        .await;
        // A commit alone leaves the count: it is made afresh as segments
        // change, as by the flush let go, by every round, and as reclaiming
        // starts or ends.
        if !taken {
            assert_eq!(node.segments().index_missing, 0);
        }
        drop(held);
        merge.release.notify_one();
    }
}

/// A repair that fails asks for one more round while another segment can be
/// tried, and for none once each has failed.
#[tokio::test]
async fn a_failed_repair_asks_for_a_round_only_while_another_can_be_tried() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let node = cluster.node_from(indexing(&cluster, 50_000));
    let acme = tenant("acme");
    node.create_tenant(&acme).await.unwrap();
    assert!(node
        .set_restore_window(&acme, Some(Duration::from_secs(60 * 60)))
        .await
        .unwrap());
    let opened = node.tenant(&acme).await.unwrap();
    opened
        .write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    rows_written(&opened, 1..4_101).await;
    opened.flush().await.unwrap();
    rows_written(&opened, 4_101..8_201).await;
    opened.flush().await.unwrap();
    let last = rows_written(&opened, 8_201..8_202).await;
    drop(opened);
    node.shutdown().await;
    assert_eq!(damage_indexes(&cluster).await, 2);

    let node = cluster.node_from(indexing(&cluster, 50_000));
    node.tenant(&acme).await.unwrap();
    cluster.store.fault(Some(("index", Fault::Fails)));
    node.restore(&acme, Point::Position(last), RequestId::generate())
        .await
        .unwrap();
    let opened = node.tenant(&acme).await.unwrap();
    let writer = opened.writer().clone();
    until_repaired("a try at the second segment", || {
        writer.index_repairs_given_up() == 2
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(writer.index_repairs_given_up(), 2);
    assert_eq!(node.segments().index_missing, 2);
    cluster.store.fault(None);
}

/// One tenant's index repair, held, keeps no other tenant's rows pass from
/// being made.
#[tokio::test]
async fn a_repair_under_way_holds_up_no_other_tenants_rows_pass() {
    let _alone = REPAIRING.lock().await;
    let cluster = Cluster::new();
    let node = cluster.node_from(indexing(&cluster, 50_000));
    let (acme, beta) = (tenant("acme"), tenant("beta"));
    for id in [&acme, &beta] {
        node.create_tenant(id).await.unwrap();
        let opened = node.tenant(id).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        opened.flush().await.unwrap();
    }
    let opened = node.tenant(&acme).await.unwrap();
    rows_written(&opened, 1..4_101).await;
    opened.flush().await.unwrap();
    drop(opened);
    node.shutdown().await;
    assert_eq!(damage_indexes(&cluster).await, 1);

    let node = cluster.node_from(indexing(&cluster, 100));
    let opened = node.tenant(&acme).await.unwrap();
    let gate = opened.writer().hold_index_repairs();
    // A flush, for a round, which comes to the repair and is held there.
    rows_written(&opened, 5_000..5_100).await;
    tokio::time::timeout(Duration::from_secs(30), gate.reached.notified())
        .await
        .expect("no repair was begun");

    let other = node.tenant(&beta).await.unwrap();
    let passes = other.rows_passes();
    let mut made = false;
    // Each of these flushes has a round run; other tests' passes, one at a
    // time in the process, may be under way at many of them.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut from = 10_000;
    while !made && std::time::Instant::now() < deadline {
        rows_written(&other, from..from + 100).await;
        from += 100;
        tokio::time::sleep(Duration::from_millis(100)).await;
        made = other.rows_passes() > passes;
    }
    assert!(made, "no rows pass while another tenant's repair was held");
    assert_eq!(node.segments().index_missing, 1, "the repair was not held");
    gate.release.notify_one();
    until_repaired("the repair's commit", || node.segments().index_missing == 0).await;
}

/// DW-1058. Once a second writer opens, even under the same node's name, a
/// write through the first is refused, and every confirmed write is still there.
#[tokio::test]
async fn a_writer_is_refused_once_a_second_opens_under_the_same_nodes_name_and_loses_nothing_confirmed(
) {
    let cluster = Cluster::new();
    let settings = cluster.settings();
    let first = cluster.node_from(settings.clone());
    first.create_tenant(&tenant("acme")).await.unwrap();
    let older = first.tenant(&tenant("acme")).await.unwrap();
    older
        .write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    // Under the same node's name, as a second writer on one node is.
    let second = cluster.node_from(settings);
    let newer = second.tenant(&tenant("acme")).await.unwrap();
    newer.write(vec![note(2, "hare", None)]).await.unwrap();
    let refused = older.write(vec![note(3, "stoat", None)]).await;
    let refused = refused.expect_err("the older writer's write was taken");
    assert!(
        matches!(
            &refused,
            NodeError::Storage(error) if matches!(
                error.root(),
                StorageError::Coordinator(CoordinatorError::Fenced { .. })
            )
        ),
        "{refused:?}"
    );
    newer.write(vec![note(4, "vole", None)]).await.unwrap();
    second.shutdown().await;
    let after = cluster.node().tenant(&tenant("acme")).await.unwrap();
    for (n, there) in [(1, true), (2, true), (3, false), (4, true)] {
        let found = after.read(|state| state.get(&notes(), id(n)).is_some());
        assert_eq!(found, there, "note {n}");
    }
}

/// DW-1058. A node shutting down waits for the release of the lease of a
/// writer it gave up as it opened.
#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_the_release_of_a_writer_given_up_as_it_opened() {
    let cluster = Cluster::new();
    let before = cluster.node();
    before.create_tenant(&tenant("acme")).await.unwrap();
    let acme = before.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    before.shutdown().await;

    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    coordinator.lease_releases_held.send_replace(true);
    let node = node_leasing(&cluster, coordinator.clone(), LEASE);
    // Slow, so that the tenant is dropped with its lease taken and its load
    // under way.
    *cluster.store.slow.lock().unwrap() = Some(Duration::from_secs(1));
    let caller = tokio::spawn({
        let node = node.clone();
        async move { node.tenant(&tenant("acme")).await }
    });
    let marked = async {
        while node.replay_marks() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), marked)
        .await
        .expect("no replay was marked");
    assert!(node.drop_tenant(&tenant("acme")).await.unwrap());
    *cluster.store.slow.lock().unwrap() = None;
    let releasing = async {
        while coordinator.lease_releases_in_flight.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), releasing)
        .await
        .expect("the lease was not released");

    let stopping = tokio::spawn({
        let node = node.clone();
        async move { node.shutdown().await }
    });
    // Well within the time a release is given.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!stopping.is_finished(), "shutdown did not wait");
    coordinator.lease_releases_held.send_replace(false);
    tokio::time::timeout(Duration::from_secs(30), stopping)
        .await
        .expect("shutdown did not end")
        .unwrap();
    assert_eq!(node.leases().released, 1);
    let told = caller.await.unwrap();
    assert!(matches!(told, Err(NodeError::Lost(_))), "{:?}", told.err());
}

/// Drop `acme` on `node` as its marked open loads, and make it again: the
/// writer then opened is given up, and its release asked of `coordinator`.
/// Returns what the open's caller is told.
async fn remade_as_it_loads(
    cluster: &Cluster,
    coordinator: &Unrenewing,
    node: &Node,
) -> tokio::task::JoinHandle<Option<NodeError>> {
    let acme = tenant("acme");
    *cluster.store.slow.lock().unwrap() = Some(Duration::from_secs(1));
    let caller = tokio::spawn({
        let (node, acme) = (node.clone(), acme.clone());
        async move { node.tenant(&acme).await.err() }
    });
    let marked = async {
        while node.replay_marks() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), marked)
        .await
        .expect("no replay was marked");
    assert!(node.drop_tenant(&acme).await.unwrap());
    *cluster.store.slow.lock().unwrap() = None;
    let purge = cluster
        .coordinator
        .claim_purge(&acme, Duration::ZERO, LEASE);
    let purge = purge.await.unwrap().expect("the tenant is to be purged");
    let purged = cluster.coordinator.purged(&acme, purge.id, LEASE);
    purged.await.unwrap();
    node.create_tenant(&acme).await.unwrap();
    let releasing = async {
        while coordinator.lease_releases_in_flight.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), releasing)
        .await
        .expect("the lease was not released");
    caller
}

/// A cluster with `acme` written and held by no node.
async fn acme_written() -> Cluster {
    let cluster = Cluster::new();
    let before = cluster.node();
    before.create_tenant(&tenant("acme")).await.unwrap();
    let acme = before.tenant(&tenant("acme")).await.unwrap();
    acme.write(vec![schema(EmbeddingProvider::None), note(1, "fox", None)])
        .await
        .unwrap();
    before.shutdown().await;
    cluster
}

/// DW-1058. While the release of a given-up writer's lease is pending, a read
/// of its tenant, made again meanwhile, waits and opens no copy.
#[tokio::test(start_paused = true)]
async fn a_read_waits_for_the_release_of_a_writer_given_up_as_it_opened() {
    let cluster = acme_written().await;
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    coordinator.lease_releases_held.send_replace(true);
    let node = node_leasing(&cluster, coordinator.clone(), LEASE);
    let caller = remade_as_it_loads(&cluster, &coordinator, &node).await;

    let read = tokio::spawn({
        let node = node.clone();
        async move {
            let acme = tenant("acme");
            let read = node.reader(&acme, Freshness::Eventual);
            read.await.map(drop)
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!read.is_finished(), "the read did not wait");
    assert_eq!(node.copies(), 0, "a copy beside the writer");
    coordinator.lease_releases_held.send_replace(false);
    let read = tokio::time::timeout(Duration::from_secs(30), read).await;
    read.expect("the read was not answered")
        .unwrap()
        .expect("the read was refused");
    assert_eq!(node.copies(), 1);
    let told = caller.await.unwrap();
    assert!(matches!(told, Some(NodeError::Lost(_))), "{told:?}");
}

/// DW-1058. A release that is never answered holds that read off only until
/// it is given up, after `release_within`.
#[tokio::test(start_paused = true)]
async fn a_read_is_answered_once_an_unanswered_release_of_a_given_up_writer_is_left() {
    let cluster = acme_written().await;
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    coordinator
        .lease_releases_hang
        .store(true, Ordering::SeqCst);
    let node = Node::new(
        coordinator.clone(),
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            lease: LEASE,
            release_within: Duration::from_secs(2),
            ..Settings::new(NodeId::generate("node"))
        },
    );
    let caller = remade_as_it_loads(&cluster, &coordinator, &node).await;

    let began = tokio::time::Instant::now();
    let read = tokio::spawn({
        let node = node.clone();
        async move {
            let acme = tenant("acme");
            let read = node.reader(&acme, Freshness::Eventual);
            read.await.map(drop)
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!read.is_finished(), "the read did not wait");
    assert_eq!(node.copies(), 0, "a copy beside the writer");
    let read = tokio::time::timeout(Duration::from_secs(30), read).await;
    read.expect("the read was not answered")
        .unwrap()
        .expect("the read was refused");
    let waited = began.elapsed();
    assert!(waited < Duration::from_millis(2_100), "waited {waited:?}");
    assert_eq!(node.leases().released, 0);
    let told = caller.await.unwrap();
    assert!(matches!(told, Some(NodeError::Lost(_))), "{told:?}");
}

/// The node's bound on what waits, in the tests below (VEL-203).
const WAITING_AT_MOST: usize = 1 << 20;
/// With the eighth more that the design keeps for small writes that add no
/// rows: deletes and schema changes, not rows sent again or retries.
const WITH_THE_RESERVE: usize = WAITING_AT_MOST + WAITING_AT_MOST / 8;
const WRITERS: usize = 8;
/// How many writes each tenant sends behind the one at the store.
const BEHIND: usize = 16;
/// The text of a row, a property or a prefix that makes a write large.
const LARGE: usize = 16 * 1024;

fn long_note(n: u64) -> Mutation {
    note(n, &"x".repeat(LARGE), Some(vec![1.0, 0.0]))
}

/// Puts of log files are held at the store, as while it refuses them and
/// they are tried again, one write of each of [`WRITERS`] tenants is put
/// there, and [`BEHIND`] more are sent after it. `first` is written before
/// any of this, and `behind` says what a tenant sends then, with the bytes
/// of it that the node holds while it waits, at the least. Panics if more
/// than `most` of those bytes are waiting, neither made nor refused.
///
/// Each refusal is the cap's own, at least one write sent behind waits, so
/// that refusing everything does not pass, and the count ends at nothing.
async fn waits_within_the_bound(
    most: usize,
    first: Option<Batch>,
    behind: impl Fn(&Batch) -> (Batch, usize),
) {
    let cluster = Cluster::new();
    let node = cluster.node_from(Settings {
        waiting_bytes: Some(WAITING_AT_MOST),
        ..cluster.settings()
    });
    let first = first.unwrap_or_else(|| vec![long_note(1)].into());
    let mut tenants = Vec::new();
    for t in 0..WRITERS {
        let name = tenant(&format!("t{t}"));
        node.create_tenant(&name).await.unwrap();
        let opened = node.tenant(&name).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        opened.write(first.clone()).await.unwrap();
        tenants.push(opened);
    }

    cluster.store.fault(Some(("log", Fault::Gated)));
    let send = |opened: &Arc<Tenant>, batch: Batch| {
        let opened = opened.clone();
        tokio::spawn(async move { opened.write(batch).await })
    };
    // A small row of its own, so that each tenant has a commit at the store
    // whatever waits behind it changes.
    let at_the_store: Vec<_> = tenants
        .iter()
        .map(|opened| send(opened, vec![note(2, "hen", Some(vec![0.0, 1.0]))].into()))
        .collect();
    tokio::time::timeout(Duration::from_secs(10), async {
        while cluster.store.gated.load(Ordering::SeqCst) < WRITERS {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("each tenant's log put comes to the gate");
    let mut waiting = Vec::new();
    for opened in &tenants {
        for _ in 0..BEHIND {
            let (batch, bytes) = behind(&first);
            waiting.push((send(opened, batch), bytes));
        }
    }
    let still_waiting = || -> usize {
        waiting
            .iter()
            .filter(|(write, _)| !write.is_finished())
            .map(|(_, bytes)| bytes)
            .sum()
    };
    // Falls only as writes are refused, so there is no more to wait for once
    // it is within `most`.
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut held = still_waiting();
    while held > most && tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
        held = still_waiting();
    }
    assert!(at_the_store.iter().all(|write| !write.is_finished()));

    cluster.store.fault(None);
    cluster.store.gate.add_permits(10_000);
    for write in at_the_store {
        write.await.unwrap().unwrap();
    }
    let mut made = 0;
    for (write, _) in waiting {
        made += usize::from(made_or_refused_by_the_cap(write.await.unwrap()).is_none());
    }
    assert!(
        held <= most,
        "{held} bytes of writes waited on the store, over the {most} allowed"
    );
    assert!(made > 0, "no write sent behind was let wait");
    assert_eq!(node.ledger().unwrap().held(), (0, 0));
}

/// Why the cap refused a write, or nothing for one made: any other end of
/// it fails the test.
fn made_or_refused_by_the_cap(ended: Result<Receipt, NodeError>) -> Option<String> {
    match ended {
        Ok(_) => None,
        Err(NodeError::WaitingFull { why, .. }) => Some(why),
        Err(other) => panic!("{other:?}"),
    }
}

fn weighed(batch: Batch) -> (Batch, usize) {
    let bytes = batch.weight().bytes;
    (batch, bytes)
}

#[tokio::test]
async fn deletes_waiting_on_the_store_are_held_within_the_bound() {
    waits_within_the_bound(WITH_THE_RESERVE, None, |_| {
        let deletes: Vec<Mutation> = (0..1_000)
            .map(|n| Mutation::Delete {
                collection: notes(),
                id: id(1_000 + n),
                only_if_version: None,
            })
            .collect();
        weighed(deletes.into())
    })
    .await;
}

/// Counted by the text the schema carries.
#[tokio::test]
async fn schema_changes_waiting_on_the_store_are_held_within_the_bound() {
    waits_within_the_bound(WITH_THE_RESERVE, None, |_| {
        let Mutation::CreateCollection(mut large) = schema(EmbeddingProvider::None) else {
            unreachable!()
        };
        large.name = CollectionName::new("large").unwrap();
        large.embedding.query_prefix = Some("x".repeat(LARGE));
        (vec![Mutation::CreateCollection(large)].into(), LARGE)
    })
    .await;
}

#[tokio::test]
async fn rows_sent_again_unchanged_are_held_within_the_bound() {
    waits_within_the_bound(WAITING_AT_MOST, None, |first| weighed(first.clone())).await;
}

#[tokio::test]
async fn retries_of_an_answered_request_are_held_within_the_bound() {
    let named = Batch {
        request: Some(RequestId::generate()),
        mutations: vec![long_note(1)],
    };
    waits_within_the_bound(WAITING_AT_MOST, Some(named), |first| weighed(first.clone())).await;
}

/// One tenant's writes that wait, each small, are held within its quarter of
/// the bound, and leave room for another tenant's.
#[tokio::test]
async fn one_tenants_many_small_writes_are_held_within_the_bound() {
    const WRITES: usize = 24;
    let quarter = WAITING_AT_MOST / 4;
    let cluster = Cluster::new();
    let node = cluster.node_from(Settings {
        waiting_bytes: Some(WAITING_AT_MOST),
        ..cluster.settings()
    });
    let mut tenants = Vec::new();
    for name in ["busy", "other"] {
        let name = tenant(name);
        node.create_tenant(&name).await.unwrap();
        let opened = node.tenant(&name).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        tenants.push(opened);
    }
    let (busy, other) = (tenants[0].clone(), tenants[1].clone());
    let row: Batch = vec![long_note(1)].into();
    busy.write(row.clone()).await.unwrap();
    let bytes = row.weight().bytes;
    let sent = WRITES * bytes;
    assert!(
        sent > quarter && sent < WAITING_AT_MOST,
        "{sent} bytes sent"
    );

    cluster.store.fault(Some(("log", Fault::Gated)));
    let send = |opened: &Arc<Tenant>, batch: Batch| {
        let opened = opened.clone();
        tokio::spawn(async move { opened.write(batch).await })
    };
    let small = |n| Batch::from(vec![note(n, "hen", Some(vec![0.0, 1.0]))]);
    let at_the_store = send(&busy, small(2));
    tokio::time::timeout(Duration::from_secs(10), async {
        while cluster.store.gated.load(Ordering::SeqCst) < 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the tenant's log put comes to the gate");
    let waiting: Vec<_> = (0..WRITES).map(|_| send(&busy, row.clone())).collect();
    let meanwhile = send(&other, small(3));
    let still_waiting =
        || -> usize { waiting.iter().filter(|write| !write.is_finished()).count() * bytes };
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut held = still_waiting();
    while held > quarter && tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
        held = still_waiting();
    }
    assert!(!at_the_store.is_finished());
    // The other tenant's write reaches the store too, before it is let go.
    tokio::time::timeout(Duration::from_secs(10), async {
        while cluster.store.gated.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the other tenant's log put comes to the gate");

    cluster.store.fault(None);
    cluster.store.gate.add_permits(10_000);
    at_the_store.await.unwrap().unwrap();
    meanwhile.await.unwrap().unwrap();
    let mut made = 0;
    for write in waiting {
        match made_or_refused_by_the_cap(write.await.unwrap()) {
            Some(why) => assert_eq!(
                why,
                "this tenant's waiting writes are at their limit, try again"
            ),
            None => made += 1,
        }
    }
    assert!(
        held <= quarter,
        "{held} bytes of one tenant's writes waited on the store, over the {quarter} allowed"
    );
    assert!(made > 0, "no write sent behind was let wait");
    assert_eq!(node.ledger().unwrap().held(), (0, 0));
}

/// A node with the bound, and an opened tenant of it for each of `names`,
/// each with the schema of notes.
async fn bounded(cluster: &Cluster, names: &[&str]) -> (Node, Vec<Arc<Tenant>>) {
    let node = cluster.node_from(Settings {
        waiting_bytes: Some(WAITING_AT_MOST),
        ..cluster.settings()
    });
    let mut tenants = Vec::new();
    for name in names {
        let name = tenant(name);
        node.create_tenant(&name).await.unwrap();
        let opened = node.tenant(&name).await.unwrap();
        opened
            .write(vec![schema(EmbeddingProvider::None)])
            .await
            .unwrap();
        tenants.push(opened);
    }
    (node, tenants)
}

/// Send a write, and wait until `puts` log puts are held at the store.
async fn held_at_the_store(
    cluster: &Cluster,
    opened: &Arc<Tenant>,
    batch: Batch,
    puts: usize,
) -> tokio::task::JoinHandle<Result<Receipt, NodeError>> {
    let opened = opened.clone();
    let write = tokio::spawn(async move { opened.write(batch).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while cluster.store.gated.load(Ordering::SeqCst) < puts {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the log put comes to the gate");
    write
}

fn small_note(n: u64) -> Batch {
    vec![note(n, "hen", Some(vec![0.0, 1.0]))].into()
}

#[tokio::test]
async fn a_write_over_the_quarter_is_taken_only_alone() {
    let cluster = Cluster::new();
    let (node, tenants) = bounded(&cluster, &["busy", "other"]).await;
    let (busy, other) = (&tenants[0], &tenants[1]);
    let large: Batch = (0..20).map(long_note).collect::<Vec<_>>().into();
    let reckoned = large.reckoned_bytes();
    assert!(reckoned > WAITING_AT_MOST / 4 && reckoned < WAITING_AT_MOST);
    busy.write(large.clone()).await.unwrap();

    cluster.store.fault(Some(("log", Fault::Gated)));
    let at_the_store = held_at_the_store(&cluster, busy, small_note(20), 1).await;
    let began = tokio::time::Instant::now();
    let why = made_or_refused_by_the_cap(busy.write(large).await).expect("refused");
    assert!(began.elapsed() < Duration::from_secs(5), "it was let wait");
    let limit = WAITING_AT_MOST / 4;
    let told = reckoned.div_ceil(1024) * 1024;
    assert!(why.contains(&format!("hold {told} bytes")), "{why}");
    assert!(
        why.contains(&format!("over the {limit} ")) && why.ends_with("send it in smaller batches"),
        "{why}"
    );
    let meanwhile = held_at_the_store(&cluster, other, small_note(21), 2).await;

    cluster.store.fault(None);
    cluster.store.gate.add_permits(10_000);
    at_the_store.await.unwrap().unwrap();
    meanwhile.await.unwrap().unwrap();
    assert_eq!(node.ledger().unwrap().held(), (0, 0));
}

#[tokio::test]
async fn the_count_is_held_while_the_log_put_is_held() {
    let cluster = Cluster::new();
    let (node, tenants) = bounded(&cluster, &["busy"]).await;
    let row: Batch = vec![long_note(1)].into();

    cluster.store.fault(Some(("log", Fault::Gated)));
    let at_the_store = held_at_the_store(&cluster, &tenants[0], row.clone(), 1).await;
    // The commit has let its batches go by now, and not what they held.
    let held = node.ledger().unwrap().held_by(&tenant("busy"));
    assert!(held >= row.reckoned_bytes(), "{held}");

    cluster.store.fault(None);
    cluster.store.gate.add_permits(10_000);
    at_the_store.await.unwrap().unwrap();
    assert_eq!(node.ledger().unwrap().held(), (0, 0));
}

/// Tiny rows hold many times the bytes their rows take, and are charged for
/// what they are reckoned to hold, sent again as much as the first time.
#[tokio::test]
async fn tiny_rows_sent_again_are_charged_what_they_are_reckoned_to_hold() {
    let cluster = Cluster::new();
    let (node, tenants) = bounded(&cluster, &["busy"]).await;
    let tiny: Vec<Mutation> = (0..100)
        .map(|n| note(n, "a", Some(vec![0.0, 1.0])))
        .collect();
    let tiny: Batch = tiny.into();
    let reckoned = tiny.reckoned_bytes();
    assert!(reckoned > 4 * tiny.weight().bytes, "{reckoned}");
    tenants[0].write(tiny.clone()).await.unwrap();

    cluster.store.fault(Some(("log", Fault::Gated)));
    // Rows sent again unchanged make no log put of their own: a new row is
    // held at the store, and they are sent behind it.
    let at_the_store = held_at_the_store(&cluster, &tenants[0], small_note(200), 1).await;
    let held_now = || node.ledger().unwrap().held_by(&tenant("busy"));
    let before = held_now();
    let busy = tenants[0].clone();
    let again = tokio::spawn(async move { busy.write(tiny).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while held_now() == before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the rows sent again take a permit");
    let held = held_now() - before;
    assert!(held >= reckoned, "{held} held of {reckoned} reckoned");

    cluster.store.fault(None);
    cluster.store.gate.add_permits(10_000);
    at_the_store.await.unwrap().unwrap();
    again.await.unwrap().unwrap();
    assert_eq!(node.ledger().unwrap().held(), (0, 0));
}

#[tokio::test]
async fn a_delete_gets_in_on_a_full_node() {
    let cluster = Cluster::new();
    let (node, tenants) = bounded(&cluster, &["a", "b", "c", "d", "e"]).await;
    let ledger = node.ledger().unwrap().clone();
    let delete: Batch = vec![Mutation::Delete {
        collection: notes(),
        id: id(1),
        only_if_version: None,
    }]
    .into();
    // Permits that fill the first count.
    let quarter = WAITING_AT_MOST / 4;
    let full: Vec<_> = ["a", "b", "c", "d"]
        .iter()
        .map(|name| ledger.take(&tenant(name), quarter, true).unwrap())
        .collect();
    tenants[4].write(delete).await.unwrap();
    let why = made_or_refused_by_the_cap(tenants[4].write(small_note(1)).await);
    assert!(why.is_some(), "a row was let into a full node");
    drop(full);
    assert_eq!(ledger.held(), (0, 0));
}

#[tokio::test]
async fn a_delete_whose_raise_does_not_fit_a_nearly_full_node_still_gets_in() {
    let cluster = Cluster::new();
    let (node, tenants) = bounded(&cluster, &["a", "b", "c", "d", "e"]).await;
    let ledger = node.ledger().unwrap().clone();
    let quarter = WAITING_AT_MOST / 4;
    let full: Vec<_> = [
        ("a", quarter),
        ("b", quarter),
        ("c", quarter),
        ("d", quarter - 2048),
    ]
    .map(|(name, bytes)| ledger.take(&tenant(name), bytes, true).unwrap())
    .into();
    // Its body fits what is free, and what it comes to parsed does not.
    let permit = ledger.arrive(&tenant("e"), 1024, true).await.unwrap();
    let deletes: Vec<Mutation> = (0..100)
        .map(|n| Mutation::Delete {
            collection: notes(),
            id: id(n),
            only_if_version: None,
        })
        .collect();
    let deletes: Batch = deletes.into();
    assert!(deletes.reckoned_bytes() > 2048);
    tenants[4]
        .write_holding(deletes, Some(permit))
        .await
        .unwrap();
    drop(full);
    assert_eq!(ledger.held(), (0, 0));
}

/// Waits until nothing is held.
async fn comes_to_nothing(node: &Node) {
    let ledger = node.ledger().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while ledger.held() != (0, 0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{:?} still held", ledger.held()));
}

/// Refused before the queue, refused by the commit, and left by its caller
/// while queued and while committing: each way, the count ends at nothing.
#[tokio::test]
async fn however_a_write_ends_what_it_held_is_given_back() {
    let cluster = Cluster::new();
    let (node, tenants) = bounded(&cluster, &["busy"]).await;
    let busy = &tenants[0];
    let ledger = node.ledger().unwrap();

    let large: Batch = (0..80).map(long_note).collect::<Vec<_>>().into();
    let refused = busy.write(large).await;
    assert!(
        matches!(refused, Err(NodeError::WriteTooLarge { .. })),
        "{refused:?}"
    );
    assert_eq!(ledger.held(), (0, 0));

    let missing: Batch = vec![Mutation::DropCollection(
        CollectionName::new("missing").unwrap(),
    )]
    .into();
    assert!(busy.write(missing).await.is_err());
    assert_eq!(ledger.held(), (0, 0));

    cluster.store.fault(Some(("log", Fault::Gated)));
    let committing = held_at_the_store(&cluster, busy, small_note(1), 1).await;
    let one = ledger.held_by(&tenant("busy"));
    let queued = tokio::spawn({
        let busy = busy.clone();
        async move { busy.write(small_note(2)).await }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while ledger.held_by(&tenant("busy")) == one {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the second write is counted");
    queued.abort();
    committing.abort();
    assert!(queued.await.unwrap_err().is_cancelled());
    assert!(committing.await.unwrap_err().is_cancelled());
    // The commit goes on without its caller, and holds what it did.
    assert!(ledger.held_by(&tenant("busy")) >= one);

    cluster.store.fault(None);
    cluster.store.gate.add_permits(10_000);
    comes_to_nothing(&node).await;
}

#[tokio::test]
async fn a_commit_that_fails_or_panics_gives_back_what_its_write_held() {
    for (name, fault) in [("failed", Fault::Fails), ("panicked", Fault::Panics)] {
        let cluster = Cluster::new();
        let (node, tenants) = bounded(&cluster, &[name]).await;
        cluster.store.fault(Some(("log", fault)));
        assert!(tenants[0].write(small_note(3)).await.is_err(), "{name}");
        comes_to_nothing(&node).await;
    }
}

#[tokio::test]
async fn nested_values_are_charged_by_the_ledger_and_given_back_when_refused() {
    let cluster = Cluster::new();
    let (node, tenants) = bounded(&cluster, &["busy"]).await;
    let nested: Batch = vec![Mutation::Upsert {
        collection: notes(),
        id: id(1),
        properties: json!({ "title": [[{"a": "b"}, {"a": "b"}], [{"a": "b"}]] })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![0.0, 1.0]),
        only_if_version: None,
    }]
    .into();
    let reckoned = nested.reckoned_bytes();

    cluster.store.fault(Some(("log", Fault::Gated)));
    let at_the_store = held_at_the_store(&cluster, &tenants[0], small_note(200), 1).await;
    let held_now = || node.ledger().unwrap().held_by(&tenant("busy"));
    let before = held_now();
    let busy = tenants[0].clone();
    let refused = tokio::spawn(async move { busy.write(nested).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while held_now() == before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the nested row takes a permit");
    let held = held_now() - before;
    assert!(held >= reckoned, "{held} held of {reckoned} reckoned");

    cluster.store.fault(None);
    cluster.store.gate.add_permits(10_000);
    at_the_store.await.unwrap().unwrap();
    assert!(refused.await.unwrap().is_err(), "the writer takes it");
    comes_to_nothing(&node).await;
}

#[tokio::test]
async fn a_write_refused_by_the_rate_limit_gives_back_what_it_held() {
    let cluster = Cluster::new();
    let node = cluster.node_from(Settings {
        waiting_bytes: Some(WAITING_AT_MOST),
        writes_per_second: Some(1.0),
        ..cluster.settings()
    });
    node.create_tenant(&tenant("busy")).await.unwrap();
    let busy = node.tenant(&tenant("busy")).await.unwrap();
    busy.write(vec![schema(EmbeddingProvider::None)])
        .await
        .unwrap();
    let mut refused = 0;
    for n in 0..20 {
        refused += usize::from(busy.write(small_note(n)).await.is_err());
    }
    assert!(refused > 0, "the rate limit refused nothing");
    comes_to_nothing(&node).await;
}

/// A write too large for one, sent to a node another has taken the tenant
/// over from, is answered as any write to such a node is.
#[tokio::test]
async fn an_overtaken_node_answers_a_write_too_large_as_overtaken() {
    let cluster = Cluster::new();
    let limited = || Settings {
        write_bytes: Some(32 * 1024),
        ..cluster.settings()
    };
    let older = cluster.node_from(limited());
    older.create_tenant(&tenant("acme")).await.unwrap();
    let stale = older.tenant(&tenant("acme")).await.unwrap();
    let row = note(0, "fox", Some(vec![1.0, 0.0]));
    stale
        .write(vec![schema(EmbeddingProvider::None), row])
        .await
        .unwrap();
    cluster.clock.advance(LEASE);
    let newer = cluster.node_from(limited());
    let current = newer.tenant(&tenant("acme")).await.unwrap();
    let delete = Mutation::Delete {
        collection: notes(),
        id: id(0),
        only_if_version: None,
    };
    current.write(vec![delete]).await.unwrap();
    assert_eq!(current.read(count), 0);
    assert_eq!(stale.read(count), 1, "the older node has not heard of it");

    let insert = || Mutation::Insert {
        collection: notes(),
        id: id(0),
        properties: json!({ "title": "x".repeat(64 * 1024), "n": 0 })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0, 0.0]),
    };
    let refused = current.write(vec![insert()]).await;
    assert!(
        matches!(refused, Err(NodeError::TooLarge { .. })),
        "size is all that is wrong with it: {refused:?}"
    );

    // What an overtaken writer answers (DW-1261), to be tried again.
    let refused = stale.write(vec![insert()]).await;
    assert!(
        matches!(
            refused,
            Err(NodeError::Storage(StorageError::Coordinator(
                CoordinatorError::Fenced { .. }
            )))
        ),
        "{refused:?}"
    );

    // Overtaken, its writer was closed: asked for again, the tenant is not
    // served from it.
    let again = older.tenant(&tenant("acme")).await.map(drop);
    assert!(
        matches!(again, Err(NodeError::Elsewhere { .. })),
        "{again:?}"
    );
}

/// So is a write that would make a collection whose model this node cannot
/// run.
#[tokio::test]
async fn an_overtaken_node_answers_a_model_it_cannot_run_as_overtaken() {
    let cluster = Cluster::new();
    let older = cluster.node();
    older.create_tenant(&tenant("acme")).await.unwrap();
    let stale = older.tenant(&tenant("acme")).await.unwrap();
    cluster.clock.advance(LEASE);
    // A collection this build cannot run the model of, as a node of another
    // build would make it: written straight to the store.
    let unrunnable = || schema(EmbeddingProvider::Local);
    let other_build = NodeId::generate("node");
    let key = key("acme");
    let acquired = cluster.coordinator.acquire(&key, &other_build, LEASE);
    let Acquired::Lease { lease, committed } = acquired.await.unwrap() else {
        panic!("the older node's lease has run out");
    };
    let coordinator: Arc<dyn Coordinator> = cluster.coordinator.clone();
    let writer = Writer::open(cluster.store.clone(), coordinator, lease, &committed)
        .await
        .unwrap();
    writer.commit(vec![unrunnable()]).await.unwrap();
    cluster.clock.advance(LEASE);
    let newer = cluster.node();
    let current = newer.tenant(&tenant("acme")).await.unwrap();
    let again = current.write(vec![unrunnable()]).await.unwrap();
    assert_eq!(
        again.outcomes,
        [Outcome::Unchanged],
        "it is there exactly so"
    );
    assert!(
        stale.read(|state| state.collection(&notes()).is_none()),
        "the older node has not heard of it"
    );

    // What an overtaken writer answers (DW-1261), to be tried again.
    let refused = stale.write(vec![unrunnable()]).await;
    assert!(
        matches!(
            refused,
            Err(NodeError::Storage(StorageError::Coordinator(
                CoordinatorError::Fenced { .. }
            )))
        ),
        "{refused:?}"
    );

    // Overtaken, its writer was closed: asked for again, the tenant is not
    // served from it.
    let again = older.tenant(&tenant("acme")).await.map(drop);
    assert!(
        matches!(again, Err(NodeError::Elsewhere { .. })),
        "{again:?}"
    );
}

/// A node limited to writes of 32 KiB, that reaches the cluster's coordinator
/// through `coordinator`.
fn node_limited_through(cluster: &Cluster, coordinator: Arc<dyn Coordinator>) -> Node {
    Node::new(
        coordinator,
        cluster.store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            write_bytes: Some(32 * 1024),
            ..cluster.settings()
        },
    )
}

/// A row over what one write may come to on [`node_limited_through`].
fn too_large_a_row() -> Mutation {
    Mutation::Insert {
        collection: notes(),
        id: id(0),
        properties: json!({ "title": "x".repeat(64 * 1024), "n": 0 })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0, 0.0]),
    }
}

/// A writer still current refuses for good as before, having asked
/// the coordinator once for each refusal.
#[tokio::test]
async fn a_current_writer_refuses_for_good_once_it_has_asked_who_is_current() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_limited_through(&cluster, coordinator.clone());
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();

    let before = coordinator.askings.load(Ordering::SeqCst);
    let refused = acme.write(vec![schema(EmbeddingProvider::Local)]).await;
    assert!(
        matches!(refused, Err(NodeError::NoSuchModel(_))),
        "{refused:?}"
    );
    assert_eq!(coordinator.askings.load(Ordering::SeqCst), before + 1);

    let made = vec![schema(EmbeddingProvider::None)];
    acme.write(made).await.unwrap();
    let before = coordinator.askings.load(Ordering::SeqCst);
    let refused = acme.write(vec![too_large_a_row()]).await;
    assert!(
        matches!(refused, Err(NodeError::TooLarge { .. })),
        "{refused:?}"
    );
    assert_eq!(coordinator.askings.load(Ordering::SeqCst), before + 1);
}

/// With no answer to whether it is current, a writer gives an error
/// to be tried again and not the refusal for good, and stays open.
#[tokio::test]
async fn a_writer_told_nothing_does_not_refuse_for_good_and_stays_open() {
    let cluster = Cluster::new();
    let coordinator = Arc::new(Unrenewing::new(cluster.coordinator.clone()));
    let node = node_limited_through(&cluster, coordinator.clone());
    node.create_tenant(&tenant("acme")).await.unwrap();
    let acme = node.tenant(&tenant("acme")).await.unwrap();
    let made = vec![schema(EmbeddingProvider::None)];
    acme.write(made).await.unwrap();

    // Waited for on the clock, not for real.
    tokio::time::pause();
    coordinator.unread.store(true, Ordering::SeqCst);
    let unanswered = acme.write(vec![too_large_a_row()]).await;
    assert!(
        matches!(
            unanswered,
            Err(NodeError::Storage(StorageError::Coordinator(
                CoordinatorError::Backend(_)
            )))
        ),
        "{unanswered:?}"
    );
    assert!(!acme.writer().is_closed());

    coordinator.unread.store(false, Ordering::SeqCst);
    let refused = acme.write(vec![too_large_a_row()]).await;
    assert!(
        matches!(refused, Err(NodeError::TooLarge { .. })),
        "{refused:?}"
    );
}

/// So is a write whose vectors, still to be made, come to more than one
/// write may hold.
#[tokio::test]
async fn an_overtaken_node_answers_vectors_too_large_as_overtaken() {
    let cluster = Cluster::new();
    let settings = || Settings {
        waiting_bytes: Some(24 * 1024),
        ..cluster.settings()
    };
    // Nothing is asked of the model: each write is refused before.
    let Mutation::CreateCollection(mut wide) = schema(served_by("http://127.0.0.1:1", "wide"))
    else {
        unreachable!("a schema makes a collection");
    };
    wide.embedding.dimensions = 4096;
    let older = cluster.node_from(settings());
    older.create_tenant(&tenant("acme")).await.unwrap();
    let stale = older.tenant(&tenant("acme")).await.unwrap();
    let made = vec![Mutation::CreateCollection(wide)];
    stale.write(made).await.unwrap();

    let refused = stale.write(vec![note(0, "fox", None)]).await;
    assert!(
        matches!(refused, Err(NodeError::WriteTooLarge { .. })),
        "its vector is more than a write may hold: {refused:?}"
    );

    cluster.clock.advance(LEASE);
    let newer = cluster.node_from(settings());
    newer.tenant(&tenant("acme")).await.unwrap();
    let refused = stale.write(vec![note(0, "fox", None)]).await;
    assert!(
        matches!(
            refused,
            Err(NodeError::Storage(StorageError::Coordinator(
                CoordinatorError::Fenced { .. }
            )))
        ),
        "{refused:?}"
    );
}
