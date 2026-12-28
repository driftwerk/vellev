//! DW-1244: can a backup clean-up delete a file another node's backup has
//! just reused?
//!
//! A file comes back into use when a tenant is restored to a point in its
//! window: the restored state names the old segments by the keys they had.
//! A clean-up that judged one unlisted before that may still be deleting it
//! as the next backup, finding the copy there, reuses it.
//!
//! The claims, their renewal and every `held` check are the node's own. Only
//! the backup store is a wrapper, which holds a listing or a delete where a
//! test says; nothing sleeps. All on made-up data in stores in memory, which
//! each test makes and only that test deletes from.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, TimeZone, Utc};
use object_store::memory::InMemory;
use tokio::sync::{Notify, Semaphore};
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Node, Settings};
use vellev_storage::backups::Backup;
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Clock, Coordinator, LogPosition, MemoryCoordinator, Point};
use vellev_storage::{Mutation, StorageError};

/// Longer than a backup claim is held for.
const PAST_A_CLAIM: Duration = Duration::from_secs(30 * 60);

/// The coordinator's clock: the runtime's time, and what a test moves it on.
#[derive(Debug)]
struct Wall {
    start: DateTime<Utc>,
    origin: tokio::time::Instant,
    jumped: Mutex<Duration>,
}

impl Wall {
    fn new() -> Self {
        Self {
            start: Utc.with_ymd_and_hms(2026, 10, 5, 9, 0, 0).unwrap(),
            origin: tokio::time::Instant::now(),
            jumped: Mutex::new(Duration::ZERO),
        }
    }

    /// Move on with the node's own clocks where they were, as for a virtual
    /// machine its hypervisor paused: only the coordinator can tell it that
    /// its claim has gone.
    fn jump(&self, by: Duration) {
        *self.jumped.lock().unwrap() += by;
    }
}

impl Clock for Wall {
    fn now(&self) -> DateTime<Utc> {
        let elapsed = self.origin.elapsed() + *self.jumped.lock().unwrap();
        self.start + chrono::Duration::from_std(elapsed).unwrap()
    }
}

/// What becomes of a delete of a backed up file.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
enum Deletes {
    /// Done at once.
    #[default]
    Done,
    /// Sent, and neither done nor answered until the test says.
    Held,
    /// Sent and given up on, to be done when the test says.
    TimeOut,
}

/// The backup store.
#[derive(Debug)]
struct Store {
    inner: ObjectBlobs,
    deletes: Mutex<Deletes>,
    /// Every backed up file a delete was held or given up on.
    sent: Mutex<BTreeSet<String>>,
    /// Those of them not yet done.
    unlanded: Mutex<BTreeSet<String>>,
    /// A delete is held.
    held: Notify,
    answers: Semaphore,
    /// How many listings of the records to answer up to and with the one
    /// that is held.
    listings: Mutex<Option<usize>>,
    /// A listing is held.
    listed: Notify,
    resume: Semaphore,
    /// Do the unlanded deletes just after the next complete record is
    /// written, so before its backup looks at its files again.
    land_on_record: AtomicBool,
}

impl Store {
    fn new() -> Self {
        Self {
            inner: memory(),
            deletes: Mutex::default(),
            sent: Mutex::default(),
            unlanded: Mutex::default(),
            held: Notify::new(),
            answers: Semaphore::new(0),
            listings: Mutex::default(),
            listed: Notify::new(),
            resume: Semaphore::new(0),
            land_on_record: AtomicBool::new(false),
        }
    }

    fn deleting(&self, deletes: Deletes) {
        *self.deletes.lock().unwrap() = deletes;
    }

    /// Do every delete sent and not yet done.
    async fn land(&self) {
        let unlanded = std::mem::take(&mut *self.unlanded.lock().unwrap());
        for key in unlanded {
            self.inner.delete(&key).await.unwrap();
        }
    }

    /// Whether this listing of the records is the one to hold.
    fn holds_this_listing(&self) -> bool {
        let mut listings = self.listings.lock().unwrap();
        match listings.take() {
            Some(1) => true,
            left => {
                *listings = left.map(|left| left - 1);
                false
            }
        }
    }
}

#[async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await?;
        if key.ends_with(".backup.json") && self.land_on_record.swap(false, Ordering::SeqCst) {
            self.land().await;
        }
        Ok(())
    }

    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }

    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        let listed = self.inner.list(prefix).await?;
        if prefix.contains("/records/") && self.holds_this_listing() {
            self.listed.notify_one();
            let _resumed = self.resume.acquire().await.unwrap();
        }
        Ok(listed)
    }

    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        let deletes = *self.deletes.lock().unwrap();
        if deletes == Deletes::Done || !key.contains("/data/") {
            return self.inner.delete(key).await;
        }
        self.sent.lock().unwrap().insert(key.to_string());
        self.unlanded.lock().unwrap().insert(key.to_string());
        if deletes == Deletes::Held {
            self.held.notify_one();
            let _answered = self.answers.acquire().await.unwrap();
        } else {
            // Once the others of its batch are sent too.
            tokio::task::yield_now().await;
        }
        Err(StorageError::Blob {
            key: key.to_string(),
            source: "no answer in time".into(),
        })
    }
}

fn memory() -> ObjectBlobs {
    ObjectBlobs::new(Arc::new(InMemory::new()))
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
        properties: vec![Property::new("title", DataType::Text).searchable()],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "stand-in".into(),
            dimensions: 2,
            query_prefix: None,
            document_prefix: None,
            properties: vec![],
        },
        distance: Distance::Cosine,
        bm25: Bm25::default(),
        access_rule: None,
        backup: true,
    }))
}

fn note(n: u128) -> Mutation {
    Mutation::Upsert {
        collection: notes(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        properties: serde_json::json!({ "title": format!("note {n}") })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0, n as f32]),
        only_if_version: None,
    }
}

/// Where the file `backup` lists as `file` is kept.
fn kept_at(backup: &Backup, file: &str) -> String {
    let Backup {
        tenant,
        lineage,
        cluster,
        ..
    } = backup;
    format!("_backups/{tenant}/data/{lineage}/{cluster}/{file}")
}

fn node_on(
    coordinator: Arc<dyn Coordinator>,
    primary: Arc<dyn Blobs>,
    backups: Arc<Store>,
    backups_kept: Duration,
) -> Node {
    Node::new(
        coordinator,
        primary,
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            warm: None,
            backups: Some(backups),
            backups_kept,
            backups_scheduled: false,
            flush_rows: 1_000_000,
            tenant_idle: Duration::from_secs(60 * 60),
            grace: Duration::ZERO,
            purge_after: Duration::ZERO,
            ..Settings::new(NodeId::generate("node"))
        },
    )
}

/// One tenant, backed up once by the node that writes it, then restored to
/// before the segment that backup was the first to list.
struct Case {
    wall: Arc<Wall>,
    store: Arc<Store>,
    writer: Node,
    /// Forgets every backup but the newest as it backs up.
    pruning: Node,
    /// The other node, which keeps what it finds.
    other: Node,
    /// Where the tenant stood before that segment, and with it.
    before: LogPosition,
    with: LogPosition,
    first: Backup,
}

impl Case {
    async fn new() -> Self {
        let wall = Arc::new(Wall::new());
        let coordinator = Arc::new(MemoryCoordinator::new(wall.clone()));
        let primary = Arc::new(memory());
        let store = Arc::new(Store::new());
        let node = |kept| node_on(coordinator.clone(), primary.clone(), store.clone(), kept);
        let hour = Duration::from_secs(60 * 60);
        let (writer, pruning, other) = (node(hour), node(Duration::ZERO), node(hour));

        writer.create_tenant(&acme()).await.unwrap();
        assert!(writer
            .set_restore_window(&acme(), Some(hour))
            .await
            .unwrap());
        let tenant = writer.tenant(&acme()).await.unwrap();
        tenant.write(vec![schema(), note(1)]).await.unwrap();
        tenant.flush().await.unwrap();
        let before = tenant.write(vec![note(2)]).await.unwrap().position;
        tenant.write(vec![note(3)]).await.unwrap();
        tenant.flush().await.unwrap();
        let with = tenant.write(vec![note(4)]).await.unwrap().position;
        let first = writer.back_up(&acme()).await.unwrap();
        let case = Self {
            wall,
            store,
            writer,
            pruning,
            other,
            before,
            with,
            first,
        };
        case.restore(case.before).await;
        case
    }

    async fn restore(&self, to: LogPosition) {
        self.writer
            .restore(&acme(), Point::Position(to), RequestId::generate())
            .await
            .unwrap();
    }

    /// The files of the first backup that `second` does not list, which a
    /// clean-up after it may delete, and `third` does.
    fn reused(&self, second: &Backup, third: &Backup) -> Vec<String> {
        let now: BTreeSet<&String> = second.files().collect();
        let later: BTreeSet<&String> = third.files().collect();
        let reused: Vec<String> = self
            .first
            .files()
            .filter(|file| !now.contains(file) && later.contains(file))
            .map(|file| kept_at(third, file))
            .collect();
        assert!(!reused.is_empty(), "the new backup reuses a doomed file");
        reused
    }

    /// What is wrong with any backup kept: a file it lists that is not
    /// there, or that it does not restore.
    async fn faults(&self) -> Vec<String> {
        let mut faults = Vec::new();
        for backup in self.writer.backups(&acme()).await.unwrap() {
            for file in backup.files() {
                let key = kept_at(&backup, file);
                if let Err(error) = self.store.inner.get(&key).await {
                    faults.push(format!("backup {} lacks {key}: {error}", backup.id));
                }
            }
            // Into a cluster that has nothing but the backup store.
            let elsewhere = node_on(
                Arc::new(MemoryCoordinator::default()),
                Arc::new(memory()),
                self.store.clone(),
                Duration::from_secs(60 * 60),
            );
            let adopted = elsewhere
                .adopt_backup(&acme(), backup.id, true, RequestId::generate())
                .await;
            if let Err(error) = adopted {
                faults.push(format!("backup {} does not restore: {error}", backup.id));
            }
        }
        faults
    }
}

/// Test A, with the claim gone before any delete is sent: the renewal asked
/// before each batch is what has to catch it.
///
/// Ported to 3fdd13b6, whose prune lists the records once: that listing is
/// held, the last before anything is deleted. The name is as on main.
#[tokio::test]
async fn a_claim_that_changes_hands_after_the_second_listing_loses_no_file() {
    let case = Case::new().await;
    *case.store.listings.lock().unwrap() = Some(1);
    let node = case.pruning.clone();
    let mut pruning = tokio::spawn(async move { node.back_up(&acme()).await });
    tokio::select! {
        () = case.store.listed.notified() => {}
        ended = &mut pruning => panic!("it never listed the records: {ended:?}"),
    }

    case.restore(case.with).await;
    case.wall.jump(PAST_A_CLAIM);
    let third = case.other.back_up(&acme()).await.unwrap();
    case.store.resume.add_permits(1);
    let second = pruning.await.unwrap().unwrap();

    case.reused(&second, &third);
    let kept = case.writer.backups(&acme()).await.unwrap();
    assert!(
        kept.iter().any(|backup| backup.id == case.first.id),
        "nothing was pruned without the claim"
    );
    assert_eq!(case.faults().await, Vec::<String>::new());
}

/// Test A, with a delete already sent as the claim changes hands, as a node
/// paused between asking for the claim and the store doing what it sent.
#[tokio::test]
async fn a_delete_in_flight_as_the_claim_changes_hands_loses_no_file() {
    let case = Case::new().await;
    case.store.deleting(Deletes::Held);
    let node = case.pruning.clone();
    let mut pruning = tokio::spawn(async move { node.back_up(&acme()).await });
    tokio::select! {
        () = case.store.held.notified() => {}
        ended = &mut pruning => panic!("it never deleted a file: {ended:?}"),
    }
    case.store.deleting(Deletes::Done);

    case.restore(case.with).await;
    case.wall.jump(PAST_A_CLAIM);
    let third = case.other.back_up(&acme()).await.unwrap();
    case.store.land().await;
    case.store.answers.add_permits(1_000);
    let second = pruning.await.unwrap().unwrap();

    let sent = case.store.sent.lock().unwrap().clone();
    let reused = case.reused(&second, &third);
    assert!(reused.iter().all(|file| sent.contains(file)), "{sent:?}");
    assert_eq!(case.faults().await, Vec::<String>::new());
}

/// A delete given up on, the claim let go, the delete done later: before the
/// next backup looks at its files again, or after.
async fn timed_out(lands_before_the_look: bool) {
    let case = Case::new().await;
    case.store.deleting(Deletes::TimeOut);
    let second = case.pruning.back_up(&acme()).await.unwrap();
    case.store.deleting(Deletes::Done);

    case.restore(case.with).await;
    case.store
        .land_on_record
        .store(lands_before_the_look, Ordering::SeqCst);
    // No clock is moved: the other node takes the claim as it was let go.
    let third = case.other.back_up(&acme()).await.unwrap();
    case.store.land().await;

    let sent = case.store.sent.lock().unwrap().clone();
    let reused = case.reused(&second, &third);
    assert!(reused.iter().all(|file| sent.contains(file)), "{sent:?}");
    assert_eq!(case.faults().await, Vec::<String>::new());
}

/// Test B, landing in time for the new backup to put the file back.
#[tokio::test]
async fn a_timed_out_delete_that_lands_before_the_new_backup_looks_again_loses_no_file() {
    timed_out(true).await;
}

/// Test B.
#[tokio::test]
async fn a_timed_out_delete_that_lands_after_the_new_backup_looked_again_loses_no_file() {
    timed_out(false).await;
}
