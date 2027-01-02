//! DW-997: a node notices that the coordinator's database was restored to
//! an earlier time, by the marks it puts in the primary store. The timed
//! round is never started here: rounds are run by hand, so that each gate is
//! proved apart from the timer.

#[path = "../../vellev-storage/tests/counting/mod.rs"]
mod counting;
mod database;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use counting::Counting;
use database::{run as run_on, Database, Slot};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use sqlx::postgres::PgConnectOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Partition, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{
    End, Freshness, Marked, Node, NodeError, Restarted, Settings, ShippedPoint, ShippedRestored,
    Step, Tenant, LOOKED_OVER_EVERY,
};
use vellev_storage::blobs::{Blobs, Created, Listed, ObjectBlobs};
use vellev_storage::breaks::{self, Break};
use vellev_storage::coordinator::{
    Coordinator, CoordinatorError, LogPosition, ManualClock, MemoryCoordinator, PartitionKey,
    PostgresCoordinator, Versions,
};
use vellev_storage::shipper::{Parting, Shipper};
use vellev_storage::{Mutation, State, StorageError};

/// What a store is to do at its next request of a kind.
#[derive(Debug, Default)]
struct Fault {
    fail: AtomicBool,
    hold: AtomicBool,
    reached: Permits,
    released: Permits,
}

#[derive(Debug)]
struct Permits(Semaphore);

impl Default for Permits {
    fn default() -> Self {
        Self(Semaphore::new(0))
    }
}

impl Fault {
    /// Hold the next request once it is answered, or before it is made.
    fn hold_next(&self) {
        self.hold.store(true, Ordering::SeqCst);
    }

    async fn wait_reached(&self) {
        self.reached.0.acquire().await.unwrap().forget();
    }

    fn release(&self) {
        self.released.0.add_permits(1);
    }

    async fn met(&self, key: &str) -> vellev_storage::Result<()> {
        if self.hold.swap(false, Ordering::SeqCst) {
            self.reached.0.add_permits(1);
            self.released.0.acquire().await.unwrap().forget();
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(vellev_storage::StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        Ok(())
    }
}

/// A store whose requests under the marks' prefix fail or wait as told.
#[derive(Debug)]
struct Store {
    inner: ObjectBlobs,
    /// Before a listing is made.
    list_late: Fault,
    list: Fault,
    put: Fault,
    delete: Fault,
}

impl Store {
    fn new() -> Arc<Self> {
        Self::over(ObjectBlobs::new(Arc::new(InMemory::new())))
    }

    fn over(inner: ObjectBlobs) -> Arc<Self> {
        Arc::new(Self {
            inner,
            list_late: Fault::default(),
            list: Fault::default(),
            put: Fault::default(),
            delete: Fault::default(),
        })
    }

    /// The names of the marks there, least first.
    async fn marks(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .inner
            .list("_database-mark/")
            .await
            .unwrap()
            .into_iter()
            .map(|file| file.key)
            .collect();
        names.sort();
        names
    }

    async fn greatest(&self) -> u64 {
        let names = self.marks().await;
        names
            .last()
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }
}

fn marked(key: &str) -> bool {
    key.starts_with("_database-mark/")
}

#[async_trait::async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if marked(key) {
            self.put.met(key).await?;
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        if marked(prefix) {
            self.list_late.met(prefix).await?;
        }
        let listed = self.inner.list(prefix).await?;
        // Held after it is answered, so that what lands meanwhile is not in it.
        if marked(prefix) {
            self.list.met(prefix).await?;
        }
        Ok(listed)
    }
    /// What a node asks for its marks: as [`Self::list`], of the store's own.
    async fn list_within(
        &self,
        prefix: &str,
        each: Duration,
    ) -> vellev_storage::Result<Vec<Listed>> {
        if marked(prefix) {
            self.list_late.met(prefix).await?;
        }
        let listed = self.inner.list_within(prefix, each).await?;
        if marked(prefix) {
            self.list.met(prefix).await?;
        }
        Ok(listed)
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        if marked(key) {
            self.delete.met(key).await?;
        }
        self.inner.delete(key).await
    }
    /// Passed on: a restore from what was shipped puts large files so.
    async fn put_parts(
        &self,
        key: &str,
        parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
}

fn node_over(
    coordinator: Arc<dyn Coordinator>,
    store: Arc<Store>,
    set: impl FnOnce(&mut Settings),
) -> Node {
    let mut settings = Settings {
        warm: None,
        marks: Some(store.clone()),
        lease: Duration::from_secs(60),
        purge_after: Duration::ZERO,
        grace: Duration::ZERO,
        ..Settings::new(NodeId::generate("node"))
    };
    set(&mut settings);
    Node::new(
        coordinator,
        store,
        Arc::new(Embedders::new(EmbedSettings::default())),
        settings,
    )
}

/// Two nodes of one cluster, each with a sound round behind it.
async fn two() -> (Arc<MemoryCoordinator>, Arc<Store>, Node, Node) {
    let (coordinator, store) = (Arc::new(MemoryCoordinator::default()), Store::new());
    let a = node_over(coordinator.clone(), store.clone(), |_| {});
    let b = node_over(coordinator.clone(), store.clone(), |_| {});
    sound(&[&a, &b]).await;
    (coordinator, store, a, b)
}

async fn sound(nodes: &[&Node]) {
    for node in nodes {
        assert_eq!(node.mark_round().await, Marked::Sound);
        assert_eq!(node.ending(), None);
    }
}

/// Put a mark no round of this database made, as a history since lost did.
async fn plant(coordinator: &dyn Coordinator, store: &Store, mark: u64) {
    let cluster = coordinator.cluster().await.unwrap();
    store
        .inner
        .put(
            &format!("_database-mark/{cluster}/{mark:020}"),
            Bytes::new(),
        )
        .await
        .unwrap();
}

fn id(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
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
        properties: serde_json::json!({ "title": "a note" })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0, 0.0]),
        only_if_version: None,
    }
}

async fn made(node: &Node, name: &str) -> Arc<Tenant> {
    node.create_tenant(&id(name)).await.unwrap();
    let tenant = node.tenant(&id(name)).await.unwrap();
    tenant.write(vec![schema(), note(1)]).await.unwrap();
    tenant
}

fn count(state: &State) -> usize {
    state.count(&notes())
}

#[tokio::test]
async fn handovers_takeovers_and_failed_puts_raise_no_alarm() {
    let (_, store, a, b) = two().await;
    let tenant = made(&a, "acme").await;
    sound(&[&a, &b]).await;
    // A put that fails after the statement leaves the database ahead.
    store.put.fail.store(true, Ordering::SeqCst);
    assert!(matches!(a.mark_round().await, Marked::Unread(_)));
    store.put.fail.store(false, Ordering::SeqCst);
    sound(&[&b, &a]).await;
    tenant.write(vec![note(2)]).await.unwrap();
    drop(tenant);
    a.shutdown().await;
    sound(&[&b]).await;
    assert_eq!(b.tenant(&id("acme")).await.unwrap().read(count), 2);
    sound(&[&b]).await;
}

/// Each with another node's whole round between its listing and its
/// statement: read the other way about, this would look like a restore.
#[tokio::test]
async fn a_round_and_a_check_with_a_round_between_their_steps_pass() {
    let (_, store, a, b) = two().await;
    let a = Arc::new(a);
    store.list_late.hold_next();
    let round = tokio::spawn({
        let a = a.clone();
        async move { a.mark_round().await }
    });
    store.list_late.wait_reached().await;
    sound(&[&b]).await;
    store.list_late.release();
    assert_eq!(round.await.unwrap(), Marked::Sound);

    b.create_tenant(&id("acme")).await.unwrap();
    store.list_late.hold_next();
    let opening = tokio::spawn({
        let a = a.clone();
        async move { a.tenant(&id("acme")).await.map(drop) }
    });
    store.list_late.wait_reached().await;
    sound(&[&b]).await;
    store.list_late.release();
    opening.await.unwrap().unwrap();
    assert_eq!(a.ending(), None);
}

#[tokio::test]
async fn a_put_that_lands_after_later_rounds_lowers_nothing() {
    let (_, store, a, b) = two().await;
    let a = Arc::new(a);
    store.put.hold_next();
    let late = tokio::spawn({
        let a = a.clone();
        async move { a.mark_round().await }
    });
    store.put.wait_reached().await;
    for _ in 0..12 {
        sound(&[&b]).await;
    }
    let greatest = store.greatest().await;
    store.put.release();
    assert_eq!(late.await.unwrap(), Marked::Sound);
    assert_eq!(store.greatest().await, greatest);
    sound(&[&a, &b]).await;
}

#[tokio::test]
async fn rounds_leave_the_greatest_marks_and_ignore_other_names() {
    let directory = tempfile::tempdir().unwrap();
    let local = object_store::local::LocalFileSystem::new_with_prefix(directory.path()).unwrap();
    let store = Store::over(ObjectBlobs::on_disk(
        Arc::new(local),
        directory.path().to_path_buf(),
    ));
    let coordinator = Arc::new(MemoryCoordinator::default());
    let node = node_over(coordinator.clone(), store.clone(), |_| {});
    let cluster = coordinator.cluster().await.unwrap();
    let junk = format!("_database-mark/{cluster}/junk");
    store.inner.put(&junk, Bytes::new()).await.unwrap();
    for _ in 0..30 {
        sound(&[&node]).await;
    }
    let names = store.marks().await;
    assert!(names.contains(&junk));
    // The 8 kept of those listed, the one just put, and the junk.
    assert_eq!(names.len(), 10, "{names:?}");
    assert_eq!(store.greatest_named().await, 30);
}

impl Store {
    /// The greatest mark named, past names that are none.
    async fn greatest_named(&self) -> u64 {
        let names = self.marks().await;
        names
            .iter()
            .filter_map(|name| name.rsplit('/').next()?.parse().ok())
            .max()
            .unwrap()
    }
}

fn took(step: Step) -> bool {
    matches!(step, Step::Took(_))
}

fn failed(step: Step) -> bool {
    matches!(step, Step::Failed(_))
}

#[tokio::test]
async fn a_round_says_which_steps_were_made_failed_or_were_not_reached() {
    let (coordinator, store, a, _) = two().await;
    let (found, steps) = a.mark_round_timed().await;
    assert_eq!(found, Marked::Sound);
    let made = [steps.turn, steps.list, steps.raise, steps.put];
    assert!(made.into_iter().all(took), "{steps:?}");
    // Not behind, and with few marks there.
    assert_eq!([steps.behind, steps.deletes], [Step::NotNeeded; 2]);

    store.list.fail.store(true, Ordering::SeqCst);
    let (_, steps) = a.mark_round_timed().await;
    assert!(failed(steps.list), "{steps:?}");
    let after = [steps.raise, steps.behind, steps.put, steps.deletes];
    assert_eq!(after, [Step::NotReached; 4]);
    store.list.fail.store(false, Ordering::SeqCst);

    store.put.fail.store(true, Ordering::SeqCst);
    let (_, steps) = a.mark_round_timed().await;
    assert!(took(steps.raise) && failed(steps.put), "{steps:?}");
    assert_eq!(steps.deletes, Step::NotReached);
    store.put.fail.store(false, Ordering::SeqCst);

    for _ in 0..10 {
        sound(&[&a]).await;
    }
    let (_, steps) = a.mark_round_timed().await;
    assert!(took(steps.deletes), "{steps:?}");
    store.delete.fail.store(true, Ordering::SeqCst);
    let (found, steps) = a.mark_round_timed().await;
    assert_eq!(found, Marked::Sound, "a delete that fails only warns");
    assert!(failed(steps.deletes), "{steps:?}");

    plant(coordinator.as_ref(), &store, 1 << 40).await;
    let (found, steps) = a.mark_round_timed().await;
    assert_eq!(found, Marked::Behind);
    assert!(took(steps.raise) && took(steps.behind), "{steps:?}");
    assert_eq!([steps.put, steps.deletes], [Step::NotReached; 2]);
}

#[tokio::test]
async fn a_node_that_keeps_no_marks_needs_no_step_of_a_round() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let node = node_over(coordinator, Store::new(), |settings| settings.marks = None);
    let (found, steps) = node.mark_round_timed().await;
    assert_eq!(found, Marked::Sound);
    let all = [
        steps.turn,
        steps.list,
        steps.raise,
        steps.behind,
        steps.put,
        steps.deletes,
    ];
    assert_eq!(all, [Step::NotNeeded; 6]);
}

/// A put is held for longer than all before it took, so that its time is in
/// the step it belongs to and in no other, however slow the machine.
#[tokio::test]
async fn a_put_that_is_slow_is_in_the_time_of_its_own_step() {
    let (_, store, a, _) = two().await;
    store.put.hold_next();
    let began = Instant::now();
    let round = tokio::spawn(async move { a.mark_round_timed().await });
    store.put.wait_reached().await;
    let (before, held) = (began.elapsed(), Instant::now());
    tokio::time::sleep(before + Duration::from_millis(200)).await;
    let held = held.elapsed();
    store.put.release();

    let (found, steps) = round.await.unwrap();
    assert_eq!(found, Marked::Sound);
    let (Step::Took(list), Step::Took(raise), Step::Took(put)) =
        (steps.list, steps.raise, steps.put)
    else {
        panic!("{steps:?}");
    };
    assert!(put >= held, "held for {held:?}: {steps:?}");
    assert!(list + raise <= before, "reached in {before:?}: {steps:?}");
}

#[tokio::test]
async fn a_round_that_waits_for_another_says_how_long() {
    let (_, store, a, _) = two().await;
    let a = Arc::new(a);
    store.put.hold_next();
    let first = tokio::spawn({
        let a = a.clone();
        async move { a.mark_round().await }
    });
    store.put.wait_reached().await;
    let mut second = Box::pin(a.mark_round_timed());
    // It has begun to wait once it was polled.
    assert!(futures::poll!(&mut second).is_pending());
    let waiting = Instant::now();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let waited = waiting.elapsed();
    store.put.release();

    assert_eq!(first.await.unwrap(), Marked::Sound);
    let (found, steps) = second.await;
    assert_eq!(found, Marked::Sound);
    let Step::Took(turn) = steps.turn else {
        panic!("{steps:?}");
    };
    assert!(turn >= waited, "waited {waited:?}: {steps:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_raise_the_database_does_not_make_has_failed() {
    let Some(database) = Database::new().await else {
        return;
    };
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, Store::new(), |_| {});
    sound(&[&node]).await;
    pool.close().await;
    let (found, steps) = node.mark_round_timed().await;
    assert!(matches!(found, Marked::Unread(_)), "{found:?}");
    assert!(took(steps.list) && failed(steps.raise), "{steps:?}");
    let after = [steps.behind, steps.put, steps.deletes];
    assert_eq!(after, [Step::NotReached; 3]);
}

#[tokio::test]
async fn a_store_that_cannot_be_listed_refuses_to_open_and_delete_and_keeps_serving() {
    let (coordinator, store, a, _) = two().await;
    let tenant = made(&a, "acme").await;
    a.create_tenant(&id("other")).await.unwrap();
    made(&a, "gone").await;
    a.drop_tenant(&id("gone")).await.unwrap();
    store.list.fail.store(true, Ordering::SeqCst);

    let refused = a.tenant(&id("other")).await;
    assert!(
        matches!(refused, Err(NodeError::DatabaseUnchecked(_))),
        "{refused:?}"
    );
    let before = store.inner.list("gone/").await.unwrap().len();
    assert!(before > 0);
    a.purge_due().await.unwrap();
    assert_eq!(store.inner.list("gone/").await.unwrap().len(), before);
    assert!(matches!(a.mark_round().await, Marked::Unread(_)));
    assert_eq!(a.ending(), None);
    tenant.write(vec![note(2)]).await.unwrap();

    store.list.fail.store(false, Ordering::SeqCst);
    a.tenant(&id("other")).await.unwrap();
    a.purge_due().await.unwrap();
    assert!(store.inner.list("gone/").await.unwrap().is_empty());
    drop(coordinator);
}

#[tokio::test]
async fn a_node_that_finds_its_database_behind_opens_and_deletes_nothing_and_ends() {
    for by_round in [false, true] {
        let (coordinator, store, a, _) = two().await;
        a.create_tenant(&id("other")).await.unwrap();
        made(&a, "gone").await;
        a.drop_tenant(&id("gone")).await.unwrap();
        let before = store.inner.list("gone/").await.unwrap().len();
        plant(coordinator.as_ref(), &store, 1 << 40).await;

        if by_round {
            assert_eq!(a.mark_round().await, Marked::Behind);
        } else {
            a.purge_due().await.unwrap();
            assert_eq!(a.ending(), Some(End::Behind), "by the purge alone");
        }
        assert_eq!(a.ending(), Some(End::Behind));
        assert_eq!(a.ended().await, End::Behind);
        assert!(a.database_behind());
        let refused = a.tenant(&id("other")).await;
        assert!(
            matches!(refused, Err(NodeError::DatabaseBehind)),
            "{refused:?}"
        );
        a.purge_due().await.unwrap();
        assert_eq!(store.inner.list("gone/").await.unwrap().len(), before);
    }
}

#[tokio::test]
async fn a_node_that_has_had_no_sound_round_waits_rather_than_ends() {
    let (coordinator, store) = (Arc::new(MemoryCoordinator::default()), Store::new());
    plant(coordinator.as_ref(), &store, 1_000).await;
    let node = node_over(coordinator.clone(), store.clone(), |_| {});
    for _ in 0..3 {
        assert_eq!(node.mark_round().await, Marked::Behind);
    }
    assert_eq!(node.ending(), None);
    coordinator.renew_era();
    sound(&[&node]).await;
    assert!(!node.database_behind());
}

#[tokio::test]
async fn a_renewed_era_ends_the_node_once_its_leases_are_released() {
    let (coordinator, _, a, b) = two().await;
    made(&a, "acme").await;
    a.create_tenant(&id("other")).await.unwrap();
    coordinator.renew_era();
    let refused = b.tenant(&id("other")).await;
    assert!(
        matches!(refused, Err(NodeError::DatabaseRenewed)),
        "{refused:?}"
    );
    assert_eq!(b.ending(), Some(End::Renewed), "by the acquire");
    assert_eq!(a.mark_round().await, Marked::Renewed);
    assert_eq!(a.ending(), Some(End::Renewed));
    a.release_to_end(End::Renewed).await;
    assert_eq!(coordinator.holder(&key("acme")).await.unwrap(), None);
}

/// The leases an ended node releases are another's to take at once, not
/// once they would have run out.
#[tokio::test]
async fn another_node_writes_at_once_what_a_renewed_node_released() {
    let (coordinator, store, a, _) = two().await;
    made(&a, "acme").await;
    coordinator.renew_era();
    assert_eq!(a.mark_round().await, Marked::Renewed);
    a.release_to_end(End::Renewed).await;

    // The clock is the system's and the lease a minute long.
    let next = node_over(coordinator.clone(), store, |_| {});
    sound(&[&next]).await;
    let tenant = next.tenant(&id("acme")).await.unwrap();
    tenant.write(vec![note(2)]).await.unwrap();
    assert_eq!(tenant.read(count), 2);
}

/// A store in a local directory, which a listing walks file by file.
fn on_disk(directory: &tempfile::TempDir) -> Arc<Store> {
    let local = object_store::local::LocalFileSystem::new_with_prefix(directory.path()).unwrap();
    Store::over(ObjectBlobs::on_disk(
        Arc::new(local),
        directory.path().to_path_buf(),
    ))
}

/// Two nodes prune from listings that name the same old marks, one of them
/// long stale: whatever is gone already, the greatest mark stays.
#[tokio::test]
async fn nodes_pruning_from_stale_listings_leave_the_greatest_mark() {
    for held in ["listing", "delete"] {
        let directory = tempfile::tempdir().unwrap();
        let store = on_disk(&directory);
        let coordinator = Arc::new(MemoryCoordinator::default());
        let a = Arc::new(node_over(coordinator.clone(), store.clone(), |_| {}));
        let b = node_over(coordinator.clone(), store.clone(), |_| {});
        for _ in 0..12 {
            sound(&[&a]).await;
        }
        let fault = match held {
            "listing" => &store.list,
            _ => &store.delete,
        };
        fault.hold_next();
        let late = tokio::spawn({
            let a = a.clone();
            async move { a.mark_round().await }
        });
        fault.wait_reached().await;
        // Few enough to be well inside what the held request is waited for.
        for _ in 0..10 {
            sound(&[&b]).await;
        }
        fault.release();
        assert_eq!(late.await.unwrap(), Marked::Sound, "{held}");
        let (mark, _) = coordinator.mark().await.unwrap().unwrap();
        // Every one of the greatest, not the greatest alone: a prune that
        // took from the wrong end of its listing would lose some of these.
        let names = store.marks().await;
        for kept in mark - 7..=mark {
            let name = format!("/{kept:020}");
            assert!(
                names.iter().any(|left| left.ends_with(&name)),
                "{held}: {kept} of {names:?}"
            );
        }
        assert_eq!(store.greatest_named().await, mark, "{held}");
        sound(&[&a, &b]).await;
    }
}

/// Listings of a directory while other nodes delete from it: none fails or
/// comes back empty, and each names a recent mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_lists_a_directory_while_another_prunes_it() {
    let directory = tempfile::tempdir().unwrap();
    let store = on_disk(&directory);
    let coordinator = Arc::new(MemoryCoordinator::default());
    let node = || Arc::new(node_over(coordinator.clone(), store.clone(), |_| {}));
    let rounds = |node: Arc<Node>| {
        tokio::spawn(async move {
            for round in 0..100 {
                assert_eq!(node.mark_round().await, Marked::Sound, "{round}");
                // Paced, so that the marks allowed for below take some
                // 200 ms to make, far longer than one walk of the directory.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    let (a, b) = (node(), node());
    let (first, second) = (rounds(a.clone()), rounds(b.clone()));
    // Checks, each a listing, as tenants are taken up.
    let c = node();
    let cluster = coordinator.cluster().await.unwrap();
    let under = format!("_database-mark/{cluster}/");
    let marked_to = || async { coordinator.mark().await.unwrap().unwrap().0 };
    // Not before marks are being pruned, and well past what is allowed for
    // below, so that the floor under each listing's greatest means something.
    while marked_to().await < 20 && !first.is_finished() {
        tokio::task::yield_now().await;
    }
    let mut listings = 0;
    while !first.is_finished() || !second.is_finished() {
        let before = marked_to().await;
        let listed = store.list_within(&under, Duration::from_secs(5)).await;
        let greatest = listed
            .expect("a listing")
            .iter()
            .filter_map(|file| file.key.rsplit('/').next()?.parse::<u64>().ok())
            .max()
            .expect("a mark listed");
        // Two puts may be under way, so `before - 2` unless the walk
        // stalls; the rest is slack for a loaded machine.
        assert!(
            greatest >= before.saturating_sub(8),
            "{greatest} listed, {before} before"
        );
        let probe = format!("probe-{listings}");
        c.create_tenant(&id(&probe)).await.unwrap();
        c.tenant(&id(&probe)).await.unwrap();
        listings += 1;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(listings > 3, "only {listings} listings while pruning");
    // And there was pruning to list through.
    let left = store.marks().await;
    assert!(left.len() < 50, "{left:?}");
    first.await.unwrap();
    second.await.unwrap();
    let (mark, _) = coordinator.mark().await.unwrap().unwrap();
    assert_eq!(mark, 200);
    assert_eq!(store.greatest_named().await, mark);
    assert_eq!(c.ending(), None);
}

#[tokio::test]
async fn a_store_that_cannot_be_listed_keeps_a_backup_from_pruning() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let (store, backups) = (Store::new(), Store::new());
    let node = node_over(coordinator, store.clone(), |settings| {
        settings.backups = Some(backups.clone());
        settings.backups_kept = Duration::ZERO;
    });
    sound(&[&node]).await;
    let tenant = made(&node, "acme").await;
    node.back_up(&id("acme")).await.unwrap();

    store.list.fail.store(true, Ordering::SeqCst);
    tenant.write(vec![note(2)]).await.unwrap();
    node.back_up(&id("acme")).await.unwrap();
    assert_eq!(node.backups(&id("acme")).await.unwrap().len(), 2);
    assert_eq!(node.ending(), None);

    // The same pass with the store listed does prune.
    store.list.fail.store(false, Ordering::SeqCst);
    tenant.write(vec![note(3)]).await.unwrap();
    node.back_up(&id("acme")).await.unwrap();
    assert_eq!(node.backups(&id("acme")).await.unwrap().len(), 1);
}

fn key(name: &str) -> PartitionKey {
    PartitionKey {
        tenant: id(name),
        partition: Partition::DEFAULT,
    }
}

/// Another's tenant is answered as before, the store not asked.
#[tokio::test]
async fn a_tenant_another_holds_is_said_to_be_without_the_store_being_listed() {
    let (_, store, a, b) = two().await;
    made(&a, "acme").await;
    store.list.fail.store(true, Ordering::SeqCst);
    let refused = b.tenant(&id("acme")).await;
    assert!(
        matches!(refused, Err(NodeError::Elsewhere { .. })),
        "{refused:?}"
    );
}

async fn names(store: &Store) -> Vec<String> {
    let listed = store.inner.list("").await.unwrap();
    listed.into_iter().map(|file| file.key).collect()
}

/// Backup files written for a tenant after its purge, a new one of its name
/// made since, are deleted only from a database that is not behind.
#[tokio::test]
async fn what_is_written_after_a_purge_is_not_swept_from_a_database_behind() {
    let clock = Arc::new(ManualClock::starting_at(chrono::Utc::now()));
    let coordinator = Arc::new(MemoryCoordinator::new(clock.clone()));
    let (store, backups) = (Store::new(), Store::new());
    let backed_up = |settings: &mut Settings| {
        settings.backups = Some(backups.clone());
        settings.backup_claim = Duration::from_secs(60);
    };
    let node = node_over(coordinator.clone(), store.clone(), backed_up);
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.back_up(&id("acme")).await.unwrap();
    let before = names(&backups).await;
    node.drop_tenant(&id("acme")).await.unwrap();
    clock.advance(Duration::from_secs(61));
    node.purge_due().await.unwrap();
    let after = names(&backups).await;
    let purged: Vec<&String> = before.iter().filter(|key| !after.contains(key)).collect();
    assert!(!purged.is_empty());
    made(&node, "acme").await;
    for key in &purged {
        backups.inner.put(key, Bytes::new()).await.unwrap();
    }

    plant(coordinator.as_ref(), &store, 1 << 40).await;
    clock.advance(LOOKED_OVER_EVERY + Duration::from_secs(1));
    node.purge_due().await.unwrap();
    assert_eq!(node.ending(), Some(End::Behind));
    let left = names(&backups).await;
    assert!(purged.iter().all(|key| left.contains(key)), "{left:?}");

    // The same pass on a sound database does delete them.
    coordinator.renew_era();
    let node = node_over(coordinator.clone(), store, backed_up);
    sound(&[&node]).await;
    clock.advance(LOOKED_OVER_EVERY + Duration::from_secs(1));
    node.purge_due().await.unwrap();
    let left = names(&backups).await;
    assert!(purged.iter().all(|key| !left.contains(key)), "{left:?}");
}

/// A login under way when a test's database is dropped, as a task its node
/// left behind can have: Postgres drops no database while it waits for the
/// answer to a login, for up to its `authentication_timeout`, a minute unless
/// set.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_login_under_way_does_not_hold_up_the_drop_of_a_database() {
    let Some(database) = Database::new().await else {
        return;
    };
    let admin = &database.admin;
    let mut login = TcpStream::connect((admin.get_host(), admin.get_port()))
        .await
        .unwrap();
    let asked = format!("user\0{}\0\0", admin.get_username());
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

    let began = Instant::now();
    drop(database);
    let took = began.elapsed();
    assert!(took < Duration::from_secs(30), "{took:?}");
}

/// The one that matters: a database copied, written past, and put back
/// without a renewal.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_node_started_on_a_restored_database_serves_nothing_until_it_is_renewed() {
    let Some(database) = Database::new().await else {
        return;
    };
    let store = Store::new();
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), |_| {});
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.shutdown().await;
    pool.close().await;
    database.back_up().await;

    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator.clone(), store.clone(), |_| {});
    sound(&[&node]).await;
    let tenant = node.tenant(&id("acme")).await.unwrap();
    tenant.write(vec![note(2)]).await.unwrap();
    let said = coordinator.committed(&key("acme")).await.unwrap().unwrap();
    drop(tenant);
    sound(&[&node]).await;
    node.shutdown().await;
    pool.close().await;
    database.restore().await;

    let (coordinator, _pool) = database.coordinator().await;
    let waiting = node_over(coordinator.clone(), store.clone(), |_| {});
    assert_eq!(waiting.mark_round().await, Marked::Behind);
    assert_eq!(waiting.ending(), None, "not ready, and waiting");
    let asked = node_over(coordinator.clone(), store, |_| {});
    let refused = asked.tenant(&id("acme")).await;
    assert!(
        matches!(refused, Err(NodeError::DatabaseBehind)),
        "{refused:?}"
    );

    coordinator.renew_era().await.unwrap();
    sound(&[&waiting]).await;
    assert_eq!(waiting.tenant(&id("acme")).await.unwrap().read(count), 1);
    let now = coordinator.committed(&key("acme")).await.unwrap().unwrap();
    assert_ne!(now.epoch.era, said.epoch.era);
}

/// Restored under a running node: each thing it would take up or delete
/// raises the signal by itself. The node's pool connects anew to the
/// database put back under the same name.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_running_node_finds_its_database_restored_before_it_acts() {
    for by in ["acquire", "purge", "prune", "round", "dropped column"] {
        let Some(database) = Database::new().await else {
            return;
        };
        let (store, backups) = (Store::new(), Store::new());
        let backed_up = |settings: &mut Settings| {
            settings.backups = Some(backups.clone());
            settings.backups_kept = Duration::ZERO;
            settings.backup_claim = Duration::from_secs(60);
        };
        let (coordinator, pool) = database.coordinator().await;
        let node = node_over(coordinator, store.clone(), backed_up);
        sound(&[&node]).await;
        made(&node, "acme").await;
        node.back_up(&id("acme")).await.unwrap();
        node.create_tenant(&id("other")).await.unwrap();
        made(&node, "gone").await;
        node.drop_tenant(&id("gone")).await.unwrap();
        node.shutdown().await;
        pool.close().await;
        database.back_up().await;

        // Without backups, a purge is due at once rather than once a claim
        // on the tenant's backups has run out.
        let (coordinator, _pool) = database.coordinator().await;
        let node = node_over(coordinator, store.clone(), |settings| {
            if by == "prune" {
                backed_up(settings);
            }
        });
        for _ in 0..3 {
            sound(&[&node]).await;
        }
        let open = node.tenant(&id("acme")).await.unwrap();
        open.write(vec![note(2)]).await.unwrap();
        database.restore().await;
        let files = store.inner.list("gone/").await.unwrap().len();
        assert!(files > 0);

        match by {
            "acquire" => {
                let refused = node.tenant(&id("other")).await;
                assert!(
                    matches!(refused, Err(NodeError::DatabaseBehind)),
                    "{refused:?}"
                );
            }
            "purge" => node.purge_due().await.unwrap(),
            "prune" => {
                node.back_up(&id("acme")).await.unwrap();
                assert_eq!(node.backups(&id("acme")).await.unwrap().len(), 2);
            }
            "round" => assert_eq!(node.mark_round().await, Marked::Behind),
            _ => {
                database
                    .run_on("ALTER TABLE vellev.cluster DROP COLUMN mark")
                    .await;
                assert_eq!(node.mark_round().await, Marked::Behind);
            }
        }
        assert_eq!(node.ending(), Some(End::Behind), "{by}");
        assert_eq!(
            store.inner.list("gone/").await.unwrap().len(),
            files,
            "{by}"
        );
        // The writer holds what the database lost.
        assert!(open.write(vec![note(3)]).await.is_err(), "{by}");
    }
}

/// A database restored under an open writer, and another node's writes then
/// brought to the writer's generation, at its position or short of it: a
/// strong read does not answer from the writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_strong_read_is_not_answered_from_a_history_that_parted() {
    for ahead in [false, true] {
        let Some(database) = Database::new().await else {
            return;
        };
        let store = Store::new();
        let (coordinator, pool) = database.coordinator().await;
        let node = node_over(coordinator, store.clone(), |_| {});
        sound(&[&node]).await;
        made(&node, "acme").await;
        node.shutdown().await;
        pool.close().await;
        database.back_up().await;

        let (coordinator, _pool) = database.coordinator().await;
        let a = node_over(coordinator, store.clone(), |_| {});
        let open = a.tenant(&id("acme")).await.unwrap();
        open.write(vec![note(2)]).await.unwrap();
        if ahead {
            open.write(vec![note(5)]).await.unwrap();
        }
        database.restore().await;

        let (coordinator, _pool) = database.coordinator().await;
        let b = node_over(coordinator.clone(), store, |_| {});
        let other = b.tenant(&id("acme")).await.unwrap();
        other.write(vec![note(3), note(4), note(6)]).await.unwrap();
        let committed = coordinator.committed(&key("acme")).await.unwrap().unwrap();
        assert_eq!(committed.generation, open.writer().lease().generation);
        let applied = open.read(State::position);
        match ahead {
            true => assert!(committed.log_position < applied),
            false => assert_eq!(committed.log_position, applied),
        }

        let read = a.reader(&id("acme"), Freshness::Strong).await.unwrap();
        assert_eq!(read.read(count), 4, "ahead: {ahead}");
    }
}

/// DW-1190: a read copy kept open on a third node through a restore of the
/// coordinator's database. The copy is ahead of what is committed now, in
/// the same generation, as another node writes on from the restored
/// database. A strong read on it must not answer from the history that was
/// taken back. This is the case in which the fault was read in the code,
/// `advance_reusing` taking a committed state behind the copy as out of
/// date. The copy is now let go and opened again from what the database
/// says.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_strong_read_on_a_copy_ahead_of_a_restored_database_is_not_answered_from_it() {
    let Some(database) = Database::new().await else {
        return;
    };
    let store = Store::new();
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), |_| {});
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.shutdown().await;
    pool.close().await;
    database.back_up().await;

    // What is written after the backup, and a third node that reads it.
    let (coordinator, _pool) = database.coordinator().await;
    let a = node_over(coordinator, store.clone(), |_| {});
    let open = a.tenant(&id("acme")).await.unwrap();
    open.write(vec![note(2)]).await.unwrap();
    open.write(vec![note(5)]).await.unwrap();
    let (coordinator, _pool) = database.coordinator().await;
    // Its poller does not run in this test: it could let the copy go after the
    // restore before the strong read does, and the read path would go untried.
    let third = node_over(coordinator, store.clone(), |settings| {
        settings.follow_every = Duration::from_secs(60 * 60);
    });
    let before = third.reader(&id("acme"), Freshness::Strong).await.unwrap();
    assert_eq!(before.read(count), 3);
    let ahead = before.read(State::position);
    assert_eq!(third.copies(), 1);
    drop(before);

    database.restore().await;

    // Another node takes the tenant up from the restored database and
    // writes on, to a position below the third node's copy.
    let (coordinator, _pool) = database.coordinator().await;
    let b = node_over(coordinator.clone(), store, |_| {});
    let other = b.tenant(&id("acme")).await.unwrap();
    other.write(vec![note(3), note(4), note(6)]).await.unwrap();
    let committed = coordinator.committed(&key("acme")).await.unwrap().unwrap();
    assert_eq!(committed.generation, open.writer().lease().generation);
    assert!(committed.log_position < ahead);

    let read = third.reader(&id("acme"), Freshness::Strong).await.unwrap();
    assert_eq!(read.read(count), 4, "the old history was served");
    assert_eq!(
        third.copies_reopened(),
        1,
        "the strong read let the copy go, once"
    );
}

/// A restore to a point after the last round is not noticed, though it
/// loses what was written since: the limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_database_restored_to_after_the_last_round_passes() {
    let Some(database) = Database::new().await else {
        return;
    };
    let store = Store::new();
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), |_| {});
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.shutdown().await;
    sound(&[&node]).await;
    pool.close().await;
    database.back_up().await;

    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), |_| {});
    let tenant = node.tenant(&id("acme")).await.unwrap();
    tenant.write(vec![note(2)]).await.unwrap();
    node.shutdown().await;
    pool.close().await;
    database.restore().await;

    let (coordinator, _pool) = database.coordinator().await;
    let node = node_over(coordinator, store, |_| {});
    sound(&[&node]).await;
    let tenant = node.tenant(&id("acme")).await.unwrap();
    assert_eq!(tenant.read(count), 1, "the write since is gone");
}

/// A writer on a partition that lost commits: its commit is refused, as
/// fenced if the restored row has another generation and as gone back if it
/// has the writer's, and its clean deletes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_writer_on_a_restored_partition_is_refused_and_cleans_nothing() {
    for case in ["another generation", "its generation", "not restored"] {
        let Some(database) = Database::new().await else {
            return;
        };
        let store = Store::new();
        let (coordinator, pool) = database.coordinator().await;
        let node = node_over(coordinator, store.clone(), |_| {});
        sound(&[&node]).await;
        made(&node, "acme").await;
        node.shutdown().await;
        pool.close().await;
        if case == "another generation" {
            database.back_up().await;
        }

        let (coordinator, _pool) = database.coordinator().await;
        let node = node_over(coordinator, store.clone(), |_| {});
        let open = node.tenant(&id("acme")).await.unwrap();
        if case == "its generation" {
            database.back_up_running(Slot::First).await;
        }
        // Enough folded away that there is something for a clean to delete.
        for n in 2..5 {
            open.write(vec![note(n)]).await.unwrap();
            open.flush().await.unwrap();
        }
        if case != "not restored" {
            database.restore().await;
        }
        let files = store.inner.list("acme/").await.unwrap().len();
        let cleaned = open.writer().clean(Duration::ZERO).await;
        if case == "not restored" {
            assert!(cleaned.unwrap() > 0, "there was something to delete");
            continue;
        }
        assert!(
            matches!(cleaned, Err(StorageError::Diverged { .. })),
            "{case}: {cleaned:?}"
        );
        assert_eq!(store.inner.list("acme/").await.unwrap().len(), files);
        let refused = open.write(vec![note(9)]).await.unwrap_err();
        let NodeError::Storage(refused) = &refused else {
            panic!("{case}: {refused:?}");
        };
        let StorageError::Coordinator(refused) = refused.root() else {
            panic!("{case}: {refused:?}");
        };
        match case {
            "another generation" => assert!(
                matches!(refused, CoordinatorError::Fenced { .. }),
                "{refused:?}"
            ),
            _ => assert!(
                matches!(refused, CoordinatorError::Regressed { .. }),
                "{refused:?}"
            ),
        }
    }
}

/// Backup files written for a purged tenant are not swept from a database
/// restored under the node, and are once it is renewed.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_look_over_on_a_restored_database_sweeps_nothing() {
    let Some(database) = Database::new().await else {
        return;
    };
    let claim = Duration::from_secs(2);
    let (store, backups) = (Store::new(), Store::new());
    let backed_up = |settings: &mut Settings| {
        settings.backups = Some(backups.clone());
        settings.backup_claim = claim;
    };
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), backed_up);
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.back_up(&id("acme")).await.unwrap();
    let before = names(&backups).await;
    node.drop_tenant(&id("acme")).await.unwrap();
    // Purged no sooner than a claim on its backups has run out.
    tokio::time::sleep(claim + Duration::from_secs(1)).await;
    node.purge_due().await.unwrap();
    let after = names(&backups).await;
    let purged: Vec<&String> = before.iter().filter(|key| !after.contains(key)).collect();
    assert!(!purged.is_empty(), "{after:?}");
    made(&node, "acme").await;
    for key in &purged {
        backups.inner.put(key, Bytes::new()).await.unwrap();
    }
    node.shutdown().await;
    pool.close().await;
    database.back_up().await;

    let (coordinator, _pool) = database.coordinator().await;
    let node = node_over(coordinator.clone(), store.clone(), backed_up);
    for _ in 0..3 {
        sound(&[&node]).await;
    }
    database.restore().await;
    // A look over is due again a long while after the last one.
    let due = "UPDATE vellev.purges SET looked_at = NULL";
    database.run_on(due).await;
    let left = names(&backups).await;
    node.purge_due().await.unwrap();
    assert_eq!(node.ending(), Some(End::Behind), "by the look over alone");
    assert_eq!(names(&backups).await, left);

    coordinator.renew_era().await.unwrap();
    database.run_on(due).await;
    let node = node_over(coordinator, store, backed_up);
    sound(&[&node]).await;
    node.purge_due().await.unwrap();
    let left = names(&backups).await;
    assert!(purged.iter().all(|key| !left.contains(key)), "{left:?}");
}

/// A restore to before an earlier renewal is noticed, however many rounds
/// follow, and so is a second restore after one.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_restore_to_before_a_renewal_is_noticed_each_time() {
    let Some(database) = Database::new().await else {
        return;
    };
    let store = Store::new();
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), |_| {});
    sound(&[&node]).await;
    pool.close().await;
    database.back_up().await;

    // Renewed for no reason, and run on.
    let (coordinator, pool) = database.coordinator().await;
    coordinator.renew_era().await.unwrap();
    let node = node_over(coordinator, store.clone(), |_| {});
    sound(&[&node]).await;
    pool.close().await;

    for restore in 1..=2 {
        database.restore().await;
        let (coordinator, pool) = database.coordinator().await;
        let node = node_over(coordinator.clone(), store.clone(), |_| {});
        let restored = coordinator.mark().await.unwrap();
        for _ in 0..20 {
            assert_eq!(node.mark_round().await, Marked::Behind, "{restore}");
        }
        assert_eq!(coordinator.mark().await.unwrap(), restored, "{restore}");
        coordinator.renew_era().await.unwrap();
        sound(&[&node]).await;
        pool.close().await;
    }
}

/// A tenant removed, purged and made again after the point gone back to: the
/// node that holds the new one is refused, and once renewed the old one's row
/// is back, in another era, its files gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_tenant_removed_and_made_again_is_not_written_on_the_old_ones_row() {
    let Some(database) = Database::new().await else {
        return;
    };
    let store = Store::new();
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator.clone(), store.clone(), |_| {});
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.shutdown().await;
    let first = coordinator.committed(&key("acme")).await.unwrap().unwrap();
    pool.close().await;
    database.back_up().await;

    let (coordinator, _pool) = database.coordinator().await;
    let node = node_over(coordinator.clone(), store.clone(), |_| {});
    sound(&[&node]).await;
    assert!(!store.inner.list("acme/").await.unwrap().is_empty());
    node.drop_tenant(&id("acme")).await.unwrap();
    // Not to be made again before it is purged.
    node.purge_due().await.unwrap();
    let left = store.inner.list("acme/").await.unwrap();
    assert!(left.is_empty(), "the old one's files are gone: {left:?}");
    let again = made(&node, "acme").await;
    again.write(vec![note(2), note(3)]).await.unwrap();
    sound(&[&node]).await;
    database.restore().await;

    // The row is the old one's, of a generation before this writer's lease.
    let refused = again.write(vec![note(4)]).await.unwrap_err();
    assert!(
        matches!(&refused, NodeError::Storage(error) if matches!(
            error.root(),
            StorageError::Coordinator(CoordinatorError::Fenced { .. })
        )),
        "{refused:?}"
    );
    assert_eq!(node.mark_round().await, Marked::Behind);
    assert_eq!(node.ending(), Some(End::Behind));

    let (coordinator, _pool) = database.coordinator().await;
    coordinator.renew_era().await.unwrap();
    let node = node_over(coordinator.clone(), store, |_| {});
    sound(&[&node]).await;
    // The old one's row is back, and names files its purge deleted: it does
    // not open, rather than serve what the new one wrote.
    let now = coordinator.committed(&key("acme")).await.unwrap().unwrap();
    assert_eq!(now.manifest, first.manifest);
    assert_ne!(now.epoch.era, first.epoch.era);
    let refused = node.tenant(&id("acme")).await;
    assert!(
        matches!(&refused, Err(NodeError::Storage(error))
            if matches!(error.root(), StorageError::Missing { .. })),
        "{refused:?}"
    );
}

async fn committed(coordinator: &dyn Coordinator) -> LogPosition {
    let committed = coordinator.committed(&key("acme")).await.unwrap();
    committed.unwrap().log_position
}

/// Every object of the backup store, with its bytes.
async fn held(backups: &Arc<dyn Blobs>) -> Vec<(String, Bytes)> {
    let mut held = Vec::new();
    for file in backups.list("").await.unwrap() {
        let bytes = backups.get(&file.key).await.unwrap();
        held.push((file.key, bytes));
    }
    held
}

fn not_covered<T: std::fmt::Debug>(refused: Result<T, NodeError>, what: &str) {
    assert!(
        matches!(
            &refused,
            Err(NodeError::Storage(StorageError::NotShipped { reason }))
                if reason.contains("not covered")
        ),
        "{what}: {refused:?}"
    );
}

/// Refused as not covered, in words that end by naming `named` as what can
/// be restored.
fn not_covered_naming<T: std::fmt::Debug>(refused: Result<T, NodeError>, named: &str) {
    assert!(
        matches!(
            &refused,
            Err(NodeError::Storage(StorageError::NotShipped { reason }))
                if reason.contains("not covered") && reason.ends_with(named)
        ),
        "{named}: {refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn shipping_is_started_again_after_a_restored_database_leaves_the_store_ahead() {
    started_again_and_restored_twice(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn shipping_is_started_again_after_writes_to_a_restored_database_fork_the_run() {
    started_again_and_restored_twice(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn shipping_is_started_again_after_a_step_cut_before_the_re_base_is_asked_again() {
    started_again_and_restored_twice(false, true).await;
}

/// DW-1214. The step opens the tenant to be written, so while a copy of it on
/// the node is held it is refused, with nothing committed or shipped, and the
/// same request then goes through once the copy is let go.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn shipping_is_not_started_again_while_a_copy_is_held() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let Parted {
        database: _database,
        store,
        backups,
        coordinator,
        pool: _pool,
        node,
        tenant,
        restored_to,
        newest,
    } = parted;
    drop(tenant);
    node.shutdown().await;

    // A node that does not write the tenant, so that it is read from a copy.
    let shipping = shipping_to(&backups);
    let node = node_over(coordinator.clone(), store, move |settings| {
        shipping(&mut *settings);
        settings.copy_waited_for_from = Some(0);
        settings.copy_let_go_within = Duration::from_millis(500);
    });
    sound(&[&node]).await;
    let copy = node.reader(&id("acme"), Freshness::Eventual).await.unwrap();

    let at = committed(coordinator.as_ref()).await;
    let run = coordinator.shipping(&key("acme")).await.unwrap();
    let before = held(&backups).await;
    let request = RequestId::generate();
    let refused = node.restart_shipping(&id("acme"), request).await;
    assert!(
        matches!(refused, Err(NodeError::CopyHeld { .. })),
        "{refused:?}"
    );
    assert_eq!(committed(coordinator.as_ref()).await, at);
    assert_eq!(coordinator.shipping(&key("acme")).await.unwrap(), run);
    assert_eq!(held(&backups).await, before);

    drop(copy);
    // The copy's follower may be looking at it still, and the database slow.
    let deadline = Instant::now() + Duration::from_secs(30);
    let made = loop {
        match node.restart_shipping(&id("acme"), request).await {
            Err(NodeError::CopyHeld { .. }) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            made => break made.unwrap(),
        }
    };
    assert_eq!(made.shared, restored_to);
    assert!(made.base > newest, "{made:?}");
}

fn shipping_to(backups: &Arc<dyn Blobs>) -> impl FnOnce(&mut Settings) {
    let backups = backups.clone();
    move |settings| {
        settings.backups = Some(backups);
        settings.backups_scheduled = false;
        settings.shipping = true;
    }
}

/// A node on a database restored under a tenant whose links reach past the
/// restored position, its files intact and its run of shipping stalled.
struct Parted {
    database: Database,
    store: Arc<Store>,
    backups: Arc<dyn Blobs>,
    coordinator: Arc<PostgresCoordinator>,
    pool: sqlx::PgPool,
    node: Node,
    tenant: Arc<Tenant>,
    /// The position the database was restored to.
    restored_to: LogPosition,
    /// The newest position shipped.
    newest: LogPosition,
}

/// The run stalls as the store being ahead or, where writes passed the links
/// before it looked (`forked`), as a fork.
async fn parted(forked: bool) -> Option<Parted> {
    let database = Database::new().await?;
    let store = Store::new();
    let backups: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));

    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), shipping_to(&backups));
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    node.shutdown().await;
    pool.close().await;
    database.back_up().await;

    // Written and shipped after the copy, and then lost to the database.
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator.clone(), store.clone(), shipping_to(&backups));
    sound(&[&node]).await;
    let tenant = node.tenant(&id("acme")).await.unwrap();
    for n in 2..=4 {
        tenant.write(vec![note(n)]).await.unwrap();
    }
    node.ship_due().await.unwrap();
    let run = coordinator.shipping(&key("acme")).await.unwrap();
    assert_eq!(run.stalled, None);
    let newest = run.shipped.unwrap();
    assert_eq!(newest, committed(coordinator.as_ref()).await);
    // A run that is not stalled is left as it is.
    let before = held(&backups).await;
    let refused = node
        .restart_shipping(&id("acme"), RequestId::generate())
        .await;
    not_restartable(refused, "not stalled");
    assert_eq!(coordinator.shipping(&key("acme")).await.unwrap(), run);
    assert_eq!(held(&backups).await, before);
    sound(&[&node]).await;
    drop(tenant);
    node.shutdown().await;
    pool.close().await;
    database.restore().await;

    let (coordinator, pool) = database.coordinator().await;
    coordinator.renew_era().await.unwrap();
    let node = node_over(coordinator.clone(), store.clone(), shipping_to(&backups));
    sound(&[&node]).await;
    let restored_to = committed(coordinator.as_ref()).await;
    assert!(restored_to < newest, "{restored_to:?} {newest:?}");
    let tenant = node.tenant(&id("acme")).await.unwrap();
    assert_eq!(tenant.read(count), 1, "the files are intact");
    tenant.write(vec![note(10)]).await.unwrap();
    let mut next = 11;
    while forked && committed(coordinator.as_ref()).await <= newest {
        tenant.write(vec![note(next)]).await.unwrap();
        next += 1;
    }
    assert_eq!(forked, committed(coordinator.as_ref()).await > newest);
    node.ship_due().await.unwrap();
    let why = coordinator.shipping(&key("acme")).await.unwrap().stalled;
    let why = why.expect("stalled");
    let starts = if forked { "fork:" } else { "T8:" };
    assert!(why.starts_with(starts), "{why}");
    Some(Parted {
        database,
        store,
        backups,
        coordinator,
        pool,
        node,
        tenant,
        restored_to,
        newest,
    })
}

fn not_restartable<T: std::fmt::Debug>(refused: Result<T, NodeError>, why: &str) {
    assert!(
        matches!(
            &refused,
            Err(NodeError::NotRestartable(reason)) if reason.contains(why)
        ),
        "{why}: {refused:?}"
    );
}

impl Parted {
    async fn step(&self, request: RequestId) -> Result<Restarted, NodeError> {
        self.node.restart_shipping(&id("acme"), request).await
    }

    async fn restored(&self, point: ShippedPoint) -> Result<ShippedRestored, NodeError> {
        self.node
            .restore_shipped(&id("acme"), point, RequestId::generate())
            .await
    }

    async fn written(&self) -> usize {
        self.node.tenant(&id("acme")).await.unwrap().read(count)
    }

    /// Ship, and see the run going on from `base` with nothing waiting.
    async fn ships_from(&self, base: LogPosition) {
        self.node.ship_due().await.unwrap();
        let run = self.coordinator.shipping(&key("acme")).await.unwrap();
        assert_eq!(run.stalled, None);
        assert_eq!(run.base.unwrap().position, base);
        let committed = committed(self.coordinator.as_ref()).await;
        assert_eq!(run.shipped, Some(committed));
    }

    /// Stop the node and close its pool, as copying or putting back the
    /// database needs.
    async fn stop(&self) {
        self.node.shutdown().await;
        self.pool.close().await;
    }

    /// The database put back and renewed, and a new node on it, which
    /// writes `n` and finds its run stalled for a reason that begins `why`.
    async fn put_back(mut self, later: bool, n: u128, why: &str) -> Self {
        match later {
            true => self.database.restore_to(Slot::Second).await,
            false => self.database.restore().await,
        }
        let (coordinator, pool) = self.database.coordinator().await;
        coordinator.renew_era().await.unwrap();
        let node = node_over(
            coordinator.clone(),
            self.store.clone(),
            shipping_to(&self.backups),
        );
        sound(&[&node]).await;
        self.tenant = node.tenant(&id("acme")).await.unwrap();
        (self.coordinator, self.pool, self.node) = (coordinator, pool, node);
        self.tenant.write(vec![note(n)]).await.unwrap();
        self.node.ship_due().await.unwrap();
        let run = self.coordinator.shipping(&key("acme")).await.unwrap();
        let said = run.stalled.as_deref();
        assert!(
            said.is_some_and(|said| said.starts_with(why)),
            "{why}: {run:?}"
        );
        self
    }
}

/// DW-1139: the operator's step starts shipping again: nothing shipped is
/// deleted or changed, and no restore answers for the positions between the
/// histories. Then the database is restored a second time, to before both.
/// With `cut`, the step is first cut before the run is based again, and then
/// asked again under the same id.
async fn started_again_and_restored_twice(forked: bool, cut: bool) {
    let Some(parted) = parted(forked).await else {
        return;
    };
    let restored_to = parted.restored_to;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let between = chrono::Utc::now();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let current = parted.written().await;
    let before = held(&parted.backups).await;
    let request = RequestId::generate();
    let cut_at = match cut {
        true => Some(parted.cut(request).await),
        false => None,
    };
    let made = parted.step(request).await.unwrap();
    assert_eq!(made.shared, restored_to);
    assert!(made.base > parted.newest, "{made:?}");
    if let Some(cut_at) = cut_at {
        assert_eq!(made.base, cut_at, "the cut step is finished");
        assert_eq!(committed(parted.coordinator.as_ref()).await, cut_at);
    }
    // Asked again, its answer lost: the same, and nothing more committed.
    let at = committed(parted.coordinator.as_ref()).await;
    assert_eq!(parted.step(request).await.unwrap(), made);
    assert_eq!(committed(parted.coordinator.as_ref()).await, at);
    not_restartable(parted.step(RequestId::generate()).await, "not stalled");

    // Before the new base's link ships, the latest is not quietly the last
    // position both histories share: it is refused, and names it.
    let refused = parted.restored(ShippedPoint::Latest).await;
    let named = format!("position {} can be asked for", restored_to.0);
    not_covered_naming(refused, &named);

    parted.tenant.write(vec![note(20)]).await.unwrap();
    parted.ships_from(made.base).await;
    let after = held(&parted.backups).await;
    assert!(before.iter().all(|object| after.contains(object)));

    // A position of the history the database lost, and a moment in it.
    let lost = LogPosition(restored_to.0 + 1);
    let refused = parted.restored(ShippedPoint::Position(lost)).await;
    let named = format!(
        "Can be restored: position {} and earlier, and position {} and later",
        restored_to.0, made.base.0
    );
    not_covered_naming(refused, &named);
    let refused = parted.restored(ShippedPoint::At(between)).await;
    not_covered(refused, "not covered");

    let latest = parted.restored(ShippedPoint::Latest).await.unwrap();
    assert!(latest.restored.restore.from >= made.base);
    assert_eq!(parted.written().await, current + 1);

    // From before the histories split: restored as before, by position and
    // by the moment of its commit.
    let asked = ShippedPoint::Position(restored_to);
    let shared = parted.restored(asked).await.unwrap();
    assert_eq!(parted.written().await, 1);
    let asked = ShippedPoint::At(shared.restored.restore.from_at);
    let by_moment = parted.restored(asked).await.unwrap();
    assert_eq!(by_moment.restored.restore.from, restored_to);

    // Restored again, to the same copy: the history the first step started
    // is now lost to the database too.
    parted.stop().await;
    let parted = parted.put_back(false, 30, "T8: ").await;
    let before = held(&parted.backups).await;
    let second = parted.step(RequestId::generate()).await.unwrap();
    assert_eq!(second.shared, restored_to);
    assert!(second.base > made.base, "{second:?}");
    parted.tenant.write(vec![note(31)]).await.unwrap();
    parted.ships_from(second.base).await;
    let after = held(&parted.backups).await;
    assert!(before.iter().all(|object| after.contains(object)));
    // The two breaks overlap: nothing inside either is named as restorable.
    let from = format!("position {} and later", second.base.0);
    for lost in [lost, made.base] {
        let refused = parted.restored(ShippedPoint::Position(lost)).await;
        assert!(
            matches!(
                &refused,
                Err(NodeError::Storage(StorageError::NotShipped { reason }))
                    if reason.contains(&from)
            ),
            "{from}: {refused:?}"
        );
    }
    let asked = ShippedPoint::Position(restored_to);
    parted.restored(asked).await.unwrap();
    assert_eq!(parted.written().await, 1);
}

/// Past a base that was never shipped: a moment between the histories,
/// `between`, is refused, and the moment of a commit shipped since is
/// restored by.
async fn restored_by_moment_past_an_unshipped_base(
    parted: &Parted,
    between: chrono::DateTime<chrono::Utc>,
) {
    let refused = parted.restored(ShippedPoint::At(between)).await;
    not_covered(refused, "between the histories");
    let latest = parted.restored(ShippedPoint::Latest).await.unwrap();
    let from = latest.restored.restore.from;
    let at = latest.restored.restore.from_at;
    let by_moment = parted.restored(ShippedPoint::At(at)).await;
    assert!(
        by_moment.is_ok(),
        "the moment of a shipped commit: {by_moment:?}"
    );
    assert_eq!(by_moment.unwrap().restored.restore.from, from);
}

/// Restored a second time before the new base's link ships: the next step
/// takes a base past the first, whose record stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_second_restore_before_the_new_link_ships_takes_a_higher_base() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let first = parted.step(RequestId::generate()).await.unwrap();
    parted.stop().await;
    let parted = parted.put_back(false, 30, "T8: ").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let between = chrono::Utc::now();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second = parted.step(RequestId::generate()).await.unwrap();
    assert!(second.base > first.base, "{first:?} {second:?}");
    parted.tenant.write(vec![note(31)]).await.unwrap();
    parted.ships_from(second.base).await;
    restored_by_moment_past_an_unshipped_base(&parted, between).await;
}

/// A step cut after its break, and asked again under a new id, as the
/// command does: the cut one's base is never shipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_step_made_past_a_cut_ones_break_leaves_later_moments_restorable() {
    let Some(parted) = parted(false).await else {
        return;
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let between = chrono::Utc::now();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let cut_at = parted.cut(RequestId::generate()).await;
    let made = parted.step(RequestId::generate()).await.unwrap();
    assert!(made.base > cut_at, "{made:?}");
    parted.tenant.write(vec![note(50)]).await.unwrap();
    parted.ships_from(made.base).await;
    restored_by_moment_past_an_unshipped_base(&parted, between).await;
}

/// Restored a second time to between the split and the step: what was
/// written meanwhile was never shipped, and is not covered.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_second_restore_to_between_the_split_and_the_step_shares_no_more() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let between = committed(parted.coordinator.as_ref()).await;
    parted.stop().await;
    parted.database.back_up_as(Slot::Second).await;
    let (coordinator, pool) = parted.database.coordinator().await;
    let node = node_over(
        coordinator.clone(),
        parted.store.clone(),
        shipping_to(&parted.backups),
    );
    sound(&[&node]).await;
    let tenant = node.tenant(&id("acme")).await.unwrap();
    let mut parted = Parted {
        coordinator,
        pool,
        node,
        tenant,
        ..parted
    };
    let first = parted.step(RequestId::generate()).await.unwrap();
    parted.ships_from(first.base).await;
    parted.stop().await;
    parted = parted.put_back(true, 30, "T8: ").await;
    let second = parted.step(RequestId::generate()).await.unwrap();
    assert_eq!(second.shared, parted.restored_to);
    parted.tenant.write(vec![note(31)]).await.unwrap();
    parted.ships_from(second.base).await;
    let refused = parted.restored(ShippedPoint::Position(between)).await;
    not_covered(refused, "not covered");
}

/// Restored a second time to after the step: two breaks apart, and what was
/// shipped between them is restored.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_second_restore_to_after_the_step_leaves_what_lies_between_the_breaks() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let first = parted.step(RequestId::generate()).await.unwrap();
    parted.ships_from(first.base).await;
    parted.stop().await;
    parted.database.back_up_as(Slot::Second).await;
    let (coordinator, pool) = parted.database.coordinator().await;
    let node = node_over(
        coordinator.clone(),
        parted.store.clone(),
        shipping_to(&parted.backups),
    );
    sound(&[&node]).await;
    let tenant = node.tenant(&id("acme")).await.unwrap();
    for n in 40..=41 {
        tenant.write(vec![note(n)]).await.unwrap();
    }
    node.ship_due().await.unwrap();
    let mut parted = Parted {
        coordinator,
        pool,
        node,
        tenant,
        ..parted
    };
    parted.stop().await;
    parted = parted.put_back(true, 30, "T8: ").await;
    let second = parted.step(RequestId::generate()).await.unwrap();
    assert_eq!(second.shared, first.base);
    // Before the second base's link ships, the latest is refused and names
    // where the newest break starts.
    let refused = parted.restored(ShippedPoint::Latest).await;
    not_covered_naming(
        refused,
        &format!("position {} can be asked for", first.base.0),
    );
    parted.tenant.write(vec![note(31)]).await.unwrap();
    parted.ships_from(second.base).await;
    // Inside each of the two breaks, which meet at the first base: what is
    // named is what neither has.
    let lost = LogPosition(first.shared.0 + 1);
    let refused = parted.restored(ShippedPoint::Position(lost)).await;
    let named = format!(
        "Can be restored: position {} and earlier, and position {}",
        first.shared.0, first.base.0
    );
    not_covered_naming(refused, &named);
    let lost = LogPosition(first.base.0 + 1);
    let refused = parted.restored(ShippedPoint::Position(lost)).await;
    let named = format!(
        "Can be restored: position {}, and position {} and later",
        first.base.0, second.base.0
    );
    not_covered_naming(refused, &named);
    let asked = ShippedPoint::Position(first.base);
    let between = parted.restored(asked).await.unwrap();
    assert_eq!(between.restored.restore.from, first.base);
}

/// The database refuses to base the run anew until [`allow_rebase`].
async fn refuse_rebase(database: &Database) {
    let refuse = [
        "CREATE FUNCTION vellev.no_rebase() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'cut here'; END $$",
        "CREATE TRIGGER no_rebase BEFORE UPDATE OF ship_base ON vellev.partitions \
         FOR EACH ROW EXECUTE FUNCTION vellev.no_rebase()",
    ];
    for statement in refuse {
        let at = database.options();
        run_on(at, statement.to_string()).await;
    }
}

async fn allow_rebase(database: &Database) {
    let at = database.options();
    let allow = "DROP TRIGGER no_rebase ON vellev.partitions".to_string();
    run_on(at, allow).await;
}

async fn records(backups: &Arc<dyn Blobs>) -> Vec<String> {
    let held = held(backups).await.into_iter().map(|(key, _)| key);
    held.filter(|key| key.contains("/breaks/")).collect()
}

/// The step cut before the run is based again, and asked again later under
/// the same id: with its record kept or lost, after writes, a flush, a clean
/// and history forgotten, and with its checkpoint gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_step_cut_before_the_re_base_is_finished_when_asked_again() {
    for lose in ["nothing", "the record", "the checkpoint"] {
        let Some(parted) = parted(false).await else {
            return;
        };
        let request = RequestId::generate();
        refuse_rebase(&parted.database).await;
        let failed = parted.step(request).await;
        assert!(failed.is_err(), "{failed:?}");
        let cut_at = committed(parted.coordinator.as_ref()).await;
        let record = records(&parted.backups).await;
        assert_eq!(record.len(), 1, "put before the re-base");
        let run = parted.coordinator.shipping(&key("acme")).await.unwrap();
        assert!(run.stalled.is_some());
        allow_rebase(&parted.database).await;

        parted.tenant.write(vec![note(50)]).await.unwrap();
        parted.tenant.flush().await.unwrap();
        parted.tenant.writer().clean(Duration::ZERO).await.unwrap();
        parted
            .coordinator
            .forget_history(&key("acme"), Duration::ZERO)
            .await
            .unwrap();
        if lose == "the record" {
            parted.backups.delete(&record[0]).await.unwrap();
        }
        if lose == "the checkpoint" {
            let named = format!("/manifest/{:020}", cut_at.0);
            let mut deleted = 0;
            for file in parted.store.inner.list("acme/").await.unwrap() {
                if file.key.contains(&named) {
                    parted.store.inner.delete(&file.key).await.unwrap();
                    deleted += 1;
                }
            }
            assert!(deleted > 0, "no checkpoint at {cut_at:?}");
        }

        let made = parted.step(request).await.unwrap();
        match lose == "the checkpoint" {
            true => assert!(made.base > cut_at, "{lose}: {made:?}"),
            false => assert_eq!(made.base, cut_at, "{lose}"),
        }
        parted.tenant.write(vec![note(51)]).await.unwrap();
        parted.ships_from(made.base).await;
    }
}

/// The commit rows of what was shipped are forgotten, as a restore window
/// passed forgets them: what was shipped still says where the histories
/// parted.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_step_finds_the_parting_once_history_is_forgotten_up_to_what_was_shipped() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let restored_to = parted.restored_to;
    let acme = key("acme");
    let run = parted.coordinator.shipping(&acme).await.unwrap();
    assert_eq!(run.shipped, Some(restored_to));
    parted
        .coordinator
        .forget_history(&acme, Duration::ZERO)
        .await
        .unwrap();
    let rows = parted
        .coordinator
        .commits_after(&acme, run.incarnation, LogPosition(0), 1)
        .await
        .unwrap();
    // The row at what was shipped is kept (DW-1350), and the ones below it
    // are gone.
    assert_eq!(rows[0].position, restored_to, "{rows:?}");

    let made = parted.step(RequestId::generate()).await.unwrap();
    assert_eq!(made.shared, restored_to);
    let record = records(&parted.backups).await;
    assert_eq!(record.len(), 1);
    let written = parted.backups.get(&record[0]).await.unwrap();
    let said = format!("{{\"after\":{},\"before\":{}}}", restored_to.0, made.base.0);
    assert_eq!(written, Bytes::from(said));
    parted.tenant.write(vec![note(50)]).await.unwrap();
    parted.ships_from(made.base).await;
}

/// A step cut after its break was put is finished from the two, though by
/// then where the histories parted can no longer be told: a checkpoint is
/// at `shipped + 1`, and the row at `shipped` is forgotten.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_cut_step_is_finished_from_its_break_where_the_parting_cannot_be_told() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let request = RequestId::generate();
    refuse_rebase(&parted.database).await;
    let failed = parted.step(request).await;
    assert!(failed.is_err(), "{failed:?}");
    let cut_at = committed(parted.coordinator.as_ref()).await;
    allow_rebase(&parted.database).await;
    assert_eq!(cut_at.0, parted.newest.0 + 1, "the step's checkpoint");
    let at = parted.database.options();
    let noted = parted.newest.0;
    for statement in [
        format!("UPDATE vellev.shipping SET shipped = {noted}"),
        format!("DELETE FROM vellev.commits WHERE position <= {noted}"),
    ] {
        run_on(at.clone(), statement).await;
    }
    // Another request has only the parting to go by.
    let refused = parted.step(RequestId::generate()).await;
    not_restartable(refused, "is a checkpoint");

    let made = parted.step(request).await.unwrap();
    assert_eq!(made.base, cut_at);
    assert_eq!(made.shared, parted.restored_to);
    parted.tenant.write(vec![note(50)]).await.unwrap();
    parted.ships_from(made.base).await;
}

/// A backup store that runs a statement on the database as one file is
/// first read, or holds a listing of the breaks, as told.
#[derive(Debug)]
struct Hooked {
    inner: Arc<dyn Blobs>,
    /// The end of the key whose first read runs `statement`.
    at: String,
    database: PgConnectOptions,
    statement: std::sync::Mutex<Option<String>>,
    /// Before a listing of breaks.
    breaks: Fault,
}

#[async_trait::async_trait]
impl Blobs for Hooked {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.ends_with(&self.at) {
            let statement = self.statement.lock().unwrap().take();
            if let Some(statement) = statement {
                run_on(self.database.clone(), statement).await;
            }
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        if prefix.ends_with("breaks/") {
            self.breaks.met(prefix).await?;
        }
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
    fn lists_from_in_key_order(&self) -> bool {
        self.inner.lists_from_in_key_order()
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
}

impl Parted {
    fn database_at(&self) -> PgConnectOptions {
        self.database.options()
    }

    fn hooked(&self, at: String, statement: Option<String>) -> Arc<Hooked> {
        Arc::new(Hooked {
            inner: self.backups.clone(),
            at,
            database: self.database_at(),
            statement: std::sync::Mutex::new(statement),
            breaks: Fault::default(),
        })
    }

    /// Once stopped: a new node on the database, whose backup store is
    /// `backups`. Nothing is written or shipped.
    async fn over(mut self, backups: Arc<dyn Blobs>) -> Self {
        let (coordinator, pool) = self.database.coordinator().await;
        coordinator.renew_era().await.unwrap();
        let node = node_over(
            coordinator.clone(),
            self.store.clone(),
            shipping_to(&backups),
        );
        sound(&[&node]).await;
        self.tenant = node.tenant(&id("acme")).await.unwrap();
        (self.coordinator, self.pool, self.node) = (coordinator, pool, node);
        self
    }

    /// Where a shipper finds the histories parted, `shipped` said to be
    /// shipped, for a run stalled with the store ahead.
    async fn parting(
        &self,
        shipped: LogPosition,
    ) -> vellev_storage::Result<Result<Parting, String>> {
        let acme = key("acme");
        let run = self.coordinator.shipping(&acme).await.unwrap();
        let identity = self.coordinator.identity(&id("acme")).await.unwrap();
        let shipper = Shipper::new(
            self.store.clone(),
            self.backups.clone(),
            self.coordinator.clone(),
            acme,
            identity.unwrap().lineage,
            self.coordinator.cluster().await.unwrap(),
        );
        let at = committed(self.coordinator.as_ref()).await;
        shipper
            .parting(run.incarnation, at, Some(shipped), "T8: ahead")
            .await
    }

    async fn forget_rows_to(&self, position: LogPosition) {
        let statement = format!(
            "DELETE FROM vellev.commits WHERE position <= {}",
            position.0
        );
        run_on(self.database_at(), statement).await;
    }

    /// A step under `request` cut before the run is based again, its break
    /// put: where its checkpoint is.
    async fn cut(&self, request: RequestId) -> LogPosition {
        refuse_rebase(&self.database).await;
        let failed = self.step(request).await;
        assert!(failed.is_err(), "{failed:?}");
        allow_rebase(&self.database).await;
        committed(self.coordinator.as_ref()).await
    }

    /// Stop, keep a copy of the database as it is, and go on with a new node.
    async fn copied_here(self) -> Self {
        self.stop().await;
        self.database.back_up_as(Slot::Second).await;
        let backups = self.backups.clone();
        self.over(backups).await
    }

    /// Stop, put the database back to that copy, and go on with a new node.
    async fn back_to_the_copy(self) -> Self {
        self.stop().await;
        self.database.restore_to(Slot::Second).await;
        let backups = self.backups.clone();
        self.over(backups).await
    }
}

/// A step cut, then finished when asked again, links shipped past it, and the
/// database restored to between the two: asked once more, the old commit is
/// not taken up, whether its break is there or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_cut_steps_old_commit_is_not_used_once_links_are_past_it() {
    for break_there in [true, false] {
        let Some(parted) = parted(false).await else {
            return;
        };
        let request = RequestId::generate();
        let cut_at = parted.cut(request).await;
        let parted = parted.copied_here().await;
        assert_eq!(parted.step(request).await.unwrap().base, cut_at);
        parted.tenant.write(vec![note(50)]).await.unwrap();
        parted.ships_from(cut_at).await;
        let parted = parted.back_to_the_copy().await;
        if !break_there {
            let record = records(&parted.backups).await;
            parted.backups.delete(&record[0]).await.unwrap();
        }

        let made = parted.step(request).await.unwrap();
        assert!(made.base.0 > cut_at.0 + 1, "{break_there}: {made:?}");
        // The copy has the step's own commit, whose link is shipped.
        assert_eq!(made.shared, cut_at, "{break_there}");
        parted.tenant.write(vec![note(51)]).await.unwrap();
        parted.ships_from(made.base).await;
    }
}

/// A step cut, another finished past it with its link not yet shipped, and the
/// database restored to between the two: the first, asked again, does not
/// take up its commit under the other's break.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_cut_steps_old_commit_is_not_used_once_another_break_ends_past_it() {
    for break_there in [true, false] {
        let Some(parted) = parted(false).await else {
            return;
        };
        let request = RequestId::generate();
        let cut_at = parted.cut(request).await;
        let parted = parted.copied_here().await;
        let other = parted.step(RequestId::generate()).await.unwrap();
        assert!(other.base > cut_at);
        let parted = parted.back_to_the_copy().await;
        if !break_there {
            // The first's, which ends before the other's.
            let record = records(&parted.backups).await;
            parted.backups.delete(&record[0]).await.unwrap();
        }

        let made = parted.step(request).await.unwrap();
        assert!(made.base > other.base, "{break_there}: {made:?}");
        assert_eq!(made.shared, parted.restored_to, "{break_there}");
        parted.tenant.write(vec![note(51)]).await.unwrap();
        parted.ships_from(made.base).await;
    }
}

/// The run's base past a cut step's commit is enough alone: no link and no
/// break is past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_cut_steps_old_commit_is_not_used_once_the_run_is_based_past_it() {
    for break_there in [true, false] {
        let Some(parted) = parted(false).await else {
            return;
        };
        let request = RequestId::generate();
        let cut_at = parted.cut(request).await;
        let other = parted.step(RequestId::generate()).await.unwrap();
        assert!(other.base > cut_at);
        let record = records(&parted.backups).await;
        assert_eq!(record.len(), 2);
        parted.backups.delete(&record[1]).await.unwrap();
        if !break_there {
            parted.backups.delete(&record[0]).await.unwrap();
        }
        let stall = "UPDATE vellev.shipping SET stalled = 'T8: ahead'".to_string();
        run_on(parted.database_at(), stall).await;

        let made = parted.step(request).await.unwrap();
        assert!(made.base > other.base, "{break_there}: {made:?}");
        parted.tenant.write(vec![note(51)]).await.unwrap();
        parted.ships_from(made.base).await;
    }
}

/// A step finished, links shipped, and the database restored to just after
/// it: the run stalls at the step's own base, and asking again under its id
/// is a new step, not the old answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_finished_step_asked_again_while_stalled_at_its_base_is_made_afresh() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let request = RequestId::generate();
    let first = parted.step(request).await.unwrap();
    let parted = parted.copied_here().await;
    parted.tenant.write(vec![note(50)]).await.unwrap();
    parted.ships_from(first.base).await;
    parted.stop().await;
    let parted = parted.put_back(true, 53, "fork: ").await;
    let run = parted.coordinator.shipping(&key("acme")).await.unwrap();
    assert_eq!(run.base.unwrap().position, first.base);

    let made = parted.step(request).await.unwrap();
    assert!(made.base > first.base, "{made:?}");
    assert_eq!(made.shared, first.base);
    parted.tenant.write(vec![note(54)]).await.unwrap();
    parted.ships_from(made.base).await;
}

/// A step cut, and another finished: the first, asked again, is answered with
/// where the run is based, never with a base it was not at.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_cut_step_asked_again_after_another_finished_is_answered_with_the_runs_base() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let request = RequestId::generate();
    let cut_at = parted.cut(request).await;
    let other = parted.step(RequestId::generate()).await.unwrap();
    assert!(other.base > cut_at);
    let at = committed(parted.coordinator.as_ref()).await;
    assert_eq!(parted.step(request).await.unwrap(), other);
    assert_eq!(committed(parted.coordinator.as_ref()).await, at);
}

/// The row at `shipped` is forgotten after the oldest row was read, so the
/// walk down passes the link it would have matched: refused, with nothing
/// committed or put. With nothing said to be shipped, this refusal alone
/// keeps that from being taken as the histories having parted below every
/// link. Asked again, it is answered by what is left: found, where `shipped`
/// says it, and else refused for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn rows_forgotten_while_the_parting_is_looked_for_refuse_it() {
    for said in [true, false] {
        let Some(parted) = parted(false).await else {
            return;
        };
        let restored_to = parted.restored_to;
        if !said {
            let unsay = "UPDATE vellev.shipping SET shipped = NULL".to_string();
            run_on(parted.database_at(), unsay).await;
        }
        parted.stop().await;
        let hooked = parted.hooked(
            // The link of the lost history, the first the walk reads.
            format!("/links/{:020}.link", restored_to.0 + 1),
            Some(format!(
                "DELETE FROM vellev.commits WHERE position <= {}",
                restored_to.0
            )),
        );
        let parted = parted.over(hooked.clone()).await;
        let at = committed(parted.coordinator.as_ref()).await;
        let before = held(&parted.backups).await;
        let refused = parted.step(RequestId::generate()).await;
        not_restartable(refused, "trimmed while");
        assert!(hooked.statement.lock().unwrap().is_none(), "forgotten");
        assert_eq!(committed(parted.coordinator.as_ref()).await, at);
        assert_eq!(held(&parted.backups).await, before);

        let again = parted.step(RequestId::generate()).await;
        match said {
            true => assert_eq!(again.unwrap().shared, restored_to),
            false => not_restartable(again, "are trimmed"),
        }
    }
}

/// A step cut after its checkpoint, another made in its place, and the
/// database restored again: the first, asked again, does not take its old
/// commit for the new stall, whether its break was put or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_cut_steps_old_commit_is_not_used_after_another_restore() {
    for break_put in [false, true] {
        let Some(parted) = parted(false).await else {
            return;
        };
        let request = RequestId::generate();
        refuse_rebase(&parted.database).await;
        let failed = parted.step(request).await;
        assert!(failed.is_err(), "{failed:?}");
        let cut_at = committed(parted.coordinator.as_ref()).await;
        allow_rebase(&parted.database).await;
        if !break_put {
            let record = records(&parted.backups).await;
            parted.backups.delete(&record[0]).await.unwrap();
        }
        let other = parted.step(RequestId::generate()).await.unwrap();
        assert!(other.base > cut_at);
        parted.tenant.write(vec![note(50)]).await.unwrap();
        parted.ships_from(other.base).await;
        let copied = committed(parted.coordinator.as_ref()).await;
        parted.stop().await;
        parted.database.back_up_as(Slot::Second).await;
        let backups = parted.backups.clone();
        let parted = parted.over(backups).await;
        for n in 51..=52 {
            parted.tenant.write(vec![note(n)]).await.unwrap();
        }
        parted.node.ship_due().await.unwrap();
        parted.stop().await;
        let parted = parted.put_back(true, 53, "T8: ").await;

        let made = parted.step(request).await.unwrap();
        assert_eq!(made.shared, copied, "{break_put}");
        assert!(made.base > other.base, "{break_put}: {made:?}");
        parted.tenant.write(vec![note(54)]).await.unwrap();
        parted.ships_from(made.base).await;

        // And a break that would end before it is not put.
        let run = parted.coordinator.shipping(&key("acme")).await.unwrap();
        let identity = parted.coordinator.identity(&id("acme")).await.unwrap();
        let timeline = Shipper::new(
            parted.store.clone(),
            parted.backups.clone(),
            parted.coordinator.clone(),
            key("acme"),
            identity.unwrap().lineage,
            parted.coordinator.cluster().await.unwrap(),
        )
        .timeline(run.incarnation);
        let before = held(&parted.backups).await;
        let backwards = Break {
            after: LogPosition(13),
            before: LogPosition(10),
        };
        let refused = breaks::put(&parted.backups, &timeline, backwards).await;
        assert!(refused.is_err());
        assert_eq!(held(&parted.backups).await, before);
    }
}

/// The commit at `shipped`, its row forgotten, is the head committed: it is
/// shared if the link is of that very commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_head_committed_says_whether_what_is_shipped_is_shared() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let restored_to = parted.restored_to;
    // Put back once more and nothing written: the head is the commit shipped.
    parted.stop().await;
    parted.database.restore().await;
    let backups = parted.backups.clone();
    let parted = parted.over(backups).await;
    assert_eq!(committed(parted.coordinator.as_ref()).await, restored_to);
    parted.forget_rows_to(restored_to).await;
    let found = parted.parting(restored_to).await.unwrap().unwrap();
    assert_eq!(found.shared, restored_to);
    // Written since, at a position the lost history has a link of.
    parted.tenant.write(vec![note(10)]).await.unwrap();
    let noted = LogPosition(restored_to.0 + 1);
    parted.forget_rows_to(noted).await;
    let found = parted.parting(noted).await.unwrap();
    assert!(
        matches!(&found, Err(why) if why.contains("is not of the database's history")),
        "{found:?}"
    );
}

/// The log after `shipped` says whether it is shared only if it is there, is
/// whole, and is of that position.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_log_after_what_is_shipped_is_read_whole_before_it_is_believed() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let restored_to = parted.restored_to;
    parted.tenant.write(vec![note(60)]).await.unwrap();
    let acme = key("acme");
    let run = parted.coordinator.shipping(&acme).await.unwrap();
    let rows = parted
        .coordinator
        .commits_after(&acme, run.incarnation, restored_to, 2)
        .await
        .unwrap();
    let (next, later) = (rows[0].head.0.clone(), rows[1].head.0.clone());
    parted.forget_rows_to(restored_to).await;
    let found = parted.parting(restored_to).await.unwrap().unwrap();
    assert_eq!(found.shared, restored_to);

    let whole = parted.store.get(&next).await.unwrap();
    let mut damaged = whole.to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    parted.store.put(&next, damaged.into()).await.unwrap();
    let found = parted.parting(restored_to).await;
    assert!(
        matches!(found, Err(StorageError::Corrupt { .. })),
        "{found:?}"
    );

    let other = parted.store.get(&later).await.unwrap();
    parted.store.put(&next, other).await.unwrap();
    let found = parted.parting(restored_to).await.unwrap();
    assert!(
        matches!(&found, Err(why) if why.contains("of another position")),
        "{found:?}"
    );

    parted.store.delete(&next).await.unwrap();
    let found = parted.parting(restored_to).await.unwrap();
    assert!(
        matches!(&found, Err(why) if why.contains("the log after it is missing")),
        "{found:?}"
    );

    // And the row of the position after it, forgotten too.
    parted.store.put(&next, whole).await.unwrap();
    parted.forget_rows_to(LogPosition(restored_to.0 + 1)).await;
    let found = parted.parting(restored_to).await.unwrap();
    assert!(
        matches!(&found, Err(why) if why.contains("no commit row is kept for the position after")),
        "{found:?}"
    );
}

/// The database went back to before every link: none is said to be shared,
/// and no restore of one is offered.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn where_no_link_is_of_the_databases_history_none_is_said_to_be_shared() {
    let Some(parted) = parted(false).await else {
        return;
    };
    for statement in [
        "UPDATE vellev.commits SET head = head || 'x'",
        "UPDATE vellev.shipping SET shipped = NULL",
    ] {
        run_on(parted.database_at(), statement.to_string()).await;
    }
    let made = parted.step(RequestId::generate()).await.unwrap();
    assert_eq!(made.shared, LogPosition(0));
    let said = |refused: Result<ShippedRestored, NodeError>, what: &str| {
        assert!(
            matches!(
                &refused,
                Err(NodeError::Storage(StorageError::NotShipped { reason }))
                    if reason.contains(what)
            ),
            "{what}: {refused:?}"
        );
    };
    let refused = parted.restored(ShippedPoint::Latest).await;
    said(refused, "no earlier position can be asked for");
    parted.tenant.write(vec![note(50)]).await.unwrap();
    parted.ships_from(made.base).await;
    let refused = parted
        .restored(ShippedPoint::Position(parted.restored_to))
        .await;
    let offered = format!(
        "Can be restored: nothing earlier, and position {} and later",
        made.base.0
    );
    said(refused, &offered);
}

/// A node of protocol 3 reads no breaks: while one runs, the step is not
/// made, nor a restore.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_node_of_protocol_3_holds_off_the_step_and_restores() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let old = NodeId::generate("old");
    // Written as a number: this protocol must stay past it.
    let versions = Versions {
        format: 1,
        protocol: 3,
    };
    parted.coordinator.announce(&old, versions).await.unwrap();
    let before = held(&parted.backups).await;
    let refused = parted.step(RequestId::generate()).await;
    not_restartable(refused, "older release");
    let refused = parted.restored(ShippedPoint::Latest).await;
    assert!(
        matches!(refused, Err(NodeError::OlderNode { .. })),
        "{refused:?}"
    );
    assert_eq!(held(&parted.backups).await, before);
    parted.coordinator.depart(&old).await.unwrap();
    parted.step(RequestId::generate()).await.unwrap();
}

/// A request id a restore was made under does not start shipping again.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_step_is_refused_under_the_id_of_another_request() {
    let Some(parted) = parted(false).await else {
        return;
    };
    let request = RequestId::generate();
    parted
        .node
        .restore_shipped(&id("acme"), ShippedPoint::Latest, request)
        .await
        .unwrap();
    let at = committed(parted.coordinator.as_ref()).await;
    let refused = parted.step(request).await;
    assert!(
        matches!(refused, Err(NodeError::Reused { .. })),
        "{refused:?}"
    );
    assert_eq!(committed(parted.coordinator.as_ref()).await, at);
}

/// One tenant's step, held part way, does not hold up another's.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn one_tenants_step_does_not_hold_up_anothers() {
    let Some(parted) = parted(false).await else {
        return;
    };
    made(&parted.node, "other").await;
    parted.stop().await;
    // No read of a link runs a statement here.
    let hooked = parted.hooked(String::new(), None);
    let parted = parted.over(hooked.clone()).await;
    hooked.breaks.hold_next();
    let node = parted.node.clone();
    let held_up = tokio::spawn(async move {
        node.restart_shipping(&id("acme"), RequestId::generate())
            .await
    });
    tokio::time::timeout(Duration::from_secs(30), hooked.breaks.wait_reached())
        .await
        .expect("held at the listing of breaks");
    let other_id = id("other");
    let other = parted
        .node
        .restart_shipping(&other_id, RequestId::generate());
    let other = tokio::time::timeout(Duration::from_secs(30), other)
        .await
        .expect("not held up");
    not_restartable(other, "no run of shipping has begun");
    hooked.breaks.release();
    held_up.await.unwrap().unwrap();
}

/// Refused, with nothing committed or put: a fork over one head, which is
/// damage; a fork at or below what is said to be shipped; another reason;
/// rows trimmed with nothing said to be shipped, or with the link of what
/// was shipped gone or unreadable; with what is said to be shipped a commit
/// of the history lost, or followed by a checkpoint; no row naming any link
/// up to what is said to be shipped; and a record that cannot be read, which
/// a restore does not take for no break either.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_step_is_refused_where_it_cannot_tell_what_happened() {
    for by in [
        "damage",
        "shipped past the fork",
        "another reason",
        "trimmed",
        "link missing",
        "link unreadable",
        "lost history",
        "checkpoint next",
        "no row matches",
        "unreadable",
    ] {
        let forked = by == "shipped past the fork";
        let Some(parted) = parted(forked).await else {
            return;
        };
        let why = match by {
            "damage" => Some(format!(
                "fork: the link at position {} is of another commit, differing in size",
                parted.restored_to.0
            )),
            "another reason" => Some("a file is corrupt".to_string()),
            _ => None,
        };
        if let Some(why) = why {
            let at = parted.database.options();
            let set = format!("UPDATE vellev.shipping SET stalled = '{why}'");
            run_on(at, set).await;
        }
        if by == "shipped past the fork" {
            let at = parted.database.options();
            let set = format!("UPDATE vellev.shipping SET shipped = {}", parted.newest.0);
            run_on(at, set).await;
        }
        if by == "lost history" || by == "checkpoint next" {
            // As a shipper caught by the restore would note it: the position
            // after what is shared, of which the link is the lost history's.
            let noted = parted.restored_to.0 + 1;
            assert!(noted < parted.newest.0);
            // The commit at `noted + 1`: a log, or a checkpoint.
            if by == "checkpoint next" {
                parted.tenant.flush().await.unwrap();
            } else {
                parted.tenant.write(vec![note(60)]).await.unwrap();
            }
            let at = committed(parted.coordinator.as_ref()).await;
            assert_eq!(at.0, noted + 1);
            // Noted as the shipper notes it, on the restored database, which
            // does not ask whether it has the commit. The stall stays `T8:`.
            let acme = key("acme");
            let run = parted.coordinator.shipping(&acme).await.unwrap();
            let base = run.base.unwrap().position;
            let noted = LogPosition(noted);
            parted
                .coordinator
                .note_shipped(&acme, run.incarnation, base, noted)
                .await
                .unwrap();
            parted
                .coordinator
                .raise_ship_cap(&acme, run.incarnation, base, noted)
                .await
                .unwrap();
            parted.forget_rows_to(noted).await;
        }
        if by == "no row matches" {
            let at = parted.database.options();
            let rename = format!(
                "UPDATE vellev.commits SET head = head || 'x' WHERE position <= {}",
                parted.restored_to.0
            );
            run_on(at, rename).await;
        }
        if by == "trimmed" || by.starts_with("link ") {
            let at = parted.database.options();
            let trim = format!(
                "DELETE FROM vellev.commits WHERE position <= {}",
                parted.restored_to.0
            );
            run_on(at, trim).await;
        }
        if by == "trimmed" {
            let at = parted.database.options();
            let unsay = "UPDATE vellev.shipping SET shipped = NULL".to_string();
            run_on(at, unsay).await;
        }
        if by == "link missing" {
            let named = format!("/links/{:020}.link", parted.restored_to.0);
            let shipped = held(&parted.backups).await;
            let link = shipped.iter().find(|(key, _)| key.ends_with(&named));
            parted.backups.delete(&link.unwrap().0).await.unwrap();
        }
        if by == "link unreadable" {
            let named = format!("/links/{:020}.link", parted.restored_to.0);
            let shipped = held(&parted.backups).await;
            let link = shipped.iter().find(|(key, _)| key.ends_with(&named));
            let junk = Bytes::from_static(b"?");
            parted.backups.put(&link.unwrap().0, junk).await.unwrap();
        }
        if by == "unreadable" {
            let shipped = held(&parted.backups).await;
            let link = shipped.iter().find(|(key, _)| key.contains("/links/"));
            let timeline = link.unwrap().0.split("links/").next().unwrap().to_string();
            let junk = format!("{timeline}breaks/{:020}", 1_000);
            parted
                .backups
                .put(&junk, Bytes::from_static(b"?"))
                .await
                .unwrap();
        }
        let at = committed(parted.coordinator.as_ref()).await;
        let before = held(&parted.backups).await;
        let refused = parted.step(RequestId::generate()).await;
        match by {
            "damage" => not_restartable(refused, "damage"),
            "another reason" => not_restartable(refused, "another reason"),
            "shipped past the fork" => not_restartable(refused, "is shipped"),
            "lost history" => not_restartable(refused, "is not of the database's history"),
            "checkpoint next" => not_restartable(refused, "is a checkpoint"),
            "no row matches" => not_restartable(refused, "no commit row names"),
            "trimmed" => not_restartable(refused, "trimmed"),
            "link missing" => not_restartable(refused, "no link is at position"),
            "link unreadable" => assert!(
                matches!(
                    refused,
                    Err(NodeError::Storage(StorageError::Corrupt { .. }))
                ),
                "{refused:?}"
            ),
            _ => {
                assert!(
                    matches!(
                        refused,
                        Err(NodeError::Storage(StorageError::Corrupt { .. }))
                    ),
                    "{refused:?}"
                );
                let refused = parted.restored(ShippedPoint::Latest).await;
                assert!(
                    matches!(
                        refused,
                        Err(NodeError::Storage(StorageError::Corrupt { .. }))
                    ),
                    "{refused:?}"
                );
            }
        }
        assert_eq!(committed(parted.coordinator.as_ref()).await, at, "{by}");
        assert_eq!(held(&parted.backups).await, before, "{by}");
    }
}

/// A run stalled because what it says is shipped is not the database's
/// commit (DW-1350), as a shipper caught by the database restore leaves it:
/// it noted the position after what both histories share, where the database
/// has another commit (`lost: the link ...`) or none (`lost: no commit ...`).
/// Started again, each is taken back past the links, and the run ships on.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_run_stalled_for_a_shipped_commit_that_is_not_the_databases_is_started_again_and_ships_on(
) {
    for other_head in [true, false] {
        let Some(parted) = parted(false).await else {
            return;
        };
        let acme = key("acme");
        let noted = parted.restored_to.0 + 1;
        assert!(noted < parted.newest.0);
        // The database has a commit at `noted`, written since it was
        // restored: another head than the link's, of the history lost.
        assert_eq!(committed(parted.coordinator.as_ref()).await.0, noted);
        let run = parted.coordinator.shipping(&acme).await.unwrap();
        let base = run.base.unwrap().position;
        let noted = LogPosition(noted);
        // Noted as the shipper notes it on a database restored under it,
        // which then does not ask whether it has the commit.
        parted
            .coordinator
            .note_shipped(&acme, run.incarnation, base, noted)
            .await
            .unwrap();
        parted
            .coordinator
            .raise_ship_cap(&acme, run.incarnation, base, noted)
            .await
            .unwrap();
        let why = match other_head {
            true => format!(
                "lost: the link at position {}, which the run says is shipped, is of another \
                 commit than this database's there",
                noted.0
            ),
            false => {
                // Its history skipped the position: no row of it.
                let at = parted.database.options();
                let skip = format!("DELETE FROM vellev.commits WHERE position = {}", noted.0);
                run_on(at, skip).await;
                format!(
                    "lost: no commit at position {}, which the run says is shipped",
                    noted.0
                )
            }
        };
        let at = parted.database.options();
        let said = why.replace('\'', "''");
        let set = format!("UPDATE vellev.shipping SET stalled = '{said}'");
        run_on(at, set).await;

        let made = parted.step(RequestId::generate()).await.unwrap();
        // Where the histories parted is below the position noted, and the
        // run is based past every link.
        assert_eq!(made.shared, parted.restored_to, "{why}");
        assert!(made.base > parted.newest, "{made:?} {:?}", parted.newest);
        parted.tenant.write(vec![note(50)]).await.unwrap();
        parted.ships_from(made.base).await;
    }
}

/// A node on `database`, renewed as after any restore of it, with acme open.
async fn node_on(
    database: &Database,
    store: &Arc<Store>,
    backups: &Arc<dyn Blobs>,
) -> (Arc<PostgresCoordinator>, sqlx::PgPool, Node, Arc<Tenant>) {
    let (coordinator, pool) = database.coordinator().await;
    coordinator.renew_era().await.unwrap();
    let node = node_over(coordinator.clone(), store.clone(), shipping_to(backups));
    sound(&[&node]).await;
    let tenant = node.tenant(&id("acme")).await.unwrap();
    (coordinator, pool, node, tenant)
}

/// A run begun on a copy of the database from before any run, after a step:
/// it is based past every link shipped before the step, and inside its break.
struct BegunInside {
    _database: Database,
    coordinator: Arc<PostgresCoordinator>,
    node: Node,
    tenant: Arc<Tenant>,
    step: Restarted,
}

/// With `past`, a link is shipped past the break's end after the step.
async fn begun_inside_a_break(past: bool) -> Option<BegunInside> {
    let database = Database::new().await?;
    let store = Store::new();
    let backups: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let acme = key("acme");
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), shipping_to(&backups));
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.shutdown().await;
    pool.close().await;
    database.back_up().await;

    let (_, pool, node, _) = node_on(&database, &store, &backups).await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    node.shutdown().await;
    pool.close().await;
    database.back_up_as(Slot::Second).await;

    let (coordinator, pool, node, tenant) = node_on(&database, &store, &backups).await;
    for n in 2..=4 {
        tenant.write(vec![note(n)]).await.unwrap();
    }
    node.ship_due().await.unwrap();
    let newest = coordinator.shipping(&acme).await.unwrap().shipped.unwrap();
    node.shutdown().await;
    pool.close().await;
    database.restore_to(Slot::Second).await;

    // Writes pass the links before shipping looks, and the step ends a break
    // well past them.
    let (coordinator, pool, node, tenant) = node_on(&database, &store, &backups).await;
    let mut n = 10;
    while committed(coordinator.as_ref()).await.0 < newest.0 + 6 {
        tenant.write(vec![note(n)]).await.unwrap();
        n += 1;
    }
    node.ship_due().await.unwrap();
    let step = node
        .restart_shipping(&id("acme"), RequestId::generate())
        .await
        .unwrap();
    if past {
        tenant.write(vec![note(60)]).await.unwrap();
        node.ship_due().await.unwrap();
        let run = coordinator.shipping(&acme).await.unwrap();
        assert!(run.shipped >= Some(step.base), "{run:?} {step:?}");
    }
    node.shutdown().await;
    pool.close().await;
    database.restore().await;

    let (coordinator, _, node, tenant) = node_on(&database, &store, &backups).await;
    assert_eq!(coordinator.shipping(&acme).await.unwrap().base, None);
    let mut n = 100;
    while committed(coordinator.as_ref()).await <= newest {
        tenant.write(vec![note(n)]).await.unwrap();
        n += 1;
    }
    let flushed = tenant.flush().await.unwrap();
    assert!(
        newest < flushed && flushed < step.base,
        "{newest:?} {flushed:?} {step:?}"
    );
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    Some(BegunInside {
        _database: database,
        coordinator,
        node,
        tenant,
        step,
    })
}

/// A copy from before any run of shipping, put back after a step: the run
/// `begin` starts there is based past every link and below the break's end.
/// It stalls before shipping anything, and the step starts it past the break.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_run_begun_inside_a_break_stalls_and_the_step_starts_it_past() {
    let Some(inside) = begun_inside_a_break(false).await else {
        return;
    };
    let BegunInside {
        coordinator,
        node,
        tenant,
        step,
        ..
    } = &inside;
    let acme = key("acme");
    let run = coordinator.shipping(&acme).await.unwrap();
    let why = run.stalled.expect("stalled");
    assert!(why.starts_with("break: "), "{why}");
    assert_eq!(run.shipped, None);
    let inside = run.base.unwrap().position;
    assert!(inside < step.base, "{inside:?} {step:?}");

    let made = node
        .restart_shipping(&id("acme"), RequestId::generate())
        .await
        .unwrap();
    assert!(made.base >= step.base, "{made:?} {step:?}");
    tenant.write(vec![note(200)]).await.unwrap();
    node.ship_due().await.unwrap();
    let run = coordinator.shipping(&acme).await.unwrap();
    assert_eq!(run.stalled, None);
    assert_eq!(run.base.unwrap().position, made.base);
    assert_eq!(run.shipped, Some(committed(coordinator.as_ref()).await));
    let asked = ShippedPoint::Position(inside);
    let refused = node
        .restore_shipped(&id("acme"), asked, RequestId::generate())
        .await;
    not_covered(refused, "where the run was first based");
    let asked = ShippedPoint::Position(made.base);
    node.restore_shipped(&id("acme"), asked, RequestId::generate())
        .await
        .unwrap();
}

/// With links shipped past the break's end, the run begun inside it is one
/// the store is ahead of, and stalls as that: the newest of them can still be
/// taken back before shipping is started again.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_run_inside_a_break_with_links_past_it_stalls_as_the_store_ahead() {
    let Some(inside) = begun_inside_a_break(true).await else {
        return;
    };
    let run = inside.coordinator.shipping(&key("acme")).await.unwrap();
    let why = run.stalled.expect("stalled");
    assert!(why.starts_with("T8: "), "{why}");
    let latest = inside
        .node
        .restore_shipped(&id("acme"), ShippedPoint::Latest, RequestId::generate())
        .await
        .unwrap();
    assert!(
        latest.restored.restore.from >= inside.step.base,
        "{latest:?}"
    );
}

/// A run that has shipped, on a database put back to a copy taken before a
/// step and after what the step's break leaves out: it ships nothing on into
/// the break.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_run_that_has_shipped_does_not_ship_on_into_a_break() {
    let Some(database) = Database::new().await else {
        return;
    };
    let store = Store::new();
    let backups: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let acme = key("acme");
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), shipping_to(&backups));
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    node.shutdown().await;
    pool.close().await;
    database.back_up().await;

    let (coordinator, pool, node, tenant) = node_on(&database, &store, &backups).await;
    for n in 2..=4 {
        tenant.write(vec![note(n)]).await.unwrap();
    }
    node.ship_due().await.unwrap();
    let newest = coordinator.shipping(&acme).await.unwrap().shipped.unwrap();
    node.shutdown().await;
    pool.close().await;
    database.back_up_as(Slot::Second).await;
    database.restore().await;

    let (coordinator, pool, node, tenant) = node_on(&database, &store, &backups).await;
    let mut n = 10;
    while committed(coordinator.as_ref()).await.0 < newest.0 + 6 {
        tenant.write(vec![note(n)]).await.unwrap();
        n += 1;
    }
    node.ship_due().await.unwrap();
    let step = node
        .restart_shipping(&id("acme"), RequestId::generate())
        .await
        .unwrap();
    node.shutdown().await;
    pool.close().await;
    database.restore_to(Slot::Second).await;

    let (coordinator, _pool, node, tenant) = node_on(&database, &store, &backups).await;
    tenant.write(vec![note(100)]).await.unwrap();
    let at = committed(coordinator.as_ref()).await;
    assert!(newest < at && at < step.base, "{newest:?} {at:?} {step:?}");
    node.ship_due().await.unwrap();
    let run = coordinator.shipping(&acme).await.unwrap();
    let why = run.stalled.expect("stalled");
    assert!(why.starts_with("break: "), "{why}");
    assert_eq!(run.shipped, Some(newest));

    let made = node
        .restart_shipping(&id("acme"), RequestId::generate())
        .await
        .unwrap();
    assert!(made.base >= step.base, "{made:?} {step:?}");
    // Shared by this database and what was shipped, and inside the earlier
    // step's break all the same.
    assert!(step.shared < newest, "{newest:?} {step:?}");
    assert_eq!(made.shared, newest);
    tenant.write(vec![note(101)]).await.unwrap();
    node.ship_due().await.unwrap();
    let run = coordinator.shipping(&acme).await.unwrap();
    assert_eq!(run.stalled, None);
    assert_eq!(run.shipped, Some(committed(coordinator.as_ref()).await));
    let asked = ShippedPoint::Position(made.shared);
    let refused = node
        .restore_shipped(&id("acme"), asked, RequestId::generate())
        .await;
    not_covered(refused, "shared, and inside an earlier break");
}

/// The primary files lost and put back from the shipped log after a step,
/// on a database restored to before it: the run is based again at the
/// restore's checkpoint, past every link and below the break's end. It stalls
/// before shipping anything, and the step starts it past the break.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_run_based_again_inside_a_break_stalls_and_the_step_starts_it_past() {
    let Some(parted) = parted(true).await else {
        return;
    };
    let acme = key("acme");
    let mut parted = parted.copied_here().await;
    let copied = committed(parted.coordinator.as_ref()).await;
    assert!(copied > parted.newest);
    for n in 200..204 {
        parted.tenant.write(vec![note(n)]).await.unwrap();
    }
    let step = parted.step(RequestId::generate()).await.unwrap();

    parted.stop().await;
    parted.database.restore_to(Slot::Second).await;
    for file in parted.store.inner.list("acme/").await.unwrap() {
        parted.store.inner.delete(&file.key).await.unwrap();
    }
    let (coordinator, pool) = parted.database.coordinator().await;
    coordinator.renew_era().await.unwrap();
    let node = node_over(
        coordinator.clone(),
        parted.store.clone(),
        shipping_to(&parted.backups),
    );
    sound(&[&node]).await;
    (parted.coordinator, parted.pool, parted.node) = (coordinator, pool, node);
    let made = parted
        .restored(ShippedPoint::Position(parted.restored_to))
        .await
        .unwrap();
    let at = made.restored.position;
    assert!(
        parted.newest < at && at < step.base,
        "{:?} {at:?} {step:?}",
        parted.newest
    );
    parted.node.ship_due().await.unwrap();

    let run = parted.coordinator.shipping(&acme).await.unwrap();
    let why = run.stalled.expect("stalled");
    assert!(why.starts_with("break: "), "{why}");
    assert_eq!(run.shipped, None);
    assert_eq!(run.base.unwrap().position, at);

    let again = parted.step(RequestId::generate()).await.unwrap();
    assert_eq!(again.shared, parted.restored_to);
    assert!(again.base >= step.base, "{again:?} {step:?}");
    parted.tenant = parted.node.tenant(&id("acme")).await.unwrap();
    parted.tenant.write(vec![note(210)]).await.unwrap();
    parted.ships_from(again.base).await;
    let refused = parted.restored(ShippedPoint::Position(at)).await;
    not_covered(refused, "where the run was first based again");
    parted
        .restored(ShippedPoint::Position(again.base))
        .await
        .unwrap();
}

/// The same database restored under an open writer as in
/// `a_strong_read_is_not_answered_from_a_history_that_parted`, with the
/// writer's own position past what is committed: the case that needs the
/// holder besides the committed state. It is asked for in the one call that
/// reads the committed state, and not by a second one (DW-1190).
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_strong_read_past_the_committed_position_asks_the_coordinator_once() {
    let Some(database) = Database::new().await else {
        return;
    };
    let store = Store::new();
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), |_| {});
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.shutdown().await;
    pool.close().await;
    database.back_up().await;

    let (coordinator, _pool) = database.coordinator().await;
    let counting = Arc::new(Counting::over(coordinator));
    // No copy's poller reads the committed state while the read is counted.
    let a = node_over(counting.clone(), store.clone(), |settings| {
        settings.follow_every = Duration::from_secs(60 * 60);
    });
    let open = a.tenant(&id("acme")).await.unwrap();
    open.write(vec![note(2)]).await.unwrap();
    open.write(vec![note(5)]).await.unwrap();
    database.restore().await;

    let (coordinator, _pool) = database.coordinator().await;
    let b = node_over(coordinator.clone(), store, |_| {});
    let other = b.tenant(&id("acme")).await.unwrap();
    other.write(vec![note(3), note(4), note(6)]).await.unwrap();
    let committed = coordinator.committed(&key("acme")).await.unwrap().unwrap();
    assert_eq!(committed.generation, open.writer().lease().generation);
    assert!(committed.log_position < open.read(State::position));

    let before = (
        counting.committed_calls(),
        counting.holder_calls(),
        counting.held_calls(),
    );
    let read = a.reader(&id("acme"), Freshness::Strong).await.unwrap();
    assert_eq!(read.read(count), 4, "not answered from the writer");
    let after = (
        counting.committed_calls(),
        counting.holder_calls(),
        counting.held_calls(),
    );
    let (committed, holder, held) = (after.0 - before.0, after.1 - before.1, after.2 - before.2);
    // What DW-1190 promises of the writer's path: its one read of the
    // committed state and the holder together, and no read of the holder
    // beside it.
    assert_eq!(held, 1, "committed_held calls made by the read");
    assert_eq!(holder, 0, "holder calls made by the read");
    // The writer is refused (another node holds the lease), and the read goes
    // on to a copy, which reads the committed state twice for itself: once to
    // open the copy (`Inner::following`) and once to catch it up
    // (`Inner::caught_up`). A copy's poller reads it too, every `follow_every`
    // (a second by default), which could add one by chance: it is set to an
    // hour above, so that the count is the read's own.
    assert_eq!(
        committed, 2,
        "committed calls made by the read: opening the copy and catching it up"
    );
}
