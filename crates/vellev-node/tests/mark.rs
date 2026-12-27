//! DW-997: a node notices that the coordinator's database was restored to
//! an earlier time, by the marks it puts in the primary store. The timed
//! round is never started here: rounds are run by hand, so that each gate is
//! proved apart from the timer.

mod database;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use database::{Database, Slot};
use object_store::memory::InMemory;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Partition, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{
    End, Freshness, Marked, Node, NodeError, Settings, Step, Tenant, LOOKED_OVER_EVERY,
};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{
    Coordinator, CoordinatorError, ManualClock, MemoryCoordinator, PartitionKey,
};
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
