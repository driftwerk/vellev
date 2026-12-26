//! DW-997: a node notices that the coordinator's database was restored to
//! an earlier time, by the marks it puts in the primary store. The timed
//! round is never started here: rounds are run by hand, so that each gate is
//! proved apart from the timer.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::memory::InMemory;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::sync::Semaphore;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Partition, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{
    End, Freshness, Marked, Node, NodeError, Settings, ShippedPoint, Tenant, LOOKED_OVER_EVERY,
};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{
    Coordinator, LogPosition, ManualClock, MemoryCoordinator, PartitionKey, PostgresCoordinator,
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

/// A scratch database that can be copied and put back to the copy.
struct Database {
    admin: PgConnectOptions,
    name: String,
    copy: String,
}

impl Database {
    async fn new() -> Option<Self> {
        let Ok(url) = std::env::var("VELLEV_TEST_DATABASE_URL") else {
            eprintln!("VELLEV_TEST_DATABASE_URL is not set; skipping a Postgres node test");
            return None;
        };
        let name = format!(
            "vellev_scratch_{}_{}",
            chrono::Utc::now().timestamp(),
            uuid::Uuid::new_v4().simple()
        );
        let database = Self {
            admin: PgConnectOptions::from_str(&url).unwrap(),
            copy: format!("{name}_copy"),
            name,
        };
        database
            .run(&format!("CREATE DATABASE {}", database.name))
            .await;
        Some(database)
    }

    async fn run(&self, statement: &str) {
        run_on(self.admin.clone(), statement.to_string()).await;
    }

    /// A coordinator on it, and its pool, to be closed before the database
    /// is copied or dropped.
    async fn coordinator(&self) -> (Arc<PostgresCoordinator>, sqlx::PgPool) {
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(self.admin.clone().database(&self.name))
            .await
            .unwrap();
        let coordinator = PostgresCoordinator::with_pool(pool.clone()).await.unwrap();
        (Arc::new(coordinator), pool)
    }

    /// Back it up: with no connection to it open.
    async fn back_up(&self) {
        self.run(&format!(
            "CREATE DATABASE {} TEMPLATE {}",
            self.copy, self.name
        ))
        .await;
    }

    /// Put it back to the copy, sequences and all.
    async fn restore(&self) {
        self.run(&format!("DROP DATABASE {} WITH (FORCE)", self.name))
            .await;
        self.run(&format!(
            "CREATE DATABASE {} TEMPLATE {}",
            self.name, self.copy
        ))
        .await;
    }
}

async fn run_on(admin: PgConnectOptions, statement: String) {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(admin)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(statement))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

impl Drop for Database {
    fn drop(&mut self) {
        let admin = self.admin.clone();
        let names = [self.name.clone(), self.copy.clone()];
        // From a runtime of its own: the test's cannot be blocked on.
        let dropped = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            for name in names {
                let statement = format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)");
                runtime.block_on(run_on(admin.clone(), statement));
            }
        });
        let _ = dropped.join();
    }
}

/// The one that matters: a database copied, written past, and put back
/// without a renewal.
#[tokio::test]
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
#[tokio::test]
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
                let drop = "ALTER TABLE vellev.cluster DROP COLUMN mark".to_string();
                run_on(database.admin.clone().database(&database.name), drop).await;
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
#[tokio::test]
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

/// A restore to a point after the last round is not noticed: the limit.
#[tokio::test]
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
    database.restore().await;

    let (coordinator, _pool) = database.coordinator().await;
    let node = node_over(coordinator, store, |_| {});
    sound(&[&node]).await;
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

#[tokio::test]
async fn shipping_is_started_again_after_a_restored_database_leaves_the_store_ahead() {
    restored_then_started_again(false, false).await;
}

#[tokio::test]
async fn shipping_is_started_again_after_writes_to_a_restored_database_fork_the_run() {
    restored_then_started_again(true, false).await;
}

/// The step stopped after its record is put and before the run is based
/// again, here by a database that refuses the new base, and asked again.
#[tokio::test]
async fn shipping_is_started_again_after_a_step_cut_between_the_record_and_the_re_base() {
    restored_then_started_again(false, true).await;
}

/// DW-1139: a database restored under a tenant whose links reach past the
/// restored position, its files intact. Shipping stalls, as the store being
/// ahead or, where writes passed the links before it looked (`forked`), as a
/// fork. The operator's step starts it again: nothing shipped is deleted or
/// changed, and no restore answers for the positions between the histories.
/// Then the database is restored a second time, to before both.
async fn restored_then_started_again(forked: bool, cut: bool) {
    let Some(database) = Database::new().await else {
        return;
    };
    let store = Store::new();
    let backups: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let shipping = |settings: &mut Settings| {
        settings.backups = Some(backups.clone());
        settings.backups_scheduled = false;
        settings.shipping = true;
    };

    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator, store.clone(), shipping);
    sound(&[&node]).await;
    made(&node, "acme").await;
    node.begin_shipping().await.unwrap();
    node.ship_due().await.unwrap();
    node.shutdown().await;
    pool.close().await;
    database.back_up().await;

    // Written and shipped after the copy, and then lost to the database.
    let (coordinator, pool) = database.coordinator().await;
    let node = node_over(coordinator.clone(), store.clone(), shipping);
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
    let refused = node.restart_shipping(&id("acme")).await;
    assert!(!matches!(refused, Ok(true)), "{refused:?}");
    assert_eq!(coordinator.shipping(&key("acme")).await.unwrap(), run);
    assert_eq!(held(&backups).await, before);
    sound(&[&node]).await;
    drop(tenant);
    node.shutdown().await;
    pool.close().await;
    database.restore().await;

    let (coordinator, pool) = database.coordinator().await;
    coordinator.renew_era().await.unwrap();
    let node = node_over(coordinator.clone(), store.clone(), shipping);
    sound(&[&node]).await;
    let restored_to = committed(coordinator.as_ref()).await;
    assert!(restored_to < newest, "{restored_to:?} {newest:?}");
    let tenant = node.tenant(&id("acme")).await.unwrap();
    assert_eq!(tenant.read(count), 1, "the files are intact");
    tenant.write(vec![note(10)]).await.unwrap();
    let mut written = 2;
    while forked && committed(coordinator.as_ref()).await <= newest {
        tenant.write(vec![note(9 + written)]).await.unwrap();
        written += 1;
    }
    assert_eq!(forked, committed(coordinator.as_ref()).await > newest);
    node.ship_due().await.unwrap();
    let why = coordinator.shipping(&key("acme")).await.unwrap().stalled;
    let why = why.expect("stalled");
    let starts = if forked { "fork:" } else { "T8:" };
    assert!(why.starts_with(starts), "{why}");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let between = chrono::Utc::now();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let current = tenant.read(count);
    let before = held(&backups).await;
    if cut {
        let refuse = [
            "CREATE FUNCTION vellev.no_rebase() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'cut here'; END $$",
            "CREATE TRIGGER no_rebase BEFORE UPDATE OF ship_base ON vellev.partitions \
             FOR EACH ROW EXECUTE FUNCTION vellev.no_rebase()",
        ];
        for statement in refuse {
            let at = database.admin.clone().database(&database.name);
            run_on(at, statement.to_string()).await;
        }
        let failed = node.restart_shipping(&id("acme")).await;
        assert!(
            failed.is_err(),
            "the step is cut at the re-base: {failed:?}"
        );
        let objects = held(&backups).await;
        assert!(objects.iter().any(|(key, _)| key.contains("/breaks/")));
        let stalled = coordinator.shipping(&key("acme")).await.unwrap().stalled;
        assert!(stalled.is_some());
        let at = database.admin.clone().database(&database.name);
        let allow = "DROP TRIGGER no_rebase ON vellev.partitions".to_string();
        run_on(at, allow).await;
    }
    assert!(
        node.restart_shipping(&id("acme")).await.unwrap(),
        "the run is started again (forked: {forked})"
    );
    // Before the new base's link ships, the latest is not quietly the last
    // position both histories share: it is refused, and names it.
    let acme = id("acme");
    let asked = ShippedPoint::Latest;
    let refused = node.restore_shipped(&acme, asked, RequestId::generate());
    let refused = refused.await;
    let named = format!("position {}", restored_to.0);
    assert!(
        matches!(
            &refused,
            Err(NodeError::Storage(StorageError::NotShipped { reason }))
                if reason.contains(&named)
        ),
        "{refused:?}"
    );
    tenant.write(vec![note(20)]).await.unwrap();
    node.ship_due().await.unwrap();
    let run = coordinator.shipping(&key("acme")).await.unwrap();
    assert_eq!(run.stalled, None);
    let base = run.base.unwrap().position;
    assert!(base > newest, "{base:?} {newest:?}");
    assert_eq!(run.shipped, Some(committed(coordinator.as_ref()).await));
    let after = held(&backups).await;
    assert!(before.iter().all(|object| after.contains(object)));

    // A position of the history the database lost, and a moment in it.
    let lost = LogPosition(restored_to.0 + 1);
    let asked = ShippedPoint::Position(lost);
    let refused = node.restore_shipped(&acme, asked, RequestId::generate());
    not_covered(refused.await, "a position");
    let asked = ShippedPoint::At(between);
    let refused = node.restore_shipped(&acme, asked, RequestId::generate());
    not_covered(refused.await, "a moment");

    let latest = node
        .restore_shipped(&id("acme"), ShippedPoint::Latest, RequestId::generate())
        .await
        .unwrap();
    assert!(latest.restored.restore.from >= base);
    let tenant = node.tenant(&id("acme")).await.unwrap();
    assert_eq!(tenant.read(count), current + 1);

    // From before the histories split: restored as before.
    let asked = ShippedPoint::Position(restored_to);
    node.restore_shipped(&acme, asked, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(node.tenant(&acme).await.unwrap().read(count), 1);

    // Restored again, to the same copy: the history the first step
    // started is now lost to the database too.
    drop(tenant);
    node.shutdown().await;
    pool.close().await;
    database.restore().await;
    let (coordinator, _pool) = database.coordinator().await;
    coordinator.renew_era().await.unwrap();
    let node = node_over(coordinator.clone(), store.clone(), shipping);
    sound(&[&node]).await;
    assert_eq!(committed(coordinator.as_ref()).await, restored_to);
    let tenant = node.tenant(&acme).await.unwrap();
    tenant.write(vec![note(30)]).await.unwrap();
    node.ship_due().await.unwrap();
    let why = coordinator.shipping(&key("acme")).await.unwrap().stalled;
    assert!(why.expect("stalled").starts_with("T8:"));
    let before = held(&backups).await;
    assert!(node.restart_shipping(&acme).await.unwrap());
    tenant.write(vec![note(31)]).await.unwrap();
    node.ship_due().await.unwrap();
    let run = coordinator.shipping(&key("acme")).await.unwrap();
    assert_eq!(run.stalled, None);
    assert!(run.base.unwrap().position > base);
    let after = held(&backups).await;
    assert!(before.iter().all(|object| after.contains(object)));
    for lost in [LogPosition(restored_to.0 + 1), base] {
        let asked = ShippedPoint::Position(lost);
        let refused = node.restore_shipped(&acme, asked, RequestId::generate());
        not_covered(refused.await, "after the second restore");
    }
    let asked = ShippedPoint::Position(restored_to);
    node.restore_shipped(&acme, asked, RequestId::generate())
        .await
        .unwrap();
    assert_eq!(node.tenant(&acme).await.unwrap().read(count), 1);
}
