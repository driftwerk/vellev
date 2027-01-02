//! DW-1244: can a backup clean-up delete a file another node's backup has
//! just reused?
//!
//! A file comes back into use when a tenant is restored to a point in its
//! window: the restored state names the old segments by the keys they had.
//! A clean-up that judged one unlisted before that may still be deleting it
//! as the next backup, finding the copy there, reuses it.
//!
//! The claims, their renewal and every `held` check are the node's own. The
//! backup store is a wrapper, which holds a listing or a delete where a test
//! says, and the tenant's own store one whose listing of the tenant can be
//! made to fail; nothing sleeps. All on made-up data in stores in memory,
//! which each test makes and only that test deletes from.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, TimeZone, Utc};
use futures::stream::{self, BoxStream, StreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::sync::{Notify, Semaphore};
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Node, NodeError, Settings};
use vellev_storage::backups::{Backup, Choices};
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

/// What a listing of everything the tenant's own store keeps of it comes to.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
enum Listing {
    #[default]
    Whole,
    /// Answered with an error.
    Fails,
    /// Ends in an error after its first file.
    CutShort,
}

/// The tenant's own store.
#[derive(Debug, Default)]
struct Primary {
    inner: InMemory,
    listing: Mutex<Listing>,
    /// How many times everything of the tenant was listed.
    asked: AtomicUsize,
}

impl std::fmt::Display for Primary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the tenant's store")
    }
}

#[async_trait]
impl ObjectStore for Primary {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let whole = self.inner.list(prefix);
        if prefix.map(Path::as_ref) != Some("acme") {
            return whole;
        }
        self.asked.fetch_add(1, Ordering::SeqCst);
        let failed = || {
            stream::iter([Err(object_store::Error::Generic {
                store: "primary",
                source: "the listing failed".into(),
            })])
        };
        match *self.listing.lock().unwrap() {
            Listing::Whole => whole,
            Listing::Fails => failed().boxed(),
            Listing::CutShort => whole.take(1).chain(failed()).boxed(),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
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
    /// The same, of the listings of the backed up files.
    files_listings: Mutex<Option<usize>>,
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
            files_listings: Mutex::default(),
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

    /// Whether this listing, one of those `counting` counts, is the one to
    /// hold.
    fn holds_this_listing(counting: &Mutex<Option<usize>>) -> bool {
        let mut listings = counting.lock().unwrap();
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
        let counting = if prefix.contains("/records/") {
            Some(&self.listings)
        } else if prefix.contains("/data/") {
            Some(&self.files_listings)
        } else {
            None
        };
        if counting.is_some_and(Self::holds_this_listing) {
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
    /// The tenant's own store, and the wrapper its listing fails through.
    primary: Arc<dyn Blobs>,
    own: Arc<Primary>,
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
        let own = Arc::new(Primary::default());
        let primary = Arc::new(ObjectBlobs::new(own.clone()));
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
            primary,
            own,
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

    /// Keep a file no record lists, under `name` in the tenant's part of
    /// the backup store, and in the tenant's own store too if
    /// `in_primary`. Returns where the backup store has it.
    async fn leftover(&self, name: &str, in_primary: bool) -> String {
        let file = format!("acme/{name}");
        let copy = kept_at(&self.first, &file);
        self.store
            .inner
            .put(&copy, Bytes::from_static(b"made up"))
            .await
            .unwrap();
        if in_primary {
            self.primary
                .put(&file, Bytes::from_static(b"made up"))
                .await
                .unwrap();
        }
        copy
    }

    /// The backed up files the backup store holds.
    async fn kept_files(&self) -> BTreeSet<String> {
        let listed = self.store.inner.list("_backups/acme/data/").await.unwrap();
        listed.into_iter().map(|listed| listed.key).collect()
    }

    /// The backups kept, by id, oldest first.
    async fn kept_ids(&self) -> Vec<uuid::Uuid> {
        let kept = self.writer.backups(&acme()).await.unwrap();
        kept.into_iter().map(|backup| backup.id).collect()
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

/// DW-1244's test A, with the claim gone before any delete is sent: the renewal asked
/// before each batch is what has to catch it, before the first, of records.
/// The files are still in the tenant's store, so no file of them is to go.
#[tokio::test]
async fn a_claim_that_changes_hands_after_the_second_listing_loses_no_file() {
    let case = Case::new().await;
    *case.store.listings.lock().unwrap() = Some(2);
    let node = case.pruning.clone();
    let mut pruning = tokio::spawn(async move { node.back_up(&acme()).await });
    tokio::select! {
        () = case.store.listed.notified() => {}
        ended = &mut pruning => panic!("it never listed the records twice: {ended:?}"),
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

/// Test A again, with a delete already sent as the claim changes hands, as a node
/// paused between asking for the claim and the store doing what it sent. The
/// delete is of a file the primary has not got, the only kind sent: the files
/// the next backup reuses are in the primary, and none is sent for them.
#[tokio::test]
async fn a_delete_in_flight_as_the_claim_changes_hands_loses_no_file() {
    let case = Case::new().await;
    let gone = case.leftover("0/gone/1", false).await;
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

    case.reused(&second, &third);
    assert!(
        !case.kept_ids().await.contains(&case.first.id),
        "nothing was pruned"
    );
    assert_eq!(case.faults().await, Vec::<String>::new());
    assert_eq!(*case.store.sent.lock().unwrap(), BTreeSet::from([gone]));
}

/// A delete given up on, the claim let go, the delete done later: before the
/// next backup looks at its files again, or after. The one delete given up on
/// is of a file the primary has not got, so no backup lists it whenever it
/// lands: what both cases hold the pass to is that it sends no other.
async fn timed_out(lands_before_the_look: bool) {
    let case = Case::new().await;
    let gone = case.leftover("0/gone/1", false).await;
    case.store.deleting(Deletes::TimeOut);
    let second = case.pruning.back_up(&acme()).await.unwrap();
    case.store.deleting(Deletes::Done);
    assert!(
        !case.kept_ids().await.contains(&case.first.id),
        "nothing was pruned"
    );

    case.restore(case.with).await;
    case.store
        .land_on_record
        .store(lands_before_the_look, Ordering::SeqCst);
    // No clock is moved: the other node takes the claim as it was let go.
    let third = case.other.back_up(&acme()).await.unwrap();
    case.store.land().await;

    case.reused(&second, &third);
    assert_eq!(case.faults().await, Vec::<String>::new());
    assert_eq!(*case.store.sent.lock().unwrap(), BTreeSet::from([gone]));
}

/// DW-1244's test B, landing as the new backup writes its record.
#[tokio::test]
async fn a_timed_out_delete_that_lands_before_the_new_backup_looks_again_loses_no_file() {
    timed_out(true).await;
}

/// Test B, landing after the new backup is done.
#[tokio::test]
async fn a_timed_out_delete_that_lands_after_the_new_backup_looked_again_loses_no_file() {
    timed_out(false).await;
}

/// What the primary still has stays, though no record lists it, as what a run
/// that failed left behind: in several partitions, and more than a thousand
/// files. Once the primary has deleted it, it goes. A store in memory lists
/// all at once; the storage tests list more than a page from S3.
#[tokio::test]
async fn an_unlisted_file_is_kept_while_the_primary_has_it_and_deleted_once_it_has_not() {
    let case = Case::new().await;
    let (mut held, mut gone) = (Vec::new(), Vec::new());
    for n in 0..1_500 {
        let partition = n % 3;
        held.push(case.leftover(&format!("{partition}/left/{n}"), true).await);
        gone.push(case.leftover(&format!("{partition}/gone/{n}"), false).await);
    }

    case.pruning.back_up(&acme()).await.unwrap();

    let kept = case.kept_files().await;
    let lost = held.iter().filter(|key| !kept.contains(*key)).count();
    assert_eq!(lost, 0, "deleted though the primary has them");
    let left = gone.iter().filter(|key| kept.contains(*key)).count();
    assert_eq!(left, 0, "kept though the primary has not got them");

    // As a clean of the primary does.
    for n in 0..1_500 {
        let file = format!("acme/{}/left/{n}", n % 3);
        case.primary.delete(&file).await.unwrap();
    }
    case.pruning.back_up(&acme()).await.unwrap();

    let kept = case.kept_files().await;
    let left = held.iter().filter(|key| kept.contains(*key)).count();
    assert_eq!(left, 0, "kept after the primary deleted them");
    assert_eq!(case.faults().await, Vec::<String>::new());
}

/// A pass that cannot list the tenant's own store whole deletes no file,
/// not even one the primary has not got.
async fn a_pass_without_the_primary_listing_deletes_no_file(listing: Listing) {
    let case = Case::new().await;
    let gone = case.leftover("0/gone/1", false).await;
    let before = case.kept_files().await;
    *case.own.listing.lock().unwrap() = listing;

    case.pruning.back_up(&acme()).await.unwrap();

    let kept = case.kept_files().await;
    let deleted: Vec<&String> = before.difference(&kept).collect();
    assert!(deleted.is_empty(), "deleted: {deleted:?}");
    assert!(
        case.kept_ids().await.contains(&case.first.id),
        "a record was forgotten"
    );
    assert!(
        case.own.asked.load(Ordering::SeqCst) > 0,
        "the primary was never listed"
    );

    *case.own.listing.lock().unwrap() = Listing::Whole;
    case.pruning.back_up(&acme()).await.unwrap();
    assert!(!case.kept_files().await.contains(&gone));
}

#[tokio::test]
async fn a_pass_whose_primary_listing_fails_deletes_no_file() {
    a_pass_without_the_primary_listing_deletes_no_file(Listing::Fails).await;
}

#[tokio::test]
async fn a_pass_whose_primary_listing_is_cut_short_deletes_no_file() {
    a_pass_without_the_primary_listing_deletes_no_file(Listing::CutShort).await;
}

/// A delete of a file the primary has not got, done late, harms nothing: no
/// restore can name that file again.
#[tokio::test]
async fn a_late_delete_of_a_file_the_primary_has_not_got_harms_no_backup() {
    let case = Case::new().await;
    let second = case.writer.back_up(&acme()).await.unwrap();
    let listed: BTreeSet<&String> = second.files().collect();
    let gone: Vec<&String> = case
        .first
        .files()
        .filter(|file| !listed.contains(file))
        .collect();
    assert!(!gone.is_empty());
    // As a clean of the primary does once the window has passed them.
    for file in &gone {
        case.primary.delete(file).await.unwrap();
    }
    case.store.deleting(Deletes::TimeOut);
    case.pruning.back_up(&acme()).await.unwrap();
    case.store.deleting(Deletes::Done);
    let sent = case.store.sent.lock().unwrap().clone();
    assert!(
        gone.iter()
            .all(|file| sent.contains(&kept_at(&case.first, file))),
        "{sent:?}"
    );

    let restored = case
        .writer
        .restore(&acme(), Point::Position(case.with), RequestId::generate())
        .await;
    assert!(restored.is_err(), "it names files that are gone");
    case.other.back_up(&acme()).await.unwrap();
    case.store.land().await;

    assert_eq!(case.faults().await, Vec::<String>::new());
}

/// Another node takes the claim before the record is written, as while this
/// one is paused: it records nothing as complete.
#[tokio::test]
async fn a_backup_whose_claim_another_node_took_is_not_recorded_as_complete() {
    let case = Case::new().await;
    // Its second listing of the files is the last look before the record.
    *case.store.files_listings.lock().unwrap() = Some(2);
    let node = case.pruning.clone();
    let mut backing_up = tokio::spawn(async move { node.back_up(&acme()).await });
    tokio::select! {
        () = case.store.listed.notified() => {}
        ended = &mut backing_up => panic!("it never listed the files twice: {ended:?}"),
    }

    case.wall.jump(PAST_A_CLAIM);
    let third = case.other.back_up(&acme()).await.unwrap();
    case.store.resume.add_permits(1);

    let ended = backing_up.await.unwrap();
    assert!(matches!(ended, Err(NodeError::ClaimLost(_))), "{ended:?}");
    assert_eq!(case.kept_ids().await, [case.first.id, third.id]);
}

/// A backup that leaves a collection out keeps its files under marked names:
/// what the primary has is asked by the names it has them under.
#[tokio::test]
async fn a_partial_backups_file_is_kept_while_the_primary_has_what_it_was_copied_from() {
    let primary = Arc::new(memory());
    let store = Arc::new(Store::new());
    let coordinator = Arc::new(MemoryCoordinator::new(Arc::new(Wall::new())));
    let node = |kept| node_on(coordinator.clone(), primary.clone(), store.clone(), kept);
    let (writer, pruning) = (node(Duration::from_secs(60 * 60)), node(Duration::ZERO));
    let drafts = CollectionName::new("drafts").unwrap();
    let Mutation::CreateCollection(mut also) = schema() else {
        unreachable!("the schema creates a collection");
    };
    also.name = drafts.clone();
    let Mutation::Upsert {
        id,
        properties,
        vector,
        ..
    } = note(2)
    else {
        unreachable!("a note is an upsert");
    };
    let draft = Mutation::Upsert {
        collection: drafts,
        id,
        properties,
        vector,
        only_if_version: None,
    };
    // A cluster writes partial backups only once every node in it reads
    // them, which a node learns by asking.
    let versions = writer.versions();
    let name = NodeId::generate("node");
    coordinator.announce(&name, versions).await.unwrap();
    coordinator.raise_format(versions.format).await.unwrap();
    writer.ready().await.unwrap();
    writer.create_tenant(&acme()).await.unwrap();
    let tenant = writer.tenant(&acme()).await.unwrap();
    tenant
        .write(vec![
            schema(),
            Mutation::CreateCollection(also),
            note(1),
            draft,
        ])
        .await
        .unwrap();
    tenant.flush().await.unwrap();
    let partial = writer
        .back_up_choosing(&acme(), Choices::from([(notes(), false)]))
        .await
        .unwrap();
    let marked: Vec<String> = partial
        .files()
        .filter(|file| file.contains(".lean"))
        .map(|file| kept_at(&partial, file))
        .collect();
    assert!(!marked.is_empty(), "{partial:?}");

    pruning.back_up(&acme()).await.unwrap();

    let kept = writer.backups(&acme()).await.unwrap();
    assert!(
        kept.iter().all(|backup| backup.id != partial.id),
        "nothing was pruned"
    );
    for key in &marked {
        store.inner.get(key).await.expect("a marked file is kept");
    }
}
