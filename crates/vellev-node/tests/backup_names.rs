//! A backup asked for under a name, at the node: what answers the name
//! asked again, for how long, and what the repeat leaves alone.
//!
//! Stores and the coordinator in memory, and a clock that moves only when a
//! test says, shared by the coordinator and the node.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{Notify, Semaphore};

use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Node, NodeError, Settings};
use vellev_storage::backups::{Backup, Choices};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, ManualClock, MemoryCoordinator};
use vellev_storage::Mutation;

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

/// Two nodes of one cluster, sharing a store for backups and a clock.
struct Cluster {
    clock: Arc<ManualClock>,
    coordinator: Arc<MemoryCoordinator>,
    backups: Arc<dyn Blobs>,
    primary: Arc<dyn Blobs>,
}

impl Cluster {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::starting_at(
            chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2027, 1, 4, 9, 0, 0).unwrap(),
        ));
        let memory = || -> Arc<dyn Blobs> {
            Arc::new(ObjectBlobs::new(Arc::new(
                object_store::memory::InMemory::new(),
            )))
        };
        Self {
            coordinator: Arc::new(MemoryCoordinator::new(clock.clone())),
            clock,
            backups: memory(),
            primary: memory(),
        }
    }

    fn node(&self) -> Node {
        self.node_keeping(Duration::from_secs(35 * 24 * 60 * 60))
    }

    /// A node that keeps the backups it takes for `kept`.
    fn node_keeping(&self, kept: Duration) -> Node {
        self.node_on(self.backups.clone(), kept)
    }

    /// A node whose backups are kept in `store`, which is the cluster's or
    /// a wrapper of it.
    fn node_on(&self, store: Arc<dyn Blobs>, kept: Duration) -> Node {
        Node::new(
            self.coordinator.clone(),
            self.primary.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                warm: None,
                backups: Some(store),
                backups_scheduled: false,
                backups_kept: kept,
                clock: self.clock.clone(),
                flush_rows: 1_000_000,
                ..Settings::new(NodeId::generate("node"))
            },
        )
    }

    /// A node with `acme` written.
    async fn written(&self) -> Node {
        let node = self.node();
        node.create_tenant(&acme()).await.unwrap();
        let tenant = node.tenant(&acme()).await.unwrap();
        tenant.write(vec![schema(), note(1)]).await.unwrap();
        node
    }

    /// How long ago the coordinator says `acme` was last backed up.
    async fn age(&self) -> Duration {
        let ages = self.coordinator.backup_ages(1, Duration::ZERO).await;
        ages.unwrap().worst[0].1
    }
}

async fn backups(node: &Node) -> Vec<Backup> {
    node.backups(&acme()).await.unwrap()
}

#[tokio::test]
async fn a_name_answers_for_a_day_from_the_backup_and_is_free_after() {
    let cluster = Cluster::new();
    let node = cluster.written().await;
    let name = RequestId::generate();
    let first = node
        .back_up_as(&acme(), Choices::new(), name)
        .await
        .unwrap();

    cluster.clock.advance(Duration::from_secs(23 * 60 * 60));
    let within = node.back_up_as(&acme(), Choices::new(), name).await;
    assert_eq!(within.unwrap().id, first.id, "still answered at 23 hours");

    cluster.clock.advance(Duration::from_secs(2 * 60 * 60));
    let after = node
        .back_up_as(&acme(), Choices::new(), name)
        .await
        .unwrap();
    assert_ne!(after.id, first.id, "free again at 25 hours: a new backup");
    assert_eq!(backups(&node).await.len(), 2);
}

/// Two nodes ask for one name at once, the second while the first is
/// copying: one is told to ask again, and, asking again, is answered with
/// the one backup.
#[tokio::test]
async fn two_nodes_asking_at_once_under_one_name_make_one_backup() {
    let cluster = Cluster::new();
    let one = cluster.written().await;
    let other = cluster.node();
    let name = RequestId::generate();

    let acme = acme();
    let (a, b) = tokio::join!(
        one.back_up_as(&acme, Choices::new(), name),
        other.back_up_as(&acme, Choices::new(), name)
    );
    let mut answered = Vec::new();
    for (node, first) in [(&one, a), (&other, b)] {
        match first {
            Ok(made) => answered.push(made),
            Err(NodeError::BackingUpAgain { .. }) => {
                let again = node.back_up_as(&acme, Choices::new(), name).await;
                answered.push(again.unwrap());
            }
            Err(other) => panic!("{other}"),
        }
    }
    assert_eq!(answered[0].id, answered[1].id);
    assert_eq!(backups(&one).await.len(), 1);
}

/// A repeat answered from the record takes no claim to note a backup made:
/// the schedule goes by the first backup, not the repeat.
#[tokio::test]
async fn a_repeat_does_not_move_when_the_tenant_was_last_backed_up() {
    let cluster = Cluster::new();
    let node = cluster.written().await;
    let name = RequestId::generate();
    node.back_up_as(&acme(), Choices::new(), name)
        .await
        .unwrap();
    cluster.clock.advance(Duration::from_secs(60 * 60));
    assert_eq!(cluster.age().await, Duration::from_secs(60 * 60));

    node.back_up_as(&acme(), Choices::new(), name)
        .await
        .unwrap();
    assert_eq!(
        cluster.age().await,
        Duration::from_secs(60 * 60),
        "a repeat is no backup made"
    );

    // A backup that is made does move it.
    node.back_up(&acme()).await.unwrap();
    assert_eq!(cluster.age().await, Duration::ZERO);
}

/// A name asked again with other settings is refused, and the backup it
/// was first made for stays the answer to its own settings.
#[tokio::test]
async fn a_name_asked_with_other_settings_is_refused_at_the_node() {
    let cluster = Cluster::new();
    let node = cluster.written().await;
    let name = RequestId::generate();
    let first = node
        .back_up_as(&acme(), Choices::new(), name)
        .await
        .unwrap();

    let other: Choices = [(notes(), true)].into();
    let refused = node.back_up_as(&acme(), other, name).await;
    assert!(
        matches!(refused, Err(NodeError::ReusedBackup { .. })),
        "other settings are refused: {refused:?}"
    );
    let again = node.back_up_as(&acme(), Choices::new(), name).await;
    assert_eq!(again.unwrap().id, first.id);
    assert_eq!(backups(&node).await.len(), 1);
}

/// A backup whose tenant was never written to leaves no record, so its name
/// is not used: asked under a name, it says so as it does without one.
#[tokio::test]
async fn a_named_backup_of_a_tenant_with_nothing_committed_is_refused_as_empty() {
    let cluster = Cluster::new();
    let node = cluster.node();
    node.create_tenant(&acme()).await.unwrap();
    let refused = node
        .back_up_as(&acme(), Choices::new(), RequestId::generate())
        .await;
    assert!(matches!(refused, Err(NodeError::Empty(_))), "{refused:?}");
    assert!(backups(&node).await.is_empty());
}

/// A backup that pruning has removed no longer answers its name: the name
/// makes a new backup.
#[tokio::test]
async fn a_backup_pruned_no_longer_answers_its_name() {
    let cluster = Cluster::new();
    let node = cluster.node_keeping(Duration::from_secs(60));
    node.create_tenant(&acme()).await.unwrap();
    let tenant = node.tenant(&acme()).await.unwrap();
    tenant.write(vec![schema(), note(1)]).await.unwrap();
    let name = RequestId::generate();
    let first = node
        .back_up_as(&acme(), Choices::new(), name)
        .await
        .unwrap();

    // Past what is kept, a newer backup is the one pruning keeps.
    cluster.clock.advance(Duration::from_secs(10 * 60));
    node.back_up(&acme()).await.unwrap();
    let kept = backups(&node).await;
    assert!(kept.iter().all(|backup| backup.id != first.id), "{kept:?}");

    let again = node
        .back_up_as(&acme(), Choices::new(), name)
        .await
        .unwrap();
    assert_ne!(again.id, first.id, "the name makes a new backup");
}

/// The longest a test waits on another before it has failed.
const LIMIT: Duration = Duration::from_secs(60);

/// A backup store whose next listing of backup records, once armed, is read
/// and then held back until the test lets it go: what it returns is what
/// the store held when it was read, whatever is written meanwhile.
#[derive(Debug)]
struct Held {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
    /// Signalled once the listing is read and held.
    reached: Notify,
    /// What lets the listing go.
    release: Semaphore,
}

impl Held {
    fn new(inner: Arc<dyn Blobs>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            armed: AtomicBool::new(false),
            reached: Notify::new(),
            release: Semaphore::new(0),
        })
    }
}

#[async_trait]
impl Blobs for Held {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        let listed = self.inner.list(prefix).await;
        if prefix.contains("/records/") && self.armed.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            // Given up after the limit, so that a fault fails and does not hang.
            let released = tokio::time::timeout(LIMIT, self.release.acquire()).await;
            released
                .expect("the listing was not let go")
                .unwrap()
                .forget();
        }
        listed
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Whether the tenant's backup claim is free: taken, if it is, and let go.
async fn claim_is_free(cluster: &Cluster) -> bool {
    let probe = uuid::Uuid::new_v4();
    let hold = Duration::from_secs(60);
    let acme = acme();
    let taken = cluster.coordinator.claim_backup(&acme, probe, None, hold);
    let taken = taken.await.unwrap();
    if taken {
        let released = cluster.coordinator.release_backup(&acme, probe, false);
        released.await.unwrap();
    }
    taken
}

/// What the second look under the claim is for: a node looks for the name
/// and finds none; before it has the claim, another makes the backup under
/// the name. The look under the claim finds it, and the node answers with it
/// and makes none of its own.
///
/// `same` is whether the name is asked for again with the settings it was
/// made with; if not the node refuses it.
async fn made_between_the_look_and_the_claim(same: bool) {
    let cluster = Cluster::new();
    let first = cluster.written().await;
    let held = Held::new(cluster.backups.clone());
    let second = Arc::new(cluster.node_on(held.clone(), Duration::from_secs(35 * 24 * 60 * 60)));
    let name = RequestId::generate();
    let choices = match same {
        true => Choices::new(),
        false => [(notes(), true)].into(),
    };

    held.armed.store(true, Ordering::SeqCst);
    let asked = tokio::spawn({
        let second = second.clone();
        async move {
            let acme = acme();
            second.back_up_as(&acme, choices, name).await
        }
    });
    tokio::time::timeout(LIMIT, held.reached.notified())
        .await
        .expect("the node never looked for the name");
    // It has found no backup of the name; another makes one now.
    let made = first
        .back_up_as(&acme(), Choices::new(), name)
        .await
        .unwrap();
    cluster.clock.advance(Duration::from_secs(60 * 60));
    held.release.add_permits(1);

    let answered = tokio::time::timeout(LIMIT, asked)
        .await
        .expect("the node did not answer")
        .unwrap();
    match same {
        true => assert_eq!(
            answered.unwrap().id,
            made.id,
            "answered with the first node's backup"
        ),
        false => assert!(
            matches!(answered, Err(NodeError::ReusedBackup { .. })),
            "refused for other settings: {answered:?}"
        ),
    }
    assert_eq!(backups(&first).await.len(), 1, "one backup in all");
    assert!(claim_is_free(&cluster).await, "the claim is let go");
    // A repeat is no backup made: the schedule goes by the first.
    assert_eq!(
        cluster.age().await,
        Duration::from_secs(60 * 60),
        "a repeat is no backup made under the claim"
    );
}

#[tokio::test]
async fn a_backup_made_between_the_look_for_its_name_and_the_claim_is_answered() {
    made_between_the_look_and_the_claim(true).await;
}

#[tokio::test]
async fn a_backup_made_between_the_look_and_the_claim_refuses_the_name_for_other_settings() {
    made_between_the_look_and_the_claim(false).await;
}
