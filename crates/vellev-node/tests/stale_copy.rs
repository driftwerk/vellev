//! DW-1190: a copy a node keeps for reads, found ahead of the committed
//! state, is let go if the database was restored to an earlier time, and
//! kept if it is only that the reading was made before another catch-up
//! moved the copy on. The memory coordinator stands behind a wrapper that
//! can say an earlier state, as a restored database does, or run something
//! between two answers, so that none of these needs Postgres.
//!
//! The same fault with the real database is in `mark.rs`.

#[path = "../../vellev-storage/tests/counting/mod.rs"]
mod counting;

use std::sync::Arc;
use std::time::Duration;

use counting::{Counting, Step};
use object_store::memory::InMemory;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Partition, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, NodeError, Settings};
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::coordinator::{
    Committed, Coordinator, Generation, MemoryCoordinator, PartitionKey,
};
use vellev_storage::{Mutation, State};

/// Polling is left out of the way, but for the test of it.
const HOUR: Duration = Duration::from_secs(3600);

fn id() -> TenantId {
    TenantId::new("acme").unwrap()
}

fn key() -> PartitionKey {
    PartitionKey {
        tenant: id(),
        partition: Partition::DEFAULT,
    }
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

fn count(state: &State) -> usize {
    state.count(&notes())
}

/// A node that writes `acme`, another that only reads it through
/// `counting`, and what the coordinator said at two earlier points.
struct Rig {
    writer: Node,
    reader: Node,
    counting: Arc<Counting>,
    /// After one note.
    one: Committed,
    /// After two.
    two: Committed,
    /// After four, which is what the copy opened by the reader holds.
    latest: Committed,
}

async fn rig(follow_every: Duration) -> Rig {
    let memory = Arc::new(MemoryCoordinator::default());
    let counting = Arc::new(Counting::over(memory.clone()));
    let blobs = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let node = |coordinator: Arc<dyn Coordinator>| {
        Node::new(
            coordinator,
            blobs.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                warm: None,
                follow_every,
                follow_idle: 24 * HOUR,
                ..Settings::new(NodeId::generate("node"))
            },
        )
    };
    let writer = node(memory.clone());
    let reader = node(counting.clone());
    writer.create_tenant(&id()).await.unwrap();
    write(&writer, vec![schema(), note(1)]).await;
    let one = memory.committed(&key()).await.unwrap().unwrap();
    write(&writer, vec![note(2)]).await;
    let two = memory.committed(&key()).await.unwrap().unwrap();
    write(&writer, vec![note(3), note(4)]).await;
    let latest = memory.committed(&key()).await.unwrap().unwrap();
    Rig {
        writer,
        reader,
        counting,
        one,
        two,
        latest,
    }
}

async fn write(writer: &Node, mutations: Vec<Mutation>) {
    let tenant = writer.tenant(&id()).await.unwrap();
    tenant.write(mutations).await.unwrap();
}

impl Rig {
    /// A strong read on the reading node.
    async fn strong(&self) -> vellev_node::Reader {
        self.reader
            .reader(&id(), Freshness::Strong)
            .await
            .expect("a strong read is answered")
    }

    /// How many copies the reading node has let go as ahead of the
    /// committed state, and opened, since it started.
    fn reopened_and_opened(&self) -> (u64, u64) {
        (self.reader.copies_reopened(), self.reader.opens().copies)
    }
}

/// The reading is older than the copy for a moment only: another catch-up
/// moved the copy on after the second reading was answered. The copy is the
/// one the node had, nothing is counted, and the read is answered from it.
#[tokio::test(start_paused = true)]
async fn a_copy_moved_on_after_the_second_reading_was_answered_is_kept() {
    let rig = rig(HOUR).await;
    let held = rig.strong().await;
    assert_eq!(held.read(count), 4);
    assert_eq!(rig.reopened_and_opened(), (0, 1));

    // The first reading is of an earlier state, which the copy is ahead of.
    // The second is the true one; but after it is answered, a commit lands
    // and another read catches the copy up with it.
    let (writer, reader) = (rig.writer.clone(), rig.reader.clone());
    let moved_on: counting::Run = Box::new(move || {
        Box::pin(async move {
            write(&writer, vec![note(5)]).await;
            reader.reader(&id(), Freshness::Strong).await.unwrap();
        })
    });
    rig.counting
        .script_committed(vec![Step::Say(rig.two.clone()), Step::After(moved_on)]);

    let read = rig.strong().await;
    assert!(held.same_copy(&read), "the copy was let go");
    assert_eq!(read.read(count), 5);
    assert_eq!(rig.reopened_and_opened(), (0, 1));
}

/// The same, with the copy moved on between the first reading and the
/// second: the second is at or above where the copy stood, and the copy
/// follows it.
#[tokio::test(start_paused = true)]
async fn a_copy_moved_on_between_the_two_readings_is_kept() {
    let rig = rig(HOUR).await;
    let held = rig.strong().await;
    assert_eq!(held.read(count), 4);

    let (writer, reader) = (rig.writer.clone(), rig.reader.clone());
    let moved_on: counting::Run = Box::new(move || {
        Box::pin(async move {
            write(&writer, vec![note(5)]).await;
            reader.reader(&id(), Freshness::Strong).await.unwrap();
        })
    });
    rig.counting
        .script_committed(vec![Step::Say(rig.two.clone()), Step::Before(moved_on)]);

    let read = rig.strong().await;
    assert!(held.same_copy(&read), "the copy was let go");
    assert_eq!(read.read(count), 5);
    assert_eq!(rig.reopened_and_opened(), (0, 1));
}

/// A database restored to an earlier time, and written on from there, leaves
/// the copy ahead of what is committed. Read twice, the committed state is
/// below where the copy stood: the copy is let go, and the read gets the
/// restored rows. Within the minute it is not let go again, and the read is
/// refused; after the minute it is.
#[tokio::test(start_paused = true)]
async fn a_copy_ahead_of_a_restored_database_is_let_go_once_a_minute() {
    let rig = rig(HOUR).await;
    let held = rig.strong().await;
    assert_eq!(held.read(count), 4);

    rig.counting.answer_as(Some(rig.two.clone()));
    let read = rig.strong().await;
    assert_eq!(read.read(count), 2, "the old history was served");
    assert!(!held.same_copy(&read), "the copy was kept");
    assert_eq!(rig.reopened_and_opened(), (1, 2));

    // Made to happen again within the minute: the copy, now at two notes, is
    // ahead of a state with one.
    rig.counting.answer_as(Some(rig.one.clone()));
    tokio::time::advance(Duration::from_secs(30)).await;
    let refused = rig.reader.reader(&id(), Freshness::Strong).await;
    assert!(
        matches!(refused, Err(NodeError::Behind(_))),
        "{:?}",
        refused.map(drop)
    );
    assert_eq!(rig.reopened_and_opened(), (1, 2));
    // The copy is left as it was.
    assert_eq!(rig.reader.copies(), 1);

    tokio::time::advance(Duration::from_secs(31)).await;
    let read = rig.strong().await;
    assert_eq!(read.read(count), 1);
    assert_eq!(rig.reopened_and_opened(), (2, 3));
}

/// Two reads that find the same copy ahead at once are both answered, from
/// a copy opened afresh, and one letting go is counted.
#[tokio::test(start_paused = true)]
async fn two_reads_that_find_a_copy_ahead_at_once_let_it_go_once() {
    let rig = rig(HOUR).await;
    let held = rig.strong().await;
    assert_eq!(held.read(count), 4);

    rig.counting.answer_as(Some(rig.two.clone()));
    let tenant = id();
    let (first, second) = tokio::join!(
        rig.reader.reader(&tenant, Freshness::Strong),
        rig.reader.reader(&tenant, Freshness::Strong),
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_eq!(first.read(count), 2);
    assert_eq!(second.read(count), 2);
    assert_eq!(rig.reopened_and_opened(), (1, 2));
}

/// A copy of a generation above the committed one is ahead whatever its
/// position, and is let go too.
#[tokio::test(start_paused = true)]
async fn a_copy_one_generation_ahead_is_let_go_too() {
    let rig = rig(HOUR).await;
    let held = rig.strong().await;
    assert_eq!(held.read(count), 4);

    // The same position and the same files, of the generation before.
    assert!(rig.latest.generation.0 >= 1, "{:?}", rig.latest);
    let mut earlier = rig.latest.clone();
    earlier.generation = Generation(rig.latest.generation.0 - 1);
    rig.counting.answer_as(Some(earlier));

    let read = rig.strong().await;
    assert!(!held.same_copy(&read), "the copy was kept");
    assert_eq!(read.read(count), 4);
    assert_eq!(rig.reopened_and_opened(), (1, 2));
}

/// Nothing reads the tenant but the node's own following: it lets the copy
/// go, opens nothing, and a read of any freshness after it gets the restored
/// rows.
#[tokio::test(start_paused = true)]
async fn polling_alone_lets_a_copy_ahead_of_a_restored_database_go() {
    let rig = rig(Duration::from_secs(1)).await;
    let held = rig.strong().await;
    assert_eq!(held.read(count), 4);
    drop(held);
    assert_eq!(rig.reader.copies(), 1);

    rig.counting.answer_as(Some(rig.two.clone()));
    // Followed every second: the clock moves, and nothing else is asked.
    for _ in 0..100 {
        if rig.reader.copies_reopened() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(rig.reader.copies_reopened(), 1, "polling let nothing go");
    assert_eq!(rig.reader.copies(), 0, "polling opened a copy");
    assert_eq!(rig.reader.opens().copies, 1);

    let read = rig.reader.reader(&id(), Freshness::Eventual).await.unwrap();
    assert_eq!(read.read(count), 2, "the old history was served");
}
