//! DW-1190: a strong read on the node that writes a tenant asks the
//! coordinator once, for the committed state and the holder of the lease
//! together, and not a second time for the holder. When the writer is
//! refused, the read goes on to the copy path, which still makes two more
//! `committed` calls of its own: the calls of the whole read went from four
//! to three.

#[path = "../../vellev-storage/tests/counting/mod.rs"]
mod counting;

use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use counting::Counting;
use object_store::memory::InMemory;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Partition, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, Settings};
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::coordinator::{Coordinator, ManualClock, MemoryCoordinator, PartitionKey};
use vellev_storage::{Mutation, State};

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

fn count(state: &State) -> usize {
    state.count(&notes())
}

/// A strong read answered from the writer: the one call is the one
/// `committed_held`, and neither `committed` nor `holder` is called.
#[tokio::test]
async fn a_strong_read_on_the_writer_asks_the_coordinator_once() {
    let counting = Arc::new(Counting::over(Arc::new(MemoryCoordinator::default())));
    let node = Node::new(
        counting.clone(),
        Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        },
    );
    node.create_tenant(&id("acme")).await.unwrap();
    let tenant = node.tenant(&id("acme")).await.unwrap();
    tenant.write(vec![schema(), note(1)]).await.unwrap();

    let before = (
        counting.committed_calls(),
        counting.holder_calls(),
        counting.held_calls(),
    );
    let read = node.reader(&id("acme"), Freshness::Strong).await.unwrap();
    assert_eq!(read.read(count), 1);
    let after = (
        counting.committed_calls(),
        counting.holder_calls(),
        counting.held_calls(),
    );
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (0, 0, 1),
        "(committed, holder, committed_held) calls made by the read"
    );
}

/// The lease moves while a strong read waits: the read has had the committed
/// state and the holder answered, and is held there; another node takes the
/// lease (the first one's has run out) and commits; then the read goes on.
/// What it promises is everything committed when it arrived (`Freshness::
/// Strong`), so it must return those notes. It is not required to return the
/// later one.
#[tokio::test(start_paused = true)]
async fn a_strong_read_held_while_the_lease_moves_returns_what_was_committed_before_it() {
    let clock = Arc::new(ManualClock::starting_at(
        Utc.with_ymd_and_hms(2026, 10, 5, 9, 0, 0).unwrap(),
    ));
    let memory = Arc::new(MemoryCoordinator::new(clock.clone()));
    let counting = Arc::new(Counting::over(memory.clone()));
    let blobs = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let lease = Duration::from_secs(30);
    let node_over = |coordinator: Arc<dyn Coordinator>, node: NodeId| {
        Node::new(
            coordinator,
            blobs.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                warm: None,
                lease,
                ..Settings::new(node)
            },
        )
    };
    let second = NodeId::generate("second");
    let a = node_over(counting.clone(), NodeId::generate("first"));
    let b = node_over(memory.clone(), second.clone());

    a.create_tenant(&id("acme")).await.unwrap();
    let writer = a.tenant(&id("acme")).await.unwrap();
    writer.write(vec![schema(), note(1)]).await.unwrap();
    writer.write(vec![note(2)]).await.unwrap();

    let (reached, release) = counting.hold_next_held();
    let acme = id("acme");
    let reading = a.reader(&acme, Freshness::Strong);
    tokio::pin!(reading);
    tokio::select! {
        _ = &mut reading => panic!("the read was not held after the coordinator answered"),
        _ = reached.notified() => {}
    }

    // The first node's lease runs out, the second takes it and commits.
    clock.advance(lease * 2);
    let taken = b.tenant(&id("acme")).await.unwrap();
    taken.write(vec![note(3)]).await.unwrap();
    let key = PartitionKey {
        tenant: id("acme"),
        partition: Partition::DEFAULT,
    };
    assert_eq!(memory.holder(&key).await.unwrap(), Some(second));

    release.notify_one();
    let read = reading.await.unwrap();
    assert!(!read.follows(), "the writer answered, not a copy");
    assert!(
        read.read(count) >= 2,
        "everything committed before the read arrived"
    );
}

/// The writer's own position is past the committed state the read was given:
/// the read is held after the coordinator has answered, and this node commits
/// once more. The committed state read is then behind the writer's, and only
/// the holder, read in the same call, says whether that is this node's own
/// commit (it holds the lease) or a history another node wrote on from. It
/// does hold it, so the writer answers, with the note written meanwhile. In
/// the held-lease test above the two positions are equal and the holder is
/// not used.
#[tokio::test]
async fn a_strong_read_with_the_writer_past_the_committed_state_is_answered_by_the_holder() {
    let counting = Arc::new(Counting::over(Arc::new(MemoryCoordinator::default())));
    let node = Node::new(
        counting.clone(),
        Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        },
    );
    node.create_tenant(&id("acme")).await.unwrap();
    let writer = node.tenant(&id("acme")).await.unwrap();
    writer.write(vec![schema(), note(1)]).await.unwrap();
    writer.write(vec![note(2)]).await.unwrap();
    let answered_at = writer.read(State::position);

    let (reached, release) = counting.hold_next_held();
    let acme = id("acme");
    let reading = node.reader(&acme, Freshness::Strong);
    tokio::pin!(reading);
    tokio::select! {
        _ = &mut reading => panic!("the read was not held after the coordinator answered"),
        _ = reached.notified() => {}
    }

    // This node commits again while the read waits, with the lease its own.
    writer.write(vec![note(3)]).await.unwrap();
    assert!(
        writer.read(State::position) > answered_at,
        "the writer is past the committed state the read was given"
    );

    release.notify_one();
    let read = reading.await.unwrap();
    assert!(
        !read.follows(),
        "the writer answered, as this node holds the lease"
    );
    assert_eq!(read.read(count), 3, "with the note written meanwhile");
}
