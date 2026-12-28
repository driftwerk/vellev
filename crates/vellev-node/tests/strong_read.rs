//! DW-1190: a strong read on the node that writes a tenant asks the
//! coordinator once, for the committed state and the holder of the lease
//! together, and not a second time for the holder. When the writer is
//! refused, the read goes on to the copy path, which still makes two more
//! `committed` calls of its own: the calls of the whole read went from four
//! to three.

#[path = "../../vellev-storage/tests/counting/mod.rs"]
mod counting;

use std::sync::Arc;

use counting::Counting;
use object_store::memory::InMemory;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, Settings};
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::coordinator::MemoryCoordinator;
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
