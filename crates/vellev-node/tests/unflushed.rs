//! The bounds on what a node holds across its tenants (DW-1052): the bytes
//! of unflushed rows, the measured memory past which writes are refused, and
//! the room a merge needs to be begun.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{AnonBytes, HardLine, Node, NodeError, Settings, Tenant};
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::coordinator::MemoryCoordinator;
use vellev_storage::{Mutation, State};

/// What the memory is said to be.
#[derive(Debug, Default)]
struct Measure(AtomicU64);

impl AnonBytes for Measure {
    fn anon(&self) -> Option<u64> {
        Some(self.0.load(Ordering::SeqCst))
    }
}

fn node_with(set: impl FnOnce(&mut Settings)) -> Node {
    let blobs = ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new()));
    let mut settings = Settings {
        warm: None,
        ..Settings::new(NodeId::generate("node"))
    };
    set(&mut settings);
    Node::new(
        Arc::new(MemoryCoordinator::default()),
        Arc::new(blobs),
        Arc::new(Embedders::new(EmbedSettings::default())),
        settings,
    )
}

fn notes() -> Mutation {
    Mutation::CreateCollection(Box::new(Collection {
        name: CollectionName::new("notes").unwrap(),
        properties: vec![Property::new("title", DataType::Text).searchable()],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "stand-in".into(),
            dimensions: 256,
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

/// A row of a little over a kibibyte.
fn note(n: u128) -> Mutation {
    Mutation::Upsert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        properties: serde_json::json!({ "title": "a note" })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0; 256]),
        only_if_version: None,
    }
}

async fn tenant(node: &Node, name: &str) -> Arc<Tenant> {
    let id = TenantId::new(name).unwrap();
    node.create_tenant(&id).await.unwrap();
    let tenant = node.tenant(&id).await.unwrap();
    tenant.write(vec![notes()]).await.unwrap();
    tenant
}

async fn written(tenant: &Tenant, rows: std::ops::Range<u128>) {
    tenant
        .write(rows.map(note).collect::<Vec<_>>())
        .await
        .unwrap();
}

async fn until(what: &str, holds: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

/// Past half the bound, the tenant holding the most is flushed though far
/// short of a flush's rows, and the one holding little is left.
#[tokio::test]
async fn past_half_the_bound_the_tenant_holding_the_most_is_flushed_early() {
    let node = node_with(|settings| settings.unflushed_bytes = Some(200 * 1024));
    let (small, large) = (tenant(&node, "small").await, tenant(&node, "large").await);
    written(&small, 0..10).await;
    written(&large, 0..50).await;
    assert_eq!(large.read(State::unflushed), 50, "under half: not flushed");
    written(&large, 50..90).await;
    until("the largest was never flushed", || {
        large.read(State::unflushed) == 0
    })
    .await;
    assert_eq!(
        small.read(State::unflushed),
        10,
        "the small one was flushed"
    );
}

/// At the bound a write is refused, whichever tenant it is for, and taken
/// once a flush has freed room: many tenants, none due a flush of its own,
/// never hold much more than the bound between them.
#[tokio::test]
async fn at_the_bound_writes_are_refused_until_a_flush_frees_room() {
    let bound = 100 * 1024;
    let node = node_with(|settings| settings.unflushed_bytes = Some(bound));
    let mut tenants = Vec::new();
    for name in ["a", "b", "c", "d"] {
        tenants.push(tenant(&node, name).await);
    }
    let mut refused = 0;
    for n in 0..40u128 {
        let written_to = &tenants[n as usize % 4];
        let rows: Vec<Mutation> = (n * 20..(n + 1) * 20).map(note).collect();
        loop {
            match written_to.write(rows.clone()).await {
                Ok(_) => break,
                Err(NodeError::Full { wait, .. }) => {
                    assert!(wait >= Duration::from_secs(1), "{wait:?}");
                    refused += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(other) => panic!("{other}"),
            }
        }
        let held = node.flushing().unflushed_bytes;
        assert!(held < bound + 40 * 1024, "{held} held");
    }
    assert_eq!(node.flushing().full, refused);
}

/// While the measured memory is at the line for writes they are refused,
/// and what is held is flushed; under it they are taken again.
#[tokio::test]
async fn writes_are_refused_while_the_memory_is_at_their_line() {
    let measure: Arc<Measure> = Arc::default();
    let node = node_with(|settings| {
        settings.hard_line = Some(HardLine {
            at: 2_000_000,
            writes_at: 1_000_000,
            merges_under: u64::MAX,
            rise: 500,
            every: Duration::from_secs(1),
            settle: Duration::from_secs(1),
            anon: measure.clone(),
        });
    });
    let acme = tenant(&node, "acme").await;
    written(&acme, 0..10).await;
    measure.0.store(1_000_000, Ordering::SeqCst);
    // A reading is taken as current for a little while.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let refused = acme.write(vec![note(100)]).await;
    assert!(
        matches!(refused, Err(NodeError::Full { .. })),
        "{refused:?}"
    );
    // So is a collection declared again, which adds no rows.
    acme.write(vec![notes()]).await.unwrap();
    // A delete is taken all the same: it is how room is made.
    acme.write(vec![Mutation::Delete {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(0)),
        only_if_version: None,
    }])
    .await
    .unwrap();
    until("what was held was never flushed", || {
        acme.read(State::unflushed) == 0
    })
    .await;
    measure.0.store(999_999, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    written(&acme, 100..101).await;
}

/// A merge whose build does not fit under the line is not begun, and is
/// once there is room.
#[tokio::test]
async fn a_merge_with_no_room_under_the_line_is_not_begun() {
    let measure: Arc<Measure> = Arc::default();
    let node = node_with(|settings| {
        settings.flush_rows = 10;
        settings.hard_line = Some(HardLine {
            at: u64::MAX,
            writes_at: u64::MAX,
            merges_under: 100_000_000,
            rise: 500,
            every: Duration::from_secs(3600),
            settle: Duration::from_secs(1),
            anon: measure.clone(),
        });
    });
    // No room at all: the line is met already.
    measure.0.store(100_000_000, Ordering::SeqCst);
    let acme = tenant(&node, "acme").await;
    let flushed_four_times = |from: u128| {
        let acme = acme.clone();
        async move {
            for flush in 0..4 {
                let start = from + flush * 10;
                written(&acme, start..start + 10).await;
                until("the node never flushed the tenant", || {
                    acme.read(State::unflushed) == 0
                })
                .await;
            }
        }
    };
    flushed_four_times(0).await;
    until("no merge was ever held back", || {
        node.merge_builds().waited_for_room() > 0
    })
    .await;
    assert_eq!(node.merge_builds().turns_taken(), 0, "a merge was begun");
    measure.0.store(0, Ordering::SeqCst);
    flushed_four_times(40).await;
    until("the merge was never begun", || {
        node.merge_builds().turns_taken() > 0
    })
    .await;
}
