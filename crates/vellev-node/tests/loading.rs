//! What a node opens is counted while it loads, a writer and a copy to read
//! from alike (node memory note, M6b).

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use object_store::memory::InMemory;
use serde_json::json;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, Settings};
use vellev_storage::account::{note, FLOOR};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator, SystemClock};
use vellev_storage::Mutation;

struct Noting;

// SAFETY: every call goes to the system's allocator as it came.
unsafe impl GlobalAlloc for Noting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        note(-(layout.size() as isize));
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static NOTING: Noting = Noting;

/// The most the watched node said was loading as it read a segment.
#[derive(Debug)]
struct Sampled {
    inner: ObjectBlobs,
    watched: std::sync::Mutex<Option<Node>>,
    most: AtomicU64,
}

impl Sampled {
    fn watch(&self, node: &Node) {
        *self.watched.lock().unwrap() = Some(node.clone());
        self.most.store(0, Ordering::SeqCst);
    }
}

#[async_trait]
impl Blobs for Sampled {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.ends_with(".segment") {
            if let Some(node) = self.watched.lock().unwrap().as_ref() {
                let said = node.loading().unwrap_or(0);
                self.most.fetch_max(said, Ordering::SeqCst);
            }
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_writer_and_a_copy_are_counted_while_they_load() {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::new(Arc::new(SystemClock)));
    let blobs = Arc::new(Sampled {
        inner: ObjectBlobs::new(Arc::new(InMemory::new())),
        watched: Default::default(),
        most: AtomicU64::new(0),
    });
    let node = || {
        Node::new(
            coordinator.clone(),
            blobs.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                lease: Duration::from_secs(30),
                ..Settings::new(NodeId::generate("node"))
            },
        )
    };
    let tenant = TenantId::new("acme").unwrap();
    let notes = CollectionName::new("notes").unwrap();
    let schema = Mutation::CreateCollection(Box::new(Collection {
        name: notes.clone(),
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
    }));
    let row = Mutation::Upsert {
        collection: notes,
        id: ObjectId(uuid::Uuid::from_u128(1)),
        properties: json!({ "title": "fox" }).as_object().unwrap().clone(),
        vector: Some(vec![1.0, 2.0]),
        only_if_version: None,
    };
    let first = node();
    first.create_tenant(&tenant).await.unwrap();
    let writer = first.tenant(&tenant).await.unwrap();
    writer.write(vec![schema, row]).await.unwrap();
    writer.flush().await.unwrap();
    drop(writer);

    let reading = node();
    blobs.watch(&reading);
    reading.reader(&tenant, Freshness::Eventual).await.unwrap();
    assert!(blobs.most.load(Ordering::SeqCst) > FLOOR, "a copy");
    assert_eq!(reading.loading(), Some(0));

    first.shutdown().await;
    let writing = node();
    blobs.watch(&writing);
    writing.tenant(&tenant).await.unwrap();
    assert!(blobs.most.load(Ordering::SeqCst) > FLOOR, "a writer");
    assert_eq!(writing.loading(), Some(0));
}
