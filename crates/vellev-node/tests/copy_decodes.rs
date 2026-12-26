//! A read copy's load that fails while one of its segments is still being
//! decoded (DW-1214). In a file of its own: holding decodes holds the whole
//! process's.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Freshness, Node, Settings};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator};
use vellev_storage::{Decodes, Mutation};

/// A store in which, once armed, the second segment read fails when let to.
#[derive(Debug)]
struct Store {
    inner: ObjectBlobs,
    armed: AtomicBool,
    segments: AtomicUsize,
    let_fail: tokio::sync::watch::Sender<bool>,
}

#[async_trait]
impl Blobs for Store {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.ends_with(".segment")
            && self.armed.load(Ordering::SeqCst)
            && self.segments.fetch_add(1, Ordering::SeqCst) == 1
        {
            let mut let_fail = self.let_fail.subscribe();
            let_fail.wait_for(|fail| *fail).await.unwrap();
            return Err(vellev_storage::StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        self.inner.get(key).await
    }
    async fn size(&self, key: &str) -> vellev_storage::Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Lets the held decodes go as the test ends, however it ends: a thread left
/// held would keep the runtime from shutting down.
struct Unhold(Arc<Decodes>);

impl Drop for Unhold {
    fn drop(&mut self) {
        self.0.hold(false);
    }
}

async fn until(what: &str, holds: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} within 30 s"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_waits_for_a_segment_still_being_decoded_when_the_load_failed() {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
    let store = Arc::new(Store {
        inner: ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new())),
        armed: AtomicBool::new(false),
        segments: AtomicUsize::new(0),
        let_fail: tokio::sync::watch::Sender::new(false),
    });
    let node = || {
        let settings = Settings {
            warm: None,
            purge_after: Duration::ZERO,
            unflushed_bytes: Some(128 * 1024),
            ..Settings::new(NodeId::generate("node"))
        };
        Node::new(
            coordinator.clone(),
            store.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    };
    let tenant = TenantId::new("acme").unwrap();
    let notes = CollectionName::new("notes").unwrap();
    let writing = node();
    writing.create_tenant(&tenant).await.unwrap();
    let held = writing.tenant(&tenant).await.unwrap();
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
    held.write(vec![schema]).await.unwrap();
    // Two segments.
    for n in 0..2 {
        let row = Mutation::Upsert {
            collection: notes.clone(),
            id: ObjectId(uuid::Uuid::from_u128(n)),
            properties: serde_json::json!({ "title": "fox" })
                .as_object()
                .unwrap()
                .clone(),
            vector: Some(vec![1.0, 0.0]),
            only_if_version: None,
        };
        held.write(vec![row]).await.unwrap();
        held.flush().await.unwrap();
    }
    drop(held);
    writing.shutdown().await;

    let reading = node();
    let decodes = Decodes::shared();
    decodes.set_slots(4);
    let _unhold = Unhold(decodes.clone());
    decodes.hold(true);
    store.armed.store(true, Ordering::SeqCst);
    let read = tokio::spawn({
        let (reading, tenant) = (reading.clone(), tenant.clone());
        async move {
            let read = reading.reader(&tenant, Freshness::Eventual).await;
            read.map(|_| ()).map_err(|error| error.to_string())
        }
    });
    until("one segment was not held and another asked for", || {
        decodes.held() == [1] && store.segments.load(Ordering::SeqCst) == 2
    })
    .await;
    store.let_fail.send_replace(true);
    let error = read.await.unwrap().unwrap_err();
    assert!(error.contains("connection reset"), "{error}");

    let writer = tokio::spawn({
        let (reading, tenant) = (reading.clone(), tenant.clone());
        async move { reading.tenant(&tenant).await.map(|_| ()) }
    });
    until("the writer did not come to the copy", || {
        reading.replay_marks() == 1 || writer.is_finished()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    // A writer that did not wait would be decoding beside the held one.
    assert_eq!(decodes.held(), [1], "the writer decoded beside the copy's");
    assert!(!writer.is_finished());

    decodes.hold(false);
    tokio::time::timeout(Duration::from_secs(30), writer)
        .await
        .expect("the writer never got in")
        .unwrap()
        .unwrap();
}
