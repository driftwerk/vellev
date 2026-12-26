//! DW-1005: what a node remembers of backup records counts in its memory,
//! goes before any tenant does, and is forgotten with the tenant.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use md5::{Digest, Md5};
use object_store::memory::InMemory;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Node, Settings};
use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator};
use vellev_storage::Mutation;

/// A store whose listings say each file's MD5 as its ETag, as S3 does.
#[derive(Debug)]
struct Md5Tagged(ObjectBlobs);

#[async_trait]
impl Blobs for Md5Tagged {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.0.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        let mut listed = self.0.list(prefix).await?;
        for file in &mut listed {
            let bytes = self.0.get(&file.key).await?;
            file.etag = Some(format!("\"{:x}\"", Md5::digest(&bytes)));
        }
        Ok(listed)
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.0.delete(key).await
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

fn note(n: u128, title: String) -> Mutation {
    Mutation::Upsert {
        collection: notes(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        properties: serde_json::json!({ "title": title })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0, n as f32]),
        only_if_version: None,
    }
}

struct Shared {
    coordinator: Arc<dyn Coordinator>,
    blobs: Arc<dyn Blobs>,
    backups: Arc<dyn Blobs>,
}

impl Shared {
    fn new() -> Self {
        Self {
            coordinator: Arc::new(MemoryCoordinator::default()),
            blobs: Arc::new(memory()),
            backups: Arc::new(Md5Tagged(memory())),
        }
    }

    fn node(&self, budget: Option<usize>) -> Node {
        Node::new(
            self.coordinator.clone(),
            self.blobs.clone(),
            Arc::new(Embedders::new(EmbedSettings::default())),
            Settings {
                warm: None,
                memory: budget,
                backups: Some(self.backups.clone()),
                backups_scheduled: false,
                backup_every: Duration::from_secs(60 * 60),
                flush_rows: 1_000_000,
                tenant_idle: Duration::from_secs(60 * 60),
                purge_after: Duration::ZERO,
                ..Settings::new(NodeId::generate("node"))
            },
        )
    }
}

async fn made(node: &Node) {
    node.create_tenant(&acme()).await.unwrap();
    let tenant = node.tenant(&acme()).await.unwrap();
    tenant
        .write(vec![schema(), note(1, "fox".into())])
        .await
        .unwrap();
    tenant.flush().await.unwrap();
}

#[tokio::test]
async fn what_is_remembered_counts_in_the_nodes_memory_until_the_tenant_goes() {
    let shared = Shared::new();
    let writer = shared.node(None);
    made(&writer).await;
    // It opens no tenant, so all it holds is what it remembers.
    let other = shared.node(None);
    other.back_up(&acme()).await.unwrap();
    let bytes = other.backup_summaries().bytes;
    assert!(bytes > 0);
    assert_eq!(other.resident(), bytes);

    assert!(writer.drop_tenant(&acme()).await.unwrap());
    other.back_up_due().await.unwrap();
    assert_eq!(other.backup_summaries().bytes, 0);
}

#[tokio::test]
async fn over_budget_what_is_remembered_goes_and_is_counted() {
    let shared = Shared::new();
    let node = shared.node(Some(1024 * 1024));
    made(&node).await;
    node.back_up(&acme()).await.unwrap();
    assert!(node.backup_summaries().bytes > 0);

    let tenant = node.tenant(&acme()).await.unwrap();
    let rows = (2..2_000).map(|n| note(n, "fox ".repeat(200)));
    tenant.write(rows.collect::<Vec<_>>()).await.unwrap();
    node.sweep_now().await;
    assert_eq!(node.backup_summaries().bytes, 0);
    assert!(node.backup_summaries().unfit > 0);
}
