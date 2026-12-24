//! Scratch, never merged: what letting a write in costs a node with many
//! tenants open (DW-1052). With no bound a write is not weighed at all.

use std::sync::Arc;
use std::time::{Duration, Instant};

use vellev_core::{
    Bm25, Collection, CollectionName, Distance, Embedding, EmbeddingProvider, NodeId, ObjectId,
    TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{Node, Settings, Tenant};
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::coordinator::MemoryCoordinator;
use vellev_storage::Mutation;

fn row(n: u128) -> Mutation {
    Mutation::Upsert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        properties: Default::default(),
        vector: Some(vec![1.0; 2]),
        only_if_version: None,
    }
}

async fn open(tenants: usize, bound: Option<usize>) -> (Node, Vec<Arc<Tenant>>) {
    let node = Node::new(
        Arc::new(MemoryCoordinator::default()),
        Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        ))),
        Arc::new(Embedders::new(EmbedSettings::default())),
        Settings {
            warm: None,
            unflushed_bytes: bound,
            tenant_idle: Duration::from_secs(60 * 60),
            lease: Duration::from_secs(60 * 60),
            ..Settings::new(NodeId::generate("node"))
        },
    );
    let mut open = Vec::new();
    for n in 0..tenants {
        let id = TenantId::new(format!("t{n}")).unwrap();
        node.create_tenant(&id).await.unwrap();
        let tenant = node.tenant(&id).await.unwrap();
        let notes = Collection {
            name: CollectionName::new("notes").unwrap(),
            properties: vec![],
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
        };
        let create = Mutation::CreateCollection(Box::new(notes));
        tenant.write(vec![create, row(1)]).await.unwrap();
        open.push(tenant);
    }
    (node, open)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_letting_a_write_in_costs() {
    for round in 0..3 {
        for tenants in [1, 100, 1000] {
            for (name, bound) in [("none", None), ("bound", Some(1usize << 40))] {
                let (_node, open) = open(tenants, bound).await;
                let began = Instant::now();
                for n in 0..5000 {
                    open[0].write(vec![row(n)]).await.unwrap();
                }
                let alone = began.elapsed().as_secs_f64() * 1e6 / 5000.0;
                let writers = tenants.min(64);
                let began = Instant::now();
                let tasks: Vec<_> = (0..64)
                    .map(|task| {
                        let tenant = open[task % writers].clone();
                        tokio::spawn(async move {
                            for n in 0..200 {
                                tenant.write(vec![row(n)]).await.unwrap();
                            }
                        })
                    })
                    .collect();
                for task in tasks {
                    task.await.unwrap();
                }
                let together = 64.0 * 200.0 / began.elapsed().as_secs_f64();
                println!(
                    "COST round {round} tenants {tenants} {name}: one at a time {alone:.1} us a write; \
                     64 at once {together:.0} writes/s"
                );
            }
        }
    }
}
