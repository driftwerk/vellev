//! How many leases a node has taken, lost and given back: counted where the
//! lease changes hands, once for each, so that a node that keeps losing its
//! tenants shows as a rate. DW-642.

use std::sync::Arc;
use std::time::Duration;

use vellev_core::NodeId;
use vellev_core::TenantId;
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{LeaseChanges, Node, Settings};
use vellev_storage::blobs::{Blobs, ObjectBlobs};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator};

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

async fn until(what: &str, holds: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

fn two_nodes() -> (Node, Node) {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
    let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let on = || {
        let settings = Settings {
            warm: None,
            lease: Duration::from_secs(1),
            tenant_idle: Duration::from_secs(60 * 60),
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Node::new(coordinator.clone(), blobs.clone(), embedders, settings)
    };
    (on(), on())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lease_taken_lost_and_given_back_is_counted_once_as_each() {
    let (node, other) = two_nodes();
    assert_eq!(node.leases(), LeaseChanges::default());

    node.create_tenant(&tenant("kept")).await.unwrap();
    let _kept = node.tenant(&tenant("kept")).await.unwrap();
    node.create_tenant(&tenant("taken")).await.unwrap();
    let _taken = node.tenant(&tenant("taken")).await.unwrap();
    assert_eq!(
        node.leases(),
        LeaseChanges {
            acquired: 2,
            ..LeaseChanges::default()
        }
    );
    // Opened again from the cache, which is no change of lease.
    let _again = node.tenant(&tenant("kept")).await.unwrap();
    assert_eq!(node.leases().acquired, 2);

    // Removed elsewhere: this node finds out as it next renews its lease,
    // once, though it goes on trying nothing more.
    other.drop_tenant(&tenant("taken")).await.unwrap();
    until("the lost lease was never counted", || {
        node.leases().lost == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(node.leases().lost, 1, "once for each lease lost");
    assert_eq!(node.leases().released, 0);

    // Given up as the node shuts down: the one it still held is given back.
    node.shutdown().await;
    assert_eq!(
        node.leases(),
        LeaseChanges {
            acquired: 2,
            lost: 1,
            released: 1,
        }
    );
}
