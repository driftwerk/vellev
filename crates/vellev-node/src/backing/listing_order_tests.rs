//! A node's wrappers over a store answer as the store does whether its
//! listing from a key is in key order (DW-1121). A store on local disk
//! lists in no order, and a wrapper that does not say so has `link_after`
//! take the least of a first page for the least of all.

use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::coordinator::{ClusterId, Lineage, MemoryCoordinator, PartitionKey};
use vellev_storage::shipper::Shipper;

use super::*;

/// More than the 16 that `link_after` reads at a time.
const LINKS: u64 = 200;

fn on_disk(dir: &std::path::Path) -> Arc<dyn Blobs> {
    let files = object_store::local::LocalFileSystem::new_with_prefix(dir).unwrap();
    Arc::new(ObjectBlobs::on_disk(Arc::new(files), dir))
}

fn in_memory() -> Arc<dyn Blobs> {
    Arc::new(ObjectBlobs::new(Arc::new(
        object_store::memory::InMemory::new(),
    )))
}

/// The backup store as a node whose backups are `backups` asks it.
fn of_a_node(backups: Arc<dyn Blobs>) -> Arc<dyn Blobs> {
    let settings = crate::Settings {
        backups: Some(backups),
        ..crate::Settings::new(vellev_core::NodeId::generate("node"))
    };
    let node = Node::new(
        Arc::new(MemoryCoordinator::default()),
        in_memory(),
        Arc::new(vellev_embed::Embedders::new(Default::default())),
        settings,
    );
    node.0.backup_store().unwrap()
}

fn deleting(inner: Arc<dyn Blobs>) -> Arc<dyn Blobs> {
    Arc::new(Deleting {
        inner,
        sent: Arc::new(AtomicBool::new(false)),
    })
}

#[tokio::test]
async fn a_nodes_wrappers_say_whether_their_store_lists_in_key_order() {
    let dir = tempfile::tempdir().unwrap();
    for (store, ordered) in [(on_disk(dir.path()), false), (in_memory(), true)] {
        let backup = of_a_node(store);
        assert_eq!(backup.lists_from_in_key_order(), ordered, "within");
        let noted = deleting(backup);
        assert_eq!(noted.lists_from_in_key_order(), ordered, "deleting");
    }
}

#[tokio::test]
async fn links_on_local_disk_are_found_through_a_nodes_wrappers() {
    let dir = tempfile::tempdir().unwrap();
    let disk = on_disk(dir.path());
    let within = of_a_node(disk.clone());
    let key = PartitionKey {
        tenant: TenantId::new("acme").unwrap(),
        partition: vellev_core::Partition(0),
    };
    let coordinator = Arc::new(MemoryCoordinator::default());
    for (name, backup) in [("within", within.clone()), ("deleting", deleting(within))] {
        let shipper = Shipper::new(
            in_memory(),
            backup,
            coordinator.clone(),
            key.clone(),
            Lineage(uuid::Uuid::from_u128(1)),
            ClusterId(uuid::Uuid::from_u128(2)),
        );
        let timeline = shipper.timeline(Default::default());
        // Put out of order: some file systems walk in the order put.
        for n in 0..LINKS {
            let at = LogPosition(n * 73 % LINKS + 1);
            disk.put(&timeline.link(at), Bytes::from_static(b"link"))
                .await
                .unwrap();
        }
        for position in 2..=LINKS + 1 {
            let newest = shipper
                .newest_link_below(&timeline, LogPosition(position))
                .await
                .map_err(|error| error.to_string());
            assert_eq!(
                newest,
                Ok(Some(LogPosition(position - 1))),
                "{name}, below {position}"
            );
        }
    }
}
