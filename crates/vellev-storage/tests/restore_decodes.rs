//! A tenant whose primary files are lost is put back from what was shipped
//! (DW-668) within the node's bound on decoding segments at once (M6a, #285):
//! the restore holds the process's slots as an open does, and takes no more.
//!
//! Its own binary, as the slots are the process's.

mod common;

use common::*;
use vellev_storage::backups::Held;
use vellev_storage::coordinator::{ClusterId, Lineage, Restore, ShipBase};
use vellev_storage::restore_shipped::{assemble, Point};
use vellev_storage::shipper::{Batch, Shipper};
use vellev_storage::Decodes;

/// Segments in the tenant restored.
const SEGMENTS: usize = 8;

struct Always;

#[async_trait]
impl Held for Always {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    fn still(&self) -> bool {
        true
    }
}

async fn comes(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} within 30 s"));
}

/// M6-R1, for a restore of a lost tenant: no more segments are decoded at
/// once than there are slots, as many as there are are, and none is held
/// when it is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_tenant_is_restored_decoding_no_more_segments_at_once_than_there_are_slots() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    for segment in 0..SEGMENTS {
        writer
            .commit(vec![upsert("notes", segment as u8, 1)])
            .await
            .unwrap();
        writer.flush().await.unwrap();
    }

    // Shipped from the newest checkpoint, to a store of its own.
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let now = cluster.committed().await.incarnation;
    let rows = cluster
        .coordinator
        .commits_after(&cluster.key, now, LogPosition(0), 1_000)
        .await
        .unwrap();
    let row = rows
        .into_iter()
        .rfind(|row| row.head.0.contains("/manifest/"))
        .expect("a checkpoint");
    let c = &cluster.coordinator;
    c.hold_for_shipping(&cluster.key, now, row.position)
        .await
        .unwrap();
    let base = ShipBase {
        position: row.position,
        checkpoint: row.head.clone(),
        checkpoint_at: row.position,
    };
    c.record_base(&cluster.key, now, &base).await.unwrap();
    let shipper = Shipper::new(
        cluster.blobs.clone(),
        backup.clone(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        Lineage(uuid::Uuid::from_u128(1)),
        ClusterId(uuid::Uuid::from_u128(2)),
    );
    let batch = shipper.ship_batch(now, 100).await.unwrap();
    assert!(
        matches!(batch, Batch::Shipped { stalled: None, .. }),
        "{batch:?}"
    );
    let timeline = shipper.timeline(now);
    let assembled = assemble(&backup, &timeline, Point::Latest).await.unwrap();

    // The primary store lost, and a writer on it that holds nothing.
    let lost = Cluster {
        key: cluster.key.clone(),
        blobs: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
        clock: cluster.clock.clone(),
        coordinator: cluster.coordinator.clone(),
    };
    let (lease, at) = lost.lease().await;
    let writer = Arc::new(
        Writer::open_lost(
            lost.blobs.clone(),
            lost.coordinator.clone(),
            lease,
            &at,
            lost.clock.clone(),
        )
        .await
        .unwrap(),
    );

    let decodes = Decodes::shared();
    decodes.set_slots(2);
    decodes.hold(true);
    let restoring = {
        let writer = writer.clone();
        tokio::spawn(async move {
            let restore = Restore {
                request: RequestId::generate(),
                asked: [0; 32],
                from: assembled.position,
                from_at: assembled.committed_at,
            };
            let ready = writer
                .restore_from(
                    assembled.source.clone(),
                    Some(&assembled.head),
                    restore,
                    None,
                    &Always,
                )
                .await
                .unwrap();
            ready.commit().await.unwrap();
        })
    };
    comes("the restore never filled the slots", || {
        decodes.held().iter().sum::<usize>() == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        decodes.held().iter().sum::<usize>(),
        2,
        "no more than the slots, and the slots filled"
    );
    assert_eq!(decodes.peak(), 2);
    decodes.hold(false);
    tokio::time::timeout(Duration::from_secs(30), restoring)
        .await
        .expect("the restore never ended")
        .unwrap();
    assert_eq!(decodes.peak(), 2, "never above the slots");
    assert!(decodes.held().is_empty(), "none held when done");

    // And it restored what there was.
    let follower = Follower::open(
        lost.key.clone(),
        lost.blobs.clone(),
        &lost.committed().await,
    )
    .await
    .unwrap();
    let held = follower.partition().read(|state| {
        (0..SEGMENTS as u8)
            .map(|object| n_of(state, "notes", object))
            .collect::<Vec<_>>()
    });
    assert_eq!(held, vec![Some(1); SEGMENTS]);
}
