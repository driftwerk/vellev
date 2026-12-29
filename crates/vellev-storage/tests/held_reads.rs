//! DW-1190: the committed state and the holder of a partition's lease are
//! read in one call, and a coordinator that bounds its calls passes that one
//! call on to the one it wraps: one call, not `committed` and then `holder`,
//! which would read them at two moments.

#[path = "counting/mod.rs"]
mod counting;

use std::sync::Arc;
use std::time::Duration;

use counting::Counting;
use vellev_core::{NodeId, Partition, TenantId};
use vellev_storage::coordinator::{
    Acquired, Bounded, Coordinator, MemoryCoordinator, PartitionKey,
};

const TTL: Duration = Duration::from_secs(30);

fn key() -> PartitionKey {
    PartitionKey {
        tenant: TenantId::new("acme").unwrap(),
        partition: Partition::DEFAULT,
    }
}

/// A bounded coordinator over a counting one over memory, with one tenant's
/// partition held by `holder`.
async fn over_memory(holder: &NodeId) -> (Bounded, Arc<Counting>) {
    let memory = Arc::new(MemoryCoordinator::default());
    memory.register(&key()).await.unwrap();
    let acquired = memory.acquire(&key(), holder, TTL).await.unwrap();
    assert!(matches!(acquired, Acquired::Lease { .. }));
    let counting = Arc::new(Counting::over(memory));
    (
        Bounded::new(counting.clone(), Duration::from_secs(30)),
        counting,
    )
}

#[tokio::test]
async fn a_bounded_coordinator_passes_committed_held_on_as_one_call() {
    let holder = NodeId::generate("node");
    let (bounded, counting) = over_memory(&holder).await;

    let (state, held) = bounded.committed_held(&key()).await.unwrap().unwrap();

    assert_eq!(
        (
            counting.held_calls(),
            counting.committed_calls(),
            counting.holder_calls()
        ),
        (1, 0, 0),
        "one call of the inner coordinator: one call, not `committed` and then `holder`"
    );
    assert_eq!(held, Some(holder));
    assert_eq!(Some(state), bounded.committed(&key()).await.unwrap());
}

#[tokio::test]
async fn a_partition_not_registered_is_none_through_a_bounded_coordinator() {
    let (bounded, counting) = over_memory(&NodeId::generate("node")).await;
    let other = PartitionKey {
        tenant: TenantId::new("other").unwrap(),
        partition: Partition::DEFAULT,
    };
    assert_eq!(bounded.committed_held(&other).await.unwrap(), None);
    assert_eq!(counting.reads(), 1);
}
