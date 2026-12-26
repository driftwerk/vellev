//! What sizing an open counts (DW-1052).

mod common;

use common::*;
use vellev_storage::{backlog, Backlog};

/// A checkpoint's manifest is no part of what an open replays: one past the
/// whole budget, with nothing to replay, is sized as nothing.
#[tokio::test]
async fn a_manifest_past_the_budget_with_nothing_to_replay_is_nothing_to_replay() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let rows = vec![create("notes"), upsert("notes", 1, 1)];
    writer.commit(rows).await.unwrap();
    writer.flush().await.unwrap();
    let committed = cluster.committed().await;

    let sized = backlog(
        cluster.blobs.clone(),
        cluster.coordinator.clone(),
        &cluster.key,
        &committed,
        1,
    );

    assert_eq!(sized.await.unwrap(), Backlog::None);
}
