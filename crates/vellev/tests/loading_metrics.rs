//! What the node's loads under way hold is on /metrics (node memory note,
//! M6b): on the node's allocator, which books it, as the node runs.

mod common;

use std::time::Duration;

use common::*;

#[global_allocator]
static GLOBAL: vellev::allocator::Allocator = vellev::allocator::Allocator::new();

#[tokio::test]
async fn what_loads_under_way_hold_is_reported() {
    let cluster = Cluster::new();
    let served = cluster.serve().await;
    let said = served.app.metrics().encoded();
    assert!(said.contains("\nvellev_loading_bytes 0\n"), "{said}");
}
