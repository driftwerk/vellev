//! What the node reports of its cache's size limit comes from the budget of
//! the cache `limited_to` made (DW-986). This test is alone in its binary
//! because that budget is the process's one: another cache made in it would
//! take its place.

use std::sync::Arc;

use object_store::memory::InMemory;
use vellev_storage::blobs::{Blobs, CachedBlobs, ObjectBlobs};
use vellev_storage::budget::{current_stats, CacheMax};

#[tokio::test]
async fn the_node_reports_the_budget_of_the_cache_it_made_and_what_it_has_done() {
    assert_eq!(current_stats(), None, "no cache has been made");
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let cached = CachedBlobs::new(store, dir.path())
        .limited_to(CacheMax::Bytes(4 * 1024 * 1024))
        .unwrap();
    let stats = current_stats().expect("a cache with a limit is reported");
    assert_eq!(stats.budget_bytes, 4 * 1024 * 1024);
    assert_eq!((stats.evictions, stats.writes_skipped), (0, 0));
    // A write larger than the whole limit is not copied: that is counted.
    cached
        .put("big", bytes::Bytes::from(vec![7u8; 5 * 1024 * 1024]))
        .await
        .unwrap();
    assert_eq!(current_stats().unwrap().writes_skipped, 1);
    // A cache that is dropped is not reported on.
    drop(cached);
    assert_eq!(current_stats(), None);
}
