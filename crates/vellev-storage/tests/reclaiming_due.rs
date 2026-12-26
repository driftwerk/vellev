//! DW-1052 with DW-1042: the figures tell a merge due by the rule the merge
//! is planned with, while dead rows are being reclaimed too.

mod common;

use common::*;
use vellev_storage::Merging;

/// One large row dead among many small ones is due to be rewritten for its
/// bytes, and only while dead rows are reclaimed: by its rows it never is.
#[tokio::test]
async fn a_merge_due_only_while_reclaiming_is_told_until_it_is_made() {
    let cluster = Cluster::new().await;
    // A writer says whether a merge is due only once told how it merges.
    let writer = cluster.writer().await.merging_with(Merging::default());
    let mut rows = vec![create("notes")];
    rows.extend((1..200u8).map(|object| upsert("notes", object, object.into())));
    let mut large = upsert("notes", 0, 0);
    if let Mutation::Upsert { properties, .. } = &mut large {
        properties.insert("title".into(), "x".repeat(100_000).into());
    }
    rows.push(large);
    writer.commit(rows).await.unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![delete("notes", 0)]).await.unwrap();
    let due = || writer.partition().figures().merge_due;
    assert!(!due(), "one row in 200 is not a share of them");

    writer.reclaim_dead();
    assert!(due(), "read as settled with its rewrite due");

    assert!(writer.merge().await.unwrap().is_some());
    assert!(!due(), "read as unsettled once rewritten");
}
