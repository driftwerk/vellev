//! DW-1052 with DW-1042: the figures tell a merge due by the rule the merge
//! is planned with, while dead rows are being reclaimed too.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use common::*;
use vellev_storage::{MergeBuilds, Merging, Room, Writer};

/// Room in memory for merges, as much as the test says.
#[derive(Debug)]
struct Says(AtomicUsize);

impl Room for Says {
    fn bytes(&self) -> Option<usize> {
        Some(self.0.load(Ordering::SeqCst))
    }
}

/// A row of a hundred kilobytes.
fn large(object: u8) -> Mutation {
    let mut row = upsert("notes", object, object.into());
    if let Mutation::Upsert { properties, .. } = &mut row {
        properties.insert("title".into(), "x".repeat(100_000).into());
    }
    row
}

/// A segment of 199 small rows and two large ones, the first of these dead:
/// due to be rewritten only while dead rows are reclaimed.
async fn one_large_row_dead(writer: &Writer) {
    let mut rows = vec![create("notes")];
    rows.extend((1..200u8).map(|object| upsert("notes", object, object.into())));
    rows.extend([large(0), large(200)]);
    writer.commit(rows).await.unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![delete("notes", 0)]).await.unwrap();
}

/// A rewrite there is no room for is still to be made: reclaiming goes on, and
/// the figures go on telling it due, until there is room and it is made.
#[tokio::test]
async fn a_rewrite_passed_over_for_room_stays_due_and_is_made_once_there_is_room() {
    let cluster = Cluster::new().await;
    let builds = MergeBuilds::new(1);
    let room = Arc::new(Says(AtomicUsize::new(0)));
    builds.fitting_in(room.clone());
    let writer = cluster.writer().await.merging_with(Merging::default());
    let writer = writer.merging_among(builds.clone());
    one_large_row_dead(&writer).await;
    let due = || writer.partition().figures().merge_due;
    writer.reclaim_dead();

    for _ in 0..3 {
        assert!(writer.merge().await.unwrap().is_none(), "made with no room");
        assert!(due(), "read as settled with its rewrite still to be made");
    }
    assert!(builds.waited_for_room() > 0, "not passed over for room");

    room.0.store(usize::MAX, Ordering::SeqCst);
    assert!(
        writer.merge().await.unwrap().is_some(),
        "reclaiming given up"
    );
    assert!(!due(), "read as unsettled once rewritten");
}

/// With nothing left to reclaim, reclaiming stops: a row that dies afterwards
/// is judged by the ordinary rule again.
#[tokio::test]
async fn reclaiming_stops_once_nothing_is_left_to_reclaim() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await.merging_with(Merging::default());
    one_large_row_dead(&writer).await;
    writer.reclaim_dead();
    assert!(writer.merge().await.unwrap().is_some());
    assert!(writer.merge().await.unwrap().is_none(), "nothing left");

    writer.commit(vec![delete("notes", 200)]).await.unwrap();

    assert!(writer.merge().await.unwrap().is_none(), "still reclaiming");
    assert!(!writer.partition().figures().merge_due);
}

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

/// Half of a segment's rows dead and next to none of its bytes: it is due by
/// the ordinary rule, and is rewritten while dead rows are reclaimed too.
#[tokio::test]
async fn many_small_dead_rows_beside_large_live_ones_are_rewritten_while_reclaiming() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await.merging_with(Merging::default());
    let mut rows = vec![create("notes")];
    rows.extend((0..100u8).map(|object| upsert("notes", object, object.into())));
    rows.extend((100..120u8).map(large));
    writer.commit(rows).await.unwrap();
    writer.flush().await.unwrap();
    let gone = (0..100u8).map(|object| delete("notes", object)).collect();
    writer.commit(gone).await.unwrap();

    writer.reclaim_dead();

    assert!(writer.merge().await.unwrap().is_some(), "not rewritten");
    assert!(!writer.partition().figures().merge_due);
}

/// A rewrite too large ever to build is not waited for: the tenant reads as
/// settled, and no merge is counted as waiting for room.
#[tokio::test]
async fn a_rewrite_too_large_ever_to_build_settles() {
    let cluster = Cluster::new().await;
    let builds = MergeBuilds::new(1);
    let merging = Merging {
        build_at_most: 1,
        ..Merging::default()
    };
    let writer = cluster.writer().await.merging_with(merging);
    let writer = writer.merging_among(builds.clone());
    one_large_row_dead(&writer).await;

    writer.reclaim_dead();

    assert!(
        writer.merge().await.unwrap().is_none(),
        "built past the cap"
    );
    assert!(writer.reclaim_never_fits());
    assert!(!writer.partition().figures().merge_due);
    assert_eq!(builds.waited_for_room(), 0);
}
