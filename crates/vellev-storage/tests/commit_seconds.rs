//! How long each kind of commit takes the coordinator to acknowledge, from
//! handing it over to its answer: a write, a flush, a merge, a restore.
//! Timed in the one place every commit is made, by what kind it is, so
//! that a slow database shows as a slow commit and not only as a slow
//! request.

mod common;

use std::sync::Arc;

use common::*;
use vellev_storage::timings::{CommitKind, Timed, Timings};
use vellev_storage::Merging;

fn count(timings: &Timings, kind: CommitKind) -> u64 {
    timings.seconds(Timed::Commit(kind)).count
}

fn counts(timings: &Timings) -> Vec<(&'static str, u64)> {
    CommitKind::ALL
        .into_iter()
        .map(|kind| (kind.name(), count(timings, kind)))
        .collect()
}

#[tokio::test]
async fn each_kind_of_commit_is_timed_as_that_kind_once_for_each_commit() {
    let cluster = Cluster::new().await;
    let timings = Arc::new(Timings::default());
    let writer = cluster
        .writer()
        .await
        .measured_by(timings.clone())
        .merging_with(Merging {
            fanout: 2,
            ..Merging::default()
        });
    assert_eq!(
        counts(&timings),
        [
            ("write", 0),
            ("flush", 0),
            ("curves", 0),
            ("merge", 0),
            ("restore", 0)
        ]
    );

    writer.commit(vec![create("notes")]).await.unwrap();
    writer
        .commit(vec![upsert("notes", 1, 1), upsert("notes", 2, 2)])
        .await
        .unwrap();
    assert_eq!(count(&timings, CommitKind::Write), 2);
    assert_eq!(
        count(&timings, CommitKind::Flush),
        0,
        "{:?}",
        counts(&timings)
    );

    writer.flush().await.unwrap();
    assert_eq!(count(&timings, CommitKind::Flush), 1);
    assert_eq!(
        count(&timings, CommitKind::Write),
        2,
        "a flush is not a write"
    );

    writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();
    writer.flush().await.unwrap();
    assert!(writer.merge().await.unwrap().is_some());
    assert_eq!(
        count(&timings, CommitKind::Merge),
        1,
        "{:?}",
        counts(&timings)
    );

    let committed = cluster.committed().await;
    let head = committed.manifest.expect("flushed");
    writer
        .restore(Some(&head), committed.log_position)
        .await
        .unwrap();
    assert_eq!(
        count(&timings, CommitKind::Restore),
        1,
        "{:?}",
        counts(&timings)
    );

    // What was timed took time, and was one sample for each of the three writes.
    let seconds = timings.seconds(Timed::Commit(CommitKind::Write));
    assert_eq!(seconds.count, 3);
    assert!(seconds.sum >= 0.0);
}

/// A commit the coordinator refuses was still handed to it and answered:
/// a database slow to say no is slow, and is timed so.
#[tokio::test]
async fn a_commit_that_is_refused_is_timed_too() {
    let cluster = Cluster::new().await;
    let timings = Arc::new(Timings::default());
    let stalled = cluster.writer().await.measured_by(timings.clone());
    stalled.commit(vec![create("notes")]).await.unwrap();
    assert_eq!(count(&timings, CommitKind::Write), 1);
    let _successor = cluster.writer().await;
    assert!(stalled.commit(vec![upsert("notes", 1, 1)]).await.is_err());
    assert_eq!(
        count(&timings, CommitKind::Write),
        2,
        "{:?}",
        counts(&timings)
    );
}
