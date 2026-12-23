//! The layer generation: a count that changes with every change of a
//! partition's layers, read in the same look at the state as its position,
//! so that a scan taken in pieces can tell the layers moved under it where
//! the position, which a merge leaves as it was, cannot.

mod common;

use common::*;
use vellev_storage::Merging;

fn generation(writer: &Writer) -> (LogPosition, u64) {
    writer
        .partition()
        .read_layers(|state, generation| (state.position(), generation))
}

#[tokio::test]
async fn a_flush_a_merge_and_a_restore_each_change_it_and_a_commit_does_not() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await.merging_with(Merging {
        fanout: 2,
        ..Merging::default()
    });
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    let (_, start) = generation(&writer);

    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    assert_eq!(
        generation(&writer).1,
        start,
        "a commit adds to the memtable"
    );

    writer.flush().await.unwrap();
    let (_, flushed) = generation(&writer);
    assert!(flushed > start, "a flush: {start} then {flushed}");

    writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();
    let head = cluster.committed().await;
    let (head, back_to) = (head.manifest.unwrap(), head.log_position);
    writer.flush().await.unwrap();
    let (_, second) = generation(&writer);
    assert!(second > flushed);

    assert!(writer.merge().await.unwrap().is_some());
    let (merged_at, merged) = generation(&writer);
    assert!(merged > second, "a merge: {second} then {merged}");

    writer.restore(Some(&head), back_to).await.unwrap();
    let (restored_at, restored) = generation(&writer);
    assert!(restored > merged, "a restore: {merged} then {restored}");
    assert!(restored_at > merged_at);
}

/// A merge leaves the position where it was: only the generation tells.
#[tokio::test]
async fn a_merge_changes_the_generation_though_not_the_position() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await.merging_with(Merging {
        fanout: 2,
        ..Merging::default()
    });
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    writer.flush().await.unwrap();
    let (before_at, before) = generation(&writer);
    assert!(writer.merge().await.unwrap().is_some());
    let (after_at, after) = generation(&writer);
    assert_ne!(after, before);
    assert!(
        after_at >= before_at,
        "the position does not go back: {before_at:?} {after_at:?}"
    );
}

/// What a reader holding the lock is shown is one state: a generation and
/// a position that go together. A writer changing both cannot be seen
/// half done.
#[tokio::test]
async fn the_generation_and_the_position_are_read_together() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watcher = {
        let (partition, stop) = (writer.partition().clone(), stop.clone());
        std::thread::spawn(move || {
            let mut last = (partition.read(State::position), 0u64);
            let mut changes = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let now = partition.read_layers(|state, generation| (state.position(), generation));
                assert!(now.0 >= last.0 && now.1 >= last.1, "{last:?} then {now:?}");
                if now != last {
                    changes += 1;
                }
                last = now;
            }
            changes
        })
    };
    for n in 2..20u8 {
        writer.commit(vec![upsert("notes", n, 1)]).await.unwrap();
        if n % 4 == 0 {
            writer.flush().await.unwrap();
        }
        tokio::task::yield_now().await;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(watcher.join().unwrap() > 0);
}
