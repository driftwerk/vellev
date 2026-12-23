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
/// the layers that go with it. A generation counted outside the lock, or
/// ahead of the change it counts, would be seen with the layers of the
/// generation before it. Segments are the layers a flush changes: each
/// generation is only ever seen with one list of them, however many times
/// it is looked at, while writers flush.
#[tokio::test]
async fn a_generation_is_only_ever_seen_with_the_layers_it_counts() {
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
            let mut seen: BTreeMap<u64, Vec<String>> = BTreeMap::new();
            let mut looks = 0u64;
            // At least a hundred looks, and until the writer is done.
            while looks < 100 || !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let (generation, segments) = partition.read_layers(|state, generation| {
                    (
                        generation,
                        state
                            .segments()
                            .map(|meta| meta.key.clone())
                            .collect::<Vec<_>>(),
                    )
                });
                let kept = seen.entry(generation).or_insert_with(|| segments.clone());
                assert_eq!(*kept, segments, "generation {generation}");
                looks += 1;
                std::thread::yield_now();
            }
            seen
        })
    };
    for round in 0..6u8 {
        for n in 0..5u8 {
            writer
                .commit(vec![upsert("notes", 2 + round * 5 + n, 1)])
                .await
                .unwrap();
            tokio::task::yield_now().await;
        }
        writer.flush().await.unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let seen = watcher.join().unwrap();
    assert!(seen.len() >= 2, "{} generations seen", seen.len());
    let counts: Vec<usize> = seen.values().map(Vec::len).collect();
    assert!(
        counts.windows(2).all(|pair| pair[0] <= pair[1]),
        "segments only accumulate here: {counts:?}"
    );
}

/// A flush with nothing to flush, or any other change that leaves the
/// layers as they were, may still count: a count that changes more than it
/// must is safe for a scan, which only drops itself.
#[tokio::test]
async fn a_generation_never_goes_back() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    let mut last = 0;
    for _ in 0..3 {
        writer.flush().await.unwrap();
        let (_, now) = generation(&writer);
        assert!(now >= last);
        last = now;
    }
}
