//! An observer: a weak, read-only look at a partition, for a task that
//! samples it and must neither keep it in memory nor count as a use of it.

mod common;

use common::*;

#[tokio::test]
async fn an_observer_sees_the_partition_and_its_layer_generation() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    let observer = writer.partition().observer();
    assert_eq!(observer.incarnation(), writer.partition().incarnation());
    let (seen, generation) = observer
        .observe(|state, generation| (state.position(), generation))
        .expect("held by the writer");
    assert_eq!(seen, writer.partition().read(State::position));
    writer.flush().await.unwrap();
    let (_, after) = observer.observe(|_, generation| ((), generation)).unwrap();
    assert!(after > generation, "{generation} then {after}");
}

#[tokio::test]
async fn an_observer_does_not_keep_the_partition_and_is_told_when_it_is_gone() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let held = Arc::strong_count(writer.partition());
    let observer = writer.partition().observer();
    let again = observer.clone();
    assert_eq!(Arc::strong_count(writer.partition()), held, "weak only");
    assert!(observer.is_of(&again));
    let other = cluster.writer().await;
    assert!(!observer.is_of(&other.partition().observer()));
    drop(writer);
    assert!(
        observer.observe(|_, _| ()).is_none(),
        "the partition is gone"
    );
}
