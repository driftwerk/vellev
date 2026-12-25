//! DW-1171: cleaning a tenant whose chain is long. A clean reads every
//! link above what it deletes below before it deletes anything, and is
//! given a minute to: it reads them together, and keeps what it has read
//! for the next call.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::*;
use vellev_storage::blobs::{Blobs, Listed};
use vellev_storage::WalkRoom;

/// A store that takes `read` over every read, once `slow`.
#[derive(Debug)]
struct Slow {
    inner: Arc<dyn Blobs>,
    read_millis: std::sync::atomic::AtomicU64,
    reads: AtomicUsize,
}

#[async_trait]
impl Blobs for Slow {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        let millis = self.read_millis.load(Ordering::SeqCst);
        if millis > 0 {
            tokio::time::sleep(Duration::from_millis(millis)).await;
        }
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

fn written(n: u64) -> Mutation {
    Mutation::Upsert {
        collection: name("notes"),
        id: id((n % 8) as u8),
        properties: serde_json::Map::from_iter([("n".to_string(), n.into())]),
        vector: Some(vec![1.0, 2.0]),
        only_if_version: None,
    }
}

/// A partition with files nothing needs, from before its latest
/// checkpoint, and `commits` commits above that checkpoint.
async fn long_chain(commits: u64) -> (Cluster, Arc<Slow>, Writer) {
    let mut cluster = Cluster::new().await;
    let slow = Arc::new(Slow {
        inner: cluster.blobs.clone(),
        read_millis: Default::default(),
        reads: AtomicUsize::new(0),
    });
    cluster.blobs = slow.clone();
    let writer = cluster.writer().await;
    writer
        .commit(vec![Mutation::CreateCollection(Box::new(schema("notes")))])
        .await
        .unwrap();
    for n in 0..3 {
        writer.commit(vec![written(n)]).await.unwrap();
        writer.flush().await.unwrap();
    }
    for n in 0..commits {
        writer.commit(vec![written(100 + n)]).await.unwrap();
    }
    let files = cluster.blobs.list("").await.unwrap();
    let logs = files.iter().filter(|file| file.key.contains("/log/"));
    assert!(logs.count() as u64 >= commits, "no chain was built");
    (cluster, slow, writer)
}

/// Clean until a call succeeds, at most `calls` times; returns what that
/// call deleted and how many it took.
async fn cleaned_within(writer: &Writer, calls: usize) -> (usize, usize) {
    for call in 1..=calls {
        match writer.clean(Duration::ZERO).await {
            Ok(deleted) => return (deleted, call),
            Err(error) => println!("call {call}: {error}"),
        }
    }
    panic!("no clean succeeded in {calls} calls")
}

/// Every row is read back by a copy loaded afresh, and nothing below the
/// latest checkpoint but what it lists is left.
async fn assert_whole(cluster: &Cluster, slow: &Slow, writer: &Writer) {
    slow.read_millis.store(0, Ordering::SeqCst);
    let follower = cluster.open().await;
    let rows = follower.partition().read(|state| {
        (0..8)
            .filter(|n| state.get(&name("notes"), id(*n)).is_some())
            .count()
    });
    assert_eq!(rows, 8);
    assert_eq!(writer.clean(Duration::ZERO).await.unwrap(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_long_chain_on_a_slow_store_is_cleaned() {
    let (cluster, slow, writer) = long_chain(3_000).await;
    let before = cluster.blobs.list("").await.unwrap().len();
    slow.read_millis.store(50, Ordering::SeqCst);
    let (deleted, _) = cleaned_within(&writer, 5).await;
    assert!(deleted > 0);
    let left = cluster.blobs.list("").await.unwrap().len();
    assert_eq!(left, before - deleted);
    assert_whole(&cluster, &slow, &writer).await;
}

/// A walk longer than one call is given ends after several: each goes on
/// from what the last one read.
#[tokio::test(start_paused = true)]
async fn a_clean_given_up_goes_on_where_it_was() {
    let (cluster, slow, writer) = long_chain(300).await;
    // 300 links at 19 s a read, some 375 s even read 16 at a time: no one
    // call of a minute can read them.
    slow.read_millis.store(19_000, Ordering::SeqCst);
    slow.reads.store(0, Ordering::SeqCst);
    let (deleted, calls) = cleaned_within(&writer, 12).await;
    assert!(deleted > 0);
    assert!(calls > 1, "one call read it all");
    // Each link was read once, but those under way as a call was given up.
    let reads = slow.reads.load(Ordering::SeqCst);
    assert!(reads <= 320, "{reads} reads");
    assert_whole(&cluster, &slow, &writer).await;
}

/// What was read for an earlier call is read no more: the next reads what
/// has been committed since.
#[tokio::test]
async fn a_later_clean_reads_what_is_new() {
    let (cluster, slow, writer) = long_chain(200).await;
    assert!(writer.clean(Duration::ZERO).await.unwrap() > 0);
    for n in 0..5 {
        writer.commit(vec![written(1_000 + n)]).await.unwrap();
    }
    slow.reads.store(0, Ordering::SeqCst);
    assert_eq!(writer.clean(Duration::ZERO).await.unwrap(), 0);
    let reads = slow.reads.load(Ordering::SeqCst);
    assert!(reads <= 70, "{reads} reads");
    assert_whole(&cluster, &slow, &writer).await;
}

#[tokio::test(start_paused = true)]
async fn a_clean_given_up_part_way_deletes_nothing() {
    let (cluster, slow, writer) = long_chain(300).await;
    let before = cluster.blobs.list("").await.unwrap();
    slow.read_millis.store(19_000, Ordering::SeqCst);
    for _ in 0..3 {
        writer.clean(Duration::ZERO).await.unwrap_err();
        assert_eq!(cluster.blobs.list("").await.unwrap(), before);
    }
}

/// A log read by an earlier call, and since folded into a kept run, goes
/// missing: the next clean finds it gone, and deletes nothing.
#[tokio::test(start_paused = true)]
async fn a_kept_file_gone_missing_is_found() {
    let (cluster, slow, writer) = long_chain(300).await;
    slow.read_millis.store(19_000, Ordering::SeqCst);
    // The first reads the newest logs; the second walks them into a run.
    for _ in 0..2 {
        writer.clean(Duration::ZERO).await.unwrap_err();
    }
    let files = cluster.blobs.list("").await.unwrap();
    let mut logs: Vec<String> = files
        .into_iter()
        .map(|file| file.key)
        .filter(|key| key.contains("/log/"))
        .collect();
    logs.sort();
    let gone = logs[logs.len() - 2].clone();
    cluster.blobs.delete(&gone).await.unwrap();
    let before = cluster.blobs.list("").await.unwrap();
    slow.read_millis.store(0, Ordering::SeqCst);
    let refused = writer.clean(Duration::ZERO).await.unwrap_err();
    assert!(
        matches!(refused, StorageError::Missing { .. }),
        "{refused:?}"
    );
    assert_eq!(cluster.blobs.list("").await.unwrap(), before);
}

/// With less room than the chain takes, or none, what there is no room for
/// goes with the call, and the clean deletes the same.
#[tokio::test]
async fn no_more_is_kept_than_there_is_room_for() {
    let (_, _, writer) = long_chain(300).await;
    let all = writer.clean(Duration::ZERO).await.unwrap();
    assert!(all > 0);
    for most in [0, 2_000] {
        let (cluster, slow, writer) = long_chain(300).await;
        let room = WalkRoom::of(most);
        writer.keep_walked_in(room.clone()).await;
        assert_eq!(writer.clean(Duration::ZERO).await.unwrap(), all);
        let kept = writer.walked_bytes().await;
        assert!(kept <= most, "{kept} bytes kept of {most}");
        assert_eq!(room.taken(), kept);
        assert_whole(&cluster, &slow, &writer).await;
    }
}

/// Writers that share a room keep no more than it between them, and give
/// back what they held of it when they are gone.
#[tokio::test]
async fn writers_share_one_room_for_what_they_keep() {
    const MOST: usize = 3_000;
    let room = WalkRoom::of(MOST);
    let mut chains = Vec::new();
    for _ in 0..3 {
        let (cluster, slow, writer) = long_chain(300).await;
        writer.keep_walked_in(room.clone()).await;
        assert!(writer.clean(Duration::ZERO).await.unwrap() > 0);
        assert!(room.taken() <= MOST, "{} bytes taken", room.taken());
        chains.push((cluster, slow, writer));
    }
    for (cluster, slow, writer) in &chains {
        assert_whole(cluster, slow, writer).await;
    }
    let mut kept = Vec::new();
    for (_, _, writer) in &chains {
        kept.push(writer.walked_bytes().await);
    }
    assert!(kept[0] > 0);
    assert_eq!(room.taken(), kept.iter().sum::<usize>());
    assert!(room.taken() <= MOST, "{} bytes taken", room.taken());
    drop(chains.remove(0));
    assert_eq!(room.taken(), kept.iter().skip(1).sum::<usize>());
    drop(chains);
    assert_eq!(room.taken(), 0);
}
