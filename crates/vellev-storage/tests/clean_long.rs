//! DW-1171: cleaning a tenant whose chain is long. A clean reads every
//! link above what it deletes below before it deletes anything, and is
//! given a minute to: it reads them together, and keeps what it has read
//! for the next call.

mod common;

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::*;
use vellev_storage::blobs::{Blobs, Listed};
use vellev_storage::WalkRoom;

/// A store that takes `read` over every read, once `slow`; that counts the
/// bytes of logs being read; and that lists what is below `young_from` as
/// long since written, once that is set.
#[derive(Debug)]
struct Slow {
    inner: Arc<dyn Blobs>,
    read_millis: std::sync::atomic::AtomicU64,
    reads: AtomicUsize,
    reading: AtomicUsize,
    most_reading: AtomicUsize,
    young_from: AtomicU64,
    delete_millis: AtomicU64,
    list_millis: AtomicU64,
}

#[async_trait]
impl Blobs for Slow {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        let millis = self.read_millis.load(Ordering::SeqCst);
        let read = self.inner.get(key).await;
        let bytes = match &read {
            Ok(bytes) if key.ends_with(".log") => bytes.len(),
            _ => 0,
        };
        let now = self.reading.fetch_add(bytes, Ordering::SeqCst) + bytes;
        self.most_reading.fetch_max(now, Ordering::SeqCst);
        if millis > 0 {
            tokio::time::sleep(Duration::from_millis(millis)).await;
        }
        self.reading.fetch_sub(bytes, Ordering::SeqCst);
        self.reads.fetch_add(1, Ordering::SeqCst);
        read
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        let young_from = self.young_from.load(Ordering::SeqCst);
        let millis = self.list_millis.load(Ordering::SeqCst);
        if millis > 0 {
            tokio::time::sleep(Duration::from_millis(millis)).await;
        }
        let mut listed = self.inner.list(prefix).await?;
        for file in &mut listed {
            let name = file.key.rsplit('/').next().unwrap_or_default();
            let position: u64 = name.get(..20).and_then(|at| at.parse().ok()).unwrap_or(0);
            if position < young_from {
                file.modified = std::time::UNIX_EPOCH.into();
            }
        }
        Ok(listed)
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        let millis = self.delete_millis.load(Ordering::SeqCst);
        if millis > 0 {
            tokio::time::sleep(Duration::from_millis(millis)).await;
        }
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
        reading: AtomicUsize::new(0),
        most_reading: AtomicUsize::new(0),
        young_from: AtomicU64::new(0),
        delete_millis: AtomicU64::new(0),
        list_millis: AtomicU64::new(0),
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

const HOUR: Duration = Duration::from_secs(60 * 60);

/// A chain as [`long_chain`] makes one, with `checkpoints` more above its
/// files nothing needs, `between` commits under each, all of them young: a
/// clean with an hour's grace walks them all.
async fn deep_chain(checkpoints: u64, between: u64) -> (Cluster, Arc<Slow>, Writer) {
    let (cluster, slow, writer) = long_chain(0).await;
    let young_from = cluster.committed().await.log_position.0 + 1;
    for round in 0..checkpoints {
        for n in 0..between {
            let n = 100 + round * between + n;
            writer.commit(vec![written(n)]).await.unwrap();
        }
        writer.flush().await.unwrap();
    }
    slow.young_from.store(young_from, Ordering::SeqCst);
    (cluster, slow, writer)
}

/// Clean with an hour's grace until a call succeeds, at most `calls` times.
async fn deep_cleaned_within(writer: &Writer, calls: usize) -> (usize, usize) {
    for call in 1..=calls {
        match writer.clean(HOUR).await {
            Ok(deleted) => return (deleted, call),
            Err(error) => println!("call {call}: {error}"),
        }
    }
    panic!("no clean succeeded in {calls} calls")
}

async fn assert_rows(cluster: &Cluster, slow: &Slow) {
    slow.read_millis.store(0, Ordering::SeqCst);
    let follower = cluster.open().await;
    let rows = follower.partition().read(|state| {
        (0..8)
            .filter(|n| state.get(&name("notes"), id(*n)).is_some())
            .count()
    });
    assert_eq!(rows, 8);
}

#[tokio::test(start_paused = true)]
async fn a_walk_goes_on_across_checkpoints() {
    let (cluster, slow, writer) = deep_chain(10, 30).await;
    slow.read_millis.store(19_000, Ordering::SeqCst);
    let (deleted, calls) = deep_cleaned_within(&writer, 30).await;
    assert!(deleted > 0);
    assert!(calls > 1, "one call read it all");
    assert_rows(&cluster, &slow).await;
}

/// A checkpoint names the checkpoint before it, so the logs under one are
/// not on the walk, and are not read.
#[tokio::test(start_paused = true)]
async fn logs_under_a_checkpoint_are_not_read() {
    let (cluster, slow, writer) = deep_chain(5, 100).await;
    slow.reads.store(0, Ordering::SeqCst);
    assert!(writer.clean(HOUR).await.unwrap() > 0);
    let reads = slow.reads.load(Ordering::SeqCst);
    assert!(reads <= 12, "{reads} reads");
    assert_rows(&cluster, &slow).await;
}

/// A chain of checkpoints longer than one call can read, none of which the
/// coordinator still lists: each call goes on from the last, and the clean
/// ends having deleted what one that read it all at once deletes.
#[tokio::test(start_paused = true)]
async fn a_chain_of_forgotten_checkpoints_is_cleaned_over_several_calls() {
    const CHECKPOINTS: u64 = 100;
    let (_, _, quick) = deep_chain(CHECKPOINTS, 1).await;
    let expected = quick.clean(HOUR).await.unwrap();
    assert!(expected > 0);

    let (cluster, slow, writer) = deep_chain(CHECKPOINTS, 1).await;
    cluster.clock.advance(HOUR);
    cluster
        .coordinator
        .forget_history(&cluster.key, Duration::ZERO)
        .await
        .unwrap();
    let incarnation = cluster.committed().await.incarnation;
    let listed = cluster
        .coordinator
        .commits_after(&cluster.key, incarnation, LogPosition(0), 1_000)
        .await
        .unwrap();
    assert!(listed.len() <= 2, "{} commits still listed", listed.len());

    // Over 100 checkpoints, one at a time, 1.9 s each: some 200 s.
    slow.read_millis.store(1_900, Ordering::SeqCst);
    slow.reads.store(0, Ordering::SeqCst);
    let (deleted, calls) = deep_cleaned_within(&writer, 6).await;
    assert!(calls >= 3, "{calls} calls");
    assert_eq!(deleted, expected);
    // Each was read once: what a call had read, the next did not read again.
    let reads = slow.reads.load(Ordering::SeqCst);
    assert!(reads <= 110, "{reads} reads");
    assert_eq!(writer.clean(HOUR).await.unwrap(), 0);
    assert_rows(&cluster, &slow).await;
}

/// Small logs read first do not let many large ones be read together.
#[tokio::test(start_paused = true)]
async fn large_logs_are_read_within_their_budget() {
    let (cluster, slow, writer) = long_chain(0).await;
    for n in 0..6 {
        let mut large = written(n);
        if let Mutation::Upsert { properties, .. } = &mut large {
            properties.insert("title".to_string(), "x".repeat(3 << 19).into());
        }
        writer.commit(vec![large]).await.unwrap();
    }
    for n in 0..100 {
        writer.commit(vec![written(200 + n)]).await.unwrap();
    }
    slow.most_reading.store(0, Ordering::SeqCst);
    slow.read_millis.store(50, Ordering::SeqCst);
    assert!(writer.clean(Duration::ZERO).await.unwrap() > 0);
    let most = slow.most_reading.load(Ordering::SeqCst);
    assert!(most > 3 << 19, "no two large logs together: {most} bytes");
    assert!(most <= 4 << 20, "{most} bytes of logs read at once");
    assert_whole(&cluster, &slow, &writer).await;
}

#[tokio::test(start_paused = true)]
async fn a_full_room_does_not_stop_a_long_walk() {
    let (cluster, slow, writer) = long_chain(300).await;
    let room = WalkRoom::of(0);
    writer.keep_walked_in(room.clone()).await;
    slow.read_millis.store(19_000, Ordering::SeqCst);
    let (deleted, calls) = cleaned_within(&writer, 12).await;
    assert!(deleted > 0 && calls > 1);
    assert!(!writer.holds_walk_turn().await);
    assert_eq!(room.taken(), 0);
    assert_whole(&cluster, &slow, &writer).await;
}

#[tokio::test(start_paused = true)]
async fn two_walks_part_way_through_a_room_both_end() {
    let room = WalkRoom::of(3_000);
    let mut chains = Vec::new();
    for _ in 0..2 {
        let (cluster, slow, writer) = long_chain(300).await;
        writer.keep_walked_in(room.clone()).await;
        slow.read_millis.store(19_000, Ordering::SeqCst);
        chains.push((cluster, slow, writer, false));
    }
    for _ in 0..40 {
        for (_, _, writer, done) in &mut chains {
            if !*done {
                *done = writer.clean(Duration::ZERO).await.is_ok();
            }
        }
    }
    for (cluster, slow, writer, done) in &chains {
        assert!(*done, "a walk never ended");
        assert_whole(cluster, slow, writer).await;
    }
}

/// Two writers with no room, whose walks take many calls: the first has the
/// turn, and the second waits.
async fn waiting_pair(commits: u64, millis: u64) -> [(Cluster, Arc<Slow>, Writer); 2] {
    let room = WalkRoom::of(0);
    let first = long_chain(commits).await;
    let second = long_chain(commits).await;
    for (_, slow, writer) in [&first, &second] {
        writer.keep_walked_in(room.clone()).await;
        slow.read_millis.store(millis, Ordering::SeqCst);
        writer.clean(Duration::ZERO).await.unwrap_err();
    }
    assert!(first.2.holds_walk_turn().await);
    assert!(!second.2.holds_walk_turn().await);
    [first, second]
}

/// Whether the next call of `writer` takes the turn.
async fn takes_the_turn(writer: &Writer) -> bool {
    writer.clean(Duration::ZERO).await.unwrap_err();
    writer.holds_walk_turn().await
}

#[tokio::test(start_paused = true)]
async fn a_walk_that_ends_passes_the_turn_on() {
    let [first, second] = waiting_pair(300, 19_000).await;
    cleaned_within(&first.2, 12).await;
    assert!(!first.2.holds_walk_turn().await);
    assert!(takes_the_turn(&second.2).await);
}

#[tokio::test(start_paused = true)]
async fn a_writer_closed_passes_the_turn_on() {
    let [first, second] = waiting_pair(300, 19_000).await;
    drop(first);
    assert!(takes_the_turn(&second.2).await);
}

#[tokio::test(start_paused = true)]
async fn a_clean_that_fails_passes_the_turn_on() {
    let [(cluster, slow, writer), second] = waiting_pair(300, 19_000).await;
    let files = cluster.blobs.list("").await.unwrap();
    let newest = files
        .iter()
        .map(|file| file.key.clone())
        .filter(|key| key.ends_with(".log"))
        .max()
        .unwrap();
    cluster.blobs.delete(&newest).await.unwrap();
    slow.read_millis.store(0, Ordering::SeqCst);
    writer.clean(Duration::ZERO).await.unwrap_err();
    assert!(!writer.holds_walk_turn().await);
    assert!(takes_the_turn(&second.2).await);
}

#[tokio::test(start_paused = true)]
async fn a_call_that_reads_nothing_passes_the_turn_on() {
    let [first, second] = waiting_pair(300, 19_000).await;
    first.1.read_millis.store(70_000, Ordering::SeqCst);
    first.2.clean(Duration::ZERO).await.unwrap_err();
    assert!(!first.2.holds_walk_turn().await);
    assert!(takes_the_turn(&second.2).await);
}

#[tokio::test(start_paused = true)]
async fn a_holder_that_does_not_call_loses_the_turn() {
    let [first, second] = waiting_pair(300, 19_000).await;
    tokio::time::advance(2 * HOUR).await;
    assert!(takes_the_turn(&second.2).await);
    assert!(!first.2.holds_walk_turn().await);
}

#[tokio::test(start_paused = true)]
async fn six_hours_end_a_turn_only_while_another_waits() {
    let [first, second] = waiting_pair(3_000, 40_000).await;
    let between = Duration::from_secs(55 * 60);
    for _ in 0..6 {
        tokio::time::advance(between).await;
        first.2.clean(Duration::ZERO).await.unwrap_err();
        assert!(!takes_the_turn(&second.2).await);
    }
    tokio::time::advance(between).await;
    first.2.clean(Duration::ZERO).await.unwrap_err();
    assert!(takes_the_turn(&second.2).await);
    assert!(!first.2.holds_walk_turn().await);
    // Alone now, the second keeps it past its six hours.
    drop(first);
    for _ in 0..8 {
        tokio::time::advance(between).await;
        assert!(takes_the_turn(&second.2).await);
    }
}

/// A flush and a restore between calls given up: the walk goes on from the
/// new head, and deletes nothing still needed.
#[tokio::test(start_paused = true)]
async fn a_flush_and_a_restore_between_calls_are_walked() {
    let (cluster, slow, writer) = deep_chain(8, 30).await;
    let then = cluster.committed().await;
    slow.read_millis.store(19_000, Ordering::SeqCst);
    writer.clean(HOUR).await.unwrap_err();

    slow.read_millis.store(0, Ordering::SeqCst);
    writer.commit(vec![written(5_000)]).await.unwrap();
    writer.flush().await.unwrap();
    slow.read_millis.store(19_000, Ordering::SeqCst);
    writer.clean(HOUR).await.unwrap_err();

    slow.read_millis.store(0, Ordering::SeqCst);
    writer
        .restore(then.manifest.as_ref(), then.log_position)
        .await
        .unwrap();
    slow.read_millis.store(19_000, Ordering::SeqCst);
    let (deleted, _) = deep_cleaned_within(&writer, 20).await;
    assert!(deleted > 0);
    assert_rows(&cluster, &slow).await;
}

/// A chain with `commits` logs under its latest checkpoint, none needed,
/// whose writer keeps what it reads under a turn.
async fn much_to_delete(commits: u64) -> (Cluster, Arc<Slow>, Writer) {
    let (cluster, slow, writer) = long_chain(commits).await;
    writer.flush().await.unwrap();
    writer.keep_walked_in(WalkRoom::of(0)).await;
    (cluster, slow, writer)
}

/// What one call deletes of [`much_to_delete`].
async fn deleted_at_once(commits: u64) -> usize {
    let (_, _, writer) = much_to_delete(commits).await;
    writer.clean(Duration::ZERO).await.unwrap()
}

/// A clean that gives way between lots of deletions says it has not
/// finished and keeps its turn, and the next deletes the rest.
#[tokio::test(start_paused = true)]
async fn a_clean_that_gives_way_while_deleting_is_not_done_with() {
    let all = deleted_at_once(60).await;
    let (cluster, slow, writer) = much_to_delete(60).await;
    slow.delete_millis.store(1_000, Ordering::SeqCst);
    let (cut, flushed) = tokio::join!(writer.clean_yielding(Duration::ZERO, &|| false), async {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        writer.flush().await
    });
    flushed.unwrap();
    let cut = cut.unwrap();
    assert!(cut > 0 && cut < all, "{cut} of {all}");
    assert!(writer.clean_unfinished());
    assert!(writer.holds_walk_turn().await);

    slow.delete_millis.store(0, Ordering::SeqCst);
    let rest = writer
        .clean_yielding(Duration::ZERO, &|| false)
        .await
        .unwrap();
    assert_eq!(cut + rest, all);
    assert!(!writer.clean_unfinished());
    assert!(!writer.holds_walk_turn().await);
    assert_whole(&cluster, &slow, &writer).await;
}

/// So does one whose deletions take longer than it is given.
#[tokio::test(start_paused = true)]
async fn a_clean_that_runs_out_of_time_deleting_is_not_done_with() {
    let all = deleted_at_once(60).await;
    let (cluster, slow, writer) = much_to_delete(60).await;
    slow.delete_millis.store(25_000, Ordering::SeqCst);
    let cut = writer.clean(Duration::ZERO).await.unwrap();
    assert!(cut > 0 && cut < all, "{cut} of {all}");
    assert!(writer.clean_unfinished());
    assert!(writer.holds_walk_turn().await);

    slow.delete_millis.store(0, Ordering::SeqCst);
    assert_eq!(cut + writer.clean(Duration::ZERO).await.unwrap(), all);
    assert!(!writer.clean_unfinished());
    assert!(!writer.holds_walk_turn().await);
    assert_whole(&cluster, &slow, &writer).await;
}

/// A call that gives way while walking, after one that deleted as many as
/// one does, leaves the clean unfinished.
#[tokio::test(start_paused = true)]
async fn giving_way_after_a_full_lot_leaves_the_clean_unfinished() {
    let (cluster, slow, writer) = much_to_delete(1_100).await;
    let first = writer.clean(Duration::ZERO).await.unwrap();
    assert_eq!(first, Writer::CLEANED_AT_ONCE);
    assert!(!writer.clean_unfinished());
    assert!(writer.holds_walk_turn().await);
    for n in 0..3 {
        writer.commit(vec![written(n)]).await.unwrap();
    }
    slow.read_millis.store(5_000, Ordering::SeqCst);
    let (second, flushed) = tokio::join!(writer.clean_yielding(Duration::ZERO, &|| false), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        writer.flush().await
    });
    flushed.unwrap();
    assert_eq!(second.unwrap(), 0);
    assert!(writer.clean_unfinished());

    slow.read_millis.store(0, Ordering::SeqCst);
    assert!(writer.clean(Duration::ZERO).await.unwrap() > 0);
    assert!(!writer.clean_unfinished());
    assert_whole(&cluster, &slow, &writer).await;
}

/// Three writers of one room: the first has the turn, the second waits for
/// it, and the third has yet to call.
async fn one_waiting() -> [(Cluster, Arc<Slow>, Writer); 3] {
    let room = WalkRoom::of(0);
    let first = long_chain(300).await;
    let second = long_chain(300).await;
    let third = long_chain(300).await;
    for (_, slow, writer) in [&first, &second, &third] {
        writer.keep_walked_in(room.clone()).await;
        slow.read_millis.store(19_000, Ordering::SeqCst);
    }
    first.2.clean(Duration::ZERO).await.unwrap_err();
    second.2.clean(Duration::ZERO).await.unwrap_err();
    assert!(first.2.holds_walk_turn().await);
    [first, second, third]
}

/// A writer that waited for the turn and whose walk ended without it holds
/// no one else back.
#[tokio::test(start_paused = true)]
async fn a_walk_that_ends_leaves_the_queue() {
    let [first, second, third] = one_waiting().await;
    second.1.read_millis.store(0, Ordering::SeqCst);
    second.2.clean(Duration::ZERO).await.unwrap();
    drop(first);
    assert!(takes_the_turn(&third.2).await);
}

/// Nor does one whose clean fails.
#[tokio::test(start_paused = true)]
async fn a_clean_that_fails_leaves_the_queue() {
    let [first, (cluster, slow, second), third] = one_waiting().await;
    // Quick enough now to reach the missing file within its time.
    slow.read_millis.store(0, Ordering::SeqCst);
    let files = cluster.blobs.list("").await.unwrap();
    let newest = files
        .iter()
        .map(|file| file.key.clone())
        .filter(|key| key.ends_with(".log"))
        .max()
        .unwrap();
    cluster.blobs.delete(&newest).await.unwrap();
    let failed = second.clean(Duration::ZERO).await.unwrap_err();
    assert!(
        matches!(failed.root(), vellev_storage::StorageError::Missing { .. }),
        "{failed}"
    );
    drop(first);
    assert!(takes_the_turn(&third.2).await);
}

/// Nor does one that no longer gets as far as asking for the turn.
#[tokio::test(start_paused = true)]
async fn a_clean_that_gets_nowhere_leaves_the_queue() {
    let [first, second, third] = one_waiting().await;
    second.1.read_millis.store(70_000, Ordering::SeqCst);
    second.2.clean(Duration::ZERO).await.unwrap_err();
    drop(first);
    assert!(takes_the_turn(&third.2).await);
}

/// Nor does one that waited, and then found room for what it read and so
/// never came to ask.
#[tokio::test(start_paused = true)]
async fn a_writer_that_finds_room_leaves_the_queue() {
    // Room for what one call reads, and not for what two do.
    let room = WalkRoom::of(30_000);
    let filler = long_chain(300).await;
    let first = long_chain(300).await;
    let second = long_chain(300).await;
    let third = long_chain(300).await;
    for (_, slow, writer) in [&filler, &first, &second, &third] {
        writer.keep_walked_in(room.clone()).await;
        slow.read_millis.store(19_000, Ordering::SeqCst);
    }
    filler.2.clean(Duration::ZERO).await.unwrap_err();
    first.2.clean(Duration::ZERO).await.unwrap_err();
    second.2.clean(Duration::ZERO).await.unwrap_err();
    assert!(first.2.holds_walk_turn().await);
    assert!(!second.2.holds_walk_turn().await);
    drop(filler);
    drop(first);
    second.2.clean(Duration::ZERO).await.unwrap_err();
    assert!(second.2.walked_bytes().await > 0);
    assert!(!second.2.holds_walk_turn().await, "it asked for the turn");
    assert!(takes_the_turn(&third.2).await);
}

/// What one call read is not counted as the next one's: a call that runs
/// out of time while still listing has got no further.
#[tokio::test(start_paused = true)]
async fn a_call_that_only_lists_has_got_no_further() {
    let (_, slow, writer) = long_chain(300).await;
    slow.read_millis.store(19_000, Ordering::SeqCst);
    writer.clean(Duration::ZERO).await.unwrap_err();
    assert!(writer.clean_unfinished());
    slow.list_millis.store(70_000, Ordering::SeqCst);
    writer.clean(Duration::ZERO).await.unwrap_err();
    assert!(!writer.clean_unfinished());
}
