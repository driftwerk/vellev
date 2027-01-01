//! How many segments opens decode at once, node-wide, and how each shares
//! the slots and fetches ahead (node memory note, M6a).

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::*;
use vellev_storage::Decodes;

/// The slots are the process's: one rule at a time.
static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Segments in each tenant opened.
const SEGMENTS: usize = 8;

/// A store counting the segments read, and holding them while asked.
#[derive(Debug)]
struct Counted {
    inner: Arc<dyn Blobs>,
    read: AtomicUsize,
    holding: tokio::sync::watch::Sender<bool>,
}

#[async_trait]
impl Blobs for Counted {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.ends_with(".segment") {
            let mut holding = self.holding.subscribe();
            holding.wait_for(|holding| !holding).await.unwrap();
            self.read.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// A tenant of [`SEGMENTS`] segments, on a store of its own.
async fn segmented() -> (Cluster, Arc<Counted>) {
    let mut cluster = Cluster::new().await;
    let counted = Arc::new(Counted {
        inner: cluster.blobs.clone(),
        read: AtomicUsize::new(0),
        holding: tokio::sync::watch::Sender::default(),
    });
    cluster.blobs = counted.clone();
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    for segment in 0..SEGMENTS {
        writer
            .commit(vec![upsert("notes", segment as u8, 1)])
            .await
            .unwrap();
        writer.flush().await.unwrap();
    }
    (cluster, counted)
}

fn open(cluster: &Cluster) -> tokio::task::JoinHandle<()> {
    let (key, blobs) = (cluster.key.clone(), cluster.blobs.clone());
    let coordinator = cluster.coordinator.clone();
    tokio::spawn(async move {
        let committed = coordinator.committed(&key).await.unwrap().unwrap();
        Follower::open(key, blobs, &committed).await.unwrap();
    })
}

async fn comes(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} within 30 s"));
}

async fn ended(open: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(30), open)
        .await
        .expect("an open never ended")
        .unwrap();
}

async fn a_while() {
    tokio::time::sleep(Duration::from_millis(200)).await;
}

/// M6-R1. One open alone decodes as many segments at once as there are
/// slots, fetching at most two beyond them; two opens at once, no more
/// between them, and no more fetched than two each and one for each slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opens_decode_no_more_segments_at_once_than_there_are_slots() {
    let _alone = ALONE.lock().await;
    let decodes = Decodes::shared();
    decodes.set_slots(3);
    let ((one, read), (other, others)) = (segmented().await, segmented().await);
    decodes.hold(true);
    let first = open(&one);
    comes("one open never filled the slots", || {
        decodes.held().iter().sum::<usize>() == 3
    })
    .await;
    comes("the open never fetched ahead", || {
        read.read.load(Ordering::SeqCst) >= 5
    })
    .await;
    a_while().await;
    assert_eq!(read.read.load(Ordering::SeqCst), 5, "fetched ahead");
    let second = open(&other);
    comes("the second open never fetched its own", || {
        others.read.load(Ordering::SeqCst) >= 2
    })
    .await;
    a_while().await;
    assert_eq!(decodes.peak(), 3);
    // The second has its own two, and none of the node's to share.
    assert_eq!(others.read.load(Ordering::SeqCst), 2, "fetched ahead");
    decodes.hold(false);
    ended(first).await;
    ended(second).await;
    assert_eq!(decodes.peak(), 3);
    assert!(decodes.held().is_empty());
}

/// M6-R1b. While another open waits, one holds all slots but one at the
/// most: a slot let go by the first goes to the second.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_waiting_is_given_the_slot_the_one_holding_all_lets_go() {
    let _alone = ALONE.lock().await;
    let decodes = Decodes::shared();
    decodes.set_slots(3);
    let ((one, _), (other, _)) = (segmented().await, segmented().await);
    decodes.hold(true);
    let first = open(&one);
    comes("one open never filled the slots", || decodes.held() == [3]).await;
    let second = open(&other);
    a_while().await;
    decodes.let_one_go();
    comes("the second open got no slot", || decodes.held() == [2, 1]).await;
    decodes.hold(false);
    ended(first).await;
    ended(second).await;
}

/// M6-R1b. A tenant whose store holds its fetches holds no slot: another's
/// open ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_whose_fetches_are_held_holds_up_no_other() {
    let _alone = ALONE.lock().await;
    let decodes = Decodes::shared();
    decodes.set_slots(1);
    let ((slow, store), (other, _)) = (segmented().await, segmented().await);
    store.holding.send_replace(true);
    let held = open(&slow);
    a_while().await;
    ended(open(&other)).await;
    store.holding.send_replace(false);
    ended(held).await;
}

/// M6-R1. An open given up part way lets its slots go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_given_up_leaves_no_slot_held() {
    let _alone = ALONE.lock().await;
    let decodes = Decodes::shared();
    decodes.set_slots(2);
    let (one, _) = segmented().await;
    decodes.hold(true);
    let first = open(&one);
    comes("the open never filled the slots", || decodes.held() == [2]).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    a_while().await;
    // Its decodes run still, and hold their slots until they end.
    assert_eq!(decodes.held(), [2]);
    decodes.hold(false);
    comes("a slot was kept", || decodes.held().is_empty()).await;
    ended(open(&one)).await;
}

/// DW-1214. A copy's load that has ended with decodes still running has not
/// let go of what it is to be freed with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_load_given_up_is_not_freed_while_its_decodes_run() {
    let _alone = ALONE.lock().await;
    let decodes = Decodes::shared();
    decodes.set_slots(2);
    let (one, _) = segmented().await;
    let gone = Arc::new(tokio::sync::watch::Sender::new(()));
    let freed = gone.subscribe();
    decodes.hold(true);
    let load = tokio::spawn({
        let (key, blobs) = (one.key.clone(), one.blobs.clone());
        let coordinator = one.coordinator.clone();
        async move {
            let committed = coordinator.committed(&key).await.unwrap().unwrap();
            vellev_storage::Follower::open_closing(
                key,
                blobs,
                coordinator,
                &committed,
                Some(1),
                &gone,
            )
            .await
            .map(drop)
        }
    });
    comes("the load never filled the slots", || decodes.held() == [2]).await;
    load.abort();
    assert!(load.await.unwrap_err().is_cancelled());
    a_while().await;
    assert!(freed.has_changed().is_ok(), "freed while its decodes ran");
    decodes.hold(false);
    comes("never freed", || freed.has_changed().is_err()).await;
}
