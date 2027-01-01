//! DW-1005: a backup pass reads the records it does not already know, and
//! deletes nothing on a summary that may be wrong. All on made-up data in a
//! store in memory, which each test makes and only that test deletes from.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::HashMap;

use common::*;
use md5::{Digest, Md5};
use vellev_storage::backups::{Backup, Backups, Held, Owner, Taken};
use vellev_storage::coordinator::ClusterId;
use vellev_storage::summaries::Summaries;
use vellev_storage::Transfers;

/// Kept far longer than any record here is old.
const LONG: Duration = Duration::from_secs(35 * 86_400);
const DAY: Duration = Duration::from_secs(86_400);

struct Always;

#[async_trait]
impl Held for Always {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    fn still(&self) -> bool {
        true
    }
}

/// Held by the clock so many times it is asked, and no more.
struct Limited(AtomicUsize);

#[async_trait]
impl Held for Limited {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(self.0.load(Ordering::SeqCst) > 0)
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(self.0.load(Ordering::SeqCst) > 0)
    }
    fn still(&self) -> bool {
        self.0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    }
}

/// How a store names the contents of a file in its listings.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Etags {
    /// As S3 does: the MD5 of a file put whole, and one that is not it, with
    /// the number of parts after it, for a file put in parts.
    Md5,
    /// The same, with the same time and size, whatever is written.
    Same,
}

#[derive(Debug, Default)]
struct Seen {
    /// The records read, in the order they were asked for.
    reads: Vec<String>,
    /// What a key is listed as whatever is written under it since.
    pinned: HashMap<String, Listed>,
    /// Records that go as they are next read.
    vanishing: BTreeSet<String>,
    /// Records whose next read finds nothing, though the file stays.
    missed: BTreeSet<String>,
    /// Records whose reads fail.
    failing: BTreeSet<String>,
    /// What is written over a record once it has next been read.
    after_read: HashMap<String, Bytes>,
    /// A record that is written once another has next been read.
    arriving: HashMap<String, (String, Bytes)>,
    /// How many listings of the records are answered before one fails.
    listing_fails_after: Option<usize>,
}

/// A store that says what it was asked, whose records are all listed as
/// written at one time.
#[derive(Debug)]
struct Tagged {
    inner: Arc<dyn Blobs>,
    etags: Etags,
    part_bytes: usize,
    seen: Mutex<Seen>,
}

fn is_record(key: &str) -> bool {
    key.contains("/records/")
}

impl Tagged {
    fn new(etags: Etags, part_bytes: usize) -> Arc<Self> {
        let inner = ObjectBlobs::new(Arc::new(InMemory::new())).transferring(Transfers {
            part_bytes,
            ..Transfers::default()
        });
        Arc::new(Self {
            inner: Arc::new(inner),
            etags,
            part_bytes,
            seen: Mutex::default(),
        })
    }

    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        self.seen.lock().unwrap()
    }

    /// The records read since this was last asked, sorted.
    fn reads(&self) -> Vec<String> {
        let mut reads = std::mem::take(&mut self.seen().reads);
        reads.sort();
        reads
    }

    async fn listing(&self, listed: Listed) -> vellev_storage::Result<Listed> {
        if !is_record(&listed.key) {
            return Ok(listed);
        }
        let pinned = self.seen().pinned.get(&listed.key).cloned();
        if let Some(pinned) = pinned {
            return Ok(pinned);
        }
        let (etag, size) = match self.etags {
            Etags::Same => ("\"opaque\"".to_string(), 1),
            Etags::Md5 => {
                let bytes = self.inner.get(&listed.key).await?;
                let parts = bytes.len().div_ceil(self.part_bytes);
                let md5 = format!("{:x}", Md5::digest(&bytes));
                match parts > 1 {
                    true => (format!("\"{md5}-{parts}\""), bytes.len() as u64),
                    false => (format!("\"{md5}\""), bytes.len() as u64),
                }
            }
        };
        Ok(Listed {
            key: listed.key,
            modified: Utc.timestamp_opt(0, 0).unwrap(),
            etag: Some(etag),
            size,
        })
    }

    /// Have `key` listed from now on as it is now.
    async fn pin(&self, key: &str) {
        let parent = &key[..=key.rfind('/').unwrap()];
        let listed = self.list(parent).await.unwrap();
        let listed = listed.into_iter().find(|listed| listed.key == key);
        let listed = listed.expect("the key is listed");
        self.seen().pinned.insert(key.to_string(), listed);
    }

    async fn has(&self, key: &str) -> bool {
        self.inner.get(key).await.is_ok()
    }
}

#[async_trait]
impl Blobs for Tagged {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }

    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if !is_record(key) {
            return self.inner.get(key).await;
        }
        let (fails, vanishes, missed) = {
            let mut seen = self.seen();
            seen.reads.push(key.to_string());
            (
                seen.failing.contains(key),
                seen.vanishing.remove(key),
                seen.missed.remove(key),
            )
        };
        if missed {
            return Err(StorageError::Missing {
                key: key.to_string(),
            });
        }
        if fails {
            return Err(StorageError::Blob {
                key: key.to_string(),
                source: "made to fail".into(),
            });
        }
        if vanishes {
            self.inner.delete(key).await?;
        }
        let bytes = self.inner.get(key).await?;
        let new = self.seen().after_read.remove(key);
        if let Some(new) = new {
            self.inner.put(key, new).await?;
        }
        let arriving = self.seen().arriving.remove(key);
        if let Some((other, record)) = arriving {
            self.inner.put(&other, record).await?;
        }
        Ok(bytes)
    }

    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        if is_record(prefix) {
            let fails = {
                let mut seen = self.seen();
                let left = seen.listing_fails_after.take();
                seen.listing_fails_after = left.and_then(|left| left.checked_sub(1));
                left == Some(0)
            };
            if fails {
                return Err(StorageError::Blob {
                    key: prefix.to_string(),
                    source: "made to fail".into(),
                });
            }
        }
        let mut listed = Vec::new();
        for file in self.inner.list(prefix).await? {
            listed.push(self.listing(file).await?);
        }
        Ok(listed)
    }

    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// One tenant's backups, seeded by hand in the shape of one really taken.
struct Kept {
    store: Arc<Tagged>,
    owner: Owner,
    like: Backup,
    clock: Arc<ManualClock>,
    /// What `backups` remembers.
    summaries: Summaries,
    backups: Backups,
}

async fn kept_in(store: Arc<Tagged>) -> Kept {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    let cluster_id: ClusterId = cluster.coordinator.cluster().await.unwrap();
    let identity = cluster
        .coordinator
        .identity(&cluster.key.tenant)
        .await
        .unwrap()
        .unwrap();
    let owner = Owner::new(&cluster.key.tenant, identity, cluster_id);
    let taking = Backups::new(store.clone());
    let copied = taking
        .copy(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner,
            std::slice::from_ref(&cluster.key),
            &Always,
        )
        .await
        .unwrap()
        .unwrap();
    let like = taking.complete(copied, &Always).await.unwrap();
    // Only its shape is wanted: the record and its files go.
    taking.forget(&like).await.unwrap();
    let under = format!("_backups/{}/data/", owner.tenant);
    for file in store.inner.list(&under).await.unwrap() {
        store.delete(&file.key).await.unwrap();
    }
    let clock = Arc::new(ManualClock::starting_at(
        like.taken_at + chrono::Duration::minutes(1),
    ));
    let summaries = Summaries::default();
    let backups = Backups::new(store.clone())
        .timed_by(clock.clone())
        .remembering_in(summaries.clone());
    store.reads();
    Kept {
        store,
        owner,
        like,
        clock,
        summaries,
        backups,
    }
}

async fn kept(etags: Etags) -> Kept {
    kept_in(Tagged::new(etags, 16 * 1024 * 1024)).await
}

impl Kept {
    /// Another node's backups of the same store, which knows nothing yet.
    fn another(&self) -> Backups {
        Backups::new(self.store.clone()).timed_by(self.clock.clone())
    }

    fn data(&self) -> String {
        let (tenant, lineage, cluster) =
            (&self.owner.tenant, self.owner.lineage, self.owner.cluster);
        format!("_backups/{tenant}/data/{lineage}/{cluster}/")
    }

    /// Where the file a record lists as `name` is kept.
    fn file(&self, name: &str) -> String {
        format!("{}{}/0/{name}", self.data(), self.owner.tenant)
    }

    async fn put_file(&self, name: &str) {
        self.store
            .put(&self.file(name), Bytes::from_static(b"log"))
            .await
            .unwrap();
    }

    /// A record taken `minutes` ago that lists `files`.
    fn backup(&self, minutes: i64, files: &[String]) -> Backup {
        let tenant = &self.owner.tenant;
        let files = files.iter().map(|name| format!("{tenant}/0/{name}"));
        Backup {
            id: uuid::Uuid::new_v4(),
            taken_at: self.like.taken_at - chrono::Duration::minutes(minutes),
            partitions: vec![Taken {
                files: files.collect(),
                ..self.like.partitions[0].clone()
            }],
            ..self.like.clone()
        }
    }

    fn key(&self, backup: &Backup, suffix: &str) -> String {
        let (tenant, lineage, cluster) =
            (&self.owner.tenant, self.owner.lineage, self.owner.cluster);
        format!(
            "_backups/{tenant}/records/{lineage}/{cluster}/{:020}-{}{suffix}",
            backup.taken_at.timestamp_millis(),
            backup.id.simple()
        )
    }

    async fn write(&self, key: &str, backup: &Backup) {
        self.store.put(key, encoded(backup)).await.unwrap();
    }

    /// Keep a complete backup taken `minutes` ago of `files`, and the files.
    async fn keep(&self, minutes: i64, files: &[&str]) -> (String, Backup) {
        let files: Vec<String> = files.iter().map(|name| name.to_string()).collect();
        for name in &files {
            self.put_file(name).await;
        }
        let backup = self.backup(minutes, &files);
        let key = self.key(&backup, ".backup.json");
        self.write(&key, &backup).await;
        (key, backup)
    }

    /// `backup` as it would be were it to list `files`.
    fn relisted(&self, backup: &Backup, files: &[&str]) -> Backup {
        let mut new = backup.clone();
        let tenant = &self.owner.tenant;
        new.partitions[0].files = files
            .iter()
            .map(|name| format!("{tenant}/0/{name}"))
            .collect();
        new
    }

    async fn prune(&self, backups: &Backups, keep: Duration) -> vellev_storage::Result<usize> {
        backups.prune(&cleaned(), &self.owner, keep, &Always).await
    }

    async fn records(&self) -> usize {
        let under = format!("_backups/{}/records/", self.owner.tenant);
        self.store.inner.list(&under).await.unwrap().len()
    }
}

fn encoded(backup: &Backup) -> Bytes {
    Bytes::from(serde_json::to_vec_pretty(backup).unwrap())
}

#[tokio::test]
async fn the_reads_of_a_pass_do_not_grow_with_the_records_kept() {
    let mut second = Vec::new();
    for records in [40, 400] {
        let kept = kept(Etags::Md5).await;
        for n in 1..=records {
            kept.keep(n, &[&format!("log-{n}")]).await;
        }
        kept.prune(&kept.backups, LONG).await.unwrap();
        kept.store.reads();

        kept.put_file("orphan").await;
        kept.prune(&kept.backups, LONG).await.unwrap();
        assert!(!kept.store.has(&kept.file("orphan")).await);
        let reads = kept.store.reads().len();
        assert!(reads <= 3, "{reads} records read with {records} kept");
        second.push(reads);

        // With nothing new and nothing to delete, none is read.
        kept.prune(&kept.backups, LONG).await.unwrap();
        assert_eq!(kept.store.reads(), Vec::<String>::new());
        // A new one is.
        let (new, _) = kept.keep(0, &["new"]).await;
        kept.prune(&kept.backups, LONG).await.unwrap();
        assert_eq!(kept.store.reads(), vec![new]);
        for n in 1..=records {
            assert!(kept.store.has(&kept.file(&format!("log-{n}"))).await);
        }
    }
    assert_eq!(second[0], second[1]);
}

#[tokio::test]
async fn over_500_records_are_pruned_however_far_apart_the_turns_are() {
    let kept = kept(Etags::Md5).await;
    for n in 1..=600 {
        // 15 minutes apart, counted from the clock, a minute on.
        kept.keep(n * 15 - 1, &[&format!("log-{n}")]).await;
    }
    kept.prune(&kept.backups, DAY).await.unwrap();
    assert_eq!(kept.records().await, 96);
    kept.store.reads();

    // Far longer than two of any backup interval in use.
    kept.clock.advance(Duration::from_secs(3_600));
    kept.prune(&kept.backups, DAY).await.unwrap();
    assert_eq!(kept.records().await, 92);
    let reads = kept.store.reads().len();
    assert!(reads <= 3, "{reads} records read on the next turn");

    // A node that knows nothing prunes in its first pass.
    kept.clock.advance(Duration::from_secs(3_600));
    kept.prune(&kept.another(), DAY).await.unwrap();
    assert_eq!(kept.records().await, 88);
}

#[tokio::test]
async fn the_newest_holding_data_is_kept_when_it_can_no_longer_be_read() {
    let kept = kept(Etags::Md5).await;
    let (holding, _) = kept.keep(10, &["a"]).await;
    let mut empty = kept.backup(5, &[]);
    empty.partitions[0].head = None;
    kept.write(&kept.key(&empty, ".backup.json"), &empty).await;
    let minute = Duration::from_secs(60);
    kept.prune(&kept.backups, minute).await.unwrap();
    assert!(kept.store.has(&holding).await);

    // Damaged, and listed as it was before.
    kept.store.pin(&holding).await;
    kept.store
        .put(&holding, Bytes::from_static(b"not a record"))
        .await
        .unwrap();
    kept.put_file("orphan").await;
    let pruned = kept.prune(&kept.backups, minute).await;
    assert!(kept.store.has(&kept.file("orphan")).await, "{pruned:?}");
    assert!(kept.store.has(&kept.file("a")).await);
    assert!(kept.store.has(&holding).await);
    assert_eq!(kept.summaries.counts().held_back_differed, 1);
}

#[tokio::test]
async fn a_damaged_or_unfinished_record_and_a_failed_read_delete_nothing() {
    for (suffix, minutes) in [(".backup.json", 10), (".pending.json", 0)] {
        let kept = kept(Etags::Md5).await;
        kept.keep(20, &["a"]).await;
        kept.prune(&kept.backups, LONG).await.unwrap();
        let damaged = kept.key(&kept.backup(minutes, &[]), suffix);
        kept.store
            .put(&damaged, Bytes::from_static(b"not a record"))
            .await
            .unwrap();
        kept.put_file("orphan").await;
        let pruned = kept.prune(&kept.backups, LONG).await;
        assert!(
            matches!(pruned, Err(StorageError::UnusableRecords { .. })),
            "{suffix}: {pruned:?}"
        );
        assert!(kept.store.has(&kept.file("orphan")).await);
    }

    let kept = kept(Etags::Md5).await;
    kept.keep(20, &["a"]).await;
    let (unread, _) = kept.keep(10, &["b"]).await;
    kept.put_file("orphan").await;
    kept.store.seen().failing.insert(unread.clone());
    assert!(kept.prune(&kept.backups, LONG).await.is_err());
    assert!(kept.store.has(&kept.file("orphan")).await);
    kept.store.seen().failing.clear();
    kept.prune(&kept.backups, LONG).await.unwrap();
    assert!(!kept.store.has(&kept.file("orphan")).await);
    assert!(kept.store.has(&kept.file("b")).await);
}

#[tokio::test]
async fn a_record_rewritten_keeps_the_files_it_now_lists() {
    let kept = kept(Etags::Md5).await;
    let (old, backup) = kept.keep(20, &["a"]).await;
    kept.keep(10, &["c"]).await;
    kept.prune(&kept.backups, LONG).await.unwrap();

    kept.put_file("b").await;
    kept.write(&old, &kept.relisted(&backup, &["b"])).await;
    kept.prune(&kept.backups, LONG).await.unwrap();
    assert!(kept.store.has(&kept.file("b")).await);
    assert!(!kept.store.has(&kept.file("a")).await);
}

#[tokio::test]
async fn a_record_rewritten_as_a_pass_runs_stops_it_deleting() {
    let kept = kept(Etags::Md5).await;
    let (old, backup) = kept.keep(20, &["a"]).await;
    kept.keep(10, &["c"]).await;
    kept.put_file("b").await;
    let new = encoded(&kept.relisted(&backup, &["b"]));
    kept.store.seen().after_read.insert(old, new);

    kept.prune(&kept.backups, LONG).await.unwrap();
    assert!(kept.store.has(&kept.file("b")).await);
    assert_eq!(kept.summaries.counts().held_back_listing, 1);
}

#[tokio::test]
async fn a_record_gone_when_read_stops_a_pass_deleting() {
    let kept = kept(Etags::Md5).await;
    let (old, _) = kept.keep(20, &["a"]).await;
    kept.keep(10, &["c"]).await;
    kept.put_file("orphan").await;
    kept.store.seen().vanishing.insert(old);

    kept.prune(&kept.backups, LONG).await.unwrap();
    assert!(kept.store.has(&kept.file("orphan")).await);
    assert!(kept.store.has(&kept.file("a")).await);
    assert_eq!(kept.summaries.counts().held_back_gone, 1);

    kept.prune(&kept.backups, LONG).await.unwrap();
    assert!(!kept.store.has(&kept.file("orphan")).await);
    assert!(!kept.store.has(&kept.file("a")).await);
}

/// The record stays and is listed as it was, so the second listing sees no
/// change: only the pass having missed a record keeps its files.
#[tokio::test]
async fn a_record_listed_but_not_found_when_read_keeps_its_files() {
    let kept = kept(Etags::Md5).await;
    let (old, _) = kept.keep(20, &["a"]).await;
    kept.keep(10, &["c"]).await;
    kept.put_file("orphan").await;
    kept.store.seen().missed.insert(old.clone());

    kept.prune(&kept.backups, LONG).await.unwrap();
    assert!(kept.store.has(&kept.file("a")).await);
    assert!(kept.store.has(&kept.file("orphan")).await);
    assert!(kept.store.has(&old).await);
    assert_eq!(kept.summaries.counts().held_back_gone, 1);

    kept.prune(&kept.backups, LONG).await.unwrap();
    assert!(kept.store.has(&kept.file("a")).await);
    assert!(!kept.store.has(&kept.file("orphan")).await);
}

#[tokio::test]
async fn a_pass_that_loses_its_claim_and_the_next_delete_only_what_none_lists() {
    let kept = kept(Etags::Md5).await;
    kept.keep(20, &["a"]).await;
    kept.keep(10, &["c"]).await;
    for n in 0..40 {
        kept.put_file(&format!("orphan-{n}")).await;
    }
    let lost = kept
        .backups
        .prune(&cleaned(), &kept.owner, LONG, &Limited(AtomicUsize::new(1)))
        .await;
    assert!(matches!(lost, Err(StorageError::Unheld(_))), "{lost:?}");
    // One batch of files went, and no more.
    let left = kept.store.inner.list(&kept.data()).await.unwrap().len();
    assert!(left > 20, "{left} files left");

    kept.prune(&kept.another(), LONG).await.unwrap();
    let left = kept.store.inner.list(&kept.data()).await.unwrap();
    let mut left: Vec<String> = left.into_iter().map(|listed| listed.key).collect();
    left.sort();
    assert_eq!(left, vec![kept.file("a"), kept.file("c")]);
}

#[tokio::test]
async fn what_does_not_fit_is_read_every_pass_and_counted() {
    let kept = kept(Etags::Md5).await;
    kept.keep(20, &["a"]).await;
    kept.keep(10, &["c"]).await;
    let none = Summaries::new(0);
    let backups = kept.another().remembering_in(none.clone());
    for _ in 0..2 {
        kept.prune(&backups, LONG).await.unwrap();
        assert_eq!(kept.store.reads().len(), 2);
    }
    assert!(none.counts().unfit > 0);
    assert_eq!(none.bytes(), 0);

    let room = Summaries::default();
    let backups = kept.another().remembering_in(room.clone());
    kept.prune(&backups, LONG).await.unwrap();
    assert!(room.bytes() > 0);
    // A tenant no longer here is forgotten.
    room.retain(|_| false);
    assert_eq!(room.bytes(), 0);
}

#[tokio::test]
async fn a_record_whose_etag_is_not_its_md5_is_read_every_pass() {
    let kept = kept(Etags::Same).await;
    let (old, backup) = kept.keep(20, &["a"]).await;
    let (new, _) = kept.keep(10, &["c"]).await;
    let summaries = Summaries::default();
    let backups = kept.another().remembering_in(summaries.clone());
    let mut both = vec![old.clone(), new];
    both.sort();
    for _ in 0..2 {
        kept.prune(&backups, LONG).await.unwrap();
        assert_eq!(kept.store.reads(), both);
    }
    assert_eq!(summaries.counts().unproven, 4);

    // The same time, size and ETag.
    kept.put_file("b").await;
    kept.write(&old, &kept.relisted(&backup, &["b"])).await;
    kept.prune(&backups, LONG).await.unwrap();
    assert!(kept.store.has(&kept.file("b")).await);
    assert!(kept.store.has(&kept.file("c")).await);
}

#[tokio::test]
async fn a_record_sent_in_parts_is_never_remembered() {
    const PART: usize = 4 * 1024;
    let kept = kept_in(Tagged::new(Etags::Md5, PART)).await;
    let names: Vec<String> = (0..300).map(|n| format!("part-{n}")).collect();
    let files: Vec<&str> = names.iter().map(String::as_str).collect();
    let (large, backup) = kept.keep(20, &files).await;
    assert!(encoded(&backup).len() > PART);
    let (_, small) = kept.keep(10, &["c"]).await;
    assert!(encoded(&small).len() <= PART);
    let summaries = Summaries::default();
    let backups = kept.another().remembering_in(summaries.clone());
    kept.prune(&backups, LONG).await.unwrap();
    kept.store.reads();

    for pass in 2..=3 {
        kept.prune(&backups, LONG).await.unwrap();
        assert_eq!(kept.store.reads(), vec![large.clone()]);
        assert_eq!(summaries.counts().unproven, pass);
    }
    assert!(kept.store.has(&kept.file("part-299")).await);
}

#[tokio::test]
async fn a_record_that_arrives_as_a_pass_runs_stops_it_deleting() {
    let kept = kept(Etags::Md5).await;
    let (old, _) = kept.keep(20, &["a"]).await;
    kept.keep(10, &["c"]).await;
    // The file of a backup whose record is yet to arrive: none lists it.
    kept.put_file("b").await;
    let new = kept.backup(5, &["b".to_string()]);
    let arriving = (kept.key(&new, ".backup.json"), encoded(&new));
    kept.store.seen().arriving.insert(old, arriving);

    kept.prune(&kept.backups, LONG).await.unwrap();
    assert!(kept.store.has(&kept.file("b")).await);
    assert_eq!(kept.records().await, 3);
    assert_eq!(kept.summaries.counts().held_back_listing, 1);

    kept.prune(&kept.backups, LONG).await.unwrap();
    for file in ["a", "b", "c"] {
        assert!(kept.store.has(&kept.file(file)).await, "{file}");
    }
}

/// What a pass is made to fail at.
#[derive(Debug, Clone, Copy)]
enum Fails {
    FirstListing,
    SecondListing,
    ReadOfAKeptOne,
}

#[tokio::test]
async fn a_failed_listing_or_last_read_deletes_nothing() {
    const MINUTE: Duration = Duration::from_secs(60);
    for fails in [
        Fails::FirstListing,
        Fails::SecondListing,
        Fails::ReadOfAKeptOne,
    ] {
        let kept = kept(Etags::Md5).await;
        kept.keep(20, &["a"]).await;
        let (newest, _) = kept.keep(10, &["c"]).await;
        kept.prune(&kept.backups, LONG).await.unwrap();
        // Now the older record is due to be forgotten, and a file is listed
        // by none.
        kept.put_file("orphan").await;
        match fails {
            Fails::FirstListing => kept.store.seen().listing_fails_after = Some(0),
            Fails::SecondListing => kept.store.seen().listing_fails_after = Some(1),
            Fails::ReadOfAKeptOne => {
                kept.store.seen().failing.insert(newest);
            }
        }

        let pruned = kept.prune(&kept.backups, MINUTE).await;
        assert!(
            matches!(pruned, Err(StorageError::Blob { .. })),
            "{fails:?}: {pruned:?}"
        );
        assert!(kept.store.has(&kept.file("orphan")).await, "{fails:?}");
        assert!(kept.store.has(&kept.file("a")).await, "{fails:?}");
        assert_eq!(kept.records().await, 2, "{fails:?}");

        // Unhindered, the same pass forgets and deletes.
        kept.store.seen().failing.clear();
        assert_eq!(kept.prune(&kept.backups, MINUTE).await.unwrap(), 1);
        assert!(!kept.store.has(&kept.file("orphan")).await, "{fails:?}");
        assert!(!kept.store.has(&kept.file("a")).await, "{fails:?}");
    }
}

/// The bytes each thread holds from the allocator, about as it hands them
/// out: in blocks of 16, with 8 of its own.
struct Counting;

thread_local! {
    static HELD: Cell<isize> = const { Cell::new(0) };
}

fn block(size: usize) -> isize {
    (size + 8).next_multiple_of(16).max(32) as isize
}

// SAFETY: every call is the system allocator's own; only a count is kept.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = HELD.try_with(|held| held.set(held.get() + block(layout.size())));
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        let _ = HELD.try_with(|held| held.set(held.get() - block(layout.size())));
        System.dealloc(pointer, layout)
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// The figure a node counts against its memory budget, held against what
/// forgetting gives back to the allocator.
#[tokio::test]
async fn what_is_said_to_be_kept_covers_what_it_takes() {
    for records in [1, 100, 1_000] {
        let kept = kept(Etags::Md5).await;
        for n in 1..=records {
            let files: Vec<String> = (n..n + 5).map(|file| format!("log-{file}")).collect();
            let files: Vec<&str> = files.iter().map(String::as_str).collect();
            kept.keep(n, &files).await;
        }
        kept.prune(&kept.backups, LONG).await.unwrap();

        let said = kept.summaries.bytes();
        let before = HELD.with(Cell::get);
        kept.summaries.drop_all();
        let freed = usize::try_from(before - HELD.with(Cell::get)).unwrap();
        assert!(freed <= said, "{records}: {said} said, {freed} freed");
        // Few records are reckoned above what they take.
        assert!(
            records < 100 || said <= 2 * freed,
            "{records}: {said} said, {freed} freed"
        );
    }
}
