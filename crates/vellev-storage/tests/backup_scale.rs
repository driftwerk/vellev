//! What one pass of backups costs as tenants and the backups kept of each
//! grow (DW-667): the store calls and the time of what a node does for each
//! tenant it backs up, on made-up data and a store in memory, each call of
//! which can be made to take as long as one to object storage would.
//!
//! A measurement: it is ignored by default, and prints. What it holds to is
//! that a pass after a node's first reads few records (DW-1005). Run it with
//!
//! ```text
//! SCALE_TENANTS=10 SCALE_RECORDS=3360 SCALE_DELAY_MS=30 \
//!   cargo test -p vellev-storage --test backup_scale --release -- --ignored --nocapture
//! ```
//!
//! `SCALE_TENANTS` (default 3) tenants each have `SCALE_RECORDS` (default
//! 1000) backups kept, 15 minutes apart, each listing `SCALE_FILES`
//! (default 30) files of which one is new from the one before, as a tenant
//! written to all the time would have. `SCALE_DELAY_MS` (default 0) is how
//! long each call to the store takes, a listing's each page of 1,000 keys.

mod common;

use common::*;
use md5::{Digest, Md5};
use std::time::Instant;
use vellev_storage::backups::{Backup, Backups, Held, Owner, Retention, Taken};
use vellev_storage::coordinator::ClusterId;
use vellev_storage::summaries::Summaries;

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

/// What a store was asked.
#[derive(Debug, Default, Clone, Copy)]
struct Calls {
    gets: usize,
    puts: usize,
    deletes: usize,
    /// Listings, and the pages of 1,000 keys they took to answer.
    lists: usize,
    pages: usize,
}

impl Calls {
    fn since(self, before: Calls) -> Calls {
        Calls {
            gets: self.gets - before.gets,
            puts: self.puts - before.puts,
            deletes: self.deletes - before.deletes,
            lists: self.lists - before.lists,
            pages: self.pages - before.pages,
        }
    }
}

impl std::ops::AddAssign for Calls {
    fn add_assign(&mut self, other: Calls) {
        self.gets += other.gets;
        self.puts += other.puts;
        self.deletes += other.deletes;
        self.lists += other.lists;
        self.pages += other.pages;
    }
}

/// A store that counts what it is asked, and takes `each` over each call.
#[derive(Debug)]
struct Metered {
    inner: Arc<dyn Blobs>,
    each: Mutex<Duration>,
    calls: Mutex<Calls>,
    /// The MD5 of each file put whole, which its listing says as its ETag,
    /// as S3 does.
    etags: Mutex<std::collections::HashMap<String, String>>,
}

impl Metered {
    fn calls(&self) -> Calls {
        *self.calls.lock().unwrap()
    }

    async fn slow(&self, times: usize) {
        let each = *self.each.lock().unwrap();
        if !each.is_zero() {
            tokio::time::sleep(each * times as u32).await;
        }
    }
}

#[async_trait]
impl Blobs for Metered {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.calls.lock().unwrap().puts += 1;
        self.slow(1).await;
        let etag = format!("\"{:x}\"", Md5::digest(&bytes));
        self.etags.lock().unwrap().insert(key.to_string(), etag);
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.calls.lock().unwrap().gets += 1;
        self.slow(1).await;
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        let mut listed = self.inner.list(prefix).await?;
        for file in &mut listed {
            file.etag = self.etags.lock().unwrap().get(&file.key).cloned();
        }
        let pages = listed.len().div_ceil(1_000).max(1);
        {
            let mut calls = self.calls.lock().unwrap();
            calls.lists += 1;
            calls.pages += pages;
        }
        // Each page is asked for after the one before.
        self.slow(pages).await;
        Ok(listed)
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.calls.lock().unwrap().deletes += 1;
        self.slow(1).await;
        self.inner.delete(key).await
    }
}

fn setting(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

async fn written(cluster: &Cluster) -> Writer {
    let writer = cluster.writer().await;
    writer
        .commit(vec![
            create("notes"),
            upsert("notes", 1, 1),
            upsert("notes", 2, 2),
        ])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 1, 10)]).await.unwrap();
    writer
}

/// `records` backups of `tenant`, 15 minutes apart and the newest 15 minutes
/// before `now`, each of `width` files: the files of the one before but for
/// one dropped and one added.
async fn seeded(
    store: &Arc<dyn Blobs>,
    owner: &Owner,
    like: &Backup,
    now: chrono::DateTime<Utc>,
    records: usize,
    width: usize,
) {
    let (tenant, lineage, cluster) = (&owner.tenant, owner.lineage, owner.cluster);
    let files = format!("_backups/{tenant}/data/{lineage}/{cluster}/");
    let kept = format!("_backups/{tenant}/records/{lineage}/{cluster}/");
    let name = |n: usize| format!("{tenant}/0/log/{n:020}");
    for n in 0..records + width {
        store
            .put(&format!("{files}{}", name(n)), Bytes::from_static(b"log"))
            .await
            .unwrap();
    }
    for n in 0..records {
        let taken_at = now - chrono::Duration::minutes(15 * (records - n) as i64);
        let backup = Backup {
            id: uuid::Uuid::new_v4(),
            taken_at,
            partitions: vec![Taken {
                files: (n..n + width).map(name).collect(),
                ..like.partitions[0].clone()
            }],
            ..like.clone()
        };
        let key = format!(
            "{kept}{:020}-{}.backup.json",
            taken_at.timestamp_millis(),
            backup.id.simple()
        );
        store
            .put(
                &key,
                Bytes::from(serde_json::to_vec_pretty(&backup).unwrap()),
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "a measurement; prints"]
async fn what_a_pass_costs() {
    let (tenants, records, width, delay) = (
        setting("SCALE_TENANTS", 3),
        setting("SCALE_RECORDS", 1_000),
        setting("SCALE_FILES", 30),
        setting("SCALE_DELAY_MS", 0),
    );
    let metered = Arc::new(Metered {
        inner: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
        each: Mutex::new(Duration::ZERO),
        calls: Mutex::default(),
        etags: Mutex::default(),
    });
    let store: Arc<dyn Blobs> = metered.clone();
    let mut clusters = Vec::new();
    for _ in 0..tenants {
        let cluster = Cluster::new().await;
        let writer = written(&cluster).await;
        let id: ClusterId = cluster.coordinator.cluster().await.unwrap();
        let identity = cluster
            .coordinator
            .identity(&cluster.key.tenant)
            .await
            .unwrap()
            .unwrap();
        let owner = Owner::new(&cluster.key.tenant, identity, id);
        // One real backup, which the rest are of the same shape as.
        let backups = Backups::new(store.clone());
        let copied = backups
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
        let like = backups.complete(copied, &Always).await.unwrap();
        let now = like.taken_at + chrono::Duration::minutes(15);
        seeded(&store, &owner, &like, now, records, width).await;
        // A write since, so that the pass has a new log to copy.
        writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();
        clusters.push((cluster, owner, now));
    }

    *metered.each.lock().unwrap() = Duration::from_millis(delay as u64);
    let retention = Retention::Age(Duration::from_secs(35 * 86_400));
    let (mut copy, mut mend, mut prune) = (Calls::default(), Calls::default(), Calls::default());
    let (mut t_copy, mut t_mend, mut t_prune) = (Duration::ZERO, Duration::ZERO, Duration::ZERO);
    let began = Instant::now();
    for (cluster, owner, now) in &clusters {
        let clock = Arc::new(ManualClock::starting_at(*now));
        let backups = Backups::new(store.clone()).timed_by(clock);

        let (before, at) = (metered.calls(), Instant::now());
        let copied = backups
            .copy(
                &cluster.blobs,
                cluster.coordinator.as_ref(),
                owner,
                std::slice::from_ref(&cluster.key),
                &Always,
            )
            .await
            .unwrap()
            .unwrap();
        let backup = backups.complete(copied, &Always).await.unwrap();
        (copy, t_copy) = (copy + metered.calls().since(before), t_copy + at.elapsed());

        let (before, at) = (metered.calls(), Instant::now());
        let lacking = backups
            .mended(&cluster.blobs, &backup, &Always)
            .await
            .unwrap();
        assert!(lacking.is_empty());
        mend += metered.calls().since(before);
        t_mend += at.elapsed();

        let (before, at) = (metered.calls(), Instant::now());
        backups
            .prune(&cleaned(), owner, retention.clone(), &Always)
            .await
            .unwrap();
        prune += metered.calls().since(before);
        t_prune += at.elapsed();
    }
    let whole = began.elapsed();
    let per = |calls: Calls| Calls {
        gets: calls.gets / tenants,
        puts: calls.puts / tenants,
        deletes: calls.deletes / tenants,
        lists: calls.lists / tenants,
        pages: calls.pages / tenants,
    };
    let secs = |time: Duration| time.as_secs_f64() / tenants as f64;
    println!(
        "\ntenants {tenants}, backups kept each {records}, files each {width}, {delay} ms a store call"
    );
    println!("per tenant: step: calls (listings/pages, gets, puts, deletes), seconds");
    for (step, calls, time) in [
        ("copy and complete", copy, t_copy),
        ("look again (mend)", mend, t_mend),
        ("prune", prune, t_prune),
    ] {
        let calls = per(calls);
        println!(
            "  {step:18} {:>5} listings / {:>4} pages, {:>5} gets, {:>3} puts, {:>3} deletes, {:>8.3} s",
            calls.lists, calls.pages, calls.gets, calls.puts, calls.deletes, secs(time)
        );
    }
    let all = per(metered.calls().since(Calls::default()));
    let _ = all;
    println!(
        "whole pass over {tenants} tenants: {:.3} s, {:.3} s a tenant",
        whole.as_secs_f64(),
        whole.as_secs_f64() / tenants as f64
    );
    later_passes(&metered, &clusters, retention).await;
}

/// DW-1005: what the passes after a node's first read, of one node and of
/// two taking turns.
async fn later_passes(
    metered: &Arc<Metered>,
    clusters: &[(Cluster, Owner, chrono::DateTime<Utc>)],
    retention: Retention,
) {
    let store: Arc<dyn Blobs> = metered.clone();
    let mut most = 0;
    for (nodes, name) in [(1, "one node"), (2, "two nodes taking turns")] {
        let (cluster, owner, now) = &clusters[0];
        let clock = Arc::new(ManualClock::starting_at(*now));
        let caches: Vec<Summaries> = (0..nodes).map(|_| Summaries::default()).collect();
        for turn in 0..3 * nodes {
            clock.advance(Duration::from_secs(15 * 60));
            let backups = Backups::new(store.clone())
                .timed_by(clock.clone())
                .remembering_in(caches[turn % nodes].clone());
            let copied = backups
                .copy(
                    &cluster.blobs,
                    cluster.coordinator.as_ref(),
                    owner,
                    std::slice::from_ref(&cluster.key),
                    &Always,
                )
                .await
                .unwrap()
                .unwrap();
            backups.complete(copied, &Always).await.unwrap();
            let (before, at) = (metered.calls(), Instant::now());
            backups
                .prune(&cleaned(), owner, retention.clone(), &Always)
                .await
                .unwrap();
            let calls = metered.calls().since(before);
            println!(
                "{name}, turn {}: prune read {} records in {} listings / {} pages, {:.3} s",
                turn + 1,
                calls.gets,
                calls.lists,
                calls.pages,
                at.elapsed().as_secs_f64()
            );
            // Each node's first turn reads everything.
            if turn >= nodes {
                most = most.max(calls.gets);
            }
        }
        println!("{name}: a node remembers {} bytes", caches[0].bytes());
    }
    assert!(most <= 6, "a later pass read {most} records");
}

impl std::ops::Add for Calls {
    type Output = Calls;
    fn add(mut self, other: Calls) -> Calls {
        self += other;
        self
    }
}
