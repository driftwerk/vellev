//! The backup store under load, with bulk delete in every shape. `Uncapped`
//! is the baseline. `Kept` is the shape proposed: 4 "read" and 4 "other",
//! each with 3 for anyone and 1 kept for the shipper, by tenant. `Alone`
//! keeps nothing (bulk delete alone), and is reported only. Each twice.
//!
//! `parts`: 16 MiB parts over a link of 100 MiB a second each way, 50 to one
//! request, 20 ms late; a shipping sweep, a run at a time as the node has it,
//! beside eight copies (four places), their purges and eight readers.
//! `small`: small files, 20 ms late, no limit of bandwidth; a sweep over 16
//! tenants beside a copy and a purge of each at once.
//!
//! `lookover`: what one node's own timers can do at once, as derived from
//! e527010e: the sweep over 16 small tenants; one scheduled backup pass, a
//! tenant at a time, over 8, each copied, completed and then at least 16
//! files deleted together; and a look-over of 32 purged tenants together,
//! each asked for and then deleted as the node does it. In `A`, which
//! decides, each of the 32 has 16 files written late, so up to 512 deletes go
//! together. In `B`, reported only, none has any: 96 listings. Requested
//! backups have no bound on tenants, so no load here is a true maximum.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use uuid::Uuid;
use vellev_core::Partition as PartitionNumber;
use vellev_storage::backups::{Backups, Held, Owner};
use vellev_storage::coordinator::{ClusterId, Lineage};
use vellev_storage::shipper::{Batch, Begin, Shipper};

use crate::batch::{self, Gathered};
use crate::common::*;
use crate::pool::{Plant, Pool, Wait, SHIPPER};
use crate::server::Standin;
use crate::share::Share;

const SHIPPED: usize = 8;
const COPIED: usize = 8;
const LINK: usize = 100;
const OWN: usize = 50;
const READERS: usize = 8;

// The limits, written before the run. The shape misses a load if either of
// its runs has a failure that no uncapped run has; or a whole over 1.10 of
// the uncapped runs' mean; or a shipper's time over 1.25 of theirs; or a
// request of the shipper's waiting over 10 s, its permit's wait with its
// connection's; or, in `A` and on the 16 MiB parts, copies over 2.0 of
// theirs. In `B` and on the small files the copies are reported only. `A`
// decides and the 16 MiB parts must meet too.
const WHOLE_OVER: f64 = 1.10;
const SHIPPER_OVER: f64 = 1.25;
const SHIPPER_WAIT: Duration = Duration::from_secs(10);
const COPIES_OVER: f64 = 2.0;

/// Tenants of a look-over, and the files each of them has in `A`.
const LOOKED_OVER: usize = 32;
const LATE: usize = 16;
/// Tenants of the scheduled backup pass.
const PASSED: usize = 8;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Load {
    Parts,
    Small,
    /// The look-over with this many files to delete per tenant.
    Lookover(usize),
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Shape {
    Uncapped,
    Kept,
    Alone,
}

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

/// `bytes` of text that does not pack small.
fn noise(random: &mut Random, bytes: usize) -> String {
    const LETTERS: &[u8; 64] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_";
    (0..bytes)
        .map(|_| LETTERS[((random.unit() + 0.5) * 63.0) as usize % 64] as char)
        .collect()
}

async fn flushed(writer: &Writer, random: &mut Random, round: u8) {
    for n in 0..48u8 {
        let mut row = upsert("notes", round * 48 + n, i64::from(n));
        if let Mutation::Upsert { properties, .. } = &mut row {
            properties.insert("tags".into(), json!([noise(random, 600_000)]));
        }
        writer.commit(vec![row]).await.unwrap();
    }
    writer.flush().await.unwrap();
}

fn shipper_of(cluster: &Cluster, of: &Owner, backup: &Arc<dyn Blobs>) -> Shipper {
    Shipper::new(
        cluster.blobs.clone(),
        backup.clone(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        of.lineage,
        of.cluster,
    )
}

/// A partition of a tenant of its own with two checkpoints of about 28 MiB
/// each; shipping begun between them, if `shipped`.
async fn written(i: usize, shipped: Option<&Arc<dyn Blobs>>) -> Cluster {
    let clock = Arc::new(ManualClock::starting_at(
        Utc.with_ymd_and_hms(2026, 10, 5, 9, 0, 0).unwrap(),
    ));
    let coordinator = Arc::new(MemoryCoordinator::new(clock.clone()));
    let key = PartitionKey {
        tenant: TenantId::new(format!("tenant-{i}")).unwrap(),
        partition: PartitionNumber::DEFAULT,
    };
    coordinator.register(&key).await.unwrap();
    let cluster = Cluster {
        key,
        blobs: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
        clock,
        coordinator,
    };
    let mut random = Random(i as u64 + 1);
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    flushed(&writer, &mut random, 0).await;
    if let Some(backup) = shipped {
        let of = owner(&cluster).await;
        let now = cluster.committed().await.incarnation;
        let begun = shipper_of(&cluster, &of, backup).begin(now).await.unwrap();
        assert!(matches!(begun, Begin::Based(_)), "{begun:?}");
    }
    flushed(&writer, &mut random, 1).await;
    for n in 96..101 {
        writer.commit(vec![upsert("notes", n, 1)]).await.unwrap();
    }
    cluster
}

/// A partition of a tenant of its own, with three checkpoints and five
/// writes after the last, all small.
async fn small(i: usize) -> Cluster {
    let clock = Arc::new(ManualClock::starting_at(
        Utc.with_ymd_and_hms(2026, 10, 5, 9, 0, 0).unwrap(),
    ));
    let coordinator = Arc::new(MemoryCoordinator::new(clock.clone()));
    let key = PartitionKey {
        tenant: TenantId::new(format!("tenant-{i}")).unwrap(),
        partition: PartitionNumber::DEFAULT,
    };
    coordinator.register(&key).await.unwrap();
    let cluster = Cluster {
        key,
        blobs: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
        clock,
        coordinator,
    };
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    let title = "w ".repeat(50_000);
    for round in 0..3 {
        for n in 0..10u8 {
            let mut row = upsert("notes", round * 10 + n, i64::from(n));
            if let Mutation::Upsert { properties, .. } = &mut row {
                properties.insert("title".into(), json!(title));
            }
            writer.commit(vec![row]).await.unwrap();
        }
        writer.flush().await.unwrap();
    }
    for n in 30..35 {
        writer.commit(vec![upsert("notes", n, 1)]).await.unwrap();
    }
    cluster
}

/// Where the backups keep the files of `of`.
fn home(of: &Owner) -> String {
    format!("_backups/{}/data/{}/{}/", of.tenant, of.lineage, of.cluster)
}

/// `n` files in the backups of `of`, that no record lists.
async fn late(backup: &Arc<dyn Blobs>, of: &Owner, n: usize) {
    for file in 0..n {
        let key = format!("{}late/{file}", home(of));
        backup.put(&key, Bytes::from_static(b"late")).await.unwrap();
    }
}

/// A look-over of one purged tenant, as the node does it: whether anything
/// is kept, and if so all of it purged.
async fn looked_over(of: &Owner, backups: &Backups, expected: usize) -> Result<(), String> {
    let any = backups.any_kept(of).await.map_err(|e| e.to_string())?;
    let deleted = match any {
        true => backups
            .purge(of, &Always)
            .await
            .map_err(|e| e.to_string())?,
        false => 0,
    };
    match deleted == expected {
        true => Ok(()),
        false => Err(format!("deleted {deleted}, not {expected}")),
    }
}

async fn owner(cluster: &Cluster) -> Owner {
    let identity = cluster.coordinator.identity(&cluster.key.tenant).await;
    let id = cluster.coordinator.cluster().await.unwrap();
    Owner::new(&cluster.key.tenant, identity.unwrap().unwrap(), id)
}

async fn begin(cluster: &Cluster, backup: &Arc<dyn Blobs>) -> Result<(), String> {
    let of = owner(cluster).await;
    let now = cluster.committed().await.incarnation;
    let shipper = shipper_of(cluster, &of, backup);
    shipper.begin(now).await.map_err(|e| e.to_string())?;
    Ok(())
}

async fn ship(cluster: &Cluster, backup: &Arc<dyn Blobs>) -> Result<(), String> {
    let of = owner(cluster).await;
    let shipper = shipper_of(cluster, &of, backup);
    let now = cluster.committed().await.incarnation;
    loop {
        let shipped = shipper
            .ship_batch(now, 8)
            .await
            .map_err(|e| e.to_string())?;
        match shipped {
            Batch::Shipped {
                through: Some(at),
                stalled: None,
            } if at < cluster.committed().await.log_position => {}
            Batch::Shipped { stalled: None, .. } => return Ok(()),
            other => return Err(format!("{other:?}")),
        }
    }
}

async fn copied(cluster: &Cluster, backups: &Backups) -> Result<(), String> {
    let of = owner(cluster).await;
    let partitions = [cluster.key.clone()];
    let coordinator = cluster.coordinator.as_ref();
    let copy = backups
        .copy(&cluster.blobs, coordinator, &of, &partitions, &Always)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("nothing to copy")?;
    backups
        .complete(copy, &Always)
        .await
        .map_err(|e| e.to_string())?;
    backups
        .purge(&of, &Always)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

fn said(name: &str, mut waits: Vec<Wait>) -> Duration {
    waits.sort_by_key(|w| w.waited);
    let at = |hundredths: usize| {
        let i = (waits.len() * hundredths / 100).min(waits.len().saturating_sub(1));
        waits.get(i).map(|w| w.waited).unwrap_or_default()
    };
    let parts = waits.iter().filter(|w| w.part).count();
    let heads = waits.iter().filter(|w| w.method == "HEAD").count();
    println!(
        "shipping:   {name:<14} requests {:>5} (parts {parts:>3}, HEADs {heads:>4})  wait p50 {:?} \
         p99 {:?} max {:?}",
        waits.len(),
        at(50),
        at(99),
        at(100),
    );
    at(100)
}

struct Took {
    whole: Duration,
    shipper: Duration,
    copies: Duration,
    failed: usize,
    shipper_waited: Duration,
    /// Whether the requests are those the design reckons.
    counted: bool,
}

/// What the readers, who stand for a restore, got.
fn got(mut gets: Vec<Duration>, over: Duration) {
    gets.sort();
    let at = |hundredths: usize| {
        let i = (gets.len() * hundredths / 100).min(gets.len().saturating_sub(1));
        gets.get(i).copied().unwrap_or_default()
    };
    let mib = gets.len() * 24;
    println!(
        "shipping:   readers        files of 24 MiB {:>4}, {:.1} MiB/s; one file p50 {:?} max {:?}",
        gets.len(),
        mib as f64 / over.as_secs_f64(),
        at(50),
        at(100),
    );
}

async fn once(load: Load, shape: Shape) -> Took {
    let parts = load == Load::Parts;
    let mut standin = match parts {
        true => Standin::start(20, LINK, OWN),
        false => Standin::start(20, 0, 0),
    };
    let cap = match shape {
        Shape::Uncapped => 1000,
        Shape::Kept | Shape::Alone => 4,
    };
    // A share each for "read" and "other": anyone's, and the shipper's.
    let shares = || match shape {
        Shape::Uncapped => None,
        Shape::Kept => Some(Share::new(3, 1)),
        Shape::Alone => Some(Share::new(4, 0)),
    };
    let reads = Pool::new(cap, standin.tls.clone(), Plant::None);
    let other = Pool::new(cap, standin.tls.clone(), Plant::None);
    let connector = crate::connector::Routed {
        reads: reads.clone(),
        other: other.clone(),
        within: Duration::from_secs(180),
        share: shares(),
        other_share: shares(),
        tenant_from_path: false,
    };
    let store = Arc::new(crate::client(&standin.url, connector));
    let backup: Arc<dyn Blobs> = Arc::new(Gathered::new(store, batch::Plant::None));
    let (mut shipped, mut kept) = (Vec::new(), Vec::new());
    if parts {
        let mut random = Random(99);
        let file = Bytes::from(noise(&mut random, 24 * 1024 * 1024).into_bytes());
        for i in 0..4 {
            let key = format!("read/{i}");
            backup.put(&key, file.clone()).await.unwrap();
        }
        for i in 0..SHIPPED {
            shipped.push(Arc::new(written(i, Some(&backup)).await));
        }
        for i in 0..COPIED {
            kept.push(Arc::new(written(SHIPPED + i, None).await));
        }
    } else if load == Load::Small {
        for i in 0..SHIPPED + COPIED {
            let cluster = Arc::new(small(i).await);
            shipped.push(cluster.clone());
            kept.push(cluster);
        }
    }
    let (mut passed, mut purged) = (Vec::new(), Vec::new());
    if let Load::Lookover(files) = load {
        for i in 0..SHIPPED + COPIED {
            shipped.push(Arc::new(small(i).await));
        }
        for i in 0..PASSED {
            let cluster = small(100 + i).await;
            late(&backup, &owner(&cluster).await, LATE).await;
            passed.push(cluster);
        }
        for i in 0..LOOKED_OVER {
            let of = Owner {
                tenant: TenantId::new(format!("purged-{i}")).unwrap(),
                lineage: Lineage(Uuid::from_u128(1 + i as u128)),
                cluster: ClusterId(Uuid::from_u128(7)),
            };
            late(&backup, &of, files).await;
            purged.push(of);
        }
    }
    reads.stats.clear();
    other.stats.clear();
    let backups = Arc::new(Backups::new(backup.clone()));
    let done = Arc::new(AtomicBool::new(false));

    let started = Instant::now();
    let readers: Vec<_> = (0..if parts { READERS } else { 0 })
        .map(|r| {
            let (backup, done) = (backup.clone(), done.clone());
            tokio::spawn(async move {
                let (mut failed, mut gets) = (Vec::new(), Vec::new());
                while !done.load(Ordering::SeqCst) {
                    let key = format!("read/{}", r % 4);
                    let asked = Instant::now();
                    failed.extend(backup.size(&key).await.err().map(|e| e.to_string()));
                    match backup.get(&key).await {
                        Ok(_) => gets.push(asked.elapsed()),
                        Err(error) => failed.push(error.to_string()),
                    }
                }
                (failed, gets)
            })
        })
        .collect();
    let sweep = {
        let backup = backup.clone();
        tokio::spawn(SHIPPER.scope((), async move {
            let mut failed = Vec::new();
            for cluster in &shipped {
                // The small load begins its shipping inside the sweep, as
                // its first run did.
                if !parts {
                    failed.extend(begin(cluster, &backup).await.err());
                }
                failed.extend(ship(cluster, &backup).await.err());
            }
            (failed, Instant::now())
        }))
    };
    let copies = async {
        let mut all = join_all(kept.iter().map(|cluster| copied(cluster, &backups))).await;
        // The scheduled pass: a tenant at a time.
        for cluster in &passed {
            all.push(copied(cluster, &backups).await);
        }
        (all, Instant::now())
    };
    let lookover = async {
        let expected = match load {
            Load::Lookover(files) => files,
            _ => 0,
        };
        let looks = purged.iter().map(|of| looked_over(of, &backups, expected));
        let all = join_all(looks).await;
        (all, Instant::now())
    };
    let (swept, (copies, copied_at), (looks, looked_at)) = tokio::join!(sweep, copies, lookover);
    let whole = started.elapsed();
    done.store(true, Ordering::SeqCst);
    let (mut failed, swept_at) = swept.expect("the sweep");
    let (shipper, copies_took) = (swept_at - started, copied_at - started);
    failed.extend(copies.into_iter().filter_map(Result::err));
    failed.extend(looks.into_iter().filter_map(Result::err));
    let looked = looked_at - started;
    let mut gets = Vec::new();
    for reader in readers {
        let (errors, took) = reader.await.expect("a reader");
        failed.extend(errors);
        gets.extend(took);
    }
    println!(
        "shipping: {shape:?}: whole {whole:?}, shipper {shipper:?}, copies {copies_took:?}, \
         look-over {looked:?}, {} failed {:?}",
        failed.len(),
        failed.first()
    );
    let writes = other.stats.waits.lock().unwrap().clone();
    let (own, rest): (Vec<Wait>, Vec<Wait>) = writes.into_iter().partition(|w| w.shipper);
    let mut shipper_waited = said("shipper, other", own);
    said("rest, other", rest);
    let read = reads.stats.waits.lock().unwrap().clone();
    let (own, rest): (Vec<Wait>, Vec<Wait>) = read.into_iter().partition(|w| w.shipper);
    shipper_waited = shipper_waited.max(said("shipper, reads", own));
    said("rest, reads", rest);
    let (singles, bulks, most) = standin.deletes();
    let others = other.stats.waits.lock().unwrap();
    let others = others.iter().filter(|w| !w.shipper).count();
    println!(
        "shipping:   deletes: {singles} single, {bulks} bulk, most keys in one {most}; requests \
         to \"other\" but the shipper's {others}"
    );
    // The counts the design reckons, where it reckons any.
    let reckoned = match load {
        Load::Lookover(0) => Some(272),
        Load::Lookover(_) => Some(400),
        _ => None,
    };
    let counted = !reckoned.is_some_and(|n| n != others || most > 16 || bulks == 0);
    if !counted {
        println!("shipping: COUNT OTHER THAN RECKONED: {others} for {reckoned:?}, most {most}");
    }
    if parts {
        got(gets, whole);
    }
    Took {
        whole,
        shipper,
        copies: copies_took,
        failed: failed.len(),
        shipper_waited,
        counted,
    }
}

pub async fn run(name: Option<&str>) {
    let load = match name {
        Some("parts") => Load::Parts,
        Some("small") => Load::Small,
        Some("lookover-a") => Load::Lookover(LATE),
        Some("lookover-b") => Load::Lookover(0),
        other => panic!("no load {other:?}"),
    };
    // Bulk delete alone is reported in `A` and `B`.
    let lookover = matches!(load, Load::Lookover(_));
    let (mut room, mut kept, mut alone) = (Vec::new(), Vec::new(), Vec::new());
    for _ in 0..2 {
        room.push(once(load, Shape::Uncapped).await);
        kept.push(once(load, Shape::Kept).await);
        if lookover {
            alone.push(once(load, Shape::Alone).await);
        }
    }
    let judged = matches!(load, Load::Parts) || load == Load::Lookover(LATE);
    let mean = |of: fn(&Took) -> Duration| {
        room.iter().map(|t| of(t).as_secs_f64()).sum::<f64>() / room.len() as f64
    };
    let (whole, shipper) = (mean(|t| t.whole), mean(|t| t.shipper));
    let copies = mean(|t| t.copies);
    let failed = room.iter().map(|t| t.failed).max().unwrap_or(0);
    for (shape, runs) in [(Shape::Kept, &kept), (Shape::Alone, &alone)] {
        if runs.is_empty() {
            continue;
        }
        let (mut missed, mut missed_copies) = (false, false);
        let judged = judged && shape == Shape::Kept;
        for took in runs {
            let whole = took.whole.as_secs_f64() / whole;
            let shipper = took.shipper.as_secs_f64() / shipper;
            let copied = took.copies.as_secs_f64() / copies;
            println!(
                "shipping: {name:?} {shape:?}: whole {whole:.2} (limit {WHOLE_OVER}), shipper \
                 {shipper:.2} (limit {SHIPPER_OVER}), its longest wait {:?} (limit \
                 {SHIPPER_WAIT:?}), failures {} against {failed}; copies {copied:.2} (limit \
                 {COPIES_OVER}, judged: {judged})",
                took.shipper_waited, took.failed,
            );
            missed |= took.failed > failed
                || whole > WHOLE_OVER
                || shipper > SHIPPER_OVER
                || took.shipper_waited > SHIPPER_WAIT;
            missed_copies |= copied > COPIES_OVER;
        }
        let by_limits = match (shape, missed || (judged && missed_copies)) {
            (Shape::Alone, _) => "is reported only against",
            (_, true) => "MISSES",
            (_, false) => "MEETS",
        };
        let every = match missed || missed_copies {
            true => "not every limit",
            false => "every limit",
        };
        println!(
            "shipping: {name:?} {shape:?}: the shape {by_limits} the limits judged here; meets \
             {every}, copies counted"
        );
    }
    if room.iter().chain(&kept).chain(&alone).any(|t| !t.counted) {
        println!("shipping: {name:?}: the requests were not those reckoned");
        std::process::exit(1);
    }
}
