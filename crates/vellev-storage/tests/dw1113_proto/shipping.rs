//! The backup store's connections with 16 MiB parts over a link of stated
//! speed: a shipping sweep, a run at a time as the node has it, beside eight
//! copies (four places) and their purges, and eight readers. The stand-in
//! answers 20 ms late, takes and gives 100 MiB a second each way, and no
//! more than 50 MiB a second to one request.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use vellev_core::Partition as PartitionNumber;
use vellev_storage::backups::{Backups, Held, Owner};
use vellev_storage::shipper::{Batch, Begin, Shipper};

use crate::common::*;
use crate::pool::{Plant, Pool, Wait, SHIPPER};
use crate::server::Standin;

const SHIPPED: usize = 8;
const COPIED: usize = 8;
const LINK: usize = 100;
const OWN: usize = 50;
const READERS: usize = 8;

// What makes 4 connections too few, written before the first run: any
// failure at 4 that room does not have; or the whole over 1.10 of what it
// takes with room; or the shipper over 1.25 of its own time with room; or a
// request of the shipper's waiting over 10 s.
const WHOLE_OVER: f64 = 1.10;
const SHIPPER_OVER: f64 = 1.25;
const SHIPPER_WAIT: Duration = Duration::from_secs(10);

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

async fn owner(cluster: &Cluster) -> Owner {
    let identity = cluster.coordinator.identity(&cluster.key.tenant).await;
    let id = cluster.coordinator.cluster().await.unwrap();
    Owner::new(&cluster.key.tenant, identity.unwrap().unwrap(), id)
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
    failed: usize,
    shipper_waited: Duration,
}

/// The whole workload against a backup store of `read_cap` read and
/// `other_cap` other connections.
async fn once(read_cap: usize, other_cap: usize) -> Took {
    let standin = Standin::start(20, LINK, OWN);
    let reads = Pool::new(read_cap, standin.tls.clone(), Plant::None);
    let other = Pool::new(other_cap, standin.tls.clone(), Plant::None);
    let connector = crate::connector::Routed {
        reads: reads.clone(),
        other: other.clone(),
        within: Duration::from_secs(180),
    };
    let store = Arc::new(crate::client(&standin.url, connector));
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(store));
    let mut random = Random(99);
    let file = Bytes::from(noise(&mut random, 24 * 1024 * 1024).into_bytes());
    for i in 0..4 {
        backup
            .put(&format!("read/{i}"), file.clone())
            .await
            .unwrap();
    }
    let (mut shipped, mut kept) = (Vec::new(), Vec::new());
    for i in 0..SHIPPED {
        shipped.push(written(i, Some(&backup)).await);
    }
    for i in 0..COPIED {
        kept.push(written(SHIPPED + i, None).await);
    }
    reads.stats.clear();
    other.stats.clear();
    let backups = Arc::new(Backups::new(backup.clone()));
    let done = Arc::new(AtomicBool::new(false));

    let started = Instant::now();
    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let (backup, done) = (backup.clone(), done.clone());
            tokio::spawn(async move {
                let mut failed = Vec::new();
                while !done.load(Ordering::SeqCst) {
                    let key = format!("read/{}", r % 4);
                    failed.extend(backup.size(&key).await.err().map(|e| e.to_string()));
                    failed.extend(backup.get(&key).await.err().map(|e| e.to_string()));
                }
                failed
            })
        })
        .collect();
    let sweep = {
        let backup = backup.clone();
        tokio::spawn(SHIPPER.scope((), async move {
            let mut failed = Vec::new();
            for cluster in &shipped {
                failed.extend(ship(cluster, &backup).await.err());
            }
            (failed, Instant::now())
        }))
    };
    let copies = join_all(kept.iter().map(|cluster| copied(cluster, &backups)));
    let (swept, copies) = tokio::join!(sweep, copies);
    let whole = started.elapsed();
    done.store(true, Ordering::SeqCst);
    let (mut failed, swept_at) = swept.expect("the sweep");
    let shipper = swept_at - started;
    failed.extend(copies.into_iter().filter_map(Result::err));
    for reader in readers {
        failed.extend(reader.await.expect("a reader"));
    }
    println!(
        "shipping: caps {read_cap} read, {other_cap} other: whole {whole:?}, shipper {shipper:?}, {} failed {:?}",
        failed.len(),
        failed.first()
    );
    let writes = other.stats.waits.lock().unwrap().clone();
    let (own, rest): (Vec<Wait>, Vec<Wait>) = writes.into_iter().partition(|w| w.shipper);
    assert!(own.iter().any(|w| w.part), "the shipper uploaded no part");
    assert!(rest.iter().any(|w| w.part), "the copies uploaded no part");
    let shipper_waited = said("shipper, other", own);
    said("rest, other", rest);
    let got = reads.stats.waits.lock().unwrap().clone();
    let (own_got, rest_got): (Vec<Wait>, Vec<Wait>) = got.into_iter().partition(|w| w.shipper);
    let shipper_waited = shipper_waited.max(said("shipper, reads", own_got));
    said("rest, reads", rest_got);
    println!(
        "shipping:   most under way: other {}, reads {}",
        other.stats.most_under_way.load(Ordering::SeqCst),
        reads.stats.most_under_way.load(Ordering::SeqCst)
    );
    Took {
        whole,
        shipper,
        failed: failed.len(),
        shipper_waited,
    }
}

pub async fn run() {
    // As designed, and with room to see how many are wanted at once.
    let four = once(4, 4).await;
    let room = once(1000, 1000).await;
    let whole = four.whole.as_secs_f64() / room.whole.as_secs_f64();
    let shipper = four.shipper.as_secs_f64() / room.shipper.as_secs_f64();
    let too_few = four.failed > room.failed
        || whole > WHOLE_OVER
        || shipper > SHIPPER_OVER
        || four.shipper_waited > SHIPPER_WAIT;
    println!(
        "shipping: whole {whole:.2} of room (limit {WHOLE_OVER}), shipper {shipper:.2} (limit \
         {SHIPPER_OVER}), shipper's longest wait {:?} (limit {SHIPPER_WAIT:?}), failures {} and \
         {}: 4 {}",
        four.shipper_waited,
        four.failed,
        room.failed,
        if too_few {
            "IS TOO FEW"
        } else {
            "is enough here"
        }
    );
    // Not judged: which of the two the time goes to.
    once(1000, 4).await;
    once(4, 1000).await;
}
