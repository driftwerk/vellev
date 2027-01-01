//! The backup store's connections under a shipper with copies running: one
//! shipping sweep, a run at a time as the node has it, beside sixteen copies
//! (four places) and their purges (sixteen deletes at once). The stand-in
//! answers each request 20 ms late.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use vellev_core::Partition as PartitionNumber;
use vellev_storage::backups::{Backups, Held, Owner};
use vellev_storage::shipper::{Batch, Begin, Shipper};

use crate::common::*;
use crate::pool::{Plant, Pool};
use crate::server::Standin;

const TENANTS: usize = 16;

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

/// A partition of a tenant of its own, with three checkpoints and five
/// writes after the last.
async fn written(i: usize) -> Cluster {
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

async fn owner(cluster: &Cluster) -> Owner {
    let identity = cluster.coordinator.identity(&cluster.key.tenant).await;
    let id = cluster.coordinator.cluster().await.unwrap();
    Owner::new(&cluster.key.tenant, identity.unwrap().unwrap(), id)
}

async fn ship(cluster: &Cluster, backup: &Arc<dyn Blobs>) -> Result<(), String> {
    let of = owner(cluster).await;
    let shipper = Shipper::new(
        cluster.blobs.clone(),
        backup.clone(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        of.lineage,
        of.cluster,
    );
    let now = cluster.committed().await.incarnation;
    let begun = shipper.begin(now).await.map_err(|e| e.to_string())?;
    if !matches!(begun, Begin::Based(_) | Begin::Already(_)) {
        return Err(format!("not begun: {begun:?}"));
    }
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

fn said(name: &str, pool: &Arc<Pool>) {
    let stats = &pool.stats;
    let mut waits = stats.waits.lock().unwrap().clone();
    waits.sort_by_key(|(_, waited)| *waited);
    let at = |hundredths: usize| {
        let i = (waits.len() * hundredths / 100).min(waits.len().saturating_sub(1));
        waits.get(i).map(|(_, w)| *w).unwrap_or_default()
    };
    println!(
        "shipping: {name:<5} cap {:>4}  requests {:>5}  most under way {:>3}  most waiting {:>3}  \
         wait p50 {:?} p99 {:?} max {:?}",
        pool.cap(),
        waits.len(),
        stats.most_under_way.load(Ordering::SeqCst),
        stats.most_waiting.load(Ordering::SeqCst),
        at(50),
        at(99),
        at(100),
    );
}

/// The whole workload against a backup store of `cap` read and `cap` other
/// connections.
async fn once(cap: usize) {
    let standin = Standin::start(20);
    let mut clusters = Vec::new();
    for i in 0..TENANTS {
        clusters.push(written(i).await);
    }
    let clusters = Arc::new(clusters);
    let reads = Pool::new(cap, standin.tls.clone(), Plant::None);
    let other = Pool::new(cap, standin.tls.clone(), Plant::None);
    let connector = crate::connector::Routed {
        reads: reads.clone(),
        other: other.clone(),
        within: Duration::from_secs(60),
    };
    let store = Arc::new(crate::client(&standin.url, connector));
    let backup: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(store));
    let backups = Arc::new(Backups::new(backup.clone()));

    let started = Instant::now();
    let sweep = {
        let (clusters, backup) = (clusters.clone(), backup.clone());
        tokio::spawn(async move {
            let mut failed = Vec::new();
            for cluster in clusters.iter() {
                failed.extend(ship(cluster, &backup).await.err());
            }
            failed
        })
    };
    let copies = join_all(clusters.iter().map(|cluster| copied(cluster, &backups)));
    let (shipped, copied) = tokio::join!(sweep, copies);
    let mut failed = shipped.expect("the sweep");
    failed.extend(copied.into_iter().filter_map(Result::err));
    println!(
        "shipping: caps {cap}: took {:?}, {} failed {:?}",
        started.elapsed(),
        failed.len(),
        failed.first()
    );
    said("reads", &reads);
    said("other", &other);
}

pub async fn run() {
    // As designed, and with room to see how many are wanted at once.
    once(4).await;
    once(1000).await;
}
