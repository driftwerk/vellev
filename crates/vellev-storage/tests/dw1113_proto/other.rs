//! The backup store's "other" share and bulk delete: a freed permit goes to
//! the waiting tenant holding the fewest, ahead of an earlier one holding
//! more, and no new request passes a waiter; one permit is the shipper's; 16
//! keys are one request; a refused key fails the call; and a bulk delete is
//! ranked by its tenant.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use object_store::aws::AmazonS3;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use vellev_core::TenantId;
use vellev_storage::backups::Held;
use vellev_storage::blobs::Blobs;

use crate::batch::{self, Gathered};
use crate::connector::Routed;
use crate::pool::{Plant, Pool, SHIPPER};
use crate::server::Standin;
use crate::share::Share;

const WITHIN: Duration = Duration::from_secs(5);

struct Rig {
    standin: Standin,
    pool: Arc<Pool>,
    share: Option<Arc<Share>>,
    store: Arc<AmazonS3>,
}

fn rig(cap: usize, share: Option<Arc<Share>>, tenant_from_path: bool) -> Rig {
    let standin = Standin::start(0, 0, 0);
    let pool = Pool::new(cap, standin.tls.clone(), Plant::None);
    let connector = Routed {
        reads: pool.clone(),
        other: pool.clone(),
        within: Duration::from_secs(60),
        share: None,
        other_share: share.clone(),
        tenant_from_path,
    };
    let store = Arc::new(crate::client(&standin.url, connector));
    Rig {
        standin,
        pool,
        share,
        store,
    }
}

/// Whether `is` comes true within [`WITHIN`].
async fn comes(is: impl Fn() -> bool) -> bool {
    for _ in 0..1000 {
        if is() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

async fn put(store: Arc<AmazonS3>, key: String) {
    let body = PutPayload::from(Bytes::from_static(b"s"));
    drop(store.put(&Path::from(key), body).await);
}

/// A freed permit goes past an earlier waiter that holds more.
async fn fewest(first_come: bool) -> bool {
    let share = match first_come {
        true => Share::first_come(2, 0),
        false => Share::new(2, 0),
    };
    let rig = rig(2, Some(share.clone()), false);
    let mut held = JoinSet::new();
    let first = held.spawn(put(rig.store.clone(), "_backups/a/hold/1".into()));
    held.spawn(put(rig.store.clone(), "_backups/a/hold/2".into()));
    let full = comes(|| share.held() == 2).await;
    let (done, mut order) = mpsc::unbounded_channel();
    for (waiting, name) in ["a", "b"].into_iter().enumerate() {
        let (store, done) = (rig.store.clone(), done.clone());
        tokio::spawn(async move {
            put(store, format!("_backups/{name}/small")).await;
            drop(done.send(name));
        });
        if !comes(|| share.waiting() == waiting + 1).await {
            return false;
        }
    }
    first.abort();
    let next = tokio::time::timeout(WITHIN, order.recv()).await;
    full && next == Ok(Some("b"))
}

/// A request that comes as a permit is freed does not pass one that waits,
/// even one not yet run again. With `pool_only` there is no share, and the
/// new request takes the idle connection.
async fn no_passing(pool_only: bool) -> bool {
    let share = (!pool_only).then(|| Share::new(1, 0));
    let rig = rig(1, share, false);
    let first = tokio::spawn(put(rig.store.clone(), "_backups/a/slow-reply/x".into()));
    let (pool, share) = (rig.pool.clone(), rig.share.clone());
    let under_way = comes(|| match &share {
        Some(share) => share.held() == 1,
        None => !pool.stats.waits.lock().unwrap().is_empty(),
    })
    .await;
    // Polled by hand, so that it stays where its last poll left it.
    let mut waiter = Box::pin(put(rig.store.clone(), "_backups/b/small".into()));
    let mut registered = false;
    for _ in 0..100 {
        if futures::poll!(waiter.as_mut()).is_ready() {
            return false;
        }
        registered = match &share {
            Some(share) => share.waiting() == 1,
            None => pool.stats.waiting() == 1,
        };
        if registered {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    first.await.expect("the first put");
    // The connection comes back on a task of its own.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut late = Box::pin(put(rig.store.clone(), "_backups/c/small".into()));
    let passed = tokio::time::timeout(Duration::from_secs(1), late.as_mut())
        .await
        .is_ok();
    let finished = tokio::time::timeout(WITHIN, async {
        match passed {
            true => waiter.await,
            false => {
                tokio::join!(waiter, late);
            }
        }
    })
    .await
    .is_ok();
    under_way && registered && !passed && finished
}

/// With every permit not kept held, the shipper's PUT goes through; and
/// alone the shipper holds all four.
async fn kept(none_kept: bool) -> bool {
    let (anyone, kept) = if none_kept { (4, 0) } else { (3, 1) };
    let share = Share::new(anyone, kept);
    let rig = rig(4, Some(share.clone()), false);
    let mut own = JoinSet::new();
    for n in 0..4 {
        let key = format!("_backups/s/hold/{n}");
        own.spawn(SHIPPER.scope((), put(rig.store.clone(), key)));
    }
    let all_four = comes(|| share.held() == 4).await;
    own.shutdown().await;
    let given_back = comes(|| share.held() == 0).await;
    let mut others = JoinSet::new();
    for n in 0..8 {
        others.spawn(put(rig.store.clone(), format!("_backups/o{n}/hold/x")));
    }
    let filled = comes(|| share.held() == anyone).await;
    let small = put(rig.store.clone(), "_backups/s/small".into());
    let through = tokio::time::timeout(Duration::from_secs(2), SHIPPER.scope((), small))
        .await
        .is_ok();
    all_four && given_back && filled && through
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

/// 16 keys go as one request, 17 as one and a single `DELETE`, and they are
/// then not listed.
async fn batched(singles: bool) -> bool {
    let plant = match singles {
        true => batch::Plant::Singles,
        false => batch::Plant::None,
    };
    let mut rig = rig(16, None, false);
    let blobs = Gathered::new(rig.store.clone(), plant);
    let tenant = TenantId::new("t").unwrap();
    let mut right = true;
    for (n, expected) in [(16, (0, 1, 16)), (17, (1, 2, 16))] {
        let keys: Vec<String> = (0..n).map(|k| format!("_backups/t/data/{n}-{k}")).collect();
        for key in &keys {
            blobs.put(key, Bytes::from_static(b"s")).await.unwrap();
        }
        let done = vellev_storage::backups::delete(&blobs, &tenant, &keys, &Always).await;
        let listed = blobs.list("_backups/t/data/").await.unwrap();
        let counted = rig.standin.deletes();
        println!("other: {n} keys: singles, bulk requests, most in one: {counted:?}");
        right &= done.is_ok() && listed.is_empty() && counted == expected;
    }
    right
}

/// A key the store refuses fails the call.
async fn refused(ignored: bool) -> bool {
    let plant = match ignored {
        true => batch::Plant::IgnoreErrors,
        false => batch::Plant::None,
    };
    let rig = rig(4, None, false);
    let blobs = Gathered::new(rig.store.clone(), plant);
    let tenant = TenantId::new("t").unwrap();
    let keys: Vec<String> = ["a", "refused", "b"]
        .iter()
        .map(|k| format!("_backups/t/data/{k}"))
        .collect();
    vellev_storage::backups::delete(&blobs, &tenant, &keys, &Always)
        .await
        .is_err()
}

/// A bulk delete waits as its own tenant: ahead of an earlier waiter whose
/// tenant holds more, while another's bulk delete is in flight.
async fn bulk_tenant(from_path: bool) -> bool {
    let share = Share::new(3, 0);
    let rig = rig(3, Some(share.clone()), from_path);
    let blobs = Arc::new(Gathered::new(rig.store.clone(), batch::Plant::None));
    let bulk = |blobs: Arc<Gathered>, keys: [&'static str; 2]| async move {
        tokio::join!(blobs.delete(keys[0]), blobs.delete(keys[1]))
    };
    let mut held = JoinSet::new();
    let stalled = bulk(blobs.clone(), ["_backups/x/hold/1", "_backups/x/hold/2"]);
    held.spawn(async move {
        drop(stalled.await);
    });
    let first = held.spawn(put(rig.store.clone(), "_backups/y/hold/a".into()));
    held.spawn(put(rig.store.clone(), "_backups/y/hold/b".into()));
    let full = comes(|| share.held() == 3).await;
    let (done, mut order) = mpsc::unbounded_channel();
    let (store, told) = (rig.store.clone(), done.clone());
    tokio::spawn(async move {
        put(store, "_backups/y/small".into()).await;
        drop(told.send("y"));
    });
    let queued = comes(|| share.waiting() == 1).await;
    let waiting = bulk(blobs.clone(), ["_backups/z/data/1", "_backups/z/data/2"]);
    tokio::spawn(async move {
        drop(waiting.await);
        drop(done.send("z"));
    });
    let both = comes(|| share.waiting() == 2).await;
    first.abort();
    let next = tokio::time::timeout(WITHIN, order.recv()).await;
    full && queued && both && next == Ok(Some("z"))
}

/// Every rule, or one of them with its fault planted.
pub async fn run(plant: Option<&str>) {
    let rules: Vec<(&str, bool)> = match plant {
        None => vec![
            ("fewest", fewest(false).await),
            ("no-passing", no_passing(false).await),
            ("kept", kept(false).await),
            ("batched", batched(false).await),
            ("refused", refused(false).await),
            ("bulk-tenant", bulk_tenant(false).await),
        ],
        Some("plant-first-come") => vec![("fewest", fewest(true).await)],
        Some("plant-pool-only") => vec![("no-passing", no_passing(true).await)],
        Some("plant-none-kept") => vec![("kept", kept(true).await)],
        Some("plant-singles") => vec![("batched", batched(true).await)],
        Some("plant-ignore-errors") => vec![("refused", refused(true).await)],
        Some("plant-path-tenant") => vec![("bulk-tenant", bulk_tenant(true).await)],
        Some(other) => panic!("no plant {other}"),
    };
    let mut broken = false;
    for (name, holds) in rules {
        let said = if holds { "HOLDS" } else { "BROKEN" };
        println!("other: {said}: {name}");
        broken |= !holds;
    }
    if broken {
        std::process::exit(1);
    }
}
