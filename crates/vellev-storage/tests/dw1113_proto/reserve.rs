//! With every read permit of the backup store that is not kept for the
//! shipper held, a read of the shipper's goes through; and with none held,
//! the shipper's reads may have all of them.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use object_store::aws::AmazonS3;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::connector::Routed;
use crate::pool::{Plant, Pool, SHIPPER};
use crate::server::Standin;
use crate::share::Share;

const WITHIN: Duration = Duration::from_secs(2);

/// Read a file the stand-in stops half way through, saying so once the first
/// of it has come, and keep its permit until given up.
async fn held(store: Arc<AmazonS3>, got: mpsc::UnboundedSender<()>) {
    let found = store
        .get(&Path::from("stall/4194304/h"))
        .await
        .expect("a get");
    let mut body = found.into_stream();
    let mut said = false;
    while let Some(Ok(_)) = body.next().await {
        if !said {
            said = got.send(()).is_ok();
        }
    }
}

/// Whether `n` more say they hold.
async fn holding(got: &mut mpsc::UnboundedReceiver<()>, n: usize) -> bool {
    for _ in 0..n {
        if tokio::time::timeout(WITHIN, got.recv()).await.is_err() {
            return false;
        }
    }
    true
}

pub async fn run(plant: Option<&str>) {
    let (anyone, kept) = match plant {
        None => (3, 1),
        Some("plant-none-kept") => (4, 0),
        Some(other) => panic!("no plant {other}"),
    };
    let standin = Standin::start(0, 0, 0);
    let pool = Pool::new(4, standin.tls.clone(), Plant::None);
    let connector = Routed {
        reads: pool.clone(),
        other: pool.clone(),
        within: Duration::from_secs(60),
        share: Some(Share::new(anyone, kept)),
        other_share: None,
        tenant_from_path: false,
    };
    let store = Arc::new(crate::client(&standin.url, connector));
    let small = PutPayload::from(Bytes::from_static(b"s"));
    store.put(&Path::from("small"), small).await.expect("a put");

    // The shipper alone has all four.
    let (got, mut heard) = mpsc::unbounded_channel();
    let mut own = JoinSet::new();
    for _ in 0..4 {
        own.spawn(SHIPPER.scope((), held(store.clone(), got.clone())));
    }
    let all_four = holding(&mut heard, 4).await;
    own.shutdown().await;
    assert!(crate::emptied(&pool).await, "places not given back");

    // Others hold all they may, with more of them waiting.
    let (got, mut heard) = mpsc::unbounded_channel();
    let mut others = JoinSet::new();
    for _ in 0..8 {
        others.spawn(held(store.clone(), got.clone()));
    }
    let filled = holding(&mut heard, anyone).await;
    let shipper = SHIPPER.scope((), async { store.get(&Path::from("small")).await });
    let through = tokio::time::timeout(WITHIN, shipper).await;
    let through = matches!(through, Ok(Ok(_)));
    println!(
        "reserve: {anyone} for anyone, {kept} kept; shipper alone had four: {all_four}; others \
         held {anyone}: {filled}; shipper's read went through: {through}"
    );
    if !(all_four && filled && through) {
        println!("RESERVE BROKEN");
        std::process::exit(1);
    }
    println!("RESERVE HOLDS");
}
