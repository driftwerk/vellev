//! Rule 1: the connections open, counted at the stand-in, never exceed the
//! cap, under time-outs, drops and abandoned requests; and every place is
//! given back after.

use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};

use crate::pool::{Plant, Pool};
use crate::server::Standin;

const CAP: usize = 8;
const ASKED: usize = 600;

pub async fn run(plant: Option<&str>) {
    let plant = match plant {
        None => Plant::None,
        Some("plant-release") => Plant::ReleaseAtResponse,
        Some("plant-connect") => Plant::DetachedConnect,
        Some(other) => panic!("no plant {other}"),
    };
    let mut standin = Standin::start(0);
    let pool = Pool::new(CAP, standin.tls.clone(), plant);
    let within = Duration::from_secs(1);
    let store = std::sync::Arc::new(crate::client(&standin.url, crate::one_pool(&pool, within)));
    store
        .put(
            &Path::from("small"),
            PutPayload::from(Bytes::from_static(b"s")),
        )
        .await
        .expect("a put");

    let mut tasks = Vec::new();
    for i in 0..ASKED {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis((i % 97) as u64 * 7)).await;
            let ms = |n: usize| Duration::from_millis(n as u64);
            let get = |key: &str| {
                let (store, key) = (store.clone(), Path::from(key));
                async move {
                    let mut body = store.get(&key).await?.into_stream();
                    while let Some(chunk) = body.next().await {
                        chunk?;
                    }
                    Ok::<_, object_store::Error>(())
                }
            };
            // What comes of each is not the rule: only what stays open.
            match i % 7 {
                0 => drop(get("small").await),
                1 => drop(get("stream/4194304/a").await),
                2 => {
                    let asked = store.get(&Path::from("stream/4194304/b")).await;
                    if let Ok(found) = asked {
                        let mut body = found.into_stream();
                        let _ = body.next().await;
                    }
                }
                3 => drop(tokio::time::timeout(ms(100), get("stall/4194304/c")).await),
                4 => drop(tokio::time::timeout(ms(i % 400), get("late/d")).await),
                5 => drop(tokio::time::timeout(ms(i % 4), get("small")).await),
                _ => drop(get("stall/1048576/e").await),
            }
        }));
    }
    for task in tasks {
        task.await.expect("a task");
    }
    let given_back = crate::emptied(&pool).await;
    let (most, states) = standin.most_open();
    println!(
        "rule 1: cap {CAP}, most open at the stand-in {most}, places free after {} of {CAP}",
        pool.free()
    );
    println!("rule 1: client ends at the most: {states}");
    let sockets = crate::socket::MOST_OPEN.load(std::sync::atomic::Ordering::SeqCst);
    println!("rule 1: sockets open or connecting at the client, most {sockets}");
    if sockets > CAP {
        println!("CLIENT COUNT OVER ({plant:?})");
    }
    if sockets > CAP || most > CAP || !given_back {
        println!("RULE 1 BROKEN ({plant:?})");
        std::process::exit(1);
    }
    assert_eq!(most, CAP, "the cap was never reached: nothing was shown");
    println!("RULE 1 HOLDS ({plant:?})");
}
