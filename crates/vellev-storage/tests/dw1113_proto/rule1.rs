//! Rule 1: the connections open, counted at the stand-in, never exceed the
//! cap, under time-outs, drops and abandoned requests; and every place is
//! given back after.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};

use crate::pool::{Plant, Pool};
use crate::server::Standin;

const CAP: usize = 8;
const ASKED: usize = 600;
/// How long after the last request the stand-in may still count more than
/// the cap.
/// Forty clean runs were at or under it by 12.2 ms; the plants that a server
/// can see were still over after 5 s.
const SETTLED_WITHIN: Duration = Duration::from_secs(1);

pub async fn run(plant: Option<&str>) {
    let plant = match plant {
        None => Plant::None,
        Some("plant-release") => Plant::ReleaseAtResponse,
        Some("plant-connect") => Plant::DetachedConnect,
        Some("plant-uncounted") => Plant::Uncounted,
        Some(other) => panic!("no plant {other}"),
    };
    let mut standin = Standin::start(0, 0, 0);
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
    // No request is left, so no connect starts: what the stand-in still
    // counts over the cap is a close it has not seen, or a socket the client
    // does not count. Idle connections stay open while it is asked.
    let quiet = Instant::now();
    let mut now = standin.open_now();
    while now > CAP && quiet.elapsed() < SETTLED_WITHIN {
        tokio::time::sleep(Duration::from_millis(1)).await;
        now = standin.open_now();
    }
    let settled = quiet.elapsed();
    let given_back = crate::emptied(&pool).await;
    let (peak, _) = standin.most_open();
    let sockets = crate::socket::MOST_OPEN.load(Ordering::SeqCst);
    println!(
        "rule 1: cap {CAP}; client, most open or connecting {sockets}; stand-in, {now} open \
         {settled:?} after the last request (peak {peak}, not asserted); places free after {} \
         of {CAP}",
        pool.free()
    );
    if sockets > CAP {
        println!("CLIENT COUNT OVER ({plant:?})");
    }
    if now > CAP {
        println!("SERVER COUNT OVER ({plant:?})");
    }
    if sockets > CAP || now > CAP || !given_back {
        println!("RULE 1 BROKEN ({plant:?})");
        std::process::exit(1);
    }
    assert_eq!(sockets, CAP, "the cap was never reached: nothing was shown");
    println!("RULE 1 HOLDS ({plant:?})");
}
