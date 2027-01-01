//! Bytes held per connection, TLS on: 80 at once in each state, less what was
//! held with none open, over 80. What the request itself allocates is counted
//! with its connection.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use object_store::aws::AmazonS3;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};
use tokio::task::JoinSet;

use crate::counting;
use crate::pool::{Plant, Pool};
use crate::server::Standin;

const N: usize = 80;
const MIB: usize = 1024 * 1024;
const BUDGET: usize = 32 * MIB;

#[derive(Clone, Copy)]
enum State {
    Active,
    NotRead,
    Stalled,
    Idle,
    UploadRead,
    UploadHeld,
}

async fn drained(store: Arc<AmazonS3>, key: &str) {
    let found = store.get(&Path::from(key)).await.expect("a get");
    let mut body = found.into_stream();
    while let Some(chunk) = body.next().await {
        if chunk.is_err() {
            return;
        }
    }
}

fn asked(
    state: State,
    i: usize,
    store: Arc<AmazonS3>,
    payload: Bytes,
) -> impl Future<Output = ()> + Send {
    async move {
        match state {
            State::Active => drained(store, "stream/16777216/a").await,
            State::Stalled => drained(store, "stall/16777216/s").await,
            State::Idle => drained(store, "late/i").await,
            State::NotRead => {
                let path = Path::from("stream/16777216/n");
                let found = store.get(&path).await.expect("a get");
                let _body = found.into_stream();
                std::future::pending::<()>().await;
            }
            State::UploadRead => {
                let path = Path::from(format!("up/{}", i % 4));
                let put = store.put(&path, PutPayload::from(payload)).await;
                put.expect("a put");
            }
            State::UploadHeld => {
                let path = Path::from(format!("hold/{i}"));
                let _ = store.put(&path, PutPayload::from(payload)).await;
            }
        }
    }
}

pub async fn run() {
    let standin = Standin::start(0, 0, 0);
    let pool = Pool::new(N, standin.tls.clone(), Plant::None);
    let within = Duration::from_secs(120);
    let store = Arc::new(crate::client(&standin.url, crate::one_pool(&pool, within)));
    let payload = Bytes::from(vec![3u8; 8 * MIB]);
    // What is built once is built before anything is measured.
    drained(store.clone(), "stream/1024/warm").await;
    // Answered late, so that all are open at once.
    let late = PutPayload::from(payload.slice(0..1024));
    let put = store.put(&Path::from("late/i"), late).await;
    put.expect("a put");

    let states = [
        ("active, read as it comes", State::Active),
        ("response not read", State::NotRead),
        ("server stalled mid-body", State::Stalled),
        ("idle in the pool", State::Idle),
        ("upload being read", State::UploadRead),
        ("upload not read", State::UploadHeld),
    ];
    let mut most = 0;
    for (name, state) in states {
        assert!(crate::emptied(&pool).await, "connections left open");
        tokio::time::sleep(Duration::from_millis(500)).await;
        let base = counting::mark();
        let mut tasks = JoinSet::new();
        for i in 0..N {
            tasks.spawn(asked(state, i, store.clone(), payload.clone()));
        }
        match state {
            State::Active | State::Idle | State::UploadRead => {
                while let Some(done) = tasks.join_next().await {
                    done.expect("a task");
                }
            }
            _ => tokio::time::sleep(Duration::from_secs(5)).await,
        }
        let open = N - pool.free();
        let each = |bytes: usize| bytes.saturating_sub(base) / N;
        let (peak, settled) = (each(counting::peak()), each(counting::live()));
        println!(
            "bytes: {name:<28} open {open:>3}  peak/conn {:>7} KiB  settled/conn {:>7} KiB",
            peak / 1024,
            settled / 1024
        );
        most = most.max(peak);
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
    println!(
        "bytes: c = {} B ({:.1} KiB), floor(32 MiB / c) = {}",
        most,
        most as f64 / 1024.0,
        BUDGET / most.max(1)
    );
}
