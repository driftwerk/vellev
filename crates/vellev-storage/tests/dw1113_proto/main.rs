//! PROTOTYPE, NOT TO MERGE (DW-1113): the connector with TLS and permits
//! against a stand-in S3 that streams and stalls.
//!
//! `rule1 [plant-release|plant-connect|plant-uncounted]`,
//! `reserve [plant-none-kept]`, `other [plant-first-come|plant-pool-only|
//! plant-none-kept|plant-singles|plant-ignore-errors|plant-path-tenant]`,
//! `bytes`, `shipping parts|small|lookover-a|lookover-b`.

#[path = "../common/mod.rs"]
mod common;

mod batch;
mod bytes_held;
mod connector;
mod counting;
mod other;
mod pool;
mod rate;
mod reply;
mod reserve;
mod rule1;
mod s3;
mod server;
mod share;
mod shipping;
mod socket;

use std::sync::Arc;
use std::time::Duration;

use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::RetryConfig;

#[global_allocator]
static ALLOCATOR: counting::Counting = counting::Counting;

/// An S3 client of the stand-in at `url` through `connector`, each request
/// tried once.
pub fn client(url: &str, connector: connector::Routed) -> AmazonS3 {
    AmazonS3Builder::new()
        .with_endpoint(url)
        .with_bucket_name("b")
        .with_region("us-east-1")
        .with_access_key_id("k")
        .with_secret_access_key("s")
        .with_virtual_hosted_style_request(false)
        .with_http_connector(connector)
        .with_retry(RetryConfig {
            max_retries: 0,
            ..RetryConfig::default()
        })
        .build()
        .expect("a client")
}

/// One pool for every request.
pub fn one_pool(pool: &Arc<pool::Pool>, within: Duration) -> connector::Routed {
    connector::Routed {
        reads: pool.clone(),
        other: pool.clone(),
        within,
        share: None,
        other_share: None,
        tenant_from_path: false,
    }
}

/// Close every idle connection and wait for every permit to be given back.
pub async fn emptied(pool: &Arc<pool::Pool>) -> bool {
    for _ in 0..200 {
        pool.close_idle();
        if pool.free() == pool.cap() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("a runtime");
    let asked = args.first().map(String::as_str);
    let next = args.get(1).map(String::as_str);
    runtime.block_on(async {
        match asked {
            Some("serve") => {
                let number = |i: usize| args.get(i).and_then(|n| n.parse().ok()).unwrap_or(0);
                let latency = Duration::from_millis(number(1) as u64);
                server::serve(latency, number(2), number(3)).await;
            }
            Some("rule1") => rule1::run(next).await,
            Some("bytes") => bytes_held::run().await,
            Some("reserve") => reserve::run(next).await,
            Some("other") => other::run(next).await,
            Some("shipping") => shipping::run(next).await,
            // Nothing is run where every test target is, as in the
            // workspace's own test run.
            _ => println!("name a measurement: rule1, bytes or shipping"),
        }
    });
}
