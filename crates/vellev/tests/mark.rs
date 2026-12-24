//! DW-997: what a process does about a coordinator database restored to an
//! earlier time: it waits, not ready, at its start, and exits once it runs.

mod common;

use std::process::{Command, Stdio};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use common::*;
use reqwest::{Method, StatusCode};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use vellev_core::{Partition, TenantId};
use vellev_storage::blobs::{Blobs, Listed};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator, PartitionKey};

/// A store whose marks take a while to be put, noting as each lands whether
/// `key` is still held.
#[derive(Debug)]
struct Slow {
    inner: Arc<dyn Blobs>,
    coordinator: Arc<MemoryCoordinator>,
    key: PartitionKey,
    held_at_put: Mutex<Vec<bool>>,
}

#[async_trait::async_trait]
impl Blobs for Slow {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        let mark = key.starts_with("_database-mark/");
        if mark {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        self.inner.put(key, bytes).await?;
        if mark {
            let holder = self.coordinator.holder(&self.key).await.unwrap();
            let held = holder.is_some();
            self.held_at_put.lock().unwrap().push(held);
        }
        Ok(())
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

fn acme() -> PartitionKey {
    PartitionKey {
        tenant: TenantId::new("acme").unwrap(),
        partition: Partition::DEFAULT,
    }
}

/// A process killed however the test ends.
struct Killed(std::process::Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn plant(coordinator: &MemoryCoordinator, blobs: &Arc<dyn Blobs>, mark: u64) {
    let cluster = coordinator.cluster().await.unwrap();
    let name = format!("_database-mark/{cluster}/{mark:020}");
    blobs.put(&name, Bytes::new()).await.unwrap();
}

async fn until(what: &str, mut holds: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

#[tokio::test]
async fn a_node_behind_at_its_start_is_live_not_ready_and_says_why_until_renewed() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let cluster = Cluster::new().coordinated_through(coordinator.clone());
    plant(&coordinator, &cluster.blobs(), 1_000).await;
    let served = cluster.unstarted_marking().await;
    let starting = tokio::spawn({
        let (app, node) = (served.app.clone(), served.node.clone());
        async move { vellev::server::start_once_sound(&app, node).await }
    });
    until("never found behind", || served.node.database_behind()).await;

    let (status, _) = served
        .call_as(None, Method::GET, "/health/live", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = served
        .call_as(None, Method::GET, "/health/ready", None)
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("renew-era"), "{message}");
    let metrics = served.app.metrics().encoded();
    assert!(metrics.contains("vellev_database_behind 1"), "{metrics}");

    coordinator.renew_era();
    tokio::time::timeout(Duration::from_secs(60), starting)
        .await
        .expect("ready with no restart")
        .unwrap();
    let (status, _) = served
        .call_as(None, Method::GET, "/health/ready", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    let metrics = served.app.metrics().encoded();
    assert!(metrics.contains("vellev_database_behind 0"), "{metrics}");
    served.stop().await;
}

/// One mark is put before the handover begins, and one after it is over, so
/// that what was committed up to the stop is marked.
#[tokio::test]
async fn a_stopping_node_marks_before_and_after_it_hands_over() {
    let coordinator = Arc::new(MemoryCoordinator::default());
    let cluster = Cluster::new().coordinated_through(coordinator.clone());
    let slow = Arc::new(Slow {
        inner: cluster.blobs(),
        coordinator: coordinator.clone(),
        key: acme(),
        held_at_put: Mutex::default(),
    });
    let served = cluster.through(slow.clone()).unstarted_marking().await;
    vellev::server::start_once_sound(&served.app, served.node.clone()).await;
    served.node.hold_marking();
    served
        .with_notes(serde_json::json!({ "provider": "none", "model": "m", "dimensions": 2 }))
        .await;
    served
        .node
        .tenant(&acme().tenant)
        .await
        .expect("held by this node");
    slow.held_at_put.lock().unwrap().clear();
    served.stop().await;
    assert_eq!(*slow.held_at_put.lock().unwrap(), [true, false]);
}

/// Behind, the node stops with its lease left to run out; renewed, it
/// releases it first. Neither drains.
#[tokio::test]
async fn a_node_that_must_end_stops_serving_releasing_only_if_renewed() {
    for renewed in [false, true] {
        let coordinator = Arc::new(MemoryCoordinator::default());
        let cluster = Cluster::new().coordinated_through(coordinator.clone());
        let served = cluster.unstarted_marking().await;
        vellev::server::start_once_sound(&served.app, served.node.clone()).await;
        served
            .with_notes(serde_json::json!({ "provider": "none", "model": "m", "dimensions": 2 }))
            .await;
        let key = acme();
        served
            .node
            .tenant(&key.tenant)
            .await
            .expect("held by this node");
        match renewed {
            true => {
                coordinator.renew_era();
            }
            false => plant(&coordinator, &cluster.blobs(), 1 << 40).await,
        }
        served.node.mark_round().await;

        let http = reqwest::Client::new();
        let live = format!("{}/health/live", served.url);
        tokio::time::timeout(Duration::from_secs(30), async {
            while http.get(&live).send().await.is_ok() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the port closes");
        let holder = coordinator.holder(&key).await.unwrap();
        assert_eq!(holder.is_none(), renewed, "{holder:?}");
    }
}

/// The process exits with a failure once its database is put back under it.
#[tokio::test]
async fn the_process_exits_non_zero_once_its_database_is_behind() {
    let Ok(url) = std::env::var("VELLEV_TEST_DATABASE_URL") else {
        eprintln!("VELLEV_TEST_DATABASE_URL is not set; skipping a Postgres process test");
        return;
    };
    let admin = PgConnectOptions::from_str(&url).unwrap();
    let name = format!(
        "vellev_scratch_{}_{}",
        chrono::Utc::now().timestamp(),
        uuid::Uuid::new_v4().simple()
    );
    let making = PgPoolOptions::new()
        .connect_with(admin.clone())
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&making)
        .await
        .unwrap();
    let store = tempfile::tempdir().unwrap();
    let (head, _) = url.rsplit_once('/').unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_vellev"))
        .arg("serve")
        .env("VELLEV_DATABASE_URL", format!("{head}/{name}"))
        .env("VELLEV_STORE", format!("file://{}", store.path().display()))
        .env("VELLEV_API_KEYS", "test-key")
        .env("VELLEV_LISTEN", "127.0.0.1:0")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();

    let mut process = Killed(child);

    let marks = store.path().join("_database-mark");
    let count = || -> usize {
        std::fs::read_dir(&marks)
            .into_iter()
            .flatten()
            .flatten()
            .map(|cluster| std::fs::read_dir(cluster.path()).map_or(0, Iterator::count))
            .sum()
    };
    // A second mark: it has started, and the timed round runs.
    until("the node never marked", || count() >= 2).await;
    let database = PgPoolOptions::new()
        .connect_with(admin.database(&name))
        .await
        .unwrap();
    sqlx::query("UPDATE vellev.cluster SET mark = 0")
        .execute(&database)
        .await
        .unwrap();
    database.close().await;
    let mut exited = None;
    until("the node went on", || {
        exited = process.0.try_wait().unwrap();
        exited.is_some()
    })
    .await;
    assert!(!exited.unwrap().success());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
    )))
    .execute(&making)
    .await
    .unwrap();
}
