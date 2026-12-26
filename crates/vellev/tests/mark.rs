//! DW-997: what a process does about a coordinator database restored to an
//! earlier time: it waits, not ready, at its start, and exits once it runs.

mod common;
#[path = "../../vellev-node/tests/database/mod.rs"]
mod database;

use std::collections::HashSet;
use std::process::{Command, Stdio};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use common::*;
use database::{Database, Slot};
use reqwest::{Method, StatusCode};
use serde_json::json;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use vellev_core::{Partition, TenantId};
use vellev_node::{Marked, Settings};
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

/// The round begun as the node is told to stop, with no timed round before
/// it: behind, the node keeps its lease; renewed, it releases it.
#[tokio::test]
async fn a_round_on_stop_ends_the_node_releasing_only_if_renewed() {
    for renewed in [false, true] {
        let coordinator = Arc::new(MemoryCoordinator::default());
        let cluster = Cluster::new().coordinated_through(coordinator.clone());
        let served = cluster.unstarted_marking().await;
        vellev::server::start_once_sound(&served.app, served.node.clone()).await;
        served.node.hold_marking();
        served.with_notes(supplied()).await;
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
        let node = served.node.clone();
        assert_eq!(node.ending(), None);
        served.stop().await;
        let end = match renewed {
            true => vellev_node::End::Renewed,
            false => vellev_node::End::Behind,
        };
        assert_eq!(node.ending(), Some(end));
        // A handover releases the lease: behind, there was none.
        let holder = coordinator.holder(&key).await.unwrap();
        assert_eq!(holder.is_none(), renewed, "{holder:?}");
    }
}

/// `coordinator renew-era` says the era it made, and nothing else.
#[tokio::test]
async fn renew_era_says_the_era_it_made_and_nothing_else() {
    let Some(database) = Database::new().await else {
        return;
    };
    let (coordinator, _pool) = database.coordinator().await;
    let url = std::env::var("VELLEV_TEST_DATABASE_URL").unwrap();
    let (head, _) = url.rsplit_once('/').unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_vellev"))
        .args(["coordinator", "renew-era"])
        .env_clear()
        .env("VELLEV_DATABASE_URL", format!("{head}/{}", database.name))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let (_, era) = coordinator.mark().await.unwrap().unwrap();
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("the coordinator's era is now {era}\n")
    );
}

/// A node stopped through `serve` marks what it committed up to the stop, so
/// that a restore to any point before it is noticed.
#[tokio::test]
async fn a_restore_to_any_point_before_a_stop_is_noticed() {
    let Some(database) = Database::new().await else {
        return;
    };
    let (coordinator, pool) = database.coordinator().await;
    let cluster = Cluster::new().coordinated_through(coordinator);
    let served = cluster.unstarted_marking().await;
    vellev::server::start_once_sound(&served.app, served.node.clone()).await;
    served.node.hold_marking();
    served.with_notes(supplied()).await;
    let body = json!({ "properties": { "title": "a note", "n": 1 }, "vector": [1.0, 0.0] });
    served.ok(Method::PUT, &object(1), Some(body.clone())).await;
    database.back_up_running(Slot::First).await;
    served.ok(Method::PUT, &object(2), Some(body)).await;
    // So that the second copy holds a later mark than the first.
    assert_eq!(served.node.mark_round().await, Marked::Sound);
    database.back_up_running(Slot::Second).await;
    served.stop().await;
    pool.close().await;

    for slot in [Slot::First, Slot::Second] {
        database.restore_to(slot).await;
        let (coordinator, pool) = database.coordinator().await;
        let restored = cluster.coordinated_through(coordinator);
        let served = restored.unstarted_marking().await;
        assert_eq!(served.node.mark_round().await, Marked::Behind, "{slot:?}");
        served.stop().await;
        pool.close().await;
    }
}

/// How long a claim on a tenant's backups is held, in the test below.
const CLAIM: Duration = Duration::from_secs(2);

/// A node that keeps marks and backups, and runs no job until it is started.
async fn backing_up(cluster: &Cluster, backups: &Arc<dyn Blobs>, backups_kept: Duration) -> Served {
    let (marks, backups) = (Some(cluster.blobs()), Some(backups.clone()));
    cluster
        .unstarted_with(&[], None, &[], move |settings| Settings {
            marks,
            backups,
            backups_kept,
            backup_claim: CLAIM,
            ..settings
        })
        .await
}

/// Every file of `store` but the marks.
async fn kept(store: &Arc<dyn Blobs>) -> Vec<String> {
    let listed = store.list("").await.unwrap();
    let mut keys: Vec<String> = listed
        .into_iter()
        .map(|file| file.key)
        .filter(|key| !key.starts_with("_database-mark/"))
        .collect();
    keys.sort();
    keys
}

fn partition(tenant: &str) -> PartitionKey {
    PartitionKey {
        tenant: TenantId::new(tenant).unwrap(),
        partition: Partition::DEFAULT,
    }
}

fn note_of(tenant: &str, n: u64) -> String {
    format!("/v1/tenants/{tenant}/collections/notes/objects/{}", id(n))
}

async fn made(served: &Served, tenant: &str) {
    let path = format!("/v1/tenants/{tenant}");
    served.ok(Method::PUT, &path, None).await;
    let collection = format!("{path}/collections/notes");
    served
        .ok(Method::PUT, &collection, Some(notes(supplied())))
        .await;
    wrote(served, tenant, 1).await;
}

async fn wrote(served: &Served, tenant: &str, n: u64) {
    let body = json!({ "properties": { "title": "a note", "n": n }, "vector": [1.0, 0.0] });
    served
        .ok(Method::PUT, &note_of(tenant, n), Some(body))
        .await;
}

/// A database copied with a purge due, written past and put back without a
/// renewal: a node started on it serves nothing over HTTP and purges nothing
/// when asked to, and once renewed purges and says no identity it said
/// before.
#[tokio::test]
async fn a_node_started_on_a_restored_database_refuses_the_api_until_renewed() {
    let Some(database) = Database::new().await else {
        return;
    };
    let backups = memory();
    let (coordinator, pool) = database.coordinator().await;
    let cluster = Cluster::new().coordinated_through(coordinator);
    // Long enough that no backup is pruned here.
    let long = Duration::from_secs(24 * 60 * 60);
    let served = backing_up(&cluster, &backups, long).await;
    assert!(served.app.serve_from(served.node.clone()));
    assert_eq!(served.node.mark_round().await, Marked::Sound);
    for tenant in ["acme", "third", "swept", "gone"] {
        made(&served, tenant).await;
    }
    let tenant = |name: &str| TenantId::new(name).unwrap();
    // Purged, made again, and backup files of the first written since.
    served.node.back_up(&tenant("swept")).await.unwrap();
    let before = kept(&backups).await;
    served.node.drop_tenant(&tenant("swept")).await.unwrap();
    tokio::time::sleep(CLAIM + Duration::from_secs(1)).await;
    served.node.purge_due().await.unwrap();
    let after = kept(&backups).await;
    let purged: Vec<&String> = before.iter().filter(|key| !after.contains(key)).collect();
    assert!(!purged.is_empty(), "{after:?}");
    made(&served, "swept").await;
    for key in &purged {
        backups.put(key, Bytes::new()).await.unwrap();
    }
    // Removed, its purge not yet run.
    served.node.drop_tenant(&tenant("gone")).await.unwrap();
    served.stop().await;
    pool.close().await;
    database.back_up().await;

    // Run on, with no purge, and say what each tenant is.
    let (coordinator, pool) = database.coordinator().await;
    let cluster = cluster.coordinated_through(coordinator.clone());
    let served = backing_up(&cluster, &backups, long).await;
    assert!(served.app.serve_from(served.node.clone()));
    assert_eq!(served.node.mark_round().await, Marked::Sound);
    let tenants = ["acme", "third", "swept"];
    let mut said = HashSet::new();
    for name in tenants {
        wrote(&served, name, 3).await;
        let committed = coordinator.committed(&partition(name)).await.unwrap();
        said.insert(committed.unwrap().epoch);
    }
    served.stop().await;
    pool.close().await;
    database.restore().await;

    let files = (kept(&cluster.blobs()).await, kept(&backups).await);
    let (coordinator, _pool) = database.coordinator().await;
    let cluster = cluster.coordinated_through(coordinator.clone());
    let served = backing_up(&cluster, &backups, long).await;
    let starting = tokio::spawn({
        let (app, node) = (served.app.clone(), served.node.clone());
        async move { vellev::server::start_once_sound(&app, node).await }
    });
    until("never found behind", || served.node.database_behind()).await;
    let body = json!({ "properties": { "title": "a note", "n": 4 }, "vector": [1.0, 0.0] });
    for (method, path, body) in [
        (Method::GET, note_of("acme", 1), None),
        (Method::PUT, note_of("acme", 4), Some(body)),
        (Method::PUT, "/v1/tenants/new".to_string(), None),
    ] {
        let (status, answer) = served.call(method, &path, body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        let message = answer["error"]["message"].as_str().unwrap();
        assert!(message.contains("renew-era"), "{path}: {message}");
    }
    // The removed tenant's purge is due, and asked for, and not made.
    let of_gone = |files: Vec<String>| -> Vec<String> {
        let of_it = |key: &String| key.starts_with("gone/");
        files.into_iter().filter(of_it).collect()
    };
    assert!(!of_gone(files.0.clone()).is_empty(), "{files:?}");
    tokio::time::sleep(CLAIM + Duration::from_secs(1)).await;
    // Asked of another node, never started: one found behind by a purge
    // must end, and `served` is to go on. Whether it refuses or passes over
    // it, the files say it did no harm.
    let asked = backing_up(&cluster, &backups, long).await;
    let _ = asked.node.purge_due().await;
    assert_eq!((kept(&cluster.blobs()).await, kept(&backups).await), files);
    asked.stop().await;

    coordinator.renew_era().await.unwrap();
    tokio::time::timeout(Duration::from_secs(60), starting)
        .await
        .expect("ready with no restart")
        .unwrap();
    served.ok(Method::GET, &note_of("acme", 1), None).await;
    // And it was there to be made: it is, now.
    let began = std::time::Instant::now();
    loop {
        served.node.purge_due().await.unwrap();
        let left = of_gone(kept(&cluster.blobs()).await);
        if left.is_empty() {
            break;
        }
        assert!(began.elapsed() < Duration::from_secs(30), "{left:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for name in tenants {
        let committed = coordinator.committed(&partition(name)).await.unwrap();
        let now = committed.unwrap().epoch;
        assert!(!said.contains(&now), "{name}: {now:?}");
    }
    served.stop().await;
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
