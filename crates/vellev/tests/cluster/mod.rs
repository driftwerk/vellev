//! A cluster of real `vellev serve` processes over a real Postgres and a
//! real S3-compatible store, each node reaching both, and reached by its
//! peers and clients, through links a test can stall or cut.
//!
//! Needs `VELLEV_TEST_DATABASE_URL`, `VELLEV_TEST_S3_ENDPOINT` and
//! `VELLEV_TEST_S3_BUCKET`.

#![allow(dead_code)]

pub mod balancer;
pub mod link;
pub mod workload;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use link::{free_address, Link};
use sqlx::{Connection, PgConnection, Row};
use uuid::Uuid;

pub const KEY: &str = "cluster-test-key";
/// The build under test.
pub const BUILT: &str = env!("CARGO_BIN_EXE_vellev");

/// The setting `name`, which a run of these tests cannot do without.
pub fn required(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} must be set to run a cluster"))
}

/// What every node of one cluster shares: a database of its own and a
/// bucket.
pub struct Shared {
    pub database: String,
    server: String,
    name: String,
    s3: String,
    bucket: String,
    /// Each node's log and cache are kept under it.
    pub dir: PathBuf,
    _dir: tempfile::TempDir,
}

impl Shared {
    pub async fn new() -> Self {
        let server = required("VELLEV_TEST_DATABASE_URL");
        let name = format!("cluster_{}", Uuid::new_v4().simple());
        let mut admin = PgConnection::connect(&server).await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut admin)
            .await
            .unwrap();
        let (base, _) = server.rsplit_once('/').unwrap();
        let dir = tempfile::tempdir().unwrap();
        Self {
            database: format!("{base}/{name}"),
            server,
            name,
            s3: required("VELLEV_TEST_S3_ENDPOINT"),
            bucket: required("VELLEV_TEST_S3_BUCKET"),
            dir: dir.path().to_path_buf(),
            _dir: dir,
        }
    }

    /// The node ids holding any partition of `tenant`, read from the
    /// coordinator itself.
    pub async fn holders(&self, tenant: &str) -> Vec<String> {
        let mut database = PgConnection::connect(&self.database).await.unwrap();
        sqlx::query(
            "SELECT DISTINCT lease_holder FROM vellev.partitions
             WHERE tenant = $1 AND lease_holder IS NOT NULL AND lease_expires_at > now()",
        )
        .bind(tenant)
        .fetch_all(&mut database)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
    }

    /// Drop the database; the bucket is the run's to throw away.
    pub async fn drop_database(&self) {
        let mut admin = PgConnection::connect(&self.server).await.unwrap();
        let dropped = format!("DROP DATABASE {} WITH (FORCE)", self.name);
        sqlx::query(sqlx::AssertSqlSafe(dropped))
            .execute(&mut admin)
            .await
            .unwrap();
    }

    /// Where Postgres and the store listen, as `host:port`.
    fn upstreams(&self) -> (String, String) {
        let authority = |url: &str| {
            let rest = url.split_once("://").unwrap().1;
            let rest = rest.split('/').next().unwrap();
            rest.rsplit('@').next().unwrap().to_string()
        };
        (authority(&self.database), authority(&self.s3))
    }
}

/// The links of one node.
pub struct Links {
    pub postgres: Link,
    pub store: Link,
    pub inbound: Link,
}

/// One `vellev serve` process. Killed when dropped.
pub struct Node {
    pub name: String,
    /// Where peers and clients reach it.
    pub url: String,
    pub links: Links,
    command: Vec<(&'static str, String)>,
    binary: PathBuf,
    log: PathBuf,
    child: Option<Child>,
}

impl Node {
    /// A node of `binary` sharing `shared`, with these settings beside those
    /// every node of a test has. Not yet started.
    pub async fn new(
        shared: &Shared,
        name: &str,
        binary: &Path,
        settings: &[(&'static str, &str)],
    ) -> Self {
        let (postgres, store) = shared.upstreams();
        let listen = free_address();
        let links = Links {
            postgres: Link::to(&postgres).await,
            store: Link::to(&store).await,
            inbound: Link::to(&listen).await,
        };
        let url = format!("http://{}", links.inbound.address);
        let cache = shared.dir.join(format!("{name}-cache"));
        let database = shared.database.replace(&postgres, &links.postgres.address);
        let mut command = vec![
            ("VELLEV_DATABASE_URL", database),
            ("VELLEV_STORE", format!("s3://{}", shared.bucket)),
            ("AWS_ENDPOINT", format!("http://{}", links.store.address)),
            ("AWS_ALLOW_HTTP", "true".into()),
            ("AWS_ACCESS_KEY_ID", "test".into()),
            ("AWS_SECRET_ACCESS_KEY", "test".into()),
            ("AWS_REGION", "us-east-1".into()),
            ("VELLEV_API_KEYS", KEY.into()),
            ("VELLEV_LISTEN", listen),
            ("VELLEV_ADVERTISE_URL", url.clone()),
            ("VELLEV_CACHE_DIR", cache.display().to_string()),
            // Small, so that flushes and merges happen during a run.
            ("VELLEV_FLUSH_ROWS", "50".into()),
        ];
        command.extend(settings.iter().map(|(k, v)| (*k, v.to_string())));
        Self {
            name: name.to_string(),
            url,
            links,
            command,
            binary: binary.to_path_buf(),
            log: shared.dir.join(format!("{name}.log")),
            child: None,
        }
    }

    pub fn start(&mut self) {
        assert!(self.child.is_none(), "{} is running", self.name);
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .unwrap();
        let child = Command::new(&self.binary)
            .arg("serve")
            .env_clear()
            .envs(self.command.iter().map(|(k, v)| (*k, v.as_str())))
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap_or_else(|error| panic!("starting {}: {error}", self.binary.display()));
        self.child = Some(child);
    }

    /// Wait until it says it is ready.
    pub async fn ready(&mut self) {
        let http = reqwest::Client::new();
        let url = format!("{}/health/ready", self.url);
        let by = Instant::now() + Duration::from_secs(30);
        loop {
            let asked = http.get(&url).timeout(Duration::from_secs(1)).send().await;
            if matches!(&asked, Ok(answer) if answer.status().is_success()) {
                return;
            }
            let exited = self.child.as_mut().and_then(|c| c.try_wait().unwrap());
            assert!(
                exited.is_none() && Instant::now() < by,
                "{} never became ready ({exited:?}, last answered {asked:?}):\n{}",
                self.name,
                self.tail()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn signal(&self, signal: i32) {
        let pid = self.child.as_ref().expect("a running node").id();
        // SAFETY: sends a signal to a child of this process not yet waited
        // for, so the id is still its own.
        assert_eq!(unsafe { libc::kill(pid as i32, signal) }, 0);
    }

    pub fn pause(&self) {
        self.signal(libc::SIGSTOP);
    }

    pub fn resume(&self) {
        self.signal(libc::SIGCONT);
    }

    /// End it with no chance to do anything more.
    pub fn kill(&mut self) {
        let mut child = self.child.take().expect("a running node");
        child.kill().unwrap();
        child.wait().unwrap();
    }

    /// Ask it to stop, as a deploy does, and wait until it has.
    pub async fn stop(&mut self) -> ExitStatus {
        self.signal(libc::SIGTERM);
        let by = Instant::now() + Duration::from_secs(90);
        loop {
            let child = self.child.as_mut().expect("a running node");
            if let Some(status) = child.try_wait().unwrap() {
                self.child = None;
                return status;
            }
            assert!(
                Instant::now() < by,
                "{} never stopped:\n{}",
                self.name,
                self.tail()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The end of what it logged.
    pub fn tail(&self) -> String {
        let logged = std::fs::read_to_string(&self.log).unwrap_or_default();
        let lines: Vec<&str> = logged.lines().collect();
        let first = lines.iter().position(|line| line.contains("panicked at"));
        let first = first.map_or_else(String::new, |at| {
            let to = lines.len().min(at + 8);
            format!("FIRST PANIC, line {at}:\n{}\nEND FIRST PANIC\n", lines[at..to].join("\n"))
        });
        first + &lines[lines.len().saturating_sub(40)..].join("\n")
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if std::thread::panicking() {
            eprintln!("--- {} ---\n{}", self.name, self.tail());
        }
    }
}
