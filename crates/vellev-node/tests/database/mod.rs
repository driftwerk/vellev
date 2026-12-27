//! A scratch Postgres database that can be copied and put back to a copy, as
//! a restore to an earlier time leaves it (DW-997). Shared by the node's
//! tests and the server's.

#![allow(dead_code)]

use std::io::Write;
use std::str::FromStr;
use std::sync::Arc;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::runtime::{Handle, RuntimeFlavor};
use vellev_storage::coordinator::PostgresCoordinator;

pub struct Database {
    pub admin: PgConnectOptions,
    pub name: String,
}

/// Which of a database's two copies.
#[derive(Debug, Clone, Copy)]
pub enum Slot {
    First,
    Second,
}

impl Database {
    pub async fn new() -> Option<Self> {
        assert_eq!(
            Handle::current().runtime_flavor(),
            RuntimeFlavor::MultiThread,
            "dropping a database blocks the test's thread, so its tasks need another"
        );
        let Ok(url) = std::env::var("VELLEV_TEST_DATABASE_URL") else {
            eprintln!("VELLEV_TEST_DATABASE_URL is not set; skipping a Postgres test");
            return None;
        };
        let name = format!(
            "vellev_scratch_{}_{}",
            chrono::Utc::now().timestamp(),
            uuid::Uuid::new_v4().simple()
        );
        let database = Self {
            admin: PgConnectOptions::from_str(&url).unwrap(),
            name,
        };
        database
            .run(&format!("CREATE DATABASE {}", database.name))
            .await;
        Some(database)
    }

    fn copy_name(&self, slot: Slot) -> String {
        match slot {
            // Short: Postgres cuts a name at 63 bytes, and `name` is 58.
            Slot::First => format!("{}_c1", self.name),
            Slot::Second => format!("{}_c2", self.name),
        }
    }

    pub async fn run(&self, statement: &str) {
        run(self.admin.clone(), statement.to_string()).await;
    }

    /// What connects to this database itself.
    pub fn options(&self) -> PgConnectOptions {
        self.admin.clone().database(&self.name)
    }

    /// Run `statement` on this database itself.
    pub async fn run_on(&self, statement: &str) {
        run(self.options(), statement.to_string()).await;
    }

    /// A coordinator on it, and its pool, to be closed before the database
    /// is copied or dropped.
    pub async fn coordinator(&self) -> (Arc<PostgresCoordinator>, sqlx::PgPool) {
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(self.admin.clone().database(&self.name))
            .await
            .unwrap();
        let coordinator = PostgresCoordinator::with_pool(pool.clone()).await.unwrap();
        (Arc::new(coordinator), pool)
    }

    /// Back it up: with no connection to it open.
    pub async fn back_up(&self) {
        self.back_up_as(Slot::First).await;
    }

    /// Back it up to `slot`: with no connection to it open.
    pub async fn back_up_as(&self, slot: Slot) {
        self.run(&format!(
            "CREATE DATABASE {} TEMPLATE {}",
            self.copy_name(slot),
            self.name
        ))
        .await;
    }

    /// Back it up under whoever is using it: their connections are ended,
    /// and none is taken while the copy is made. Their pools connect anew.
    pub async fn back_up_running(&self, slot: Slot) {
        let name = &self.name;
        self.run(&format!("ALTER DATABASE {name} ALLOW_CONNECTIONS false"))
            .await;
        self.run(&format!(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{name}'"
        ))
        .await;
        self.back_up_as(slot).await;
        self.run(&format!("ALTER DATABASE {name} ALLOW_CONNECTIONS true"))
            .await;
    }

    /// Put it back to the copy, sequences and all.
    pub async fn restore(&self) {
        self.restore_to(Slot::First).await;
    }

    pub async fn restore_to(&self, slot: Slot) {
        self.run(&format!("DROP DATABASE {} WITH (FORCE)", self.name))
            .await;
        self.run(&format!(
            "CREATE DATABASE {} TEMPLATE {}",
            self.name,
            self.copy_name(slot)
        ))
        .await;
    }
}

/// Run `statement` where `options` connects, on a connection of its own.
pub async fn run(options: PgConnectOptions, statement: String) {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    timed(&pool, &statement).await;
    pool.close().await;
}

/// Run `statement`, and say when it ended and how long it took. Past the
/// harness's capture, so that it is in the log of a run that passes.
pub async fn timed(pool: &sqlx::PgPool, statement: &str) {
    let began = std::time::Instant::now();
    sqlx::query(sqlx::AssertSqlSafe(statement.to_string()))
        .execute(pool)
        .await
        .unwrap();
    let ended = chrono::Utc::now().format("%H:%M:%S%.3f");
    let _ = writeln!(
        std::io::stderr(),
        "{ended} took {:?}: {statement}",
        began.elapsed()
    );
}

impl Drop for Database {
    fn drop(&mut self) {
        let admin = self.admin.clone();
        let names = [
            self.name.clone(),
            self.copy_name(Slot::First),
            self.copy_name(Slot::Second),
        ];
        // From a runtime of its own: the test's cannot be blocked on. The
        // test's tasks must go on meanwhile (see `new`).
        let dropped = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            for name in names {
                let statement = format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)");
                // As a task, so that one failing is said and the rest are
                // still dropped.
                let dropping = runtime.spawn(run(admin.clone(), statement));
                if let Err(error) = runtime.block_on(dropping) {
                    let _ = writeln!(std::io::stderr(), "{name} not dropped: {error}");
                }
            }
        });
        let _ = dropped.join();
    }
}
