use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::Instant;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::postgres::{PgArguments, PgConnectOptions, PgConnection, PgPool, PgPoolOptions};
use sqlx::query::{Query, QueryAs};
use sqlx::{AssertSqlSafe, Executor, FromRow, Postgres, Row};
use uuid::Uuid;
use vellev_core::{NodeId, Partition, RequestId, TenantId};

use super::{
    base_decision, checked_hold, checked_note, checked_ship_base, checked_ttl, checked_window,
    hold_decision, not_of_history, past_shipped, same_incarnation, Acquired, Adoption, BackupAges,
    Cleaned, ClusterId, Commit, Committed, Coordinator, CoordinatorError, Epoch, Era, Forgotten,
    Generation, Identity, Incarnation, KeyHash, Lease, Lineage, LogPosition, ManifestRef,
    OlderNode, PartitionKey, Point, PurgeClaim, Purges, Removed, Restore, RestorePoint, Restored,
    Result, Ship, ShipBase, ShipFacts, Shipping, TenantKey, Unshipped, Versions, RESTORES_KEPT_FOR,
};

const MIGRATIONS: &[(i64, &str)] = &[
    (1, include_str!("../../migrations/0001_partitions.sql")),
    (2, include_str!("../../migrations/0002_tenant_order.sql")),
    (3, include_str!("../../migrations/0003_incarnation.sql")),
    (4, include_str!("../../migrations/0004_nodes.sql")),
    (5, include_str!("../../migrations/0005_tenant_keys.sql")),
    (6, include_str!("../../migrations/0006_commits.sql")),
    (7, include_str!("../../migrations/0007_backups.sql")),
    (8, include_str!("../../migrations/0008_purges.sql")),
    (9, include_str!("../../migrations/0009_restores.sql")),
    (10, include_str!("../../migrations/0010_lineage.sql")),
    (11, include_str!("../../migrations/0011_cleaned.sql")),
    (12, include_str!("../../migrations/0012_shipping.sql")),
    (13, include_str!("../../migrations/0013_restore_epoch.sql")),
    (14, include_str!("../../migrations/0014_database_mark.sql")),
];

/// The lock shipping's hold on a partition takes, and `forget_history`
/// is to take, on (tenant, partition): a transaction-scoped advisory lock,
/// which no commit takes, so that no commit ever waits on it. A hash
/// collision only orders two unrelated partitions' maintenance.
const SHIP_LOCK: &str = "SELECT pg_advisory_xact_lock(hashtextextended($1 || '/' || $2::text, 0))";

/// How many times a shipping write that changed nothing, though what it
/// then reads says it should have, is made again: each time, something
/// it was conditioned on moved in between.
const SHIP_TRIES: usize = 3;

/// Serialises migrations across nodes starting together. Transaction-scoped,
/// so it is released with the transaction and never pins an RDS Proxy session.
const MIGRATION_LOCK: i64 = 0x76656c_6c6576;
/// The class of the transaction locks taken with the hash of a tenant's id
/// by every write to more than one of its rows, and by registering and
/// removing its partitions: so that a tenant is never registered while its
/// removal marks it to be purged, and so that writes across its rows take
/// turns.
const TENANT_LOCK: i32 = 0x766c;

/// How long a raise of the format waits for the announces under way.
const RAISE_LOCK_TIMEOUT: &str = "1s";
/// What Postgres answers a lock not taken within its `lock_timeout`.
const LOCK_NOT_AVAILABLE: &str = "55P03";

/// How many times `acquire` re-reads a row that changed under it before
/// giving up; each retry needs a release to land between its two statements.
const ACQUIRE_ATTEMPTS: usize = 3;

/// Give rustls a provider for what does not name one, as sqlx does not under
/// `sslmode=verify-ca`: the node has two in its build (`aws-lc-rs` through the
/// AWS SDK), and rustls then panics rather than pick. `ring` is what sqlx
/// names everywhere else. One already chosen is left as it is.
fn choose_crypto_provider() {
    // Refused when there is one already, which is as good.
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// How often a pool [`PostgresCoordinator::connect`] made is told to read its
/// TLS files again.
const TLS_REREAD: Duration = Duration::from_secs(60);

/// Have `pool`'s next connections read the TLS files its options name anew.
/// sqlx (0.9) reads them for the first and keeps what it made of them until
/// the mode or a file is set again, so a certificate renewed on disk would
/// never be seen.
pub fn reread_tls_files(pool: &PgPool) {
    let options = PgConnectOptions::clone(&pool.connect_options());
    let mode = options.get_ssl_mode();
    pool.set_connect_options(options.ssl_mode(mode));
}

/// [`reread_tls_files`] every [`TLS_REREAD`], until what is returned is
/// dropped.
fn rereading(pool: PgPool) -> JoinSet<()> {
    let mut task = JoinSet::new();
    task.spawn(async move {
        loop {
            tokio::time::sleep(TLS_REREAD).await;
            reread_tls_files(&pool);
        }
    });
    task
}

/// The coordinator on Postgres. Every state change is one statement whose
/// predicate carries the fence, and a change that did not happen is explained
/// by a follow-up read. Expiry is compared in the database's clock.
#[derive(Debug, Clone)]
pub struct PostgresCoordinator {
    pool: PgPool,
    /// What has a pool made by [`Self::connect`] read its TLS files again.
    rereading: Option<Arc<JoinSet<()>>>,
}

impl PostgresCoordinator {
    /// Connect and bring the `vellev` schema up to date, waiting at most
    /// `acquire_within` for a connection from the pool. A call given up
    /// part way leaves its connection to be tested before it is used again,
    /// which on a connection that stopped answering waits for TCP to give
    /// up; with every connection held so, a call fails within this rather
    /// than waiting with them.
    pub async fn connect(
        url: &str,
        max_connections: u32,
        acquire_within: Duration,
    ) -> Result<Self> {
        let pool = Self::pool_options()
            .max_connections(max_connections)
            .acquire_timeout(acquire_within)
            .connect(url)
            .await?;
        let mut made = Self::with_pool(pool).await?;
        made.rereading = Some(Arc::new(rereading(made.pool.clone())));
        Ok(made)
    }

    /// The options [`Self::connect`] makes its pool by: a connection let go
    /// of while still inside a transaction is closed, never handed out
    /// again. What it did next would be answered as done and not committed.
    pub fn pool_options() -> PgPoolOptions {
        choose_crypto_provider();
        PgPoolOptions::new()
            .after_release(|connection, _| Box::pin(outside_a_transaction(connection)))
    }

    /// Over `pool`, which is best made by [`Self::pool_options`].
    pub async fn with_pool(pool: PgPool) -> Result<Self> {
        migrate(&pool).await?;
        Ok(Self {
            pool,
            rereading: None,
        })
    }

    /// Give the coordinator a new era, which nothing it has said carries:
    /// to be run once the database is restored from a backup of itself,
    /// before any node serves from it, and every node restarted.
    ///
    /// The mark is put past the database clock's milliseconds, and so past
    /// every mark an earlier history of this database reached, without the
    /// store being asked: rounds raise it far slower than one a millisecond.
    pub async fn renew_era(&self) -> Result<Era> {
        let era: Uuid = sqlx::query_scalar(
            "UPDATE vellev.cluster
             SET era = gen_random_uuid(),
                 mark = greatest(mark, (extract(epoch FROM clock_timestamp()) * 1000)::bigint) + 1
             RETURNING era",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(Era(era))
    }

    async fn row(&self, key: &PartitionKey) -> Result<Option<Snapshot>> {
        Ok(snapshot(
            "SELECT generation, incarnation, lease_holder, lease_expires_at, log_position, manifest, restores,
                    (SELECT era FROM vellev.cluster) AS era
             FROM vellev.partitions WHERE tenant = $1 AND partition = $2",
            key,
        )
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Run `statement`, a write to any number of `tenant`'s rows, under the
    /// tenant's lock, which every such write takes first: so they take
    /// turns, each seeing the one before it done, and never wait on each
    /// other's rows in different orders. A write to one row needs no turn:
    /// it holds no row while it waits for another.
    async fn tenant_wide(
        &self,
        tenant: &TenantId,
        statement: Query<'_, Postgres, PgArguments>,
    ) -> Result<u64> {
        let mut transaction = self.pool.begin().await?;
        lock_tenant(&mut transaction, tenant).await?;
        let done = statement.execute(&mut *transaction).await?;
        transaction.commit().await?;
        Ok(done.rows_affected())
    }

    /// `commit` by `lease`, the first of a partition that may be to make an
    /// adoption with it: made, with the adoption, under the tenant's lock,
    /// or refused. `None` if it is refused for what any commit is, or if
    /// there is no such partition.
    ///
    /// The adoption is made only by the commit it names, of the lease it
    /// was noted for, of a tenant that has still committed nothing and has
    /// no key: its lineage, its restore window and its keys are then
    /// written with the commit. An adoption noted for a lease since moved
    /// on is forgotten, and the commit made as any other.
    async fn committed_adopting(&self, lease: &Lease, commit: &Commit) -> Result<Option<Snapshot>> {
        let tenant = &lease.key.tenant;
        let mut transaction = self.pool.begin().await?;
        lock_tenant(&mut transaction, tenant).await?;
        let row: Option<Held> = sqlx::query_as(
            "SELECT generation, lease_holder, adopting, lineage, log_position, manifest
             FROM vellev.partitions
             WHERE tenant = $1 AND partition = $2 FOR UPDATE",
        )
        .bind(tenant.as_str())
        .bind(i64::from(lease.key.partition.0))
        .fetch_optional(&mut *transaction)
        .await?;
        let Some(Held {
            generation,
            lease_holder,
            adopting,
            lineage,
            log_position: position,
            manifest,
        }) = row
        else {
            return Ok(None);
        };
        // A lease moved on is told so, whatever its commit says of
        // adopting and whatever is noted: the answer is the lease's, to be
        // tried again by whoever holds the partition now.
        if generation != bigint(lease.generation.0)?
            || lease_holder.as_deref() != Some(lease.holder.as_str())
        {
            return Ok(None);
        }
        // Nor is a commit that neither follows what is committed nor
        // repeats it told anything of adoptions: it does not follow, as
        // the statement itself would find.
        let head = commit.manifest.as_ref().map(|head| head.0.as_str());
        let at = bigint(commit.log_position.0)?;
        let follows = match &commit.after {
            None => true,
            Some(after) => {
                bigint(after.position.0)? == position
                    && after.head.as_ref().map(|head| head.0.as_str()) == manifest.as_deref()
            }
        };
        let repeats = at == position && head == manifest.as_deref();
        if !(repeats || (follows && at > position)) {
            return Ok(None);
        }
        // What is noted for this lease, on a partition that has yet to
        // commit: anything else noted is of a lease moved on, and no more.
        let committed = position != 0 || manifest.is_some();
        let noted: Option<Adopting> = adopting
            .filter(|_| !committed)
            .map(|noted| serde_json::from_str(&noted).map_err(|e| invariant(e.to_string())))
            .transpose()?;
        let adoption = noted
            .filter(|noted| bigint(noted.generation.0).ok() == Some(generation))
            .map(|noted| noted.adoption);
        match (&adoption, commit.adopting) {
            (Some(adoption), says) => {
                let restores = says == Some(adoption.lineage)
                    && adoption.at == commit.log_position
                    && commit.manifest.is_some();
                let elsewhere: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                         SELECT 1 FROM vellev.partitions
                         WHERE tenant = $1 AND (manifest IS NOT NULL OR log_position <> 0))",
                )
                .bind(tenant.as_str())
                .fetch_one(&mut *transaction)
                .await?;
                if !restores || elsewhere || keyed(&mut transaction, tenant).await? {
                    return Err(CoordinatorError::Adopting(tenant.clone()));
                }
            }
            (None, Some(says)) => {
                // Only the very commit that made the adoption, asked again.
                if !(repeats && says.0 == lineage) {
                    return Err(CoordinatorError::Unadopted(tenant.clone()));
                }
            }
            (None, None) => {}
        }
        let done = committing(COMMIT_HELD, lease, commit)?
            .fetch_optional(&mut *transaction)
            .await?;
        if done.is_none() {
            return Ok(None);
        }
        let (lineage, window) = match &adoption {
            Some(adoption) => (
                Some(adoption.lineage.0),
                window_secs(adoption.restore_window)?,
            ),
            None => (None, None),
        };
        sqlx::query(
            "UPDATE vellev.partitions
             SET adopting = NULL, lineage = COALESCE($2, lineage),
                 restore_window_secs = CASE WHEN $2 IS NULL THEN restore_window_secs ELSE $3 END
             WHERE tenant = $1",
        )
        .bind(tenant.as_str())
        .bind(lineage)
        .bind(window)
        .execute(&mut *transaction)
        .await?;
        for key in adoption.iter().flat_map(|adoption| &adoption.keys) {
            sqlx::query(
                "INSERT INTO vellev.tenant_keys (id, tenant, hash, created_at)
                 VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
            )
            .bind(key.id)
            .bind(tenant.as_str())
            .bind(key.hash.as_slice())
            .bind(key.created)
            .execute(&mut *transaction)
            .await?;
        }
        transaction.commit().await?;
        Ok(done)
    }

    /// The partition's cleaned record, with its generation; none for a
    /// partition not registered.
    async fn cleaned_row(&self, key: &PartitionKey) -> Result<Option<CleanedRow>> {
        Ok(sqlx::query_as(
            "SELECT generation, lease_holder, cleaned_below, cleaned_position, ship_cap
             FROM vellev.partitions WHERE tenant = $1 AND partition = $2",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .fetch_optional(&self.pool)
        .await?)
    }

    /// The partition's shipping, and what its rows say for a hold or base
    /// at `base` with its checkpoint at `checkpoint_at`; none for a
    /// partition not registered.
    async fn ship_row(
        &self,
        key: &PartitionKey,
        base: LogPosition,
        checkpoint_at: LogPosition,
    ) -> Result<Option<ShipRow>> {
        Ok(sqlx::query_as(
            "SELECT p.incarnation, p.log_position, p.cleaned_position,
                    p.ship_hold_from, p.ship_cap, p.ship_base,
                    p.ship_base_checkpoint, p.ship_base_checkpoint_position,
                    s.base AS run_base, s.shipped, s.stalled,
                    EXISTS (SELECT 1 FROM vellev.commits c
                            WHERE c.tenant = p.tenant AND c.partition = p.partition
                              AND c.incarnation = p.incarnation AND c.position = $3)
                        AS row_at_base,
                    (SELECT c.head FROM vellev.commits c
                     WHERE c.tenant = p.tenant AND c.partition = p.partition
                       AND c.incarnation = p.incarnation AND c.position = $4)
                        AS head_at_checkpoint
             FROM vellev.partitions p
             LEFT JOIN vellev.shipping s ON s.tenant = p.tenant AND s.partition = p.partition
             WHERE p.tenant = $1 AND p.partition = $2",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(bigint(base.0)?)
        .bind(bigint(checkpoint_at.0)?)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// The partition's shipping rows, refused for a partition not
    /// registered.
    async fn ship_facts(
        &self,
        key: &PartitionKey,
        base: LogPosition,
        checkpoint_at: LogPosition,
    ) -> Result<ShipRow> {
        self.ship_row(key, base, checkpoint_at)
            .await?
            .ok_or_else(|| CoordinatorError::UnknownPartition(key.clone()))
    }

    /// The partition's shipping after a shipper's write on the run from
    /// `base` that changed nothing: refused for another incarnation, or
    /// a run of another base or none; else what stands.
    async fn shipper_refusal(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
    ) -> Result<Shipping> {
        let row = self.ship_facts(key, LogPosition(0), LogPosition(0)).await?;
        same_incarnation(key, incarnation, row.current()?)?;
        let recorded = row.run_base.map(stored_position).transpose()?;
        if recorded != Some(base) {
            return Err(CoordinatorError::OtherBase {
                key: key.clone(),
                asked: base,
                recorded,
            });
        }
        row.shipping()
    }

    /// Why a fenced statement on `lease` changed no row. `Ok` means the
    /// generation is still current and the holder's, so the statement failed
    /// on another clause.
    async fn refusal(&self, lease: &Lease) -> Result<Snapshot> {
        match self.row(&lease.key).await? {
            None => Err(CoordinatorError::UnknownPartition(lease.key.clone())),
            Some(row) if !held_by(lease, row.generation, row.lease_holder.as_deref()) => {
                Err(lease.fenced_by(row.generation))
            }
            Some(row) => Ok(row),
        }
    }
}

/// Whether a row at `generation`, held by `holder`, is `lease`'s still. The
/// generation alone does not say so in a database restored to an earlier
/// time, which gives generations out again (DW-997).
fn held_by(lease: &Lease, generation: Generation, holder: Option<&str>) -> bool {
    generation == lease.generation && holder == Some(lease.holder.as_str())
}

/// A statement on the mark, `None` if it found no row, or no mark to read:
/// a database from before the column, or before the table.
fn marked(row: sqlx::Result<Option<(i64, Uuid)>>) -> Result<Option<(u64, Era)>> {
    let missing = |error: &sqlx::Error| {
        let code = error.as_database_error().and_then(|error| error.code());
        // undefined_column, undefined_table
        matches!(code.as_deref(), Some("42703" | "42P01"))
    };
    match row {
        Ok(Some((mark, era))) => {
            let mark = u64::try_from(mark).map_err(|error| invariant(error.to_string()))?;
            Ok(Some((mark, Era(era))))
        }
        Ok(None) => Ok(None),
        Err(error) if missing(&error) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// `commit` by `lease`, as the statement `sql`.
fn committing<'q>(
    sql: &'static str,
    lease: &'q Lease,
    commit: &'q Commit,
) -> Result<QueryAs<'q, Postgres, Snapshot, PgArguments>> {
    let (restore, after) = (commit.restore.as_ref(), commit.after.as_ref());
    Ok(snapshot(sql, &lease.key)
        .bind(bigint(lease.generation.0)?)
        .bind(bigint(commit.log_position.0)?)
        .bind(commit.manifest.as_ref().map(|head| head.0.as_str()))
        .bind(restore.map(|restore| restore.request.0))
        .bind(restore.map(|restore| bigint(restore.from.0)).transpose()?)
        .bind(restore.map(|restore| restore.from_at))
        .bind(restore.map(|restore| restore.asked.to_vec()))
        .bind(after.map(|after| bigint(after.position.0)).transpose()?)
        .bind(after.and_then(|after| after.head.as_ref().map(|head| head.0.as_str())))
        .bind(lease.holder.as_str()))
}

/// Whether `tenant` has any key.
async fn keyed(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    tenant: &TenantId,
) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM vellev.tenant_keys WHERE tenant = $1)")
            .bind(tenant.as_str())
            .fetch_one(&mut **transaction)
            .await?,
    )
}

/// The seconds of a restore window as they are kept.
fn window_secs(window: Option<Duration>) -> Result<Option<i64>> {
    window
        .map(|window| bigint(checked_window(window)?.as_secs().max(1)))
        .transpose()
}

fn snapshot<'q>(
    sql: &'static str,
    key: &'q PartitionKey,
) -> QueryAs<'q, Postgres, Snapshot, PgArguments> {
    sqlx::query_as(sql)
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
}

/// Whether Postgres has `connection` outside any transaction. It is asked,
/// as sqlx knows only of the transactions it began itself, not of a `BEGIN`
/// sent as SQL; it rolls back its own, a `BEGIN` it was dropped waiting on
/// among them (0.9.1 on), so none of those is left for this to find. It
/// costs a round trip on each release. A statement sent alone by the simple
/// protocol starts its own transaction as it starts, so the two times differ
/// only inside one begun before. sqlx takes in the reply to anything still
/// on its way before it sends this.
async fn outside_a_transaction(connection: &mut PgConnection) -> sqlx::Result<bool> {
    let row = connection
        .fetch_one("SELECT now() = statement_timestamp()")
        .await?;
    let outside: bool = row.try_get(0)?;
    if !outside {
        tracing::warn!("a database connection was let go of inside a transaction; closing it");
    }
    Ok(outside)
}

async fn lock_tenant(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    tenant: &TenantId,
) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(TENANT_LOCK)
        .bind(tenant.as_str())
        .execute(&mut **transaction)
        .await?;
    Ok(())
}

fn bigint(value: u64) -> Result<i64> {
    i64::try_from(value)
        .map_err(|_| CoordinatorError::InvalidArgument(format!("{value} exceeds the bigint range")))
}

fn invariant(message: String) -> CoordinatorError {
    CoordinatorError::Backend(message.into())
}

async fn migrate(pool: &PgPool) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(MIGRATION_LOCK)
        .execute(&mut *tx)
        .await?;
    tx.execute("CREATE SCHEMA IF NOT EXISTS vellev").await?;
    tx.execute(
        "CREATE TABLE IF NOT EXISTS vellev.schema_version (
             version bigint PRIMARY KEY,
             sql text NOT NULL,
             applied_at timestamptz NOT NULL DEFAULT now()
         )",
    )
    .await?;
    let applied: Vec<(i64, String)> =
        sqlx::query_as("SELECT version, sql FROM vellev.schema_version ORDER BY version")
            .fetch_all(&mut *tx)
            .await?;
    for (version, sql) in pending(MIGRATIONS, &applied).map_err(invariant)? {
        tx.execute(sqlx::raw_sql(*sql)).await?;
        sqlx::query("INSERT INTO vellev.schema_version (version, sql) VALUES ($1, $2)")
            .bind(version)
            .bind(sql)
            .execute(&mut *tx)
            .await?;
    }
    Ok(tx.commit().await?)
}

/// The migrations of `known` still to apply over `applied`, oldest first.
/// Every applied migration this release knows must be as it knows it; one
/// it does not know must be newer than all it knows, applied by a newer
/// release, which leaves this one working (the database is ahead during a
/// rolling deploy and after a rollback); and none still to apply may be
/// older than one applied, or it would be skipped for good.
fn pending<'a>(
    known: &'a [(i64, &'a str)],
    applied: &[(i64, String)],
) -> std::result::Result<Vec<&'a (i64, &'a str)>, String> {
    let newest_known = known.last().map_or(0, |(version, _)| *version);
    for (version, sql) in applied {
        match known.iter().find(|(v, _)| v == version) {
            Some((_, expected)) if expected == sql => {}
            None if *version > newest_known => {}
            _ => {
                return Err(format!(
                    "migration {version} as applied to this database is not the one this \
                     release has; the database was migrated by another build of vellev. \
                     Nothing was changed. Run the release that migrated it, or one after it"
                ))
            }
        }
    }
    let newest_applied = applied
        .iter()
        .map(|(version, _)| *version)
        .max()
        .unwrap_or(0);
    let pending: Vec<_> = known
        .iter()
        .filter(|(version, _)| applied.iter().all(|(done, _)| done != version))
        .collect();
    match pending.first() {
        Some((version, _)) if *version < newest_applied => Err(format!(
            "migration {version} was never applied to this database, though \
             {newest_applied} was; the database was migrated by another build of vellev. \
             Nothing was changed. Run the release that migrated it, or one after it"
        )),
        _ => Ok(pending),
    }
}

fn version(value: i32) -> Result<u16> {
    u16::try_from(value).map_err(|error| invariant(error.to_string()))
}

/// The commits of the partition as it is now that a restore reaching back
/// `$3` seconds may go to: those within the window, and the last before
/// it, found by time and then taken by position, which grows with it.
const REACHABLE: &str = "WITH current AS (
         SELECT incarnation, now() - make_interval(secs => $3) AS start
         FROM vellev.partitions WHERE tenant = $1 AND partition = $2
     ), boundary AS (
         SELECT current.incarnation, COALESCE((
             SELECT c.position FROM vellev.commits c
             WHERE c.tenant = $1 AND c.partition = $2 AND c.incarnation = current.incarnation
               AND c.committed_at < current.start
             ORDER BY c.committed_at DESC LIMIT 1
         ), 0) AS position
         FROM current
     ), reachable AS (
         SELECT c.position, c.head, c.committed_at, c.incarnation
         FROM vellev.commits c JOIN boundary USING (incarnation)
         WHERE c.tenant = $1 AND c.partition = $2 AND c.position >= boundary.position
     )";

#[derive(FromRow)]
struct Noted {
    position: i64,
    head: String,
    committed_at: DateTime<Utc>,
}

/// A run of shipping, as [`Coordinator::commits_to_ship`] reads it with
/// its partition, and a commit it ships next, if there is one.
#[derive(FromRow)]
struct ToShip {
    incarnation: i64,
    run_incarnation: Option<i64>,
    run_base: Option<i64>,
    shipped: Option<i64>,
    position: Option<i64>,
    head: Option<String>,
    committed_at: Option<DateTime<Utc>>,
}

impl ToShip {
    /// The commit read with the run, if any.
    fn point(self) -> Option<Noted> {
        Some(Noted {
            position: self.position?,
            head: self.head?,
            committed_at: self.committed_at?,
        })
    }
}

impl Noted {
    fn point(self) -> Result<RestorePoint> {
        let position = u64::try_from(self.position)
            .map_err(|_| invariant(format!("a commit is at position {}", self.position)))?;
        Ok(RestorePoint {
            position: LogPosition(position),
            head: ManifestRef(self.head),
            at: self.committed_at,
        })
    }
}

/// A removed tenant as its purge keeps it.
#[derive(FromRow)]
struct RemovedRow {
    tenant: String,
    lineage: Uuid,
}

impl RemovedRow {
    fn removed(self) -> Result<Removed> {
        Ok(Removed {
            tenant: TenantId::new(self.tenant).map_err(|error| invariant(error.to_string()))?,
            lineage: Lineage(self.lineage),
        })
    }
}

/// A partition's row as a commit that may make an adoption holds it.
#[derive(FromRow)]
struct Held {
    generation: i64,
    lease_holder: Option<String>,
    adopting: Option<String>,
    lineage: Uuid,
    log_position: i64,
    manifest: Option<String>,
}

/// What a partition's row keeps of an adoption to be made with a commit.
#[derive(serde::Serialize, serde::Deserialize)]
struct Adopting {
    /// The generation of the lease that is to make the commit.
    generation: Generation,
    adoption: Adoption,
}

/// A commit, as one statement: fenced by the lease's generation and holder, and
/// advancing the partition or repeating what is committed. `$guard` is
/// what more the row must satisfy.
///
/// The restore a commit makes is recorded with the commit that advances
/// the partition, and not again by that commit repeated, which makes
/// nothing: `was` is the position before the statement, every part of
/// which sees the partition as it was when the statement began.
macro_rules! commit {
    ($guard:literal) => {
        concat!(
            "WITH was AS (
                 SELECT log_position AS position FROM vellev.partitions
                 WHERE tenant = $1 AND partition = $2
             ), done AS (
                 UPDATE vellev.partitions
                 SET log_position = $4, manifest = $5,
                     restores = restores
                         + CASE WHEN $6::uuid IS NOT NULL AND log_position < $4 THEN 1 ELSE 0 END
                 WHERE tenant = $1 AND partition = $2 AND generation = $3 AND lease_holder = $12
                   AND ((log_position < $4
                         AND ($10::bigint IS NULL
                              OR (log_position = $10 AND manifest IS NOT DISTINCT FROM $11)))
                        OR (log_position = $4 AND manifest IS NOT DISTINCT FROM $5))",
            $guard,
            "    RETURNING generation, incarnation, lease_holder, lease_expires_at, log_position, manifest, restores,
                    (SELECT era FROM vellev.cluster) AS era
             ), noted AS (
                 INSERT INTO vellev.commits (tenant, partition, incarnation, position, head)
                 SELECT $1, $2, incarnation, log_position, manifest FROM done
                 WHERE manifest IS NOT NULL
                 ON CONFLICT DO NOTHING
             ), restored AS (
                 INSERT INTO vellev.restores
                     (tenant, partition, request, asked, incarnation, position, from_position, from_at)
                 SELECT $1, $2, $6, $9, incarnation, log_position, $7, $8 FROM done
                 WHERE $6::uuid IS NOT NULL AND log_position > (SELECT position FROM was)
                 ON CONFLICT (tenant, partition, incarnation, request) DO UPDATE
                 SET asked = EXCLUDED.asked, position = EXCLUDED.position,
                     from_position = EXCLUDED.from_position, from_at = EXCLUDED.from_at,
                     made_at = now()
             )
             SELECT * FROM done"
        )
    };
}

/// A commit of a partition that is not to make an adoption with its first:
/// the one statement nearly every commit is. The guard is on the row
/// itself, so that a commit that waited on the row while an adoption was
/// noted on it sees it.
const COMMIT: &str =
    commit!(" AND NOT (adopting IS NOT NULL AND log_position = 0 AND manifest IS NULL)");
/// A commit of a partition whose row is held and whose adoption, if any,
/// has been looked at.
const COMMIT_HELD: &str = commit!("");

#[derive(FromRow)]
struct Snapshot {
    #[sqlx(try_from = "i64")]
    generation: Generation,
    #[sqlx(try_from = "i64")]
    incarnation: Incarnation,
    lease_holder: Option<String>,
    lease_expires_at: Option<DateTime<Utc>>,
    #[sqlx(try_from = "i64")]
    log_position: LogPosition,
    manifest: Option<String>,
    #[sqlx(try_from = "i64")]
    restores: u64,
    era: Uuid,
}

impl Snapshot {
    fn committed(&self) -> Committed {
        Committed {
            generation: self.generation,
            incarnation: self.incarnation,
            log_position: self.log_position,
            manifest: self.manifest.clone().map(ManifestRef),
            epoch: Epoch {
                era: Era(self.era),
                incarnation: self.incarnation,
                restores: self.restores,
            },
        }
    }

    fn lease(&self) -> Option<(NodeId, DateTime<Utc>)> {
        self.lease_holder
            .clone()
            .map(NodeId::from)
            .zip(self.lease_expires_at)
    }
}

/// What a clean of a partition last recorded it deletes below, as its row
/// keeps it, with the row's generation.
#[derive(FromRow)]
struct CleanedRow {
    lease_holder: Option<String>,
    #[sqlx(try_from = "i64")]
    generation: Generation,
    cleaned_below: Option<String>,
    cleaned_position: Option<i64>,
    ship_cap: Option<i64>,
}

impl CleanedRow {
    fn cleaned(&self) -> Result<Option<Cleaned>> {
        match (&self.cleaned_below, self.cleaned_position) {
            (Some(base), Some(position)) => Ok(Some(Cleaned {
                base: ManifestRef(base.clone()),
                position: LogPosition(u64::try_from(position).map_err(|error| {
                    invariant(format!("a cleaned position {position}: {error}"))
                })?),
            })),
            (None, None) => Ok(None),
            _ => Err(invariant(
                "a partition's cleaned record is half there".into(),
            )),
        }
    }
}

/// A position as a row keeps it.
fn stored_position(value: i64) -> Result<LogPosition> {
    LogPosition::try_from(value)
        .map_err(|error| invariant(format!("a stored position {value}: {error}")))
}

/// A partition's shipping, as its row and its run's row keep it, and what
/// they say for a hold or base asked for.
#[derive(FromRow)]
struct ShipRow {
    incarnation: i64,
    log_position: i64,
    cleaned_position: Option<i64>,
    ship_hold_from: Option<i64>,
    ship_cap: Option<i64>,
    ship_base: Option<i64>,
    ship_base_checkpoint: Option<String>,
    ship_base_checkpoint_position: Option<i64>,
    run_base: Option<i64>,
    shipped: Option<i64>,
    stalled: Option<String>,
    row_at_base: bool,
    head_at_checkpoint: Option<String>,
}

impl ShipRow {
    fn current(&self) -> Result<Incarnation> {
        Incarnation::try_from(self.incarnation)
            .map_err(|error| invariant(format!("a stored incarnation: {error}")))
    }

    fn shipping(&self) -> Result<Shipping> {
        let position = |value: Option<i64>| value.map(stored_position).transpose();
        let base = match (
            self.ship_base,
            &self.ship_base_checkpoint,
            self.ship_base_checkpoint_position,
        ) {
            (Some(base), Some(checkpoint), Some(at)) => Some(ShipBase {
                position: stored_position(base)?,
                checkpoint: ManifestRef(checkpoint.clone()),
                checkpoint_at: stored_position(at)?,
            }),
            (None, None, None) => None,
            _ => {
                return Err(invariant(
                    "a partition's shipping base is half there".into(),
                ))
            }
        };
        Ok(Shipping {
            incarnation: self.current()?,
            hold_from: position(self.ship_hold_from)?,
            cap: position(self.ship_cap)?,
            base,
            shipped: position(self.shipped)?,
            stalled: self.stalled.clone(),
        })
    }

    fn facts(&self) -> Result<ShipFacts> {
        Ok(ShipFacts {
            shipping: self.shipping()?,
            committed: stored_position(self.log_position)?,
            cleaned: self.cleaned_position.map(stored_position).transpose()?,
            row_at_base: self.row_at_base,
            head_at_checkpoint: self.head_at_checkpoint.clone().map(ManifestRef),
        })
    }
}

/// A partition whose run of shipping is behind, as the two rows keep it.
#[derive(FromRow)]
struct UnshippedRow {
    tenant: String,
    partition: i64,
    incarnation: i64,
    base: i64,
    shipped: Option<i64>,
    log_position: i64,
}

impl UnshippedRow {
    fn unshipped(self) -> Result<Unshipped> {
        let stored = || {
            invariant(format!(
                "{}/{} is not a partition key",
                self.tenant, self.partition
            ))
        };
        let key = PartitionKey {
            tenant: TenantId::new(self.tenant.as_str()).map_err(|_| stored())?,
            partition: u32::try_from(self.partition)
                .map(Partition)
                .map_err(|_| stored())?,
        };
        Ok(Unshipped {
            key,
            incarnation: Incarnation::try_from(self.incarnation)
                .map_err(|error| invariant(format!("a stored incarnation: {error}")))?,
            base: stored_position(self.base)?,
            shipped: self.shipped.map(stored_position).transpose()?,
            committed: stored_position(self.log_position)?,
        })
    }
}

/// A restore as recorded.
#[derive(FromRow)]
struct Recorded {
    request: Uuid,
    asked: Vec<u8>,
    #[sqlx(try_from = "i64")]
    incarnation: Incarnation,
    #[sqlx(try_from = "i64")]
    position: LogPosition,
    #[sqlx(try_from = "i64")]
    from_position: LogPosition,
    from_at: DateTime<Utc>,
}

impl TryFrom<Recorded> for Restored {
    type Error = CoordinatorError;
    fn try_from(recorded: Recorded) -> Result<Self> {
        let asked = recorded.asked.try_into().map_err(|asked: Vec<u8>| {
            invariant(format!(
                "a restore's digest has {} bytes, not 32",
                asked.len()
            ))
        })?;
        Ok(Restored {
            restore: Restore {
                request: RequestId(recorded.request),
                asked,
                from: recorded.from_position,
                from_at: recorded.from_at,
            },
            incarnation: recorded.incarnation,
            position: recorded.position,
        })
    }
}

impl TryFrom<i64> for Generation {
    type Error = std::num::TryFromIntError;
    fn try_from(value: i64) -> std::result::Result<Self, Self::Error> {
        u64::try_from(value).map(Generation)
    }
}

impl TryFrom<i64> for Incarnation {
    type Error = std::num::TryFromIntError;
    fn try_from(value: i64) -> std::result::Result<Self, Self::Error> {
        u64::try_from(value).map(Incarnation)
    }
}

impl TryFrom<i64> for LogPosition {
    type Error = std::num::TryFromIntError;
    fn try_from(value: i64) -> std::result::Result<Self, Self::Error> {
        u64::try_from(value).map(LogPosition)
    }
}

/// An error of sqlx's, as it may be said. sqlx (0.9) puts a user name and
/// password through SASLprep for SCRAM, and fails where Postgres and libpq
/// take the bytes as they are; its error names the character it stopped at.
impl From<sqlx::Error> for CoordinatorError {
    fn from(error: sqlx::Error) -> Self {
        match &error {
            sqlx::Error::Configuration(why)
                if why.to_string().starts_with("Failed to saslprep") =>
            {
                CoordinatorError::InvalidArgument(
                    "the database password or user name (in VELLEV_DATABASE_URL, or else from \
                     PGPASSWORD, PGUSER or ~/.pgpass) holds a character SASLprep does not allow, \
                     such as an emoji or a control character, which the database driver refuses \
                     under SCRAM: change it to printable ASCII"
                        .into(),
                )
            }
            _ => CoordinatorError::backend(error),
        }
    }
}

#[async_trait]
impl Coordinator for PostgresCoordinator {
    async fn mark(&self) -> Result<Option<(u64, Era)>> {
        marked(
            sqlx::query_as("SELECT mark, era FROM vellev.cluster")
                .fetch_optional(&self.pool)
                .await,
        )
    }

    async fn raise_mark(&self, at_least: u64) -> Result<Option<(u64, Era)>> {
        // No mark reaches past what the column holds.
        let Ok(at_least) = i64::try_from(at_least) else {
            return Ok(None);
        };
        marked(
            sqlx::query_as(
                "UPDATE vellev.cluster SET mark = mark + 1 WHERE mark >= $1 RETURNING mark, era",
            )
            .bind(at_least)
            .fetch_optional(&self.pool)
            .await,
        )
    }

    async fn cluster(&self) -> Result<ClusterId> {
        let id: Uuid = sqlx::query_scalar("SELECT id FROM vellev.cluster")
            .fetch_one(&self.pool)
            .await?;
        Ok(ClusterId(id))
    }

    async fn register(&self, key: &PartitionKey) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        lock_tenant(&mut transaction, &key.tenant).await?;
        let purging: Option<f64> = sqlx::query_scalar(
            "SELECT EXTRACT(EPOCH FROM now() - requested_at)::float8
             FROM vellev.purges WHERE tenant = $1 AND purged_at IS NULL",
        )
        .bind(key.tenant.as_str())
        .fetch_optional(&mut *transaction)
        .await?;
        if let Some(asked) = purging {
            return Err(CoordinatorError::Purging {
                tenant: key.tenant.clone(),
                asked: Duration::try_from_secs_f64(asked).unwrap_or_default(),
            });
        }
        sqlx::query(
            "INSERT INTO vellev.partitions (tenant, partition, generation)
             VALUES ($1, $2, nextval('vellev.generations'))
             ON CONFLICT DO NOTHING",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn remove(&self, key: &PartitionKey) -> Result<bool> {
        let mut transaction = self.pool.begin().await?;
        lock_tenant(&mut transaction, &key.tenant).await?;
        // Its tenant's purge, once this is the last of its partitions, is
        // noted by a trigger on the row's going.
        let done =
            sqlx::query("DELETE FROM vellev.partitions WHERE tenant = $1 AND partition = $2")
                .bind(key.tenant.as_str())
                .bind(i64::from(key.partition.0))
                .execute(&mut *transaction)
                .await?;
        sqlx::query(
            "DELETE FROM vellev.tenant_keys WHERE tenant = $1
               AND NOT EXISTS (SELECT 1 FROM vellev.partitions WHERE tenant = $1)",
        )
        .bind(key.tenant.as_str())
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(done.rows_affected() > 0)
    }

    async fn identity(&self, tenant: &TenantId) -> Result<Option<Identity>> {
        let found: Option<(Uuid, bool)> = sqlx::query_as(
            "SELECT (array_agg(lineage ORDER BY partition))[1],
                    bool_or(manifest IS NOT NULL OR log_position <> 0)
             FROM vellev.partitions WHERE tenant = $1
             HAVING count(*) > 0",
        )
        .bind(tenant.as_str())
        .fetch_optional(&self.pool)
        .await?;
        Ok(found.map(|(lineage, committed)| Identity {
            lineage: Lineage(lineage),
            committed,
        }))
    }

    async fn adopt_on_commit(&self, lease: &Lease, adoption: &Adoption) -> Result<bool> {
        let adopting = Adopting {
            generation: lease.generation,
            adoption: adoption.clone(),
        };
        let adopting = serde_json::to_string(&adopting).map_err(|e| invariant(e.to_string()))?;
        let mut transaction = self.pool.begin().await?;
        lock_tenant(&mut transaction, &lease.key.tenant).await?;
        // The tenant's rows are held while they are looked at: a commit to
        // any of them either came first, and is seen, or waits, and then
        // finds what is noted here on the row it waited for.
        let rows: Vec<(i64, i64, bool, Option<String>)> = sqlx::query_as(
            "SELECT partition, generation, manifest IS NOT NULL OR log_position <> 0,
                    lease_holder
             FROM vellev.partitions WHERE tenant = $1 ORDER BY partition FOR UPDATE",
        )
        .bind(lease.key.tenant.as_str())
        .fetch_all(&mut *transaction)
        .await?;
        let held = (
            i64::from(lease.key.partition.0),
            bigint(lease.generation.0)?,
        );
        let its = rows.iter().any(|(partition, at, _, holder)| {
            (*partition, *at) == held && holder.as_deref() == Some(lease.holder.as_str())
        });
        let committed = rows.iter().any(|(_, _, committed, _)| *committed);
        if !its || committed || keyed(&mut transaction, &lease.key.tenant).await? {
            return Ok(false);
        }
        sqlx::query(
            "UPDATE vellev.partitions SET adopting = $3 WHERE tenant = $1 AND partition = $2",
        )
        .bind(lease.key.tenant.as_str())
        .bind(held.0)
        .bind(adopting)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(true)
    }

    async fn adopt_no_more(&self, lease: &Lease) -> Result<()> {
        sqlx::query(
            "UPDATE vellev.partitions SET adopting = NULL
             WHERE tenant = $1 AND partition = $2
               AND (adopting::jsonb ->> 'generation')::bigint = $3
               AND generation = $3 AND lease_holder = $4",
        )
        .bind(lease.key.tenant.as_str())
        .bind(i64::from(lease.key.partition.0))
        .bind(bigint(lease.generation.0)?)
        .bind(lease.holder.as_str())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn acquire(
        &self,
        key: &PartitionKey,
        holder: &NodeId,
        ttl: Duration,
    ) -> Result<Acquired> {
        let ttl = checked_ttl(ttl)?;
        for _ in 0..ACQUIRE_ATTEMPTS {
            let requested_at = Instant::now();
            let taken = snapshot(
                "UPDATE vellev.partitions
                 SET generation = nextval('vellev.generations'),
                     lease_holder = $3,
                     lease_expires_at = now() + make_interval(secs => $4)
                 WHERE tenant = $1 AND partition = $2
                   AND (lease_expires_at IS NULL OR lease_expires_at <= now() OR lease_holder = $3)
                 RETURNING generation, incarnation, lease_holder, lease_expires_at, log_position, manifest, restores,
                    (SELECT era FROM vellev.cluster) AS era",
                key,
            )
            .bind(holder.as_str())
            .bind(ttl.as_secs_f64())
            .fetch_optional(&self.pool)
            .await?;
            if let Some(row) = taken {
                let (_, expires_at) = row.lease().ok_or_else(|| {
                    invariant(format!("lease on {key} was taken without an expiry"))
                })?;
                return Ok(Acquired::Lease {
                    lease: Lease {
                        key: key.clone(),
                        holder: holder.clone(),
                        generation: row.generation,
                        ttl,
                        expires_at,
                        requested_at,
                    },
                    committed: row.committed(),
                });
            }
            let row = self
                .row(key)
                .await?
                .ok_or_else(|| CoordinatorError::UnknownPartition(key.clone()))?;
            if let Some((holder, expires_at)) = row.lease() {
                return Ok(Acquired::Held { holder, expires_at });
            }
        }
        Err(invariant(format!(
            "lease on {key} kept changing across {ACQUIRE_ATTEMPTS} attempts"
        )))
    }

    async fn holder(&self, key: &PartitionKey) -> Result<Option<NodeId>> {
        let holder: Option<String> = sqlx::query_scalar(
            "SELECT lease_holder FROM vellev.partitions
             WHERE tenant = $1 AND partition = $2 AND lease_expires_at > now()",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .fetch_optional(&self.pool)
        .await?
        .flatten();
        Ok(holder.map(NodeId::from))
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<Lease> {
        let ttl = checked_ttl(ttl)?;
        let requested_at = Instant::now();
        let expires_at: Option<DateTime<Utc>> = sqlx::query_scalar(
            "UPDATE vellev.partitions
             SET lease_expires_at = now() + make_interval(secs => $4)
             WHERE tenant = $1 AND partition = $2 AND generation = $3 AND lease_holder = $5
             RETURNING lease_expires_at",
        )
        .bind(lease.key.tenant.as_str())
        .bind(i64::from(lease.key.partition.0))
        .bind(bigint(lease.generation.0)?)
        .bind(ttl.as_secs_f64())
        .bind(lease.holder.as_str())
        .fetch_optional(&self.pool)
        .await?;
        match expires_at {
            Some(expires_at) => Ok(Lease {
                ttl,
                expires_at,
                requested_at,
                ..lease.clone()
            }),
            None => {
                self.refusal(lease).await?;
                Err(invariant(format!(
                    "renewing {} changed no row at a current generation",
                    lease.key
                )))
            }
        }
    }

    async fn release(&self, lease: &Lease) -> Result<()> {
        sqlx::query(
            "UPDATE vellev.partitions
             SET generation = nextval('vellev.generations'),
                 lease_holder = NULL,
                 lease_expires_at = NULL
             WHERE tenant = $1 AND partition = $2 AND generation = $3 AND lease_holder = $4",
        )
        .bind(lease.key.tenant.as_str())
        .bind(i64::from(lease.key.partition.0))
        .bind(bigint(lease.generation.0)?)
        .bind(lease.holder.as_str())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn commit(&self, lease: &Lease, commit: Commit) -> Result<Committed> {
        if commit.adopting.is_some() && commit.restore.is_none() {
            return Err(CoordinatorError::Unrestored(lease.key.tenant.clone()));
        }
        // A commit that says it adopts goes straight to the row, held, to
        // be made with what is noted there or refused.
        let done = match commit.adopting {
            None => {
                committing(COMMIT, lease, &commit)?
                    .fetch_optional(&self.pool)
                    .await?
            }
            Some(_) => None,
        };
        let done = match done {
            Some(row) => Some(row),
            None => self.committed_adopting(lease, &commit).await?,
        };
        match done {
            Some(row) => Ok(row.committed()),
            None => {
                let row = self.refusal(lease).await?;
                Err(CoordinatorError::Regressed {
                    key: lease.key.clone(),
                    committed: row.log_position,
                    attempted: commit.log_position,
                })
            }
        }
    }

    async fn committed(&self, key: &PartitionKey) -> Result<Option<Committed>> {
        Ok(self.row(key).await?.as_ref().map(Snapshot::committed))
    }

    /// One statement on the one row: the holder is the row's, as `holder`
    /// takes it, only while the lease has not run out by the database's own
    /// clock, and is none after.
    async fn committed_held(
        &self,
        key: &PartitionKey,
    ) -> Result<Option<(Committed, Option<NodeId>)>> {
        let row = snapshot(
            "SELECT generation, incarnation,
                    CASE WHEN lease_expires_at > now() THEN lease_holder END AS lease_holder,
                    lease_expires_at, log_position, manifest, restores,
                    (SELECT era FROM vellev.cluster) AS era
             FROM vellev.partitions WHERE tenant = $1 AND partition = $2",
            key,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|row| {
            let holder = row.lease_holder.clone().map(NodeId::from);
            (row.committed(), holder)
        }))
    }

    async fn cleaned(&self, key: &PartitionKey) -> Result<Option<Cleaned>> {
        self.cleaned_row(key)
            .await?
            .ok_or_else(|| CoordinatorError::UnknownPartition(key.clone()))?
            .cleaned()
    }

    async fn clean_below(
        &self,
        lease: &Lease,
        base: &ManifestRef,
        position: LogPosition,
    ) -> Result<Cleaned> {
        let raised: Option<CleanedRow> = sqlx::query_as(
            "UPDATE vellev.partitions
             SET cleaned_below = $4, cleaned_position = $5
             WHERE tenant = $1 AND partition = $2 AND generation = $3 AND lease_holder = $6
               AND (cleaned_position IS NULL OR cleaned_position < $5)
               AND (ship_cap IS NULL OR $5 <= ship_cap)
             RETURNING generation, lease_holder, cleaned_below, cleaned_position, ship_cap",
        )
        .bind(lease.key.tenant.as_str())
        .bind(i64::from(lease.key.partition.0))
        .bind(bigint(lease.generation.0)?)
        .bind(base.0.as_str())
        .bind(bigint(position.0)?)
        .bind(lease.holder.as_str())
        .fetch_optional(&self.pool)
        .await?;
        let row = match raised {
            Some(row) => row,
            // Fenced, the record as high already, or held to the cap (H):
            // which, the row says.
            None => match self.cleaned_row(&lease.key).await? {
                None => return Err(CoordinatorError::UnknownPartition(lease.key.clone())),
                Some(row) if !held_by(lease, row.generation, row.lease_holder.as_deref()) => {
                    return Err(lease.fenced_by(row.generation))
                }
                Some(row) if row.cleaned_position >= Some(bigint(position.0)?) => row,
                Some(CleanedRow {
                    ship_cap: Some(cap),
                    ..
                }) if cap < bigint(position.0)? => {
                    return Err(CoordinatorError::CleanAboveCap {
                        key: lease.key.clone(),
                        asked: position,
                        cap: stored_position(cap)?,
                    })
                }
                Some(_) => {
                    return Err(CoordinatorError::ShippingContended {
                        key: lease.key.clone(),
                    })
                }
            },
        };
        row.cleaned()?
            .ok_or_else(|| invariant("a cleaned record neither raised nor there".into()))
    }

    async fn shipping(&self, key: &PartitionKey) -> Result<Shipping> {
        self.ship_facts(key, LogPosition(0), LogPosition(0))
            .await?
            .shipping()
    }

    async fn hold_for_shipping(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        cap: LogPosition,
    ) -> Result<Shipping> {
        for _ in 0..SHIP_TRIES {
            let mut tx = self.pool.begin().await?;
            // Lock in one statement and act in the next, whose snapshot is
            // taken once the lock is held: the lowest row is read after any
            // delete made under the lock.
            sqlx::query(SHIP_LOCK)
                .bind(key.tenant.as_str())
                .bind(i64::from(key.partition.0))
                .execute(&mut *tx)
                .await?;
            let taken = sqlx::query(
                "UPDATE vellev.partitions p
                 SET ship_hold_from = COALESCE(
                         (SELECT min(c.position) FROM vellev.commits c
                          WHERE c.tenant = p.tenant AND c.partition = p.partition
                            AND c.incarnation = p.incarnation),
                         p.log_position + 1),
                     ship_cap = $4
                 WHERE p.tenant = $1 AND p.partition = $2 AND p.incarnation = $3
                   AND p.ship_hold_from IS NULL
                   AND (p.cleaned_position IS NULL OR p.cleaned_position <= $4)
                   AND $4 <= p.log_position",
            )
            .bind(key.tenant.as_str())
            .bind(i64::from(key.partition.0))
            .bind(bigint(incarnation.0)?)
            .bind(bigint(cap.0)?)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            tx.commit().await?;
            let row = self.ship_facts(key, LogPosition(0), LogPosition(0)).await?;
            if taken == 1 {
                return row.shipping();
            }
            if let Ship::Stand = hold_decision(key, incarnation, cap, &row.facts()?)? {
                return row.shipping();
            }
        }
        // Each try's conditions moved under it: nothing was written, and
        // asking again may well succeed.
        Err(CoordinatorError::ShippingContended { key: key.clone() })
    }

    async fn record_base(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: &ShipBase,
    ) -> Result<Shipping> {
        checked_ship_base(base)?;
        for _ in 0..SHIP_TRIES {
            let mut tx = self.pool.begin().await?;
            // The shipping lock first, in a statement of its own, as the
            // hold and forget_history take it: a base raised over a run
            // that has shipped lowers the floor forget_history keeps from,
            // so it must be ordered against a delete under way, and see
            // in its own statement, taken after the lock, what that delete
            // left. Then the partition's row, then the run's own: every
            // transaction that writes both takes them in that order.
            sqlx::query(SHIP_LOCK)
                .bind(key.tenant.as_str())
                .bind(i64::from(key.partition.0))
                .execute(&mut *tx)
                .await?;
            let based = sqlx::query(
                "UPDATE vellev.partitions p
                 SET ship_base = $4, ship_base_checkpoint = $5,
                     ship_base_checkpoint_position = $6, ship_cap = $6
                 WHERE p.tenant = $1 AND p.partition = $2 AND p.incarnation = $3
                   AND (p.ship_base IS NULL OR p.ship_base < $4)
                   AND p.ship_hold_from <= $4 AND p.ship_cap <= $6
                   AND (p.cleaned_position IS NULL OR p.cleaned_position <= $6)
                   AND EXISTS (SELECT 1 FROM vellev.commits c
                               WHERE c.tenant = p.tenant AND c.partition = p.partition
                                 AND c.incarnation = p.incarnation AND c.position = $4)
                   AND EXISTS (SELECT 1 FROM vellev.commits c
                               WHERE c.tenant = p.tenant AND c.partition = p.partition
                                 AND c.incarnation = p.incarnation AND c.position = $6
                                 AND c.head = $5)",
            )
            .bind(key.tenant.as_str())
            .bind(i64::from(key.partition.0))
            .bind(bigint(incarnation.0)?)
            .bind(bigint(base.position.0)?)
            .bind(base.checkpoint.0.as_str())
            .bind(bigint(base.checkpoint_at.0)?)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if based == 1 {
                sqlx::query(
                    "INSERT INTO vellev.shipping (tenant, partition, incarnation, base)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (tenant, partition) DO UPDATE
                     SET incarnation = EXCLUDED.incarnation, base = EXCLUDED.base,
                         shipped = NULL, stalled = NULL",
                )
                .bind(key.tenant.as_str())
                .bind(i64::from(key.partition.0))
                .bind(bigint(incarnation.0)?)
                .bind(bigint(base.position.0)?)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                return self.shipping(key).await;
            }
            drop(tx);
            let row = self
                .ship_facts(key, base.position, base.checkpoint_at)
                .await?;
            if let Ship::Stand = base_decision(key, incarnation, base, &row.facts()?)? {
                return row.shipping();
            }
        }
        // Each try's conditions moved under it: nothing was written, and
        // asking again may well succeed.
        Err(CoordinatorError::ShippingContended { key: key.clone() })
    }

    async fn raise_ship_cap(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        cap: LogPosition,
    ) -> Result<Shipping> {
        // On the partition's row, which the hold and the base write, so
        // that a raise waits for either and is then fenced on what it
        // wrote; never past what the run has shipped, read in the same
        // statement.
        let raised = sqlx::query(
            "UPDATE vellev.partitions p SET ship_cap = $5
             WHERE p.tenant = $1 AND p.partition = $2 AND p.incarnation = $3
               AND p.ship_base = $4 AND p.ship_cap < $5
               AND $5 <= (SELECT s.shipped FROM vellev.shipping s
                          WHERE s.tenant = p.tenant AND s.partition = p.partition
                            AND s.incarnation = $3 AND s.base = $4)",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(bigint(incarnation.0)?)
        .bind(bigint(base.0)?)
        .bind(bigint(cap.0)?)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if raised == 1 {
            return self.shipping(key).await;
        }
        let shipping = self.shipper_refusal(key, incarnation, base).await?;
        match (shipping.cap, shipping.shipped) {
            (Some(stands), _) if stands >= cap => Ok(shipping),
            (_, shipped) if shipped.is_none_or(|shipped| cap > shipped) => {
                Err(past_shipped(key, cap, shipped))
            }
            _ => Err(CoordinatorError::ShippingContended { key: key.clone() }),
        }
    }

    async fn note_shipped(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        position: LogPosition,
    ) -> Result<Shipping> {
        checked_note(base, position)?;
        let noted = sqlx::query(
            "UPDATE vellev.shipping SET shipped = $5
             WHERE tenant = $1 AND partition = $2 AND incarnation = $3 AND base = $4
               AND (shipped IS NULL OR shipped < $5)",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(bigint(incarnation.0)?)
        .bind(bigint(base.0)?)
        .bind(bigint(position.0)?)
        .execute(&self.pool)
        .await?
        .rows_affected();
        match noted {
            1 => self.shipping(key).await,
            _ => self.shipper_refusal(key, incarnation, base).await,
        }
    }

    async fn note_shipped_commit(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        position: LogPosition,
        head: &str,
    ) -> Result<Shipping> {
        checked_note(base, position)?;
        // One statement: the note is taken only if this database has the
        // commit, which is asked in it and not before it.
        let noted = sqlx::query(
            "UPDATE vellev.shipping s SET shipped = $5
             WHERE s.tenant = $1 AND s.partition = $2 AND s.incarnation = $3 AND s.base = $4
               AND (s.shipped IS NULL OR s.shipped < $5)
               AND EXISTS (
                   SELECT 1 FROM vellev.commits c
                   WHERE c.tenant = s.tenant AND c.partition = s.partition
                     AND c.incarnation = s.incarnation AND c.position = $5 AND c.head = $6)",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(bigint(incarnation.0)?)
        .bind(bigint(base.0)?)
        .bind(bigint(position.0)?)
        .bind(head)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if noted == 1 {
            return self.shipping(key).await;
        }
        // Refused for the incarnation or the base, or nothing to raise, or
        // a commit this database does not have: which, the run says.
        let shipping = self.shipper_refusal(key, incarnation, base).await?;
        match shipping.shipped {
            Some(shipped) if shipped >= position => Ok(shipping),
            _ => Err(not_of_history(key, position, head)),
        }
    }

    async fn stall_shipping_commit(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        seen: Option<LogPosition>,
        through: Option<(LogPosition, &str)>,
        reason: &str,
    ) -> Result<Shipping> {
        if let Some((through, _)) = through {
            checked_note(base, through)?;
        }
        let (at, head) = match through {
            Some((at, head)) => (Some(bigint(at.0)?), Some(head)),
            None => (None, None),
        };
        // As `stall_shipping`, and a position above what the run has
        // shipped only if this database has its commit: all in one statement,
        // so that a refusal writes nothing.
        let stalled = sqlx::query(
            "UPDATE vellev.shipping s SET stalled = $5, shipped = GREATEST(s.shipped, $7)
             WHERE s.tenant = $1 AND s.partition = $2 AND s.incarnation = $3 AND s.base = $4
               AND s.stalled IS NULL AND s.shipped IS NOT DISTINCT FROM $6
               AND ($7::bigint IS NULL OR s.shipped >= $7 OR EXISTS (
                   SELECT 1 FROM vellev.commits c
                   WHERE c.tenant = s.tenant AND c.partition = s.partition
                     AND c.incarnation = s.incarnation AND c.position = $7 AND c.head = $8))",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(bigint(incarnation.0)?)
        .bind(bigint(base.0)?)
        .bind(reason)
        .bind(seen.map(|seen| bigint(seen.0)).transpose()?)
        .bind(at)
        .bind(head)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if stalled == 1 {
            return self.shipping(key).await;
        }
        let shipping = self.shipper_refusal(key, incarnation, base).await?;
        match shipping {
            // Stalled already: the first reason stands.
            Shipping {
                stalled: Some(_), ..
            } => Ok(shipping),
            Shipping { shipped, .. } if shipped != seen => Err(CoordinatorError::ShippedSince {
                key: key.clone(),
                seen,
                shipped,
            }),
            // The run is as the stall was decided on, and the position
            // above it has no such commit here: nothing was written.
            Shipping { shipped, .. } => match through {
                Some((position, head)) if shipped < Some(position) => {
                    let held: bool = sqlx::query_scalar(
                        "SELECT EXISTS (SELECT 1 FROM vellev.commits
                         WHERE tenant = $1 AND partition = $2 AND incarnation = $3
                           AND position = $4 AND head = $5)",
                    )
                    .bind(key.tenant.as_str())
                    .bind(i64::from(key.partition.0))
                    .bind(bigint(incarnation.0)?)
                    .bind(bigint(position.0)?)
                    .bind(head)
                    .fetch_one(&self.pool)
                    .await?;
                    match held {
                        false => Err(not_of_history(key, position, head)),
                        // Neither, read after the statement: it moved under
                        // it, and back; asking again may well succeed.
                        true => Err(CoordinatorError::ShippingContended { key: key.clone() }),
                    }
                }
                _ => Err(CoordinatorError::ShippingContended { key: key.clone() }),
            },
        }
    }

    async fn stall_shipping(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        seen: Option<LogPosition>,
        through: Option<LogPosition>,
        reason: &str,
    ) -> Result<Shipping> {
        if let Some(through) = through {
            checked_note(base, through)?;
        }
        // One statement, conditioned on what the run has shipped being
        // what the stall was decided on: one read first and written after
        // could stop a run that shipped on in between.
        let stalled = sqlx::query(
            "UPDATE vellev.shipping SET stalled = $5, shipped = GREATEST(shipped, $7)
             WHERE tenant = $1 AND partition = $2 AND incarnation = $3 AND base = $4
               AND stalled IS NULL AND shipped IS NOT DISTINCT FROM $6",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(bigint(incarnation.0)?)
        .bind(bigint(base.0)?)
        .bind(reason)
        .bind(seen.map(|seen| bigint(seen.0)).transpose()?)
        .bind(through.map(|through| bigint(through.0)).transpose()?)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if stalled == 1 {
            return self.shipping(key).await;
        }
        let shipping = self.shipper_refusal(key, incarnation, base).await?;
        match shipping {
            // Stalled already: the first reason stands.
            Shipping {
                stalled: Some(_), ..
            } => Ok(shipping),
            Shipping { shipped, .. } if shipped != seen => Err(CoordinatorError::ShippedSince {
                key: key.clone(),
                seen,
                shipped,
            }),
            // Neither, read after the statement: it moved under it, and
            // back; asking again may well succeed.
            _ => Err(CoordinatorError::ShippingContended { key: key.clone() }),
        }
    }

    async fn commits_after(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        after: LogPosition,
        limit: usize,
    ) -> Result<Vec<RestorePoint>> {
        // Of the partition's current incarnation only, in one statement
        // with its row, so that none of one removed is read.
        let found: Vec<Noted> = sqlx::query_as(
            "SELECT c.position, c.head, c.committed_at
             FROM vellev.commits c
             JOIN vellev.partitions p ON p.tenant = c.tenant AND p.partition = c.partition
                                     AND p.incarnation = c.incarnation
             WHERE c.tenant = $1 AND c.partition = $2 AND c.incarnation = $3
               AND c.position > $4
             ORDER BY c.position
             LIMIT $5",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(bigint(incarnation.0)?)
        .bind(bigint(after.0)?)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        if found.is_empty() {
            // None, or none of this incarnation: which, the row says.
            let row = self.ship_facts(key, LogPosition(0), LogPosition(0)).await?;
            same_incarnation(key, incarnation, row.current()?)?;
        }
        found.into_iter().map(Noted::point).collect()
    }

    async fn commits_to_ship(
        &self,
        key: &PartitionKey,
        incarnation: Incarnation,
        base: LogPosition,
        seen: Option<LogPosition>,
        limit: usize,
    ) -> Result<Vec<RestorePoint>> {
        let after = seen.unwrap_or(LogPosition(base.0.saturating_sub(1)));
        // The run and its rows in one statement, one snapshot: a delete by
        // `forget_history`, whose floor is the run's in its own statement,
        // is either seen with the run it was made under or not at all. The
        // rows are read only if the run is as the shipper read it; the
        // partition's row, and the run's, say why if not.
        let found: Vec<ToShip> = sqlx::query_as(
            "SELECT p.incarnation,
                    s.incarnation AS run_incarnation, s.base AS run_base, s.shipped,
                    c.position, c.head, c.committed_at
             FROM vellev.partitions p
             LEFT JOIN vellev.shipping s ON s.tenant = p.tenant AND s.partition = p.partition
             LEFT JOIN LATERAL (
                 SELECT c.position, c.head, c.committed_at
                 FROM vellev.commits c
                 WHERE c.tenant = p.tenant AND c.partition = p.partition
                   AND c.incarnation = p.incarnation AND p.incarnation = $3
                   AND s.incarnation = $3 AND s.base = $4
                   AND s.shipped IS NOT DISTINCT FROM $5
                   AND c.position > $6
                 ORDER BY c.position
                 LIMIT $7
             ) c ON true
             WHERE p.tenant = $1 AND p.partition = $2
             ORDER BY c.position",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(bigint(incarnation.0)?)
        .bind(bigint(base.0)?)
        .bind(seen.map(|seen| bigint(seen.0)).transpose()?)
        .bind(bigint(after.0)?)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        let Some(run) = found.first() else {
            return Err(CoordinatorError::UnknownPartition(key.clone()));
        };
        let current = Incarnation::try_from(run.incarnation)
            .map_err(|error| invariant(format!("a stored incarnation: {error}")))?;
        same_incarnation(key, incarnation, current)?;
        let of_this = run.run_incarnation == Some(run.incarnation);
        let recorded = (run.run_base)
            .filter(|_| of_this)
            .map(stored_position)
            .transpose()?;
        if recorded != Some(base) {
            return Err(CoordinatorError::OtherBase {
                key: key.clone(),
                asked: base,
                recorded,
            });
        }
        let shipped = run.shipped.map(stored_position).transpose()?;
        if shipped != seen {
            return Err(CoordinatorError::ShippedSince {
                key: key.clone(),
                seen,
                shipped,
            });
        }
        found
            .into_iter()
            .filter_map(ToShip::point)
            .map(Noted::point)
            .collect()
    }

    async fn unshipped(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<Unshipped>> {
        let rows: Vec<UnshippedRow> = sqlx::query_as(
            "SELECT p.tenant, p.partition, s.incarnation, s.base, s.shipped, p.log_position
             FROM vellev.partitions p
             JOIN vellev.shipping s ON s.tenant = p.tenant AND s.partition = p.partition
                                   AND s.incarnation = p.incarnation
             WHERE s.stalled IS NULL
               AND p.log_position > COALESCE(s.shipped, s.base - 1)
               AND ($1::text IS NULL OR (p.tenant, p.partition) > ($1, $2))
             ORDER BY p.tenant, p.partition
             LIMIT $3",
        )
        .bind(after.map(|after| after.tenant.as_str()))
        .bind(after.map_or(0, |after| i64::from(after.partition.0)))
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(UnshippedRow::unshipped).collect()
    }

    async fn partitions(
        &self,
        after: Option<&PartitionKey>,
        limit: usize,
    ) -> Result<Vec<PartitionKey>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows: Vec<(String, i64)> = match after {
            None => {
                sqlx::query_as(
                    "SELECT tenant, partition FROM vellev.partitions
                     ORDER BY tenant, partition LIMIT $1",
                )
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
            Some(after) => {
                sqlx::query_as(
                    "SELECT tenant, partition FROM vellev.partitions
                     WHERE (tenant, partition) > ($1, $2)
                     ORDER BY tenant, partition LIMIT $3",
                )
                .bind(after.tenant.as_str())
                .bind(i64::from(after.partition.0))
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
        };
        rows.into_iter()
            .map(|(tenant, partition)| {
                let stored = || invariant(format!("{tenant}/{partition} is not a partition key"));
                Ok(PartitionKey {
                    tenant: TenantId::new(tenant.as_str()).map_err(|_| stored())?,
                    partition: u32::try_from(partition)
                        .map(Partition)
                        .map_err(|_| stored())?,
                })
            })
            .collect()
    }

    async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").fetch_one(&self.pool).await?;
        Ok(())
    }

    async fn announce(&self, node: &NodeId, versions: Versions) -> Result<u16> {
        // Committed on its own, before the format is read: a raise either
        // committed before this insert could be made, and is read below,
        // or took its lock after, and counts this node.
        sqlx::query(
            "INSERT INTO vellev.nodes (node, format, protocol, seen_at)
             VALUES ($1, $2, $3, now())
             ON CONFLICT (node) DO UPDATE
             SET format = EXCLUDED.format, protocol = EXCLUDED.protocol, seen_at = now()",
        )
        .bind(node.as_str())
        .bind(i32::from(versions.format))
        .bind(i32::from(versions.protocol))
        .execute(&self.pool)
        .await?;
        sqlx::query("DELETE FROM vellev.nodes WHERE seen_at < now() - interval '1 day'")
            .execute(&self.pool)
            .await?;
        self.format().await
    }

    async fn depart(&self, node: &NodeId) -> Result<()> {
        sqlx::query("DELETE FROM vellev.nodes WHERE node = $1")
            .bind(node.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn oldest(&self) -> Result<Option<Versions>> {
        let row: (Option<i32>, Option<i32>) =
            sqlx::query_as("SELECT min(format), min(protocol) FROM vellev.nodes")
                .fetch_one(&self.pool)
                .await?;
        match row {
            (Some(format), Some(protocol)) => Ok(Some(Versions {
                format: version(format)?,
                protocol: version(protocol)?,
            })),
            _ => Ok(None),
        }
    }

    async fn older_node(&self, protocol: u16, seen_within: Duration) -> Result<Option<OlderNode>> {
        let row: Option<(String, i32, DateTime<Utc>)> = sqlx::query_as(
            "SELECT node, protocol, seen_at FROM vellev.nodes
             WHERE protocol < $1 AND seen_at >= now() - make_interval(secs => $2)
             ORDER BY seen_at DESC, node LIMIT 1",
        )
        .bind(i32::from(protocol))
        .bind(seen_within.as_secs_f64())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|(node, protocol, seen_at)| {
            Ok(OlderNode {
                node: NodeId::from(node),
                protocol: version(protocol)?,
                seen_at,
            })
        })
        .transpose()
    }

    async fn format(&self) -> Result<u16> {
        let format: i32 = sqlx::query_scalar("SELECT format FROM vellev.cluster")
            .fetch_one(&self.pool)
            .await?;
        version(format)
    }

    async fn raise_format(&self, format: u16) -> Result<u16> {
        // Every node asks this every few seconds, and the format is seldom
        // to be raised: the table of nodes is locked only when it is, and
        // as far as the nodes that have announced can tell, it may be. A
        // node registered that reads less, though it may have gone quiet,
        // keeps the format where it is until it is forgotten a day after it
        // was last seen, so that its silence never lets the format rise
        // past it; meanwhile no lock is taken.
        let current = self.format().await?;
        let lagging: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM vellev.nodes WHERE format < $1)")
                .bind(i32::from(format))
                .fetch_one(&self.pool)
                .await?;
        if current >= format || lagging {
            return Ok(current);
        }
        // SHARE conflicts with the lock an announce's insert or update
        // takes, and with no lock a reader takes. So the nodes are looked
        // at once every announce under way has committed, and an announce
        // that comes meanwhile waits for the raise to commit, then reads
        // the format raised. One row locked FOR SHARE by every announce
        // would order them the same way, at the cost of a row lock written
        // by every node every few seconds. The lock is waited for only so
        // long: announces that hold it up longer leave the format as it is,
        // to be raised when the node asks again.
        let raised = async {
            let mut transaction = self.pool.begin().await?;
            sqlx::query("SELECT set_config('lock_timeout', $1, true)")
                .bind(RAISE_LOCK_TIMEOUT)
                .execute(&mut *transaction)
                .await?;
            sqlx::query("LOCK TABLE vellev.nodes IN SHARE MODE")
                .execute(&mut *transaction)
                .await?;
            // Another raise may hold the format's row meanwhile, and is
            // waited for as long as the lock above.
            sqlx::query(
                "UPDATE vellev.cluster SET format = $1
                 WHERE format < $1
                   AND NOT EXISTS (SELECT 1 FROM vellev.nodes WHERE format < $1)",
            )
            .bind(i32::from(format))
            .execute(&mut *transaction)
            .await?;
            let after: i32 = sqlx::query_scalar("SELECT format FROM vellev.cluster")
                .fetch_one(&mut *transaction)
                .await?;
            transaction.commit().await?;
            Ok::<_, sqlx::Error>(after)
        };
        match raised.await {
            Ok(after) => version(after),
            Err(sqlx::Error::Database(error))
                if error.code().as_deref() == Some(LOCK_NOT_AVAILABLE) =>
            {
                tracing::info!(
                    format,
                    "the format was held up; it is raised when next asked"
                );
                Ok(current)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn issue_key(
        &self,
        tenant: &TenantId,
        id: Uuid,
        hash: &KeyHash,
    ) -> Result<Option<TenantKey>> {
        // The tenant's rows are held while the key is kept, so a removal
        // either comes first, and no key is kept, or waits and takes it.
        let mut transaction = self.pool.begin().await?;
        let registered: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM vellev.partitions WHERE tenant = $1 LIMIT 1 FOR SHARE",
        )
        .bind(tenant.as_str())
        .fetch_optional(&mut *transaction)
        .await?;
        if registered.is_none() {
            return Ok(None);
        }
        let created: DateTime<Utc> = sqlx::query_scalar(
            "INSERT INTO vellev.tenant_keys (id, tenant, hash) VALUES ($1, $2, $3)
             RETURNING created_at",
        )
        .bind(id)
        .bind(tenant.as_str())
        .bind(hash.as_slice())
        .fetch_one(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(Some(TenantKey {
            id,
            created,
            hash: *hash,
        }))
    }

    async fn keys(&self, tenant: &TenantId) -> Result<Vec<TenantKey>> {
        let keys: Vec<(Uuid, DateTime<Utc>, Vec<u8>)> = sqlx::query_as(
            "SELECT id, created_at, hash FROM vellev.tenant_keys WHERE tenant = $1
             ORDER BY created_at, id",
        )
        .bind(tenant.as_str())
        .fetch_all(&self.pool)
        .await?;
        keys.into_iter()
            .map(|(id, created, hash)| {
                let hash = KeyHash::try_from(hash.as_slice()).map_err(|_| {
                    invariant(format!("key {id} has a hash of {} bytes", hash.len()))
                })?;
                Ok(TenantKey { id, created, hash })
            })
            .collect()
    }

    async fn revoke_key(&self, tenant: &TenantId, id: Uuid) -> Result<bool> {
        let done = sqlx::query("DELETE FROM vellev.tenant_keys WHERE tenant = $1 AND id = $2")
            .bind(tenant.as_str())
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(done.rows_affected() > 0)
    }

    async fn key_tenant(&self, hash: &KeyHash) -> Result<Option<TenantId>> {
        let tenant: Option<String> =
            sqlx::query_scalar("SELECT tenant FROM vellev.tenant_keys WHERE hash = $1")
                .bind(hash.as_slice())
                .fetch_optional(&self.pool)
                .await?;
        tenant
            .map(|tenant| TenantId::new(tenant).map_err(|error| invariant(error.to_string())))
            .transpose()
    }

    async fn restore_point(
        &self,
        key: &PartitionKey,
        point: Point,
        window: Duration,
    ) -> Result<Option<RestorePoint>> {
        let (at, position) = match point {
            Point::At(at) => (Some(at), None),
            Point::Position(position) => (None, Some(bigint(position.0)?)),
        };
        let found: Option<Noted> = sqlx::query_as(AssertSqlSafe(format!(
            "{REACHABLE}
             SELECT position, head, committed_at FROM reachable
             WHERE ($4::timestamptz IS NULL
                    OR ($4 <= now() AND $4 >= now() - make_interval(secs => $3)
                        AND committed_at <= $4))
               AND ($5::bigint IS NULL OR position = $5)
             ORDER BY position DESC LIMIT 1"
        )))
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(window.as_secs_f64())
        .bind(at)
        .bind(position)
        .fetch_optional(&self.pool)
        .await?;
        found.map(Noted::point).transpose()
    }

    async fn restore_points(
        &self,
        key: &PartitionKey,
        window: Duration,
    ) -> Result<Option<(RestorePoint, RestorePoint)>> {
        let found: Vec<Noted> = sqlx::query_as(AssertSqlSafe(format!(
            "{REACHABLE}
             (SELECT position, head, committed_at FROM reachable ORDER BY position LIMIT 1)
             UNION ALL
             (SELECT position, head, committed_at FROM reachable ORDER BY position DESC LIMIT 1)"
        )))
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(window.as_secs_f64())
        .fetch_all(&self.pool)
        .await?;
        let mut found = found.into_iter().map(Noted::point);
        Ok(found.next().transpose()?.zip(found.next().transpose()?))
    }

    /// Nothing at or above the floor shipping needs is forgotten: what the
    /// run shipped (its row is kept, DW-1350), else from its base, else
    /// from its hold. The
    /// floor is read by the delete, a statement of its own after the
    /// shipping lock is taken, so it sees any hold, and any base, recorded
    /// before it, both being recorded under the same lock; and one being
    /// recorded waits for it, and then sees what it left. A base raised
    /// over a run that has shipped lowers the floor, which is why it takes
    /// the lock. The watermark is raised without it, and only rises, so a
    /// read that misses one keeps more.
    async fn forget_history(&self, key: &PartitionKey, window: Duration) -> Result<u64> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(SHIP_LOCK)
            .bind(key.tenant.as_str())
            .bind(i64::from(key.partition.0))
            .execute(&mut *tx)
            .await?;
        let done = sqlx::query(AssertSqlSafe(format!(
            "{REACHABLE}, floor AS (
                 SELECT p.incarnation,
                        COALESCE(s.shipped, p.ship_base, p.ship_hold_from) AS position
                 FROM vellev.partitions p
                 LEFT JOIN vellev.shipping s
                   ON s.tenant = p.tenant AND s.partition = p.partition
                  AND s.incarnation = p.incarnation
                 WHERE p.tenant = $1 AND p.partition = $2
             )
             DELETE FROM vellev.commits c
             WHERE c.tenant = $1 AND c.partition = $2
               AND NOT EXISTS (SELECT 1 FROM boundary b
                               WHERE b.incarnation = c.incarnation AND c.position >= b.position)
               AND NOT EXISTS (SELECT 1 FROM floor f
                               WHERE f.incarnation = c.incarnation AND c.position >= f.position)"
        )))
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(window.as_secs_f64())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        sqlx::query(
            "DELETE FROM vellev.restores
             WHERE tenant = $1 AND partition = $2 AND made_at < now() - make_interval(secs => $3)",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(RESTORES_KEPT_FOR.as_secs_f64())
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected())
    }

    async fn restored(&self, key: &PartitionKey, request: RequestId) -> Result<Option<Restored>> {
        let recorded: Option<Recorded> = sqlx::query_as(
            "SELECT r.request, r.asked, r.incarnation, r.position, r.from_position, r.from_at
             FROM vellev.restores r JOIN vellev.partitions p USING (tenant, partition, incarnation)
             WHERE r.tenant = $1 AND r.partition = $2 AND r.request = $3
               AND r.made_at >= now() - make_interval(secs => $4)",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(request.0)
        .bind(RESTORES_KEPT_FOR.as_secs_f64())
        .fetch_optional(&self.pool)
        .await?;
        recorded.map(Restored::try_from).transpose()
    }

    async fn forget_removed(
        &self,
        key: &PartitionKey,
        after: Option<Forgotten>,
        limit: usize,
    ) -> Result<Option<Forgotten>> {
        sqlx::query(
            "DELETE FROM vellev.restores r
             WHERE r.tenant = $1 AND r.partition = $2
               AND NOT EXISTS (SELECT 1 FROM vellev.partitions p
                               WHERE p.tenant = $1 AND p.partition = $2
                                 AND p.incarnation = r.incarnation)",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .execute(&self.pool)
        .await?;
        let (incarnation, position) = after.map_or((-1, -1), |after| {
            (
                i64::try_from(after.incarnation.0).unwrap_or(i64::MAX),
                i64::try_from(after.position.0).unwrap_or(i64::MAX),
            )
        });
        let last: Option<(i64, i64)> = sqlx::query_as(
            "WITH gone AS (
                 DELETE FROM vellev.commits
                 WHERE ctid = ANY(ARRAY(
                     SELECT kept.ctid FROM vellev.commits kept
                     WHERE kept.tenant = $1 AND kept.partition = $2
                       AND (kept.incarnation, kept.position) > ($3, $4)
                       AND NOT EXISTS (SELECT 1 FROM vellev.partitions p
                                       WHERE p.tenant = $1 AND p.partition = $2
                                         AND p.incarnation = kept.incarnation)
                     ORDER BY kept.incarnation, kept.position
                     LIMIT $5))
                 RETURNING incarnation, position
             )
             SELECT incarnation, position FROM gone
             ORDER BY incarnation DESC, position DESC LIMIT 1",
        )
        .bind(key.tenant.as_str())
        .bind(i64::from(key.partition.0))
        .bind(incarnation)
        .bind(position)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_optional(&self.pool)
        .await?;
        last.map(|(incarnation, position)| {
            let stored = || invariant(format!("{key} has a commit at ({incarnation}, {position})"));
            Ok(Forgotten {
                incarnation: Incarnation(u64::try_from(incarnation).map_err(|_| stored())?),
                position: LogPosition(u64::try_from(position).map_err(|_| stored())?),
            })
        })
        .transpose()
    }

    async fn forget_restores(&self) -> Result<u64> {
        let done = sqlx::query(
            "DELETE FROM vellev.restores WHERE made_at < now() - make_interval(secs => $1)",
        )
        .bind(RESTORES_KEPT_FOR.as_secs_f64())
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected())
    }

    async fn backup_ages(&self, worst: usize, overdue_over: Duration) -> Result<BackupAges> {
        // How long each tenant that holds data has gone without a backup,
        // as of its partition that has gone longest: from its last backup,
        // or from its first commit still kept if it has had none.
        const AGES: &str = "WITH tenants AS (
                SELECT p.tenant,
                       min(COALESCE(p.backed_up_at,
                                    (SELECT min(c.committed_at) FROM vellev.commits c
                                     WHERE c.tenant = p.tenant AND c.partition = p.partition),
                                    to_timestamp(0))) AS since
                FROM vellev.partitions p
                WHERE p.manifest IS NOT NULL
                GROUP BY p.tenant),
            ages AS (
                SELECT tenant, GREATEST(EXTRACT(EPOCH FROM now() - since), 0)::float8 AS age
                FROM tenants)";
        let (tenants, overdue): (i64, i64) = sqlx::query_as(AssertSqlSafe(format!(
            "{AGES} SELECT count(*), count(*) FILTER (WHERE age > $1) FROM ages"
        )))
        .bind(overdue_over.as_secs_f64())
        .fetch_one(&self.pool)
        .await?;
        let worst: Vec<(String, f64)> = sqlx::query_as(AssertSqlSafe(format!(
            "{AGES} SELECT tenant, age FROM ages ORDER BY age DESC, tenant LIMIT $1"
        )))
        .bind(i64::try_from(worst).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        Ok(BackupAges {
            tenants: tenants as u64,
            overdue: overdue as u64,
            worst: worst
                .into_iter()
                .map(|(tenant, age)| {
                    let tenant =
                        TenantId::new(tenant).map_err(|error| invariant(error.to_string()))?;
                    Ok((tenant, Duration::from_secs_f64(age)))
                })
                .collect::<Result<_>>()?,
        })
    }

    async fn purges(&self, due: Duration, lately: Duration) -> Result<Purges> {
        let rows: Vec<(String, bool)> = sqlx::query_as(
            "SELECT tenant, purged_at IS NULL FROM vellev.purges
             WHERE (purged_at IS NULL AND requested_at <= now() - make_interval(secs => $1))
                OR purged_at >= now() - make_interval(secs => $2)
             ORDER BY tenant",
        )
        .bind(due.as_secs_f64())
        .bind(lately.as_secs_f64())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .try_fold(Purges::default(), |mut purges, (tenant, due)| {
                let tenant = TenantId::new(tenant).map_err(|error| invariant(error.to_string()))?;
                match due {
                    true => purges.due.push(tenant),
                    false => purges.lately.push(tenant),
                }
                Ok(purges)
            })
    }

    async fn claim_purge(
        &self,
        tenant: &TenantId,
        due: Duration,
        hold: Duration,
    ) -> Result<Option<PurgeClaim>> {
        let id = Uuid::new_v4();
        // Under the tenant's lock, as every change to its purge is.
        let mut transaction = self.pool.begin().await?;
        lock_tenant(&mut transaction, tenant).await?;
        let claimed: Option<RemovedRow> = sqlx::query_as(
            "UPDATE vellev.purges
             SET claim = $2, claimed_until = now() + make_interval(secs => $3)
             WHERE tenant = $1 AND purged_at IS NULL
               AND requested_at <= now() - make_interval(secs => $4)
               AND (claimed_until IS NULL OR claimed_until < now())
             RETURNING tenant, lineage",
        )
        .bind(tenant.as_str())
        .bind(id)
        .bind(checked_hold(hold)?.as_secs_f64())
        .bind(due.as_secs_f64())
        .fetch_optional(&mut *transaction)
        .await?;
        transaction.commit().await?;
        claimed
            .map(|removed| {
                Ok(PurgeClaim {
                    id,
                    removed: removed.removed()?,
                })
            })
            .transpose()
    }

    async fn release_purge(&self, tenant: &TenantId, claim: Uuid) -> Result<()> {
        sqlx::query(
            "UPDATE vellev.purges SET claim = NULL, claimed_until = NULL
             WHERE tenant = $1 AND claim = $2 AND purged_at IS NULL",
        )
        .bind(tenant.as_str())
        .bind(claim)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn renew_purge(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        let hold = checked_hold(hold)?;
        // Under the tenant's lock, as registering is: either the tenant is
        // made again first, and the claim is not renewed, or it is refused
        // until the purge is done.
        let renewed = self
            .tenant_wide(
                tenant,
                sqlx::query(
                    "UPDATE vellev.purges
                     SET claimed_until = now() + make_interval(secs => $3)
                     WHERE tenant = $1 AND claim = $2 AND purged_at IS NULL
                       AND NOT EXISTS (SELECT 1 FROM vellev.partitions WHERE tenant = $1)",
                )
                .bind(tenant.as_str())
                .bind(claim)
                .bind(hold.as_secs_f64()),
            )
            .await?;
        Ok(renewed > 0)
    }

    async fn purged(&self, tenant: &TenantId, claim: Uuid, forget_after: Duration) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            "UPDATE vellev.purges
             SET purged_at = now(), looked_at = now(), claim = NULL, claimed_until = NULL
             WHERE tenant = $1 AND claim = $2 AND purged_at IS NULL",
        )
        .bind(tenant.as_str())
        .bind(claim)
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "DELETE FROM vellev.purges WHERE purged_at < now() - make_interval(secs => $1)",
        )
        .bind(forget_after.as_secs_f64())
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn reopen_purge(&self, tenant: &TenantId) -> Result<bool> {
        // Under the tenant's lock, as registering is: the tenant is either
        // made again first, and its purge left done, or refused until the
        // purge taken up again is done.
        let reopened = self
            .tenant_wide(
                tenant,
                sqlx::query(
                    "UPDATE vellev.purges
                     SET purged_at = NULL, claim = NULL, claimed_until = NULL
                     WHERE tenant = $1 AND purged_at IS NOT NULL
                       AND NOT EXISTS (SELECT 1 FROM vellev.partitions WHERE tenant = $1)",
                )
                .bind(tenant.as_str()),
            )
            .await?;
        Ok(reopened > 0)
    }

    async fn look_overs(
        &self,
        lately: Duration,
        every: Duration,
        limit: usize,
    ) -> Result<Vec<Removed>> {
        // Rows another node is taking are passed over, so that nodes
        // looking together take different tenants.
        let taken: Vec<RemovedRow> = sqlx::query_as(
            "UPDATE vellev.purges SET looked_at = now()
             WHERE tenant IN (
                 SELECT tenant FROM vellev.purges
                 WHERE purged_at >= now() - make_interval(secs => $1)
                   AND (looked_at IS NULL OR looked_at <= now() - make_interval(secs => $2))
                 ORDER BY looked_at NULLS FIRST, tenant
                 LIMIT $3
                 FOR UPDATE SKIP LOCKED)
             RETURNING tenant, lineage",
        )
        .bind(lately.as_secs_f64())
        .bind(every.as_secs_f64())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        taken.into_iter().map(RemovedRow::removed).collect()
    }

    async fn claim_backup(
        &self,
        tenant: &TenantId,
        claim: Uuid,
        due: Option<Duration>,
        hold: Duration,
    ) -> Result<bool> {
        let hold = checked_hold(hold)?;
        // Whether every partition is free is decided over all of the
        // tenant's rows, which one statement does not hold still: under READ
        // COMMITTED a statement that waited on a row re-checks only that
        // row's own clauses, with the others as they were before. Under the
        // tenant's lock, every change to who holds the tenant has committed
        // before this statement starts, and none starts until it commits.
        let done = self
            .tenant_wide(
                tenant,
                sqlx::query(
                    "UPDATE vellev.partitions
                     SET backup_claim = $2,
                         backup_claimed_until = now() + make_interval(secs => $4)
                     WHERE tenant = $1
                       AND NOT EXISTS (
                           SELECT 1 FROM vellev.partitions
                           WHERE tenant = $1
                             AND backup_claim IS DISTINCT FROM $2
                             AND NOT ((backup_claimed_until IS NULL
                                       OR backup_claimed_until < now())
                                      AND ($3::float8 IS NULL OR backed_up_at IS NULL
                                           OR backed_up_at <= now() - make_interval(secs => $3))))",
                )
                .bind(tenant.as_str())
                .bind(claim)
                .bind(due.map(|due| due.as_secs_f64()))
                .bind(hold.as_secs_f64()),
            )
            .await?;
        Ok(done > 0)
    }

    async fn renew_backup(&self, tenant: &TenantId, claim: Uuid, hold: Duration) -> Result<bool> {
        let hold = checked_hold(hold)?;
        let done = self
            .tenant_wide(
                tenant,
                sqlx::query(
                    "UPDATE vellev.partitions
                     SET backup_claimed_until = now() + make_interval(secs => $3)
                     WHERE tenant = $1 AND backup_claim = $2",
                )
                .bind(tenant.as_str())
                .bind(claim)
                .bind(hold.as_secs_f64()),
            )
            .await?;
        Ok(done > 0)
    }

    async fn release_backup(&self, tenant: &TenantId, claim: Uuid, made: bool) -> Result<()> {
        self.tenant_wide(
            tenant,
            sqlx::query(
                "UPDATE vellev.partitions
                 SET backup_claim = NULL, backup_claimed_until = NULL,
                     backed_up_at = CASE WHEN $3 THEN now() ELSE backed_up_at END
                 WHERE tenant = $1 AND backup_claim = $2",
            )
            .bind(tenant.as_str())
            .bind(claim)
            .bind(made),
        )
        .await?;
        Ok(())
    }

    async fn restore_window(&self, tenant: &TenantId) -> Result<Option<Duration>> {
        let secs: Option<i64> = sqlx::query_scalar(
            "SELECT max(restore_window_secs) FROM vellev.partitions WHERE tenant = $1",
        )
        .bind(tenant.as_str())
        .fetch_one(&self.pool)
        .await?;
        secs.map(|secs| {
            u64::try_from(secs)
                .map(Duration::from_secs)
                .map_err(|_| invariant(format!("a restore window of {secs} seconds")))
        })
        .transpose()
    }

    async fn set_restore_window(
        &self,
        tenant: &TenantId,
        window: Option<Duration>,
    ) -> Result<bool> {
        let secs = window_secs(window)?;
        let done = self
            .tenant_wide(
                tenant,
                sqlx::query(
                    "UPDATE vellev.partitions SET restore_window_secs = $2 WHERE tenant = $1",
                )
                .bind(tenant.as_str())
                .bind(secs),
            )
            .await?;
        Ok(done > 0)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use sqlx::postgres::PgPoolOptions;

    use super::{pending, rereading, CoordinatorError, MIGRATIONS, TLS_REREAD};

    /// A connection opened later fails through here, not through `connect`.
    #[test]
    fn no_error_of_sqlx_repeats_what_sasl_prep_refused() {
        let error = sqlx::Error::Configuration("Failed to saslprep password: 'Z'".into());
        let said = format!("{:?}", CoordinatorError::from(error));
        assert!(said.contains("SASLprep") && !said.contains("'Z'"), "{said}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_pool_is_told_to_read_its_tls_files_again_until_let_go() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://u@127.0.0.1:1/db")
            .unwrap();
        let first = pool.connect_options();
        let task = rereading(pool.clone());
        tokio::time::sleep(TLS_REREAD + Duration::from_secs(1)).await;
        let second = pool.connect_options();
        assert!(!Arc::ptr_eq(&first, &second));
        drop(task);
        tokio::time::sleep(TLS_REREAD * 2).await;
        assert!(Arc::ptr_eq(&second, &pool.connect_options()));
    }

    #[test]
    fn migrations_newer_than_known_are_left_alone_and_none_is_skipped() {
        let known = [(1, "a"), (2, "b"), (3, "c")];
        let applied = |done: &[(i64, &str)]| -> Vec<(i64, String)> {
            done.iter().map(|(v, sql)| (*v, sql.to_string())).collect()
        };
        let versions = |pending: Vec<&(i64, &str)>| -> Vec<i64> {
            pending.into_iter().map(|(v, _)| *v).collect()
        };
        assert_eq!(versions(pending(&known, &[]).unwrap()), [1, 2, 3]);
        assert_eq!(
            versions(pending(&known, &applied(&[(1, "a")])).unwrap()),
            [2, 3]
        );
        assert_eq!(
            versions(pending(&known, &applied(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")])).unwrap()),
            [] as [i64; 0],
            "a newer release's migration is left alone"
        );
        assert!(pending(&known, &applied(&[(1, "x")])).is_err(), "changed");
        assert!(
            pending(&known, &applied(&[(1, "a"), (2, "b"), (5, "e")])).is_err(),
            "3 would never be applied"
        );
        assert!(
            pending(&known, &applied(&[(1, "a"), (3, "c")])).is_err(),
            "2 was skipped"
        );
        assert!(
            pending(&[(1, "a"), (3, "c")], &applied(&[(1, "a"), (2, "b")])).is_err(),
            "2 is unknown but older than what is known"
        );
    }

    #[test]
    fn migrations_are_in_strictly_increasing_order() {
        // Numbered from one with none left out: a release's migrations are
        // applied in this order, and a gap would be one never applied.
        let versions: Vec<i64> = MIGRATIONS.iter().map(|(version, _)| *version).collect();
        let newest = *versions.last().unwrap();
        assert_eq!(versions, (1..=newest).collect::<Vec<i64>>());
    }
}
