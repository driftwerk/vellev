use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};
use eyre::{Result, WrapErr};
use tokio::net::TcpListener;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::watch;
use vellev::config::Config;
use vellev::database_url;
use vellev::server::{App, Stopping};
use vellev_api::{Accepted, Adopt, Elsewhere, RestoreTo, Shipped, WithoutOpening};
use vellev_core::{Embedding, TenantId};
use vellev_storage::blobs::ObjectBlobs;
use zeroize::Zeroize;

#[derive(Parser)]
#[command(name = "vellev", version, about = "Vellev vector database")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Args)]
struct Serve {
    #[arg(long, env = "VELLEV_LISTEN", default_value = "0.0.0.0:8080")]
    listen: SocketAddr,
    /// Where to serve `GET /metrics` for Prometheus, unauthenticated: so
    /// on an address only the scraper reaches. Unset, the node serves no
    /// metrics; they are never served on the API's address.
    #[arg(long, env = "VELLEV_METRICS_LISTEN")]
    metrics_listen: Option<SocketAddr>,
    /// A descriptor a supervisor handed this node its database URL and
    /// admin keys on, in place of the environment: see
    /// [`vellev::inherited`].
    #[arg(long, hide = true)]
    secrets_fd: Option<i32>,
    #[command(flatten)]
    config: Config,
}

#[derive(Subcommand)]
enum Command {
    /// Run a vellev node.
    Serve(Box<Serve>),
    /// Print the API's OpenAPI description.
    Openapi,
    /// Print the commit this program was built from, or "unknown".
    Commit,
    /// Check that a node is live; exits non-zero when it is not. Container
    /// health checks run this, so the image needs no curl or shell.
    Health {
        #[arg(
            long,
            env = "VELLEV_HEALTH_URL",
            default_value = "http://127.0.0.1:8080"
        )]
        url: String,
        #[arg(long, default_value_t = 2)]
        timeout_secs: u64,
    },
    /// Copy data from elsewhere into a tenant.
    #[command(subcommand)]
    Import(Import),
    /// Back a tenant up, and put it back as it was; needs an admin key.
    Backup(Box<Backup>),
    /// Look after the database that coordinates a cluster.
    #[command(subcommand)]
    Coordinator(CoordinatorAction),
}

#[derive(Subcommand)]
enum CoordinatorAction {
    /// Give the coordinator a new era, so that no collection is described
    /// with an identity it was described with before. Run it once, after
    /// the coordinator's database is restored from a backup of itself,
    /// which gives back its counters as they were, and before any node
    /// serves from it; then start every node. Nodes running while it is
    /// run describe collections by the era they had until they restart.
    RenewEra {
        /// The database's URL.
        #[arg(long, env = "VELLEV_DATABASE_URL", hide_env_values = true)]
        database_url: String,
    },
}

#[derive(clap::Args)]
struct Backup {
    /// A vellev node of the cluster.
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    node: String,
    /// An admin key.
    #[arg(long, env = "VELLEV_API_KEY")]
    key: String,
    #[arg(long, value_parser = |id: &str| TenantId::new(id))]
    tenant: TenantId,
    #[command(subcommand)]
    action: BackupAction,
}

#[derive(Subcommand)]
enum BackupAction {
    /// Back the tenant up now. If another backup of the tenant is under way,
    /// waits for it, up to an hour, printing nothing.
    Take,
    /// List the tenant's backups.
    List,
    /// Show how far back the tenant may be restored.
    Points,
    /// Show what shipping the tenant's history is doing: how far it has
    /// got, and how long what waits has waited. Changes nothing.
    Status,
    /// Start the tenant's shipping again after the coordinator's database
    /// was restored to an earlier time and left it stalled. Read the runbook
    /// first: what is wanted of the history the database lost is restored
    /// before this, and clients fetch everything again after it.
    ShippingRestart,
    /// Put the tenant back as it stood at a moment, a commit, a backup, or what was shipped.
    #[command(group(clap::ArgGroup::new("to").required(true)))]
    Restore {
        /// A moment in its restore window, as RFC 3339.
        #[arg(long, group = "to")]
        at: Option<chrono::DateTime<chrono::Utc>>,
        /// The position of a commit in its restore window.
        #[arg(long, group = "to")]
        position: Option<u64>,
        /// The id of one of its backups.
        #[arg(long, group = "to")]
        backup: Option<uuid::Uuid>,
        /// The id of a backup kept under its name, to take up again a
        /// tenant this cluster has lost: the tenant is made, with the
        /// restore window it had.
        #[arg(long, group = "to")]
        adopt: Option<uuid::Uuid>,
        /// Give the tenant adopted the keys the backup kept: those it had
        /// when the backup was taken, one revoked since among them.
        #[arg(long, requires = "adopt")]
        with_keys: bool,
        /// A moment, as RFC 3339, of the history shipped to the backup
        /// store: the newest shipped commit at or before it.
        #[arg(long, group = "to")]
        shipped_at: Option<chrono::DateTime<chrono::Utc>>,
        /// A position of the history shipped to the backup store.
        #[arg(long, group = "to")]
        shipped_position: Option<u64>,
        /// The newest position of the shipped history that is unbroken.
        #[arg(long, group = "to")]
        shipped_latest: bool,
        /// Restore without opening the tenant first, from a backup or what
        /// was shipped: for one whose log cannot be replayed. Everything
        /// committed after what is restored is set aside.
        #[arg(long, conflicts_with_all = ["at", "position", "adopt"])]
        without_opening: bool,
        /// The first and last positions accepted being set aside, as the
        /// refusal without them says they are.
        #[arg(long, num_args = 2, value_names = ["FIRST", "LAST"], requires = "without_opening")]
        accepting: Option<Vec<u64>>,
    },
    /// Set how far back the tenant may be restored.
    Window {
        /// Seconds; with none, the cluster's default.
        secs: Option<u64>,
    },
}

/// How long a backup or a restore through the command line may take.
const BACKUP_TIMEOUT: Duration = Duration::from_secs(60 * 60);

#[derive(Subcommand)]
enum Import {
    /// Copy a Weaviate instance's classes into a vellev tenant, resuming
    /// where an import that stopped left off.
    Weaviate(Box<ImportWeaviate>),
    /// End the import of a tenant's classes, once nothing more is to be
    /// brought from Weaviate: drop each ledger, which frees what it takes
    /// on the node, and note that the collection is no longer imported,
    /// so that no later run changes it.
    Finalise {
        /// The vellev node.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        to: String,
        /// The vellev API key.
        #[arg(long, env = "VELLEV_API_KEY")]
        key: String,
        #[arg(long, value_parser = |id: &str| TenantId::new(id))]
        tenant: TenantId,
        /// A class to end the import of; every imported class when none
        /// is named.
        #[arg(long = "class")]
        classes: Vec<String>,
        /// How many seconds a request vellev turns away is asked again
        /// before this stops.
        #[arg(long, default_value_t = 900, value_parser = clap::value_parser!(u64).range(1..))]
        stall_secs: u64,
    },
}

/// `run`, saying each minute in which it waited on vellev that it did, so
/// that a long wait is not a silent one.
async fn telling_of_waits<T>(
    client: &vellev_client::Client,
    run: impl std::future::Future<Output = T>,
) -> T {
    let mut run = std::pin::pin!(run);
    let mut told = client.times_waited();
    loop {
        match tokio::time::timeout(Duration::from_secs(60), run.as_mut()).await {
            Ok(done) => return done,
            Err(_) => {
                let times = client.times_waited();
                if times > told {
                    eprintln!(
                        "still waiting for vellev: tries in the last minute that it turned away, or that failed after it had: {}",
                        times - told
                    );
                    told = times;
                }
            }
        }
    }
}

/// What `import weaviate` exits with when Weaviate was written to behind
/// the catch-up, and another run is all it takes.
const BEHIND: u8 = 3;

#[derive(clap::Args)]
struct ImportWeaviate {
    /// The Weaviate to copy from.
    #[arg(long)]
    from: String,
    /// The Weaviate API key, if it needs one.
    #[arg(long, env = "VELLEV_IMPORT_FROM_KEY")]
    from_key: Option<String>,
    /// The Weaviate tenant to copy, for classes with multi-tenancy on.
    #[arg(long)]
    from_tenant: Option<String>,
    /// What to call this Weaviate, where its address changes between runs:
    /// an import goes on only from the Weaviate it began from, which it
    /// knows by this name, or by its address when none is given.
    #[arg(long)]
    from_name: Option<String>,
    /// The vellev node to copy into.
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    to: String,
    /// The vellev API key.
    #[arg(long, env = "VELLEV_API_KEY")]
    key: String,
    #[arg(long, value_parser = |id: &str| TenantId::new(id))]
    tenant: TenantId,
    /// A class to copy; every class when none is named.
    #[arg(long = "class")]
    classes: Vec<String>,
    /// CLASS=FILE: embed the class in vellev as the embedding in FILE says,
    /// rather than copy its vectors.
    #[arg(long = "embedding", value_parser = class_embedding)]
    embeddings: Vec<(String, Embedding)>,
    /// CLASS=NAME: copy the class's named vector NAME, where it has several.
    #[arg(long = "vector", value_parser = class_vector)]
    vectors: Vec<(String, String)>,
    /// CLASS=N: the dimensions of the class's vectors, where its first
    /// objects have none to tell by.
    #[arg(long = "dimensions", value_parser = class_dimensions)]
    dimensions: Vec<(String, u32)>,
    /// A date property to hold each object's creation time in Weaviate.
    #[arg(long)]
    created_as: Option<String>,
    /// A date property to hold the time each object last changed.
    #[arg(long)]
    updated_as: Option<String>,
    /// How many objects to copy at a time; at most the node's limit on
    /// results, which it is unless given, or 1000 where the node does not
    /// say.
    #[arg(long)]
    page: Option<usize>,
    /// The most bytes of objects to send the node in one request, near
    /// enough; under its limit on a request's body.
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    batch_bytes: usize,
    /// The most objects to ask of Weaviate a second.
    #[arg(long)]
    per_second: Option<f64>,
    /// How far Weaviate's clock and this machine's may differ, in
    /// seconds, either being ahead: a catch-up looks back this much
    /// further for changes, and fetches again what changed within it.
    #[arg(long, default_value_t = 300)]
    skew_secs: u64,
    /// Where progress is kept; vellev-import-TENANT.json by default.
    #[arg(long)]
    state: Option<PathBuf>,
    /// Delete nothing: what Weaviate no longer holds is only counted, as
    /// pending.
    #[arg(long)]
    no_delete: bool,
    /// The most objects of a class a run may delete. A run that finds
    /// more gone from Weaviate deletes none of them and fails, since a
    /// Weaviate emptied, restored or mistaken for another looks the same.
    #[arg(long, default_value_t = 1_000)]
    max_deletes: u64,
    /// The most of a class a run may delete, as a part, between 0 and 1,
    /// of what was imported of it or of what the collection holds,
    /// whichever is less; the fewer of this and --max-deletes holds, and
    /// the last object a collection holds is deleted only if this is 1.
    #[arg(long, default_value_t = 0.05)]
    max_delete_fraction: f64,
    /// How many seconds after Weaviate first says it holds no such object
    /// it is asked again, before the object is deleted.
    #[arg(long, default_value_t = 5)]
    confirm_secs: u64,
    /// How many seconds a request Weaviate fails or turns away is asked
    /// again before the run stops: as long as a restart of it may take.
    #[arg(long, default_value_t = 600)]
    patience_secs: u64,
    /// How many seconds one request vellev turns away, as a node short of
    /// memory does, is asked again before the run stops. The run goes on
    /// for as long as anything is accepted.
    #[arg(long, default_value_t = 900, value_parser = clap::value_parser!(u64).range(1..))]
    stall_secs: u64,
    /// Say that nothing but an import has written, at any time since
    /// before this release first ran against them, to the collections it
    /// found without a ledger, such as those an earlier release imported.
    /// What they lack is then STORED and what differs from Weaviate's is
    /// REPLACED, where otherwise both are withheld. It deletes nothing by
    /// itself. If anything else has written to them, its objects are
    /// written over: say --other-writers instead.
    #[arg(long, conflicts_with = "other_writers")]
    sole_writer: bool,
    /// With --sole-writer: DELETE from vellev the objects such a
    /// collection held, when this release first took it up, that Weaviate
    /// did not hold, if each is still exactly as it was then. They are
    /// taken for objects Weaviate deleted before there was a ledger. If
    /// anything else wrote to the collection before or while it was taken
    /// up, its objects are among them and are deleted. Within what a run
    /// may delete, and only once Weaviate has twice said it does not hold
    /// each. Nothing stored since the taking up is ever deleted by this.
    #[arg(long, requires = "sole_writer", conflicts_with = "other_writers")]
    delete_unknown: bool,
    /// Say that something else has written to the collections found
    /// without a ledger, of every class of this run. What such a
    /// collection lacks of Weaviate's, or holds otherwise than Weaviate
    /// does, and what it held that Weaviate did not, is then another
    /// writer's and is left alone FOR GOOD: never copied over, deleted
    /// or stored again, whatever a later run is told. What it holds
    /// exactly as Weaviate does stays the import's, and is kept up with
    /// Weaviate as ever. There is no taking it back but to end the
    /// import and import into a collection made anew.
    #[arg(long)]
    other_writers: bool,
    /// Say that a class Weaviate has made again since it was imported is
    /// the one to go on from.
    #[arg(long)]
    accept_remade: bool,
    /// Pass over an object vellev cannot hold and report it, where
    /// otherwise the run stops at it.
    #[arg(long)]
    skip_refused: bool,
    /// Fail too when a collection holds anything that is not as the
    /// import left it: another writer's objects, or its deletions.
    #[arg(long)]
    strict: bool,
    /// Change nothing, and compare what each collection holds with what
    /// Weaviate does, object by object: over this many pages begun at
    /// ids picked at random, 20 unless given.
    #[arg(long, num_args = 0..=1, default_missing_value = "20")]
    verify: Option<usize>,
    /// As --verify, over every object.
    #[arg(long, conflicts_with = "verify")]
    verify_all: bool,
}

/// A class's name and the embedding in the file named after `=`.
fn class_embedding(given: &str) -> Result<(String, Embedding)> {
    let (class, path) = given
        .split_once('=')
        .ok_or_else(|| eyre::eyre!("expected CLASS=FILE, got {given}"))?;
    let read = || -> Result<Embedding> { Ok(serde_json::from_slice(&std::fs::read(path)?)?) };
    let embedding = read().wrap_err_with(|| format!("reading the embedding in {path}"))?;
    Ok((class.to_string(), embedding))
}

/// A class's name and the number after `=`.
fn class_dimensions(given: &str) -> Result<(String, u32)> {
    let (class, dimensions) = class_vector(given)?;
    Ok((class, dimensions.parse()?))
}

/// A class's name and the name after `=`.
fn class_vector(given: &str) -> Result<(String, String)> {
    let (class, vector) = given
        .split_once('=')
        .ok_or_else(|| eyre::eyre!("expected CLASS=NAME, got {given}"))?;
    Ok((class.to_string(), vector.to_string()))
}

/// jemalloc, which gives back what flushes and merges free: see
/// [`vellev::allocator`].
#[global_allocator]
static GLOBAL: vellev::allocator::Allocator = vellev::allocator::Allocator::new();

/// jemalloc's options for the node: see [`vellev::allocator::OPTIONS`].
#[cfg(target_os = "linux")]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static OPTIONS: vellev::allocator::Options =
    vellev::allocator::Options(vellev::allocator::OPTIONS.as_ptr());

#[tokio::main]
async fn main() -> Result<ExitCode> {
    match Cli::parse().command {
        Command::Serve(serve) => {
            let Serve {
                listen,
                metrics_listen,
                secrets_fd,
                mut config,
            } = *serve;
            tracing_subscriber::fmt().json().init();
            if let Some(fd) = secrets_fd {
                // SAFETY: nothing in this process has taken an inherited
                // descriptor yet, and no other thread is opening one: every
                // descriptor it opened itself (tokio's) is close-on-exec,
                // and is refused and left open.
                let inherited = unsafe { vellev::inherited::Inherited::from_descriptor(fd) }?;
                inherited.apply(&mut config)?;
                database_url::alone(&mut config.database_url, |name| {
                    std::env::var_os(name).is_some()
                })?;
            }
            let (limits, store) = config.checked()?;
            let trusted = vellev::identity::IdentityKeys::parse(&config.identity_keys)?;
            let app = App::new(config.keys()?, limits)
                .naming(config.admin_labels()?)
                .trusting(trusted)
                .running_on(&GLOBAL);
            let app = match &config.cache_dir {
                Some(dir) => app
                    .watching_cache(dir)
                    .counting_cache(vellev::metrics::node_cache_stats),
                None => app,
            };
            let app = match config.sampler() {
                Some(sampler) => {
                    tracing::info!(share = sampler.share(), "sampling recall");
                    app.sampling(sampler)
                }
                None => app,
            };
            // The app has its own copy of the keys; nothing else reads these.
            config.api_keys.zeroize();
            let listener = TcpListener::bind(listen).await?;
            tracing::info!(
                %listen,
                version = env!("CARGO_PKG_VERSION"),
                commit = vellev::COMMIT,
                "vellev listening"
            );
            let port = listener.local_addr()?.port();
            if metrics_listen == Some(listen) {
                eyre::bail!("VELLEV_METRICS_LISTEN must not be VELLEV_LISTEN's address");
            }
            let measuring = match metrics_listen {
                Some(address) => {
                    let listener = TcpListener::bind(address).await?;
                    tracing::info!(%address, "serving metrics");
                    let router = vellev::metrics::router(app.clone());
                    Some(tokio::spawn(async move {
                        if let Err(error) = axum::serve(listener, router).await {
                            tracing::error!(%error, "serving metrics failed");
                        }
                    }))
                }
                None => None,
            };
            let asked_to_stop = stop_requests().wrap_err("listening for SIGTERM and SIGINT")?;
            let drain = Duration::from_secs(config.drain_secs);
            let stopping = Stopping {
                delay: Duration::from_secs(config.stop_delay_secs),
                drain,
            };
            // Moved, so that the database URL is held once.
            let starting = tokio::spawn(start(config, store, app.clone(), port));
            let stop = {
                let asked_to_stop = asked_to_stop.clone();
                async move {
                    asked(asked_to_stop, 1).await;
                    stopping
                }
            };
            let hurry = asked(asked_to_stop.clone(), 2);
            let settled = async move {
                starting.abort();
                let _ = starting.await;
            };
            vellev::server::serve(listener, app.clone(), stop, hurry, settled).await?;
            // A database restored or renewed under the node: what it has
            // loaded is from a history that is gone, so nothing more of it
            // is run (DW-997).
            if app.started().is_some_and(|node| node.ending().is_some()) {
                std::process::exit(1);
            }
            if let Some(measuring) = measuring {
                measuring.abort();
            }
            // Uploads cut off by the stop are aborted on tasks of their
            // own, which a process that exits now would never run.
            let aborting = vellev_storage::blobs::Aborts::process();
            let began = std::time::Instant::now();
            let left = tokio::select! {
                left = aborting.finished(drain) => left,
                () = asked(asked_to_stop, 2) => aborting.pending(),
            };
            match left {
                0 => {}
                left => tracing::warn!(
                    left,
                    ?drain,
                    "stopping with uploads whose abort is not answered: \
                     the bucket's rule for incomplete uploads removes their parts"
                ),
            }
            // How long the uploads' aborts were waited for.
            tracing::info!(aborts = ?began.elapsed(), "vellev stopped");
            Ok(ExitCode::SUCCESS)
        }
        Command::Coordinator(CoordinatorAction::RenewEra { database_url }) => {
            let coordinator = vellev_storage::coordinator::PostgresCoordinator::connect(
                &database_url::for_driver(&database_url)?,
                1,
                Duration::from_secs(30),
            )
            .await
            .wrap_err("connecting to Postgres")?;
            let era = coordinator.renew_era().await?;
            println!("the coordinator's era is now {era}");
            Ok(ExitCode::SUCCESS)
        }
        Command::Commit => {
            println!("{}", vellev::COMMIT);
            Ok(ExitCode::SUCCESS)
        }
        Command::Openapi => {
            println!("{}", vellev::server::openapi().to_pretty_json()?);
            Ok(ExitCode::SUCCESS)
        }
        Command::Backup(backup) => {
            let Backup {
                node,
                key,
                tenant,
                action,
            } = *backup;
            let options = vellev_client::Options::default().timeout(BACKUP_TIMEOUT);
            let client = vellev_client::Client::connect(&[&node], &key, options)?;
            let tenant = client.tenant(&tenant);
            let answer = match action {
                BackupAction::Take => serde_json::to_value(tenant.back_up().await?)?,
                BackupAction::List => serde_json::to_value(tenant.backups().await?)?,
                BackupAction::Points => serde_json::to_value(tenant.restore_points().await?)?,
                BackupAction::Status => serde_json::to_value(tenant.backup_status().await?)?,
                BackupAction::ShippingRestart => {
                    serde_json::to_value(tenant.restart_shipping().await?)?
                }
                BackupAction::Restore {
                    at,
                    position,
                    backup,
                    adopt,
                    with_keys,
                    shipped_at,
                    shipped_position,
                    shipped_latest,
                    without_opening,
                    accepting,
                } => {
                    let adopt = adopt.map(|backup| Adopt { backup, with_keys });
                    let shipped = shipped_at
                        .map(Shipped::At)
                        .or(shipped_position.map(Shipped::Position))
                        .or(shipped_latest.then_some(Shipped::Latest));
                    let elsewhere = backup
                        .map(Elsewhere::Backup)
                        .or(shipped.map(Elsewhere::Shipped));
                    let accepting = accepting.map(|named| Accepted {
                        first: named[0],
                        last: named[1],
                    });
                    let to = at
                        .map(RestoreTo::At)
                        .or(position.map(RestoreTo::Position))
                        .or(adopt.map(RestoreTo::Adopt))
                        .or(elsewhere.map(|from| match (without_opening, from) {
                            (true, from) => {
                                RestoreTo::WithoutOpening(WithoutOpening { from, accepting })
                            }
                            (false, Elsewhere::Backup(id)) => RestoreTo::Backup(id),
                            (false, Elsewhere::Shipped(shipped)) => RestoreTo::Shipped(shipped),
                        }))
                        .ok_or_else(|| {
                            eyre::eyre!(
                                "restore to --at, --position, --backup, --adopt, \
                                 --shipped-at, --shipped-position or --shipped-latest"
                            )
                        })?;
                    serde_json::to_value(tenant.restore(to).await?)?
                }
                BackupAction::Window { secs } => {
                    tenant.set_restore_window(secs).await?;
                    serde_json::to_value(tenant.restore_points().await?)?
                }
            };
            println!("{}", serde_json::to_string_pretty(&answer)?);
            Ok(ExitCode::SUCCESS)
        }
        Command::Import(Import::Weaviate(import)) => {
            let ImportWeaviate {
                from,
                from_key,
                from_tenant,
                from_name,
                to,
                key,
                tenant,
                classes,
                embeddings,
                vectors,
                dimensions,
                created_as,
                updated_as,
                page,
                batch_bytes,
                per_second,
                skew_secs,
                state,
                no_delete,
                max_deletes,
                max_delete_fraction,
                confirm_secs,
                patience_secs,
                stall_secs,
                sole_writer,
                delete_unknown,
                other_writers,
                accept_remade,
                skip_refused,
                strict,
                verify,
                verify_all,
            } = *import;
            let source = vellev::import::Source {
                url: from,
                key: from_key,
                tenant: from_tenant,
                name: from_name,
            };
            let client = vellev_client::Client::connect(&[&to], &key, Default::default())?;
            let page = match page {
                Some(page) => page,
                None => {
                    let results = client
                        .limits()
                        .await?
                        .and_then(|limits| limits.max(vellev_client::api::Bounded::Results));
                    results.map_or(1_000, |results| results as usize)
                }
            };
            let state =
                state.unwrap_or_else(|| PathBuf::from(format!("vellev-import-{tenant}.json")));
            let deletes = match no_delete {
                true => vellev::import::Deletes::None,
                false => vellev::import::Deletes::UpTo {
                    count: max_deletes,
                    fraction: max_delete_fraction,
                },
            };
            let mode = match (verify, verify_all) {
                (None, false) => vellev::import::Mode::Import,
                (pages, _) => vellev::import::Mode::Verify { pages },
            };
            let options = vellev::import::Options {
                classes,
                embeddings: embeddings.into_iter().collect(),
                vectors: vectors.into_iter().collect(),
                dimensions: dimensions.into_iter().collect(),
                created_as,
                updated_as,
                page,
                batch_bytes,
                per_second,
                skew: Duration::from_secs(skew_secs),
                deletes,
                confirm: Duration::from_secs(confirm_secs),
                patience: Duration::from_secs(patience_secs),
                stall: Duration::from_secs(stall_secs),
                sole_writer,
                delete_unknown,
                other_writers,
                accept_remade,
                skip_refused,
                mode,
                ..vellev::import::Options::new(state)
            };
            let tenant = client.tenant(&tenant);
            let run = vellev::import::weaviate(&source, &tenant, &options);
            let report = telling_of_waits(&client, run).await?;
            for (class, copied) in &report.classes {
                for warning in &copied.warnings {
                    eprintln!("{class}: {warning}");
                }
            }
            println!("{}", serde_json::to_string_pretty(&report)?);
            let classes = |of: &dyn Fn(&vellev::import::Copied) -> bool| {
                let named = report.classes.iter().filter(|(_, copied)| of(copied));
                let named: Vec<&str> = named.map(|(class, _)| class.as_str()).collect();
                (!named.is_empty()).then(|| named.join(", "))
            };
            for class in &report.ended {
                eprintln!("{class}: its import was ended; nothing was done");
            }
            if let Some(withheld) = classes(&|copied| copied.withheld > 0) {
                eprintln!("{withheld}: some of Weaviate's objects were NOT copied: see `withheld`. The collection was there before the import kept a ledger of it, as one an earlier release imported is, and held nothing, or something else, under their ids; nothing tells an object Weaviate gained or changed since from one another writer deleted or changed in vellev. If nothing but an import has ever written to the collection, run again with --sole-writer, which stores and replaces them. If something else has, run again with --other-writers, which leaves them for good");
            }
            if let Some(unknown) = classes(&|copied| copied.unknown > 0) {
                eprintln!("{unknown}: the collection held objects, when it was taken up without a ledger, that Weaviate does not hold: see `unknown`. They are objects Weaviate deleted before there was a ledger, or another writer's; nothing tells which, and they were left. If nothing but an import has ever written to the collection, --sole-writer --delete-unknown deletes those that are still as they were. If something else has, --other-writers leaves them for good");
            }
            if let Some(over) = classes(&|copied| copied.budget.is_some()) {
                eprintln!("{over}: more objects are gone from Weaviate than a run may delete, so none was deleted: see `pending` and `budget`. A Weaviate that was emptied, restored or is not the one imported looks like this. If they are truly gone, raise --max-deletes and --max-delete-fraction for one run");
            }
            if let Some(pending) = classes(&|copied| copied.pending > 0 && copied.budget.is_none())
            {
                eprintln!("{pending}: objects gone from Weaviate were not deleted, as asked: see `pending`");
            }
            if let Some(refused) = classes(&|copied| !copied.refused.is_empty()) {
                eprintln!(
                    "{refused}: some objects vellev cannot hold were passed over: see `refused`"
                );
            }
            if let Some(wrong) = classes(&|copied| {
                let verified = copied.verified.as_ref();
                verified.is_some_and(|verified| verified.different + verified.missing > 0)
            }) {
                eprintln!("{wrong}: the collection does not hold some of the import's objects as Weaviate does: see `verified`");
            }
            if let Some(unseen) = classes(&|copied| {
                let verified = copied.verified.as_ref();
                verified.is_some_and(|verified| verified.looked == 0) && copied.weaviate > 0
            }) {
                eprintln!("{unseen}: nothing was compared, though Weaviate holds objects: the ledger has none of them");
            }
            if let Some(behind) = classes(&|copied| !copied.caught_up()) {
                eprintln!("{behind}: Weaviate holds a different number of objects than the import has accounted for; it was written to during the run; run again to catch up");
            }
            if let Some(touched) = classes(&|copied| !copied.untouched()) {
                eprintln!("{touched}: the collection holds objects that are not as the import left them, written, changed or deleted by something else; they were left as they are, and running again will not change that");
            }
            Ok(match report.outcome(strict) {
                vellev::import::Outcome::Settled => ExitCode::SUCCESS,
                vellev::import::Outcome::Behind => ExitCode::from(BEHIND),
                vellev::import::Outcome::Unsettled => ExitCode::FAILURE,
            })
        }
        Command::Import(Import::Finalise {
            to,
            key,
            tenant,
            classes,
            stall_secs,
        }) => {
            let client = vellev_client::Client::connect(&[&to], &key, Default::default())?;
            let patient = client
                .tenant(&tenant)
                .patient(Duration::from_secs(stall_secs));
            let run = vellev::import::finalise(&patient, &classes);
            let ended = telling_of_waits(&client, run)
                .await
                .wrap_err("ending the import stopped; what was ended stays ended")?;
            println!("{}", serde_json::to_string_pretty(&ended)?);
            Ok(ExitCode::SUCCESS)
        }
        Command::Health { url, timeout_secs } => {
            let client = vellev_client::Client::new(&url, Duration::from_secs(timeout_secs))?;
            match client.live().await {
                Ok(()) => Ok(ExitCode::SUCCESS),
                Err(err) => {
                    eprintln!("{err}");
                    Ok(ExitCode::FAILURE)
                }
            }
        }
    }
}

/// Reach Postgres, however long it takes, and then serve from the node.
/// A node that gave up would be restarted into the same outage.
async fn start(mut config: Config, store: ObjectBlobs, app: App, port: u16) {
    let mut wait = Duration::from_secs(1);
    loop {
        match config.node(store.clone(), port).await {
            Ok(node) => {
                // The pool has what it needs of it from here on.
                config.database_url.zeroize();
                vellev::server::start_once_sound(&app, Arc::new(node)).await;
                tracing::info!("vellev ready");
                return;
            }
            Err(error) => tracing::warn!(error = %format!("{error:#}"), ?wait, "not ready yet"),
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(Duration::from_secs(10));
    }
}

/// How many times the process has been asked to stop, counted as it is
/// asked: SIGTERM is what ECS and Swarm send on a rolling deploy; SIGINT is
/// ctrl-c.
fn stop_requests() -> std::io::Result<watch::Receiver<usize>> {
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    let (ask, requests) = watch::channel(0);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(()) = term.recv() => {}
                Some(()) = int.recv() => {}
                else => return,
            }
            ask.send_modify(|asked| *asked += 1);
        }
    });
    Ok(requests)
}

/// Resolves once the process has been asked to stop `times` times.
async fn asked(mut requests: watch::Receiver<usize>, times: usize) {
    if requests.wait_for(|asked| *asked >= times).await.is_err() {
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    fn import(more: &[&str]) -> Result<Cli, clap::Error> {
        let always = "vellev import weaviate --from http://weaviate --key k --tenant acme";
        Cli::try_parse_from(always.split(' ').chain(more.iter().copied()))
    }

    /// Each signal counted, so that a second asks for more than the first.
    #[tokio::test]
    async fn every_sigterm_or_sigint_is_a_request_to_stop() {
        let requests = stop_requests().unwrap();
        let within = Duration::from_secs(10);
        for (raised, times) in [(libc::SIGTERM, 1), (libc::SIGINT, 2)] {
            assert!(
                tokio::time::timeout(Duration::from_millis(100), asked(requests.clone(), times))
                    .await
                    .is_err(),
                "not asked {times} times before the signal"
            );
            // SAFETY: both signals have handlers, registered above.
            assert_eq!(unsafe { libc::raise(raised) }, 0);
            tokio::time::timeout(within, asked(requests.clone(), times))
                .await
                .expect("the signal is counted");
        }
    }

    #[test]
    fn the_command_line_is_well_formed() {
        Cli::command().debug_assert();
    }

    /// A supervisor names the pipe it hands the database and keys over on;
    /// the node then needs neither on its command line or environment. A
    /// node too old to know the flag refuses it at once.
    #[test]
    fn a_node_takes_its_secrets_from_a_named_pipe() {
        let cli = Cli::try_parse_from([
            "vellev",
            "serve",
            "--store",
            "memory://",
            "--secrets-fd",
            "3",
        ])
        .unwrap();
        let Command::Serve(serve) = cli.command else {
            panic!("not serve")
        };
        assert_eq!(serve.secrets_fd, Some(3));
    }

    #[test]
    fn what_is_unknown_is_deleted_only_on_the_word_of_a_sole_writer() {
        assert!(import(&[]).is_ok());
        assert!(import(&["--sole-writer"]).is_ok());
        assert!(import(&["--sole-writer", "--delete-unknown"]).is_ok());
        assert!(import(&["--other-writers"]).is_ok());
        assert!(import(&["--delete-unknown"]).is_err());
        // Something else having written, nothing is deleted for being
        // unknown, in whichever order it is said.
        for said in [
            ["--other-writers", "--delete-unknown"],
            ["--delete-unknown", "--other-writers"],
            ["--sole-writer", "--other-writers"],
        ] {
            assert!(import(&said).is_err(), "{said:?}");
        }
        let all = ["--sole-writer", "--delete-unknown", "--other-writers"];
        assert!(import(&all).is_err());
    }
}
