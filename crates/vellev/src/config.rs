//! Building a node from what its operator configures.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use eyre::{bail, eyre, Result, WrapErr};
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use vellev_core::{NodeId, TenantId};
use vellev_embed::Embedders;
use vellev_node::{Node, RequestBounds, Served, Settings};

use crate::database_url;
use crate::memory::MemoryFiles;
use crate::server::Limits;
use object_store::aws::AmazonS3ConfigKey;
use object_store::{BackoffConfig, ClientConfigKey, RetryConfig};
use vellev_storage::blobs::{Blobs, CachedBlobs, ObjectBlobs};
use vellev_storage::budget::CacheMax;
use vellev_storage::coordinator::{Bounded, PostgresCoordinator};
use vellev_storage::format::{DEFAULT_MAX_FORMAT, FORMAT_VERSION};
use vellev_storage::{Disk, Transfers};

/// `VELLEV_TENANT_MEMORY_PERCENT` where it is not set. Measured with one
/// tenant of one layout of segments, opened alone on a 2 GiB node (DW-1052).
/// Two large tenants opening together are not measured, a tenant already over
/// its share is not helped, and that it holds on larger nodes is assumed.
pub const DEFAULT_TENANT_MEMORY_PERCENT: u8 = 25;

#[derive(Clone, clap::Args)]
pub struct Config {
    /// Postgres, for the record of who writes each tenant and how far.
    /// Required, unless a supervisor hands it over on a pipe
    /// (`--secrets-fd`), in which case it must not also be given here.
    #[arg(
        long,
        env = "VELLEV_DATABASE_URL",
        hide_env_values = true,
        default_value = ""
    )]
    pub database_url: String,
    #[arg(long, env = "VELLEV_DATABASE_CONNECTIONS", default_value_t = 8)]
    pub database_connections: u32,
    /// How long any one request to Postgres may go unanswered, in seconds,
    /// before it is given up as failed. A commit gets the lesser of this and
    /// a quarter of the lease. To bound statements on the server too, set
    /// `statement_timeout` for the role, or with `options` in the URL.
    #[arg(long, env = "VELLEV_DATABASE_TIMEOUT_SECS", default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=3600))]
    pub database_timeout_secs: u64,
    /// Where data is kept: `s3://bucket`, with the usual AWS variables for
    /// region, endpoint and credentials; `file:///path`; or `memory://`.
    #[arg(long, env = "VELLEV_STORE")]
    pub store: String,
    /// A local directory to keep fetched data files in. Vectors are read
    /// in place from it; a node without one holds every vector in memory.
    #[arg(long, env = "VELLEV_CACHE_DIR")]
    pub cache_dir: Option<PathBuf>,
    /// The most the cache directory may take: bytes (`1073741824`), a size
    /// with a unit (`64GiB`, `500MB`) or a share of the size of the disk the
    /// directory is on (`50%`, the default). Once it is reached the files
    /// read least recently are deleted, unless a search is using them, and a
    /// file there is no room for is not copied: it is read from the store
    /// each time. There is no "unlimited". Merges' spills, files lent for
    /// want of room and files a search holds open after their names are
    /// gone count inside the limit though they are never deleted, so a
    /// large merge leaves the cache less room. Set it below what the disk
    /// can spare.
    /// The node does not start where the directory's file system has no
    /// file locks (NFS, some FUSE mounts), as it could not tell which files
    /// are in use. Applies only with `--cache-dir`.
    #[arg(long, env = "VELLEV_CACHE_MAX", default_value = "50%", value_parser = parse_cache_max)]
    pub cache_max: CacheMax,
    /// The public keys whose identity tokens are trusted, as KID=X separated
    /// by commas, X being the Ed25519 key in unpadded base64url as a JWK's
    /// `x` holds it. A read of a collection with an access rule made with a
    /// tenant's key sees only what the token's person may.
    #[arg(long, env = "VELLEV_IDENTITY_KEYS", value_delimiter = ',')]
    pub identity_keys: Vec<String>,
    /// The admin keys, separated by commas: each reaches every tenant and
    /// alone may create, drop and list tenants and issue their keys. A key
    /// that reaches one tenant is issued through the API. With
    /// `--secrets-fd` they come on the pipe, and must not also be given
    /// here.
    #[arg(
        long,
        env = "VELLEV_API_KEYS",
        hide_env_values = true,
        value_delimiter = ','
    )]
    pub api_keys: Vec<String>,
    /// What each admin key is called in the audit log, in the order of
    /// `VELLEV_API_KEYS`, separated by commas; fewer names than keys, or an
    /// empty one, leaves the rest as `admin-N`, N their place in the list.
    /// A name is at most 32 characters of `a-z`, `0-9`, `-` and `_`, and no
    /// two are the same. Names are not secret, so this one is given as any
    /// other setting, with `--secrets-fd` as well. Naming each key is
    /// advised: an unnamed key's label moves if the list is reordered.
    #[arg(long, env = "VELLEV_API_KEY_NAMES", value_delimiter = ',')]
    pub api_key_names: Vec<String>,
    /// The most results a search or a page may ask for.
    #[arg(long, env = "VELLEV_MAX_LIMIT", default_value_t = 1_000, value_parser = clap::value_parser!(u32).range(1..))]
    pub max_limit: u32,
    /// The most bytes a request's body may have.
    #[arg(long, env = "VELLEV_MAX_BODY_BYTES", default_value_t = 32 * 1024 * 1024)]
    pub max_body_bytes: usize,
    /// The most reads answered at once; more are turned away, to be asked
    /// again. Each takes one of the runtime's 512 threads for work off the
    /// async ones, of which loading and building take up to 128 and
    /// commits need the rest.
    #[arg(long, env = "VELLEV_READS_AT_ONCE", default_value_t = 256, value_parser = clap::value_parser!(u32).range(1..=320))]
    pub reads_at_once: u32,
    /// How many milliseconds a read waits for its turn, when as many are
    /// being answered as are at once, before it is turned away.
    #[arg(long, env = "VELLEV_READS_WAIT_MS", default_value_t = 500, value_parser = clap::value_parser!(u64).range(0..=60_000))]
    pub reads_wait_ms: u64,
    /// How many whole vectors files are read or fetched into the cache
    /// directory at once, the rest waiting their turn.
    #[arg(long, env = "VELLEV_CACHE_LOADS", default_value_t = 2, value_parser = clap::value_parser!(u32).range(1..=64))]
    pub cache_loads: u32,
    /// Where local embedding models are kept once fetched, unless
    /// `HF_HOME` is set, which what fetches them uses instead.
    #[arg(
        long,
        env = "VELLEV_MODEL_DIR",
        default_value = "/var/lib/vellev/models"
    )]
    pub model_dir: PathBuf,
    /// The embedding endpoints a collection may name, separated by commas.
    /// Those given a key below may be named too.
    #[arg(long, env = "VELLEV_EMBEDDING_URLS", value_delimiter = ',')]
    pub embedding_urls: Vec<String>,
    /// A bearer token for each embedding endpoint that wants one, as
    /// `url=token`, separated by commas. The token is all that follows the
    /// first `=`.
    #[arg(
        long,
        env = "VELLEV_EMBEDDING_KEYS",
        hide_env_values = true,
        value_delimiter = ','
    )]
    pub embedding_keys: Vec<String>,
    /// The node's own local embedding model, which a collection may
    /// always name as the one it embeds with. A place is kept for it
    /// among those loaded, and it stays loaded. Empty, the node has none.
    #[arg(
        long,
        env = "VELLEV_LOCAL_MODEL",
        default_value = vellev_embed::DEFAULT_LOCAL_MODEL
    )]
    pub local_model: String,
    /// The other local embedding models collections may be made with,
    /// by name and separated by commas.
    #[arg(long, env = "VELLEV_LOCAL_MODELS_ALLOWED", value_delimiter = ',')]
    pub local_models_allowed: Vec<String>,
    /// The regions collections may embed through Bedrock in, separated
    /// by commas: by default the node's own, `AWS_REGION` or
    /// `AWS_DEFAULT_REGION`, if it has one. The node's calls to Bedrock
    /// are shared equally among them.
    #[arg(long, env = "VELLEV_BEDROCK_REGIONS", value_delimiter = ',')]
    pub bedrock_regions: Option<Vec<String>>,
    /// The most local embedding models loaded at once, the node's own
    /// among them. Each takes about a gigabyte while it runs.
    #[arg(long, env = "VELLEV_LOCAL_MODELS", default_value_t = vellev_embed::LOCAL_MODELS as u64, value_parser = clap::value_parser!(u64).range(1..=64))]
    pub local_models: u64,
    /// How long a local embedding model other than the node's own may go
    /// unused before it is let go, in seconds.
    #[arg(long, env = "VELLEV_LOCAL_MODEL_IDLE_SECS", default_value_t = vellev_embed::LOCAL_MODEL_IDLE.as_secs(), value_parser = clap::value_parser!(u64).range(1..))]
    pub local_model_idle_secs: u64,
    /// The threads a local embedding model runs on at most. By default it
    /// takes all of the node's cores but one; a lower number leaves more
    /// of them to searches while the node embeds.
    #[arg(long, env = "VELLEV_LOCAL_THREADS", value_parser = clap::value_parser!(u64).range(1..=1024))]
    pub local_threads: Option<u64>,
    /// How long an embedding model is given to answer a search, in
    /// seconds; a search it has not answered by then is `unavailable`.
    /// Two minutes at the most, which is what it was before it was ten
    /// seconds: a search kept longer holds one of the node's reads for
    /// longer than a client waits.
    #[arg(long, env = "VELLEV_EMBED_QUERY_SECS", default_value_t = vellev_embed::QUERY_WITHIN.as_secs(), value_parser = clap::value_parser!(u64).range(1..=120))]
    pub embed_query_secs: u64,
    /// How long an embedding model may go without making a vector for
    /// anyone, while it is not loading, before a write that waits on it
    /// is `unavailable`, in seconds: not how long the write may take.
    #[arg(long, env = "VELLEV_EMBED_DOCUMENTS_SECS", default_value_t = vellev_embed::DOCUMENTS_WITHIN.as_secs(), value_parser = clap::value_parser!(u64).range(1..))]
    pub embed_documents_secs: u64,
    /// Where other nodes can reach this one, so that a request for a tenant
    /// this node holds can be sent on to it: this node's own address, never
    /// a load balancer's. By default this host's name and the port
    /// listened on.
    #[arg(long, env = "VELLEV_ADVERTISE_URL")]
    pub advertise_url: Option<String>,
    /// How long the node's hold on a tenant lasts, in seconds.
    #[arg(long, env = "VELLEV_LEASE_SECS", default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=3600))]
    pub lease_secs: u64,
    /// A tenant with this many rows written since its last checkpoint is
    /// flushed.
    #[arg(long, env = "VELLEV_FLUSH_ROWS", default_value_t = 50_000)]
    pub flush_rows: usize,
    /// The most rows a tenant holds unflushed: once it holds them, as its
    /// flushes fail or fall behind, a write is refused with 429 and a
    /// Retry-After until one goes through. Writes let through at once may
    /// pass it by what they carry. Four times `VELLEV_FLUSH_ROWS` unless
    /// set, and no fewer than it.
    #[arg(long, env = "VELLEV_BACKLOG_ROWS")]
    pub backlog_rows: Option<usize>,
    /// How long after a failed flush the next is tried, at the least, in
    /// milliseconds: twice as long after each that fails in a row, up to
    /// 64 times this.
    #[arg(long, env = "VELLEV_FLUSH_BACKOFF_MS", default_value_t = 1_000, value_parser = clap::value_parser!(u64).range(1..=600_000))]
    pub flush_backoff_ms: u64,
    /// The most tenants the node keeps a list of, the most lately served
    /// first, in its cache directory, to open copies of as it starts again
    /// before anyone reads them; 0, or no cache directory, to keep none.
    #[arg(long, env = "VELLEV_WARM_TENANTS", default_value_t = 16, value_parser = clap::value_parser!(u64).range(0..=1_024))]
    pub warm_tenants: u64,
    /// How far back a tenant may be restored unless it is set otherwise for
    /// it, in seconds. What a restore that far back needs is kept.
    #[arg(long, env = "VELLEV_RESTORE_WINDOW_SECS", default_value_t = 14 * 24 * 60 * 60)]
    pub restore_window_secs: u64,
    /// Where tenants are backed up to, as `VELLEV_STORE` names a store;
    /// best a bucket of its own. Without one nothing is backed up.
    #[arg(long, env = "VELLEV_BACKUP_STORE")]
    pub backup_store: Option<String>,
    /// How often each tenant is backed up, in seconds.
    #[arg(long, env = "VELLEV_BACKUP_EVERY_SECS", default_value_t = 24 * 60 * 60)]
    pub backup_every_secs: u64,
    /// How long a backup is kept, in seconds; a tenant's newest always is.
    #[arg(long, env = "VELLEV_BACKUPS_KEPT_SECS", default_value_t = 35 * 24 * 60 * 60)]
    pub backups_kept_secs: u64,
    /// How backups are thinned as they age, in place of keeping all of them
    /// for `VELLEV_BACKUPS_KEPT_SECS`: tiers of `until:every`, in seconds,
    /// separated by commas. A backup younger than a tier's `until` is kept
    /// one to each `every`, or all of them for 0; none past the last
    /// `until`. `86400:0,604800:3600,3024000:86400` keeps every backup for
    /// a day, one an hour to a week, one a day to 35 days. Off unless
    /// set; a tenant's newest backup, and its newest holding data, are
    /// kept whatever the tiers say.
    #[arg(long, env = "VELLEV_BACKUP_TIERS")]
    pub backup_tiers: Option<String>,
    /// Whether this node looks for tenants due a backup of its own accord.
    /// Off, it backs a tenant up only when asked to, and purges removed
    /// tenants as any node does: for a cluster whose backups are to be
    /// taken by some of its nodes and not others.
    #[arg(long, env = "VELLEV_BACKUPS_SCHEDULED", default_value_t = true, action = clap::ArgAction::Set)]
    pub backups_scheduled: bool,
    /// Ship each commit of the tenants this node serves to the backup store
    /// as it is made (DW-668), where every node registered runs a release
    /// that keeps what is not yet shipped from being forgotten or cleaned.
    /// Needs `VELLEV_BACKUP_STORE`. Off unless set.
    #[arg(long, env = "VELLEV_BACKUP_SHIPPING", default_value_t = false, action = clap::ArgAction::Set)]
    pub backup_shipping: bool,
    /// Work out what a clean-up of the shipped log could delete, and report
    /// it in metrics and the log, keeping points restorable at least this
    /// long, in seconds (DW-668, step 1). **Nothing is deleted**: this is a
    /// report. Needs shipping and a backup store; at least twice
    /// `VELLEV_BACKUP_EVERY_SECS`. Off unless set.
    #[arg(long, env = "VELLEV_BACKUP_LOG_PLAN_SECS")]
    pub backup_log_plan_secs: Option<u64>,
    /// How often one tenant is planned, in seconds: at least 300.
    #[arg(long, env = "VELLEV_BACKUP_LOG_PLAN_EVERY_SECS", default_value_t = 3600, value_parser = clap::value_parser!(u64).range(300..=7 * 24 * 60 * 60))]
    pub backup_log_plan_every_secs: u64,
    /// How long a node's claim to back a tenant up or restore it lasts
    /// unless renewed, in seconds: a node that dies holding one blocks the
    /// tenant's backups and restores for no longer. A third of it must
    /// outlast one request to object storage, tries and all
    /// (`VELLEV_STORE_TIMEOUT_SECS` and the rest), and the half minute the
    /// store is given to apply a request the node gave up, so it is at
    /// least three times the two together: 10 minutes 51 seconds as a node
    /// is set up by default.
    #[arg(long, env = "VELLEV_BACKUP_CLAIM_SECS", default_value_t = 15 * 60, value_parser = clap::value_parser!(u64).range(1..=24 * 60 * 60))]
    pub backup_claim_secs: u64,
    /// How long after a tenant is removed its files, backups and cached
    /// copies are deleted, in seconds; it cannot be made again until then.
    /// With a backup store it is no sooner than `VELLEV_BACKUP_CLAIM_SECS`.
    #[arg(long, env = "VELLEV_PURGE_AFTER_SECS", default_value_t = 10 * 60)]
    pub purge_after_secs: u64,
    /// How long one try of a request to object storage may go unanswered, in
    /// seconds, before the time a part takes at
    /// `VELLEV_STORE_MIN_BYTES_PER_SEC` is added. A request that fails in a
    /// way worth trying again is tried up to three times more, a second at
    /// most between tries, and after a timeout only if it is safe to
    /// repeat; it is given up once all that could have run out.
    #[arg(long, env = "VELLEV_STORE_TIMEOUT_SECS", default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=3600))]
    pub store_timeout_secs: u64,
    /// The slowest the link to object storage is expected to carry a part,
    /// in bytes a second: a try that moves a part slower than this, past
    /// `VELLEV_STORE_TIMEOUT_SECS`, is given up. By default a mebibyte a
    /// second, about 8 Mbit/s, below which a node is not supported.
    #[arg(long, env = "VELLEV_STORE_MIN_BYTES_PER_SEC", default_value_t = 1024 * 1024, value_parser = clap::value_parser!(u64).range(1..))]
    pub store_min_bytes_per_sec: u64,
    /// The size of the parts a file larger than it goes up to object
    /// storage in, and comes down in, in MiB: from 5 to 5120, as S3 takes
    /// for every part but the last. A file may have at most 10,000 parts,
    /// so 16 MiB parts carry files up to 156 GiB. A merge whose vectors are
    /// gathered in the cache directory holds a part of them in memory as
    /// they go up, rounded up to whole 4 MiB pieces, and 4 MiB more, or all
    /// of them if that is less: larger parts cost a merge that much more
    /// memory at its peak.
    #[arg(long, env = "VELLEV_UPLOAD_PART_MIB", default_value_t = 16, value_parser = clap::value_parser!(u64).range(5..=5120))]
    pub upload_part_mib: u64,
    /// How much longer than a tenant's restore window its files that
    /// nothing reaches any more, such as segments a merge replaced, are
    /// kept before they are deleted, in seconds: at least 900, fifteen
    /// minutes, and at least three times what one request to object
    /// storage may take with its tries, or the node does not start. It is
    /// all that keeps a file a restore within the window names from being
    /// deleted, where a file is written a little before it is committed
    /// (the tries to upload it, its copy to local disk and three tries to
    /// commit), a restore waits up to a minute for a clean-up to settle what
    /// it deletes, and the clocks of the node, the store and Postgres differ.
    /// The least covers a node set up near its defaults and no more: raise
    /// this with `VELLEV_LEASE_SECS` and `VELLEV_DATABASE_TIMEOUT_SECS`,
    /// and with both, as one alone may change nothing, to more than one
    /// request to the store plus three times the lesser of a quarter of
    /// the lease and the database timeout, plus up to fifteen seconds in
    /// which a failed upload is tried again and some twenty seconds for
    /// the file's copy to local disk, with room to spare. Nor does it
    /// cover a head file of more than one part (`VELLEV_UPLOAD_PART_MIB`),
    /// a reader still fetching a segment of several parts under a short
    /// restore window of the tenant's own, a clock wrong by more than it,
    /// or a flush or merge that takes longer than it. Cleaning up by the
    /// commits Postgres still holds instead of by time is DW-681, with
    /// DW-668.
    #[arg(long, env = "VELLEV_GRACE_SECS", default_value_t = 60 * 60, value_parser = clap::value_parser!(u64).range(vellev_node::LEAST_GRACE.as_secs()..))]
    pub grace_secs: u64,
    /// How long a tenant this node writes for may go unused before it is
    /// let go, its memory given back, in seconds.
    #[arg(long, env = "VELLEV_TENANT_IDLE_SECS", default_value_t = 15 * 60)]
    pub tenant_idle_secs: u64,
    /// The most queries a second one tenant may ask of a node; unlimited
    /// if unset. A tenant asking more is answered 429 with Retry-After.
    #[arg(long, env = "VELLEV_TENANT_QUERIES_PER_SECOND")]
    pub tenant_queries_per_second: Option<f64>,
    /// The most objects a second one tenant may write through a node;
    /// unlimited if unset.
    #[arg(long, env = "VELLEV_TENANT_WRITES_PER_SECOND")]
    pub tenant_writes_per_second: Option<f64>,
    /// About how many megabytes the tenants a node holds may take in
    /// memory together; past it the least recently used are let go. Where
    /// only what loading took puts the node over, tenants used of late or
    /// last are kept, and it can stay over. Unbounded if unset. Vectors read
    /// in place from the cache directory do not count, being the operating
    /// system's to page out.
    #[arg(long, env = "VELLEV_MEMORY_MB")]
    pub memory_mb: Option<usize>,
    /// About how many megabytes of unflushed rows the node holds across its
    /// tenants: past half of it the tenants holding the most are flushed
    /// early, and at all of it writes are refused (429) until a flush frees
    /// room. Unset, an eighth of the cgroup's `memory.max`, or no bound
    /// where the cgroup has no limit. 0 for no bound.
    #[arg(long, env = "VELLEV_UNFLUSHED_MB")]
    pub unflushed_mb: Option<usize>,
    /// About how many megabytes the writes waiting for their commit may
    /// hold on the node, from before their bodies are read: past it a write
    /// waits a while or is refused (429), and one larger than all of it is
    /// refused (413). Unset, a sixteenth of the smaller of the cgroup's
    /// `memory.max` and the machine's memory, or 128 MiB where neither can
    /// be read. 0 for no bound.
    #[arg(long, env = "VELLEV_WAITING_WRITES_MB")]
    pub waiting_writes_mb: Option<usize>,
    /// The least speed, in KiB a second, at which the body of any request
    /// but a query must arrive while the node keeps a bound on waiting
    /// writes: one that has taken longer than ten seconds and what has
    /// arrived of it at this
    /// speed is refused (408). 0 for no least speed.
    #[arg(long, env = "VELLEV_LEAST_BODY_KIB_PER_SECOND", default_value_t = 256)]
    pub least_body_kib_per_second: usize,
    /// The share, from 0 to 1, of vector searches that are run again,
    /// exactly, in the background, and the nearest ten each found compared:
    /// the recall of real queries, reported per tenant and collection (see
    /// the README). 0, the default, samples nothing and starts nothing. The
    /// exact run is one thread that takes about a tenth of one core's time
    /// and holds a partition for a fraction of a millisecond at a time.
    #[arg(long, env = "VELLEV_RECALL_SAMPLE", default_value_t = 0.0, value_parser = share)]
    pub recall_sample: f64,
    /// The most bytes of vectors one sample's exact run looks at; a
    /// tenant's collection with more is not sampled (it is counted as
    /// `too_large`).
    #[arg(long, env = "VELLEV_RECALL_SAMPLE_MAX_BYTES", default_value_t = 4 * 1024 * 1024 * 1024, value_parser = clap::value_parser!(u64).range(1..))]
    pub recall_sample_max_bytes: u64,
    /// The bytes all merge builds together may hold. Each build's merges
    /// are kept small enough to fit its share. Unset, no limit.
    #[arg(long, env = "VELLEV_MERGE_BUILD_BYTES", value_parser = clap::value_parser!(u64).range(1..))]
    pub merge_build_bytes: Option<u64>,
    /// How many merges are built at once. Unset, as many as
    /// VELLEV_MERGE_BUILD_BYTES gives room for, or 2 without it.
    #[arg(long, env = "VELLEV_MERGE_BUILDS", value_parser = clap::value_parser!(u32).range(1..=1024))]
    pub merge_builds: Option<u32>,
    /// The hard memory line, as a percentage of the cgroup's `memory.max`:
    /// while the node's anonymous memory is at or past it, merges are
    /// stopped, the one planned last first, and its tenant is let go if
    /// nothing is using it. 50 to 99, or 0 for no line; none either where the
    /// cgroup has no limit.
    #[arg(long, env = "VELLEV_MEMORY_HARD_LINE_PERCENT", default_value_t = 85, value_parser = hard_line_percent)]
    pub memory_hard_line_percent: u8,
    /// The most one tenant's data may take in memory, loaded and unflushed,
    /// as a percentage of the cgroup's `memory.max`: a write that would take
    /// it past is refused with `over_capacity` (507). 1 to 99, or 0 for no
    /// such line; none either where the cgroup has no limit. It limits one
    /// tenant's size, and is no promise that a node can open what it holds:
    /// see [`DEFAULT_TENANT_MEMORY_PERCENT`].
    #[arg(long, env = "VELLEV_TENANT_MEMORY_PERCENT", default_value_t = DEFAULT_TENANT_MEMORY_PERCENT, value_parser = clap::value_parser!(u8).range(0..=99))]
    pub tenant_memory_percent: u8,
    /// The tenants this node serves, by id, comma separated; `*`, the
    /// default, for every one. A request for any other is refused with
    /// `not_served_here` (421), read or write, and is sent on to no other
    /// node: the node never holds, follows or backs up a tenant it does
    /// not serve.
    #[arg(
        long,
        env = "VELLEV_TENANTS",
        value_delimiter = ',',
        default_value = "*"
    )]
    pub tenants: Vec<String>,
    /// The newest file format this node raises the cluster's to, so that
    /// the release before can still read everything if this one is rolled
    /// back. Raise it once every node runs the release that reads it and
    /// rollback is no longer wanted. Once any node raises the cluster's
    /// format, every node writes it; see docs/compatibility.md.
    #[arg(
        long,
        env = "VELLEV_MAX_FORMAT",
        default_value_t = DEFAULT_MAX_FORMAT,
        value_parser = clap::value_parser!(u16).range(1..=i64::from(FORMAT_VERSION))
    )]
    pub max_format: u16,
    /// How long a node told to stop keeps serving while it reports not
    /// ready, in seconds, so that whatever routes requests to it stops
    /// before it closes its port: Docker Swarm's routing mesh and load
    /// balancers that check `/health/ready` need a few seconds. ECS stops
    /// sending before it signals, so none is needed there.
    #[arg(long, env = "VELLEV_STOP_DELAY_SECS", default_value_t = 0)]
    pub stop_delay_secs: u64,
    /// How long the node then waits, in seconds, at each of four waits: for
    /// requests in flight to finish while it refuses new ones, for those it
    /// then cuts to be dropped, for its port to close once it has let go of
    /// its tenants, and for the aborts of uploads the stop cut off. It lets go
    /// of its tenants by the delay and twice this, with the time that takes;
    /// it is done by the delay and four times this. Keep the platform's own
    /// grace period (ECS `stopTimeout`, Swarm `stop_grace_period`) over the
    /// delay and twice this, with the time letting go takes, so that it lets
    /// go of its tenants before it is killed, and over the delay and four
    /// times this so that it aborts what it cut off too.
    #[arg(long, env = "VELLEV_DRAIN_SECS", default_value_t = 20)]
    pub drain_secs: u64,
}

/// How a node talks to object storage: how large the parts are that a large
/// file goes up and comes down in, and how long one try of a request may
/// take, which is `floor` and as long again as a part takes at
/// `bytes_per_second`, the slowest the link is expected to be.
#[derive(Debug, Clone, Copy)]
struct StoreClient {
    floor: Duration,
    bytes_per_second: u64,
    part_bytes: usize,
}

/// How many times the store client tries a request again after the first
/// try fails in a way worth trying again. It tries again after a timeout
/// only a request that is safe to repeat.
const STORE_RETRIES: u32 = 3;
/// The longest wait between two tries.
const STORE_BACKOFF: Duration = Duration::from_secs(1);

impl StoreClient {
    /// How long one try of a request may take: a part moved at the slowest
    /// the link is expected to be, past the floor. Every request gets as
    /// long, the client having one timeout for all.
    fn try_within(&self) -> Duration {
        let part = self.part_bytes as u64 * 1_000 / self.bytes_per_second.max(1);
        self.floor + Duration::from_millis(part)
    }

    /// How the client tries a request again: [`STORE_RETRIES`] times, never
    /// starting a try once every try could have run out.
    fn retry(&self) -> RetryConfig {
        RetryConfig {
            backoff: BackoffConfig {
                init_backoff: Duration::from_millis(100),
                max_backoff: STORE_BACKOFF,
                base: 2.0,
            },
            max_retries: STORE_RETRIES as usize,
            retry_timeout: self.transfers().request_within,
        }
    }

    /// `builder` set up to give each try up after [`Self::try_within`], to
    /// connect within five seconds, and to try again as [`Self::retry`]
    /// says. Every other setting it was given, from the environment or
    /// otherwise, stays as it was.
    fn configured(&self, builder: AmazonS3Builder) -> AmazonS3Builder {
        let millis = |duration: Duration| format!("{}ms", duration.as_millis());
        let client = |key| AmazonS3ConfigKey::Client(key);
        builder
            .with_config(client(ClientConfigKey::Timeout), millis(self.try_within()))
            .with_config(
                client(ClientConfigKey::ConnectTimeout),
                millis(Duration::from_secs(5)),
            )
            .with_retry(self.retry())
    }

    /// Transfers in parts of `part_bytes`, each request given up once every
    /// try the client may make of it, and every wait between, could have run
    /// out: it is reached when each try of a request safe to repeat times
    /// out.
    fn transfers(&self) -> Transfers {
        Transfers {
            part_bytes: self.part_bytes,
            request_within: self.try_within() * (STORE_RETRIES + 1) + STORE_BACKOFF * STORE_RETRIES,
        }
    }
}

impl Default for StoreClient {
    fn default() -> Self {
        Self {
            floor: Duration::from_secs(30),
            bytes_per_second: 1024 * 1024,
            part_bytes: 16 * 1024 * 1024,
        }
    }
}

/// The variables of `env` that are text, as the process's own are given:
/// one that is not is nothing a store is set up by, and is passed over.
fn text(
    env: impl IntoIterator<Item = (OsString, OsString)>,
) -> impl Iterator<Item = (String, String)> {
    env.into_iter()
        .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
}

/// An S3 store's builder for `url`, set up from the `AWS_` variables of
/// `env`, as `AmazonS3Builder::from_env` sets one up from the process's, and
/// then as `client` says. A file is created only once by `If-None-Match: *`
/// whatever `AWS_CONDITIONAL_PUT` says: not by a lock table of its own, nor
/// not at all.
fn s3(
    url: &str,
    client: StoreClient,
    env: impl IntoIterator<Item = (String, String)>,
) -> AmazonS3Builder {
    let from_env = env
        .into_iter()
        .filter(|(key, _)| key.starts_with("AWS_"))
        .filter_map(|(key, value)| Some((key.to_ascii_lowercase().parse().ok()?, value)))
        .fold(AmazonS3Builder::new(), |builder, (key, value)| {
            builder.with_config(key, value)
        });
    client
        .configured(from_env)
        .with_url(url)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
}

/// The store a URL names. A bucket is used whole: a path within one would
/// be ignored, and two nodes given different paths would write the same
/// files.
fn store(url: &str, client: StoreClient) -> Result<ObjectBlobs> {
    let transfers = client.transfers();
    if url == "memory://" {
        return Ok(ObjectBlobs::new(Arc::new(InMemory::new())).transferring(transfers));
    }
    if let Some(path) = url.strip_prefix("file://") {
        if !path.starts_with('/') {
            bail!("{url} must name an absolute path, as file:///path");
        }
        std::fs::create_dir_all(path).wrap_err_with(|| format!("creating {path}"))?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(path)?);
        return Ok(ObjectBlobs::on_disk(store, path).transferring(transfers));
    }
    if let Some(bucket) = url.strip_prefix("s3://") {
        if bucket.is_empty() || bucket.trim_end_matches('/').contains('/') {
            bail!("{url} must name a bucket and nothing within it");
        }
        let store = s3(url, client, text(std::env::vars_os())).build()?;
        return Ok(ObjectBlobs::new(Arc::new(store)).transferring(transfers));
    }
    bail!("{url} is not an s3://, file:// or memory:// store")
}

fn endpoint(url: &str) -> String {
    url.trim().trim_end_matches('/').to_string()
}

/// The node's own region of Amazon's, as the AWS tools read it: from
/// `AWS_REGION`, or `AWS_DEFAULT_REGION` if that is unset or blank. Not
/// from a profile, nor from the machine the node runs on.
fn own_region(aws_region: Option<String>, aws_default_region: Option<String>) -> Option<String> {
    [aws_region, aws_default_region]
        .into_iter()
        .flatten()
        .map(|region| region.trim().to_string())
        .find(|region| !region.is_empty())
}

impl Config {
    fn store_client(&self) -> StoreClient {
        StoreClient {
            floor: Duration::from_secs(self.store_timeout_secs),
            bytes_per_second: self.store_min_bytes_per_sec,
            part_bytes: usize::try_from(self.upload_part_mib.saturating_mul(1024 * 1024))
                .unwrap_or(usize::MAX),
        }
    }

    /// The keys callers may present. A node that nobody could call is a
    /// mistake, so none is refused.
    pub fn keys(&self) -> Result<Arc<[String]>> {
        let keys: Arc<[String]> = self
            .api_keys
            .iter()
            .map(|key| key.trim().to_string())
            .filter(|key| !key.is_empty())
            .collect();
        if keys.is_empty() {
            bail!("no API key is configured; set VELLEV_API_KEYS");
        }
        Ok(keys)
    }

    /// What each of [`Self::keys`] is called in the audit log, or why the
    /// names given cannot be used.
    pub fn admin_labels(&self) -> Result<Vec<crate::audit::AdminLabel>> {
        let keys = self.keys()?;
        // A key put where a name belongs would be written to the log as
        // the actor: refused, by place and not by content.
        for (place, name) in self.api_key_names.iter().enumerate() {
            if keys.iter().any(|key| key == name.trim()) {
                bail!(
                    "admin key name {} is an admin key: names are labels for the audit log, and must not hold a key",
                    place + 1
                );
            }
        }
        crate::audit::labels(&self.api_key_names, keys.len())
    }

    fn embedding_keys(&self) -> Result<HashMap<String, String>> {
        self.embedding_keys
            .iter()
            .filter(|pair| !pair.trim().is_empty())
            .map(|pair| {
                let (url, token) = pair
                    .split_once('=')
                    .ok_or_else(|| eyre!("an embedding key must be given as url=token"))?;
                Ok((endpoint(url), token.trim().to_string()))
            })
            .collect()
    }

    /// How the node embeds, which is refused if it could not embed so.
    fn embedding(&self) -> Result<vellev_embed::Settings> {
        let var = |name| std::env::var(name).ok();
        self.embedding_in(own_region(var("AWS_REGION"), var("AWS_DEFAULT_REGION")))
    }

    /// How a node whose own region of Amazon's is `own` embeds.
    fn embedding_in(&self, own: Option<String>) -> Result<vellev_embed::Settings> {
        let named = |names: &[String]| -> Vec<String> {
            let names = names.iter().map(|name| name.trim());
            names
                .filter(|name| !name.is_empty())
                .map(String::from)
                .collect()
        };
        let settings = vellev_embed::Settings {
            cache: self.model_dir.clone(),
            keys: self.embedding_keys()?,
            local_model: named(std::slice::from_ref(&self.local_model)).pop(),
            local_models_allowed: named(&self.local_models_allowed),
            bedrock_regions: match &self.bedrock_regions {
                Some(regions) => named(regions),
                None => named(&own.into_iter().collect::<Vec<_>>()),
            },
            local_models: usize::try_from(self.local_models).unwrap_or(usize::MAX),
            local_model_idle: Duration::from_secs(self.local_model_idle_secs),
            local_threads: self.local_threads.and_then(|n| usize::try_from(n).ok()),
            query_within: Duration::from_secs(self.embed_query_secs),
            documents_within: Duration::from_secs(self.embed_documents_secs),
            ..Default::default()
        };
        settings.checked().map_err(|wrong| eyre!(wrong))?;
        Ok(settings)
    }

    /// The sampler of recall this node is told to run, if any.
    pub fn sampler(&self) -> Option<crate::sampler::Sampler> {
        (self.recall_sample > 0.0)
            .then(|| crate::sampler::Sampler::new(self.recall_sample, self.recall_sample_max_bytes))
    }

    /// What callers may ask of the node, and the store it keeps data in.
    /// Everything that can be wrong without reaching another machine is
    /// found wrong here.
    pub fn checked(&self) -> Result<(Limits, ObjectBlobs)> {
        if self.database_url.trim().is_empty() {
            bail!("no database is configured; set VELLEV_DATABASE_URL");
        }
        // Here, so that a URL refused fails the start.
        database_url::for_driver(&self.database_url)?;
        let keyed = self.embedding_keys()?;
        self.embedding()?;
        let embedding_urls = self
            .embedding_urls
            .iter()
            .map(|url| endpoint(url))
            .filter(|url| !url.is_empty())
            .chain(keyed.into_keys())
            .collect();
        self.served()?;
        if self.purge_after_secs < 2 * self.lease_secs {
            bail!("VELLEV_PURGE_AFTER_SECS must be at least two leases, so a holder lets go first");
        }
        if self
            .backup_store
            .as_deref()
            .map(|url| url.trim_end_matches('/'))
            == Some(self.store.trim_end_matches('/'))
        {
            bail!("tenants cannot be backed up to the store they are kept in");
        }
        self.settings(NodeId::generate("checked"), None)?;
        if let Some(url) = &self.advertise_url {
            let parsed = reqwest::Url::parse(url).ok();
            let usable = parsed.is_some_and(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.host().is_some()
                    && url.path() == "/"
            });
            if !usable {
                bail!("{url} is not an http(s) address other nodes could reach this one at");
            }
        }
        let limits = Limits {
            results: self.max_limit as usize,
            body: self.max_body_bytes,
            embedding_urls,
            reads: self.reads_at_once as usize,
            reads_wait: Duration::from_millis(self.reads_wait_ms),
        };
        Ok((limits, store(&self.store, self.store_client())?))
    }

    /// The cache directory holds the cache and nothing else: its size limit
    /// deletes files in it, and what the node keeps elsewhere (the models, a
    /// `file://` store, a backup store) must not be among them (DW-986).
    fn cache_is_alone(
        &self,
        dir: &std::path::Path,
        hf_home: Option<&std::path::Path>,
    ) -> Result<()> {
        let inside = |kept: &std::path::Path| resolved(kept).starts_with(resolved(dir));
        let stores = [Some(self.store.as_str()), self.backup_store.as_deref()];
        let files = stores
            .into_iter()
            .flatten()
            .filter_map(|url| url.strip_prefix("file://"))
            .map(std::path::Path::new);
        let named = [("VELLEV_MODEL_DIR", self.model_dir.as_path())]
            .into_iter()
            .chain(hf_home.map(|path| ("HF_HOME", path)))
            .chain(files.map(|path| ("a file:// store", path)));
        for (what, path) in named {
            if inside(path) {
                bail!(
                    "{what} ({}) is inside VELLEV_CACHE_DIR ({}), and the cache's size limit \
                     deletes files there: put VELLEV_CACHE_DIR in a directory of its own",
                    path.display(),
                    dir.display()
                );
            }
        }
        Ok(())
    }

    /// The disk the cache directory is on: the one every store shares,
    /// reading and writing as many whole large files at once as is set.
    fn cache_disk(&self) -> Result<Disk> {
        let disk = Disk::shared().clone();
        let disk = disk
            .loading_at_once(self.cache_loads as usize)
            .wrap_err("VELLEV_CACHE_LOADS")?;
        Ok(disk.fetching(&self.store_client().transfers()))
    }

    /// A node over `store`, once Postgres can be reached, reachable by
    /// other nodes at `advertise_url` or else at this host on `port`.
    pub async fn node(&self, store: ObjectBlobs, port: u16) -> Result<Node> {
        let within = Duration::from_secs(self.database_timeout_secs);
        let url = database_url::for_driver(&self.database_url)?;
        let coordinator = PostgresCoordinator::connect(&url, self.database_connections, within)
            .await
            .wrap_err("connecting to Postgres")?;
        let blobs: Arc<dyn Blobs> = Arc::new(store);
        // Marks go to the store itself: nothing of them belongs in a cache.
        let marks = blobs.clone();
        let blobs = match &self.cache_dir {
            Some(dir) => {
                self.cache_is_alone(
                    dir,
                    std::env::var_os("HF_HOME").map(PathBuf::from).as_deref(),
                )?;
                let cached = CachedBlobs::open(blobs, dir).await.on(self.cache_disk()?);
                let cached = cached
                    .limited_to(self.cache_max)
                    .map_err(|error| eyre!("VELLEV_CACHE_MAX: {error}"))?;
                Arc::new(cached)
            }
            None => blobs,
        };
        let embedders = Embedders::new(self.embedding()?);
        let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "vellev".into());
        let address = self
            .advertise_url
            .clone()
            .unwrap_or_else(|| format!("http://{host}:{port}"));
        let backups = self
            .backup_store
            .as_deref()
            .map(|url| self::store(url, self.store_client()))
            .transpose()
            .wrap_err("opening the backup store")?
            .map(|store| Arc::new(store) as Arc<dyn Blobs>);
        let node = NodeId::reachable_at(address.trim_end_matches('/'), &host);
        let mut settings = self.settings(node, backups)?;
        settings.marks = Some(marks);
        match &settings.hard_line {
            Some(line) => tracing::info!(bytes = line.at, "the hard memory line is set"),
            None => tracing::info!("no hard memory line: it is off, or there is no memory.max"),
        }
        match settings.waiting_bytes {
            Some(bytes) => {
                let source = match self.waiting_writes_mb {
                    Some(_) => "as set",
                    None => MemoryFiles::of_this_process().waiting_bytes().1,
                };
                tracing::info!(
                    bytes,
                    source,
                    "the most writes waiting for their commit hold"
                );
            }
            None => tracing::info!("no bound on the writes waiting for their commit"),
        }
        Ok(Node::new(
            Arc::new(Bounded::new(Arc::new(coordinator), within)),
            blobs,
            Arc::new(embedders),
            settings,
        ))
    }

    /// The tenants this node serves, as `VELLEV_TENANTS` lists them:
    /// refused if the list is empty, names a tenant that cannot be, or
    /// has `*` beside anything else.
    fn served(&self) -> Result<Served> {
        let listed: Vec<&str> = self.tenants.iter().map(|name| name.trim()).collect();
        if listed == ["*"] {
            return Ok(Served::Every);
        }
        if listed.contains(&"*") {
            bail!("VELLEV_TENANTS is `*` for every tenant, or a list of tenants, not both");
        }
        let mut served = std::collections::BTreeSet::new();
        for name in listed {
            let tenant = TenantId::new(name).map_err(|wrong| {
                eyre!("VELLEV_TENANTS names {name:?}, which is no tenant: {wrong}")
            })?;
            served.insert(tenant);
        }
        if served.is_empty() {
            bail!("VELLEV_TENANTS lists no tenant; `*` serves every one");
        }
        Ok(Served::Only(served))
    }

    /// How `node` is to run, backing tenants up to `backups` if anywhere:
    /// refused if a node could not run so.
    fn settings(&self, node: NodeId, backups: Option<Arc<dyn Blobs>>) -> Result<Settings> {
        self.settings_reading(node, backups, MemoryFiles::of_this_process())
    }

    /// As [`Self::settings`], the node's memory read from `memory`.
    fn settings_reading(
        &self,
        node: NodeId,
        backups: Option<Arc<dyn Blobs>>,
        memory: MemoryFiles,
    ) -> Result<Settings> {
        let settings = Settings {
            lease: Duration::from_secs(self.lease_secs),
            flush_rows: self.flush_rows,
            merge_build_bytes: self
                .merge_build_bytes
                .map(|bytes| usize::try_from(bytes).unwrap_or(usize::MAX)),
            merge_builds: self.merge_builds.map(|builds| builds as usize),
            backlog_rows: self.backlog_rows,
            flush_backoff: Duration::from_millis(self.flush_backoff_ms),
            warm: self
                .cache_dir
                .as_ref()
                .filter(|_| self.warm_tenants > 0)
                .map(|dir| dir.join("warm-tenants.json")),
            warm_most: self.warm_tenants as usize,
            restore_window: Duration::from_secs(self.restore_window_secs),
            backups,
            backup_every: Duration::from_secs(self.backup_every_secs),
            backups_kept: Duration::from_secs(self.backups_kept_secs),
            backup_tiers: self
                .backup_tiers
                .as_deref()
                .map(backup_tiers)
                .transpose()
                .wrap_err("VELLEV_BACKUP_TIERS cannot be as it is set")?
                .unwrap_or_default(),
            backups_scheduled: self.backups_scheduled,
            shipping: self.backup_shipping,
            log_plan: self.backup_log_plan_secs.map(Duration::from_secs),
            log_plan_every: Duration::from_secs(self.backup_log_plan_every_secs),
            backup_claim: Duration::from_secs(self.backup_claim_secs),
            purge_after: Duration::from_secs(self.purge_after_secs),
            transfers: self.store_client().transfers(),
            request_bounds: RequestBounds {
                store: self.store_client().transfers().request_within,
                coordinator: Duration::from_secs(self.database_timeout_secs),
            },
            grace: Duration::from_secs(self.grace_secs),
            max_format: self.max_format,
            tenant_idle: Duration::from_secs(self.tenant_idle_secs),
            queries_per_second: self.tenant_queries_per_second,
            writes_per_second: self.tenant_writes_per_second,
            memory: self
                .memory_mb
                .map(|megabytes| megabytes.saturating_mul(1024 * 1024)),
            served: self.served()?,
            unflushed_bytes: match self.unflushed_mb {
                Some(0) => None,
                Some(megabytes) => Some(megabytes.saturating_mul(1024 * 1024)),
                None => memory.unflushed_bytes(),
            },
            waiting_bytes: Some(match self.waiting_writes_mb {
                Some(megabytes) => megabytes.saturating_mul(1024 * 1024),
                None => memory.waiting_bytes().0,
            })
            .filter(|bytes| *bytes > 0),
            least_body_speed: self.least_body_kib_per_second.saturating_mul(1024),
            // Read before the line takes the files.
            tenant_capacity: memory.tenant_capacity(self.tenant_memory_percent),
            write_bytes: memory.write_bytes(),
            hard_line: memory.hard_line(self.memory_hard_line_percent),
            ..Settings::new(node)
        };
        if let Some(problem) = settings.request_bounds.grace_problem(settings.grace) {
            bail!("VELLEV_GRACE_SECS cannot be as it is set: {problem}");
        }
        if let Some(problem) = settings.backlog_problem() {
            bail!("VELLEV_BACKLOG_ROWS cannot be as it is set: {problem}");
        }
        if settings.backup_claim >= settings.backup_every {
            bail!(
                "VELLEV_BACKUP_CLAIM_SECS ({}) cannot be as long as VELLEV_BACKUP_EVERY_SECS ({}) \
                 or longer: a tenant's claim would last as long as it takes to come due again",
                settings.backup_claim.as_secs(),
                settings.backup_every.as_secs()
            );
        }
        let claim = settings.backup_claim;
        if let Some(problem) = settings.request_bounds.claim_problem(claim) {
            bail!("VELLEV_BACKUP_CLAIM_SECS cannot be as it is set: {problem}");
        }
        settings
            .check()
            .wrap_err("the node's settings cannot be as they are set")?;
        Ok(settings)
    }
}

/// A share from 0 to 1.
fn share(text: &str) -> Result<f64, String> {
    let share: f64 = text
        .trim()
        .parse()
        .map_err(|_| format!("{text:?} is not a number"))?;
    if share.is_nan() || !(0.0..=1.0).contains(&share) {
        return Err(format!("{text:?} is not between 0 and 1"));
    }
    Ok(share)
}

/// Tiers of `until:every` in seconds, as `VELLEV_BACKUP_TIERS` gives them:
/// each ends later than the one before it, and none steps by more than it
/// lasts.
fn backup_tiers(given: &str) -> Result<Vec<vellev_storage::backups::Tier>> {
    let mut tiers: Vec<vellev_storage::backups::Tier> = Vec::new();
    for tier in given.split(',') {
        let (until, every) = tier
            .split_once(':')
            .ok_or_else(|| eyre!("{tier:?} is not `until:every` in seconds"))?;
        let secs = |what: &str, text: &str| -> Result<Duration> {
            let secs: u64 = text
                .trim()
                .parse()
                .map_err(|_| eyre!("{what} of {tier:?} is not a whole number of seconds"))?;
            Ok(Duration::from_secs(secs))
        };
        let (until, every) = (secs("until", until)?, secs("every", every)?);
        if until.is_zero() {
            bail!("{tier:?} ends at once");
        }
        if every > until {
            bail!("{tier:?} steps by more than it lasts");
        }
        if tiers.last().is_some_and(|last| last.until >= until) {
            bail!("{tier:?} does not end later than the tier before it");
        }
        tiers.push(vellev_storage::backups::Tier { until, every });
    }
    Ok(tiers)
}

/// A share of the memory limit for the hard line: 0, or 50 to 99.
fn hard_line_percent(given: &str) -> Result<u8, String> {
    match given.parse() {
        Ok(percent @ (0 | 50..=99)) => Ok(percent),
        _ => Err("give 50 to 99, or 0 for no line".into()),
    }
}

/// `path` made absolute and with every link in the part of it that exists
/// followed, though the rest, not made yet on a first start, is not: so that
/// what is to lie inside a directory is found to, by whichever name.
fn resolved(path: &std::path::Path) -> PathBuf {
    let absolute = match path.is_absolute() {
        true => path.to_path_buf(),
        false => std::env::current_dir().map_or_else(|_| path.to_path_buf(), |cwd| cwd.join(path)),
    };
    let mut rest = Vec::new();
    let mut here = absolute.as_path();
    loop {
        if let Ok(found) = here.canonicalize() {
            return rest
                .iter()
                .rev()
                .fold(found, |found, part| found.join(part));
        }
        match (here.parent(), here.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name.to_owned());
                here = parent;
            }
            _ => return absolute,
        }
    }
}

/// `--cache-max` as clap reads it.
fn parse_cache_max(text: &str) -> std::result::Result<CacheMax, String> {
    CacheMax::parse(text)
}

#[cfg(test)]
pub(crate) mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct Parsed {
        #[command(flatten)]
        config: Config,
    }

    /// The cache's size limit deletes in its directory: what the node keeps
    /// there for other reasons stops it starting.
    #[test]
    fn a_cache_directory_that_holds_the_models_or_a_store_stops_the_node() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        let inside = cache.join("models");
        let alone = config(&["--model-dir", dir.path().join("models").to_str().unwrap()]);
        assert!(alone.cache_is_alone(&cache, None).is_ok());
        let nested = config(&["--model-dir", inside.to_str().unwrap()]);
        let said = nested.cache_is_alone(&cache, None).unwrap_err().to_string();
        assert!(
            said.contains("VELLEV_MODEL_DIR") && said.contains("directory of its own"),
            "{said}"
        );
        let store = format!("file://{}", cache.join("store").display());
        let mut with_store = config(&[]);
        with_store.store = store;
        assert!(with_store.cache_is_alone(&cache, None).is_err());
        // The image's layout (Dockerfile): the cache and the models are
        // siblings, and a file store in the cache directory, as CI's
        // container once had, is refused while one beside it is not.
        let image_cache = std::path::Path::new("/var/lib/vellev/cache");
        let mut in_image = config(&["--model-dir", "/var/lib/vellev/models"]);
        in_image.store = "file:///var/lib/vellev/cache/store".into();
        assert!(in_image.cache_is_alone(image_cache, None).is_err());
        in_image.store = "file:///var/lib/vellev/store".into();
        assert!(in_image.cache_is_alone(image_cache, None).is_ok());
        // The models are kept under HF_HOME when it is set.
        let hf = config(&[]).cache_is_alone(&cache, Some(&cache.join("hf")));
        assert!(hf.unwrap_err().to_string().contains("HF_HOME"));
        // And a cache directory not made yet is compared as it will be.
        let relative = std::path::Path::new("not-made-yet-cache");
        let under = std::env::current_dir()
            .unwrap()
            .join(relative)
            .join("models");
        let nested = config(&["--model-dir", under.to_str().unwrap()]);
        assert!(nested.cache_is_alone(relative, None).is_err());
    }

    /// The cache is bounded by default, to half of the disk it is on, and
    /// the setting takes bytes, a size or a share; it is never unbounded
    /// (DW-986).
    #[test]
    fn the_cache_is_bounded_to_half_its_disk_unless_set_and_never_unbounded() {
        use vellev_storage::budget::CacheMax;
        assert_eq!(config(&[]).cache_max, CacheMax::Share(50.0));
        assert_eq!(
            config(&["--cache-max", "64GiB"]).cache_max,
            CacheMax::Bytes(64 << 30)
        );
        assert_eq!(
            config(&["--cache-max", "10%"]).cache_max,
            CacheMax::Share(10.0)
        );
        for wrong in ["unlimited", "0", "0%", "150%", ""] {
            let said = Parsed::try_parse_from([
                "vellev",
                "--database-url",
                "postgres://db",
                "--store",
                "memory://",
                "--cache-max",
                wrong,
            ])
            .map(|_| ())
            .unwrap_err()
            .to_string();
            assert!(said.contains("not a size for the cache"), "{wrong}: {said}");
        }
    }

    #[test]
    fn recall_is_sampled_only_when_told_to_and_by_a_share_from_0_to_1() {
        assert_eq!(config(&[]).recall_sample, 0.0);
        assert!(
            config(&[]).sampler().is_none(),
            "nothing started by default"
        );
        assert!(config(&["--recall-sample", "0"]).sampler().is_none());
        let on = config(&["--recall-sample", "0.01"]).sampler().unwrap();
        assert!((on.share() - 0.01).abs() < 1e-9);
        assert!(config(&["--recall-sample", "1"]).sampler().is_some());
        let required = ["vellev", "--database-url", "x", "--store", "memory://"];
        for bad in ["1.01", "-0.1", "nan", "inf", "", "half"] {
            let asked = required.into_iter().chain(["--recall-sample", bad]);
            assert!(Parsed::try_parse_from(asked).is_err(), "{bad:?}");
        }
        let asked = required
            .into_iter()
            .chain(["--recall-sample-max-bytes", "0"]);
        assert!(Parsed::try_parse_from(asked).is_err());
        assert_eq!(config(&[]).recall_sample_max_bytes, 4 << 30);
    }

    #[test]
    fn admin_keys_are_named_in_order_and_the_rest_by_their_place() {
        let config = config(&["--api-keys", "k1,k2,k3", "--api-key-names", "ops,,ci"]);
        let labels: Vec<_> = config
            .admin_labels()
            .unwrap()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(labels, ["ops", "admin-2", "ci"]);
        let unnamed = super::tests::config(&["--api-keys", "k1,k2"]);
        assert_eq!(unnamed.admin_labels().unwrap().len(), 2);
    }

    #[test]
    fn a_name_that_cannot_be_used_stops_the_node_and_the_reason_holds_no_key() {
        let config = config(&["--api-keys", "sk-SECRETKEY", "--api-key-names", "Bad Name"]);
        let said = config.admin_labels().unwrap_err().to_string();
        assert!(said.contains("name 1"), "{said}");
        assert!(
            !said.contains("SECRET") && !said.contains("Bad Name"),
            "{said}"
        );
        let two = super::tests::config(&["--api-keys", "k1", "--api-key-names", "a,b"]);
        assert!(two.admin_labels().is_err());
    }

    #[test]
    fn a_key_given_as_a_name_is_refused_without_being_repeated() {
        let config = config(&[
            "--api-keys",
            "abcdef0123456789,k2",
            "--api-key-names",
            "ops,abcdef0123456789",
        ]);
        let said = config.admin_labels().unwrap_err().to_string();
        assert!(
            said.contains("name 2") && !said.contains("abcdef"),
            "{said}"
        );
    }

    #[test]
    fn names_count_against_the_keys_that_are_used_not_the_blanks_among_them() {
        // `keys()` drops an empty key, so the second name is the second key used.
        let config = config(&["--api-keys", "k1,,k2", "--api-key-names", "ops,ci"]);
        let labels: Vec<_> = config
            .admin_labels()
            .unwrap()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(labels, ["ops", "ci"]);
    }

    #[test]
    fn the_cache_reads_as_many_large_files_at_once_as_it_is_told_to() {
        assert_eq!(config(&[]).cache_disk().unwrap().loads_at_once(), 2);
        let five = config(&["--cache-loads", "5"]);
        assert_eq!(five.cache_disk().unwrap().loads_at_once(), 5);
    }

    #[test]
    fn a_turn_at_the_cache_is_waited_for_longer_than_a_part_takes_as_the_store_is_set_up() {
        // The longer the store is given to answer in, the longer one
        // fetching a file may go without getting on, and the longer
        // those behind it must wait before they give it up.
        let mut last = Duration::ZERO;
        for secs in ["30", "120", "900"] {
            let config = config(&["--store-timeout-secs", secs]);
            let part = config.store_client().transfers().part_within();
            let still = config.cache_disk().unwrap().loading_still_for();
            assert!(still > part, "{secs}: {still:?} for a part of {part:?}");
            assert!(still > last, "{secs}: {still:?}");
            last = still;
        }
        assert!(last > Duration::from_secs(2 * 4 * 900));
    }

    #[test]
    fn reads_are_answered_as_many_at_once_and_wait_as_long_as_the_node_is_told() {
        let (limits, _) = config(&[]).checked().unwrap();
        assert_eq!(limits.reads, 256);
        assert_eq!(limits.reads_wait, Duration::from_millis(500));
        let set = config(&["--reads-at-once", "7", "--reads-wait-ms", "20"]);
        let (limits, _) = set.checked().unwrap();
        assert_eq!(limits.reads, 7);
        assert_eq!(limits.reads_wait, Duration::from_millis(20));
    }

    /// Track 2, V1: a backlog below the rows a tenant is flushed at would
    /// refuse every write before a flush is ever asked for.
    #[test]
    fn a_backlog_smaller_than_a_flush_is_refused() {
        assert!(config(&[]).checked().is_ok());
        assert!(config(&["--flush-rows", "10", "--backlog-rows", "10"])
            .checked()
            .is_ok());
        for backlog in ["0", "9"] {
            let refused = config(&["--flush-rows", "10", "--backlog-rows", backlog])
                .checked()
                .unwrap_err();
            assert!(
                format!("{refused:#}").contains("VELLEV_BACKLOG_ROWS"),
                "{refused:#}"
            );
        }
    }

    pub(crate) fn config(extra: &[&str]) -> Config {
        let required = [
            "vellev",
            "--database-url",
            "postgres://db",
            "--store",
            "memory://",
        ];
        Parsed::parse_from(required.iter().chain(extra)).config
    }

    #[test]
    fn the_merge_allowance_and_builds_reach_the_node_as_set() {
        let node = NodeId::generate("node");
        let settings = |extra: &[&str]| config(extra).settings(node.clone(), None).unwrap();
        let unset = settings(&[]);
        assert_eq!((unset.merge_build_bytes, unset.merge_builds), (None, None));
        let set = settings(&["--merge-build-bytes", "1000000000", "--merge-builds", "3"]);
        assert_eq!(set.merge_build_bytes, Some(1_000_000_000));
        assert_eq!(set.merge_builds, Some(3));
    }

    /// With no database, from the command line, the environment or a
    /// supervisor's pipe, a node refuses to start, and says so.
    #[test]
    fn a_node_without_a_database_is_refused() {
        let mut config = config(&[]);
        config.database_url.clear();
        let refused = format!("{:#}", config.checked().map(drop).unwrap_err());
        assert!(refused.contains("VELLEV_DATABASE_URL"), "{refused}");
    }

    #[test]
    fn a_node_serves_every_tenant_unless_given_a_list_of_them() {
        let served = |extra: &[&str]| config(extra).served();
        assert_eq!(served(&[]).unwrap(), Served::Every);
        assert_eq!(served(&["--tenants", "*"]).unwrap(), Served::Every);
        let listed = served(&["--tenants", "memories, artifacts,memories"]).unwrap();
        let tenants = ["artifacts", "memories"].map(|name| TenantId::new(name).unwrap());
        assert_eq!(listed, Served::Only(tenants.into()));
        assert!(config(&["--tenants", "code"]).checked().is_ok());
        for (wrong, said) in [
            ("*,code", "not both"),
            ("", "\"\""),
            ("code,", "\"\""),
            ("Code", "\"Code\""),
        ] {
            let refused = format!("{:#}", config(&["--tenants", wrong]).checked().unwrap_err());
            assert!(refused.contains("VELLEV_TENANTS"), "{wrong}: {refused}");
            assert!(refused.contains(said), "{wrong}: {refused}");
        }
    }

    #[test]
    fn a_node_nobody_could_call_is_refused() {
        assert!(config(&[]).keys().is_err());
        assert!(config(&["--api-keys", " , "]).keys().is_err());
        let keys = config(&["--api-keys", "one, two,,"]).keys().unwrap();
        assert_eq!(*keys, ["one".to_string(), "two".to_string()]);
    }

    #[test]
    fn a_node_embeds_as_it_is_told_and_runs_its_own_local_model_alone_unless_told() {
        let seconds = Duration::from_secs;
        let untold = config(&[]).embedding_in(None).unwrap();
        assert_eq!(untold.cache, PathBuf::from("/var/lib/vellev/models"));
        assert!(untold.keys.is_empty());
        assert_eq!(untold.local_model.as_deref(), Some("BAAI/bge-base-en-v1.5"));
        assert!(untold.local_models_allowed.is_empty());
        assert!(untold.bedrock_regions.is_empty());
        assert_eq!(untold.local_threads, None);
        assert_eq!(
            (untold.local_models, untold.local_model_idle),
            (2, seconds(900))
        );
        assert_eq!(untold.query_within, seconds(10));
        assert_eq!(untold.documents_within, seconds(60));
        assert_eq!(untold.fault_stands, vellev_embed::FAULT_STANDS);

        let told = config(&[
            "--model-dir",
            "/models",
            "--embedding-keys",
            "http://tei:80=t0123456789abcdef",
            "--local-model",
            "bge-small-en-v1.5",
            "--local-models-allowed",
            "BAAI/bge-large-en-v1.5, bge-base-en-v1.5,,",
            "--bedrock-regions",
            "eu-west-2, us-east-1,",
            "--local-models",
            "3",
            "--local-model-idle-secs",
            "60",
            "--embed-query-secs",
            "4",
            "--embed-documents-secs",
            "120",
        ])
        .embedding_in(Some("ap-south-1".into()))
        .unwrap();
        assert_eq!(told.cache, PathBuf::from("/models"));
        assert_eq!(told.keys["http://tei:80"], "t0123456789abcdef");
        assert_eq!(told.local_model.as_deref(), Some("bge-small-en-v1.5"));
        assert_eq!(
            told.local_models_allowed,
            ["BAAI/bge-large-en-v1.5", "bge-base-en-v1.5"]
        );
        assert_eq!(told.bedrock_regions, ["eu-west-2", "us-east-1"]);
        assert_eq!((told.local_models, told.local_model_idle), (3, seconds(60)));
        assert_eq!(told.query_within, seconds(4));
        assert_eq!(told.documents_within, seconds(120));
        assert_eq!(
            config(&["--local-threads", "1"])
                .embedding_in(None)
                .unwrap()
                .local_threads,
            Some(1)
        );
        // No threads at all is not a way to embed, nor are more than a node
        // could use.
        assert!(Parsed::try_parse_from([
            "vellev",
            "--database-url",
            "postgres://db",
            "--store",
            "memory://",
            "--local-threads",
            "1025"
        ])
        .is_err());
        assert!(Parsed::try_parse_from([
            "vellev",
            "--database-url",
            "postgres://db",
            "--store",
            "memory://",
            "--local-threads",
            "0"
        ])
        .is_err());
        assert!(config(&["--embedding-keys", "no-token"])
            .embedding_in(None)
            .is_err());

        // The node's own region is read as the AWS tools read it: a blank
        // `AWS_REGION` falls through to `AWS_DEFAULT_REGION`.
        let some = |region: &str| Some(region.to_string());
        assert_eq!(
            own_region(some("eu-west-2"), some("us-east-1")),
            some("eu-west-2")
        );
        assert_eq!(own_region(some(" "), some("us-east-1")), some("us-east-1"));
        assert_eq!(own_region(None, some(" us-east-1 ")), some("us-east-1"));
        assert_eq!(own_region(some(""), some("")), None);
        assert_eq!(own_region(None, None), None);
        // Told of no regions, a node embeds through Bedrock in its own,
        // if it has one; and told of none in so many words, in none.
        let own = config(&[]).embedding_in(Some("eu-west-2".into())).unwrap();
        assert_eq!(own.bedrock_regions, ["eu-west-2"]);
        let none = config(&["--bedrock-regions", ""]).embedding_in(Some("eu-west-2".into()));
        assert!(none.unwrap().bedrock_regions.is_empty());
        // Told to have no model of its own, a node has none.
        let none = config(&["--local-model", ""]).embedding_in(None).unwrap();
        assert_eq!(none.local_model, None);

        // A node cannot be told to hold no model, or to give no time.
        for nothing in [
            "--local-models",
            "--local-model-idle-secs",
            "--embed-query-secs",
            "--embed-documents-secs",
        ] {
            let required = ["vellev", "--database-url", "x", "--store", "memory://"];
            let asked = required.into_iter().chain([nothing, "0"]);
            assert!(Parsed::try_parse_from(asked).is_err(), "{nothing}");
        }
        // Nor to keep a search waiting for longer than two minutes.
        let required = ["vellev", "--database-url", "x", "--store", "memory://"];
        let asked = |secs| required.into_iter().chain(["--embed-query-secs", secs]);
        assert!(Parsed::try_parse_from(asked("120")).is_ok());
        assert!(Parsed::try_parse_from(asked("121")).is_err());
    }

    /// What a node could not do as it is told is refused when it starts,
    /// and not found out by the collections made on it.
    #[test]
    fn a_node_told_to_run_local_models_it_cannot_does_not_start() {
        let wrong = |told: &[&str]| {
            let refused = config(told).embedding_in(None).unwrap_err();
            refused.to_string()
        };
        // It is found with whatever else is wrong with how a node is
        // told to run, before anything is reached.
        assert!(config(&["--local-model", "BAAI/bge-base-en-v15"])
            .checked()
            .is_err());
        assert!(config(&[]).checked().is_ok());
        // A slip in a name: its own model's, or another's.
        assert_eq!(
            wrong(&["--local-model", "BAAI/bge-base-en-v15"]),
            "BAAI/bge-base-en-v15 is not a local model this release runs"
        );
        assert_eq!(
            wrong(&[
                "--local-models-allowed",
                "bge-small-en-v1.5,acme/unheard-of"
            ]),
            "acme/unheard-of is not a local model this release runs"
        );
        // More models than could ever be loaded.
        assert_eq!(
            wrong(&[
                "--local-models",
                "1",
                "--local-models-allowed",
                "bge-small-en-v1.5"
            ]),
            "a node with room for one local model has room for its own alone, \
             BAAI/bge-base-en-v1.5: it cannot also run bge-small-en-v1.5"
        );
        let two = [
            "--local-models",
            "2",
            "--local-models-allowed",
            "bge-small-en-v1.5",
        ];
        assert!(config(&two).embedding_in(None).is_ok());
    }

    #[test]
    fn an_embedding_key_belongs_to_the_endpoint_it_is_given_for() {
        let keyed = config(&[
            "--embedding-keys",
            "https://api.example.test/v1/=sk-a=b0123456789abcdef,http://tei:80=t0123456789abcdef",
        ]);
        let keys = keyed.embedding_keys().unwrap();
        assert_eq!(keys.len(), 2);
        assert_eq!(
            keys["https://api.example.test/v1"],
            "sk-a=b0123456789abcdef"
        );
        assert_eq!(keys["http://tei:80"], "t0123456789abcdef");
        // A key too short to be one: the node does not start.
        let short = config(&["--embedding-keys", "http://tei:80=t"]);
        let refused = short.checked().unwrap_err().to_string();
        assert!(
            refused.contains("the key for http://tei:80 is shorter"),
            "{refused}"
        );
        assert!(config(&["--embedding-keys", "no-token"])
            .embedding_keys()
            .is_err());
        assert!(config(&[]).embedding_keys().unwrap().is_empty());

        let (limits, _) = keyed.checked().unwrap();
        assert_eq!(limits.embedding_urls.len(), 2);
        let named = config(&["--embedding-urls", "http://tei:80/, http://other"]);
        let (limits, _) = named.checked().unwrap();
        assert_eq!(
            *limits.embedding_urls,
            ["http://tei:80".to_string(), "http://other".to_string()]
        );
        let nowhere = ["vellev", "--database-url", "x", "--store", "nowhere"];
        assert!(Parsed::parse_from(nowhere).config.checked().is_err());
    }

    #[test]
    fn an_s3_store_keeps_every_client_setting_its_environment_gives() {
        let env = [
            ("AWS_ALLOW_HTTP", "true"),
            ("AWS_ENDPOINT", "http://127.0.0.1:59090"),
            ("AWS_PROXY_URL", "http://proxy.internal:3128"),
            ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
            ("AWS_ACCESS_KEY_ID", "key"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
            ("AWS_REGION", "eu-west-1"),
            ("HOME", "/ignored"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()));
        let client = StoreClient::default();
        let builder = s3("s3://bucket", client, env);
        let setting = |key| builder.get_config_value(&AmazonS3ConfigKey::Client(key));
        assert_eq!(setting(ClientConfigKey::AllowHttp).as_deref(), Some("true"));
        assert_eq!(
            setting(ClientConfigKey::ProxyUrl).as_deref(),
            Some("http://proxy.internal:3128")
        );
        assert_eq!(
            setting(ClientConfigKey::AllowInvalidCertificates).as_deref(),
            Some("true")
        );
        assert_eq!(
            setting(ClientConfigKey::Timeout).as_deref(),
            Some("46000ms")
        );
        assert_eq!(
            setting(ClientConfigKey::ConnectTimeout).as_deref(),
            Some("5000ms")
        );
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::Endpoint)
                .as_deref(),
            Some("http://127.0.0.1:59090")
        );
        assert!(builder.build().is_ok(), "a plain http endpoint is allowed");
    }

    #[test]
    fn a_try_is_given_long_enough_for_a_part_at_the_slowest_link_and_a_request_for_every_try() {
        let client = StoreClient {
            floor: Duration::from_secs(30),
            bytes_per_second: 2 * 1024 * 1024,
            part_bytes: 64 * 1024 * 1024,
        };
        assert_eq!(client.try_within(), Duration::from_secs(30 + 32));
        assert_eq!(
            client.transfers().request_within,
            Duration::from_secs(4 * 62 + 3)
        );
        assert_eq!(
            StoreClient::default().transfers(),
            Transfers::default(),
            "a store made without settings bounds its requests as a node's does"
        );
        let retry = client.retry();
        assert_eq!(retry.max_retries, 3);
        assert_eq!(retry.retry_timeout, client.transfers().request_within);
        assert_eq!(retry.backoff.max_backoff, Duration::from_secs(1));
    }

    #[test]
    fn a_variable_of_the_environment_that_is_not_text_is_passed_over() {
        #[cfg(unix)]
        let odd = {
            use std::os::unix::ffi::OsStringExt;
            OsString::from_vec(vec![0xff, 0xfe])
        };
        #[cfg(not(unix))]
        let odd = OsString::from("plain");
        let env = [
            (OsString::from("AWS_REGION"), OsString::from("eu-west-1")),
            (OsString::from("AWS_SESSION_TOKEN"), odd.clone()),
            (odd, OsString::from("value")),
        ];
        let kept: Vec<(String, String)> = text(env).collect();
        assert!(kept.contains(&("AWS_REGION".into(), "eu-west-1".into())));
        assert!(kept.len() <= 2);
    }

    /// A stand-in for S3 that fails every request, counting them.
    async fn failing_store() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counting = asked.clone();
        let router = axum::Router::new().fallback(move || {
            counting.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async { axum::http::StatusCode::SERVICE_UNAVAILABLE }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (url, asked)
    }

    #[tokio::test]
    async fn an_s3_store_tries_a_failing_request_as_often_as_it_is_set_up_to() {
        let (endpoint, asked) = failing_store().await;
        let env = [
            ("AWS_ALLOW_HTTP", "true"),
            ("AWS_ENDPOINT", endpoint.as_str()),
            ("AWS_ACCESS_KEY_ID", "key"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
            ("AWS_REGION", "eu-west-1"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()));
        let store = s3("s3://bucket", StoreClient::default(), env)
            .build()
            .unwrap();
        let blobs = ObjectBlobs::new(Arc::new(store));
        assert!(blobs.delete("key").await.is_err());
        assert_eq!(
            asked.load(std::sync::atomic::Ordering::SeqCst),
            1 + STORE_RETRIES as usize
        );
    }

    /// A stand-in for S3 that answers its requests with `answers` in turn,
    /// and every one after them with the last, counting them.
    async fn answering(
        answers: Vec<axum::http::StatusCode>,
    ) -> (ObjectBlobs, Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::Ordering;
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counting = asked.clone();
        let router = axum::Router::new().fallback(move || {
            let turn = counting.fetch_add(1, Ordering::SeqCst);
            let answer = answers[turn.min(answers.len() - 1)];
            async move { answer }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let env = [
            ("AWS_ALLOW_HTTP", "true"),
            ("AWS_ENDPOINT", endpoint.as_str()),
            ("AWS_ACCESS_KEY_ID", "key"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
            ("AWS_REGION", "eu-west-1"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()));
        let store = s3("s3://bucket", StoreClient::default(), env)
            .build()
            .unwrap();
        (ObjectBlobs::new(Arc::new(store)), asked)
    }

    #[tokio::test]
    async fn a_create_that_landed_and_was_answered_unavailable_is_tried_again_and_found_there() {
        use axum::http::StatusCode;
        use vellev_storage::blobs::Created;
        // The create lands and its answer is lost to a 503; the client
        // tries it again, and the store refuses it, the file being there.
        let answers = vec![
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::PRECONDITION_FAILED,
        ];
        let (blobs, asked) = answering(answers).await;
        let created = blobs.put_new("link", bytes::Bytes::from_static(b"A")).await;
        assert_eq!(created.unwrap(), Created::AlreadyThere);
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_create_refused_while_another_is_under_way_is_taken_as_maybe_there() {
        use axum::http::StatusCode;
        use vellev_storage::blobs::Created;
        // S3 answers 409 while another create of the key is under way,
        // which may yet fail: nothing need be there.
        let (blobs, asked) = answering(vec![StatusCode::CONFLICT]).await;
        let created = blobs.put_new("link", bytes::Bytes::from_static(b"A")).await;
        assert_eq!(created.unwrap(), Created::AlreadyThere);
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn an_s3_store_creates_only_with_if_none_match_whatever_its_environment_says() {
        for given in ["disabled", "dynamo:locks", "etag"] {
            let env = [("AWS_CONDITIONAL_PUT", given), ("AWS_REGION", "eu-west-1")]
                .map(|(key, value)| (key.to_string(), value.to_string()));
            let builder = s3("s3://bucket", StoreClient::default(), env);
            let conditional = builder.get_config_value(&AmazonS3ConfigKey::ConditionalPut);
            assert_eq!(conditional.as_deref(), Some("etag"), "{given}");
        }
    }

    /// The hard line is at 85% unless told otherwise, 0 is off, and a share
    /// that would be met at once or never is refused.
    #[test]
    fn the_hard_line_is_at_85_percent_unless_told_otherwise() {
        assert_eq!(config(&[]).memory_hard_line_percent, 85);
        let required = ["vellev", "--database-url", "x", "--store", "memory://"];
        let asked = |percent| {
            let line = ["--memory-hard-line-percent", percent];
            Parsed::try_parse_from(required.into_iter().chain(line))
        };
        for percent in ["0", "50", "99"] {
            assert!(asked(percent).is_ok(), "{percent}");
        }
        for percent in ["1", "49", "100"] {
            assert!(asked(percent).is_err(), "{percent}");
        }
    }

    /// A node is set up with the line its memory files and settings give.
    #[test]
    fn a_node_is_set_up_with_its_hard_line() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("memory.max"), "1000000\n").unwrap();
        let files = MemoryFiles::at(dir.path().join("status"), Some(dir.path().into()));
        let line = |args: &[&str]| {
            let node = NodeId::generate("node");
            let settings = config(args).settings_reading(node, None, files.clone());
            settings.unwrap().hard_line.map(|line| line.at)
        };
        assert_eq!(line(&[]), Some(850_000));
        assert_eq!(line(&["--memory-hard-line-percent", "60"]), Some(600_000));
        assert_eq!(line(&["--memory-hard-line-percent", "0"]), None);
    }

    #[test]
    fn a_node_is_set_up_with_its_tenants_share_and_its_most_one_write() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("memory.max"), "2147483648\n").unwrap();
        let files = MemoryFiles::at(dir.path().join("status"), Some(dir.path().into()));
        let limits = |args: &[&str]| {
            let node = NodeId::generate("node");
            let settings = config(args).settings_reading(node, None, files.clone());
            let settings = settings.unwrap();
            (settings.tenant_capacity, settings.write_bytes)
        };
        let share = 2_147_483_648 * usize::from(DEFAULT_TENANT_MEMORY_PERCENT) / 100;
        assert_eq!(limits(&[]), (Some(share), Some(128 << 20)));
        assert_eq!(
            limits(&["--tenant-memory-percent", "0"]),
            (None, Some(128 << 20))
        );
    }

    #[test]
    fn shipping_is_off_unless_set() {
        let shipping = |args: &[&str]| {
            let config = config(args);
            let node = NodeId::generate("node");
            config.settings(node, None).unwrap().shipping
        };
        assert!(!shipping(&[]));
        assert!(shipping(&["--backup-shipping", "true"]));
    }

    #[test]
    fn the_settings_a_backup_every_fifteen_minutes_is_run_at_are_accepted() {
        let settings = config(&[
            "--backup-every-secs",
            "900",
            "--backup-claim-secs",
            "660",
            "--backup-tiers",
            "86400:0,604800:3600,3024000:86400",
        ])
        .settings(NodeId::generate("node"), None)
        .unwrap();
        assert_eq!(settings.backup_tiers.len(), 3);
        assert_eq!(settings.backup_claim, Duration::from_secs(660));
    }

    #[test]
    fn a_node_backs_up_of_its_own_accord_unless_told_not_to() {
        let scheduled = |args: &[&str]| {
            let config = config(args);
            let node = NodeId::generate("node");
            config.settings(node, None).unwrap().backups_scheduled
        };
        assert!(scheduled(&[]));
        assert!(!scheduled(&["--backups-scheduled", "false"]));
        assert!(scheduled(&["--backups-scheduled", "true"]));
    }

    #[test]
    fn backup_tiers_are_off_unless_set_and_the_default_start() {
        let defaults = config(&[])
            .settings(NodeId::generate("node"), None)
            .unwrap();
        assert!(defaults.backup_tiers.is_empty(), "off unless set");
        assert_eq!(defaults.backups_kept, Duration::from_secs(35 * 86_400));
    }

    #[test]
    fn backup_tiers_are_read_as_until_and_every_in_seconds() {
        let set = config(&["--backup-tiers", "86400:0,604800:3600,3024000:86400"]);
        let tiers = set
            .settings(NodeId::generate("node"), None)
            .unwrap()
            .backup_tiers;
        let secs =
            |tier: &vellev_storage::backups::Tier| (tier.until.as_secs(), tier.every.as_secs());
        let read: Vec<_> = tiers.iter().map(secs).collect();
        assert_eq!(read, [(86_400, 0), (604_800, 3_600), (3_024_000, 86_400)]);
    }

    #[test]
    fn backup_tiers_that_make_no_sense_are_refused_by_name() {
        for bad in [
            "",
            "86400",
            "86400:x",
            "0:0",
            "604800:0,86400:0",
            "86400:0,86400:3600",
            "3600:7200",
        ] {
            let refused = config(&["--backup-tiers", bad])
                .settings(NodeId::generate("node"), None)
                .unwrap_err();
            assert!(
                format!("{refused:#}").contains("VELLEV_BACKUP_TIERS"),
                "{bad:?}: {refused:#}"
            );
        }
    }

    #[test]
    fn a_claim_hold_at_or_over_the_backup_interval_is_refused_naming_both() {
        let refused = config(&["--backup-every-secs", "900"])
            .settings(NodeId::generate("node"), None)
            .unwrap_err();
        let said = format!("{refused:#}");
        assert!(said.contains("VELLEV_BACKUP_CLAIM_SECS"), "{said}");
        assert!(said.contains("VELLEV_BACKUP_EVERY_SECS"), "{said}");
        assert!(said.contains("900"), "{said}");
        for (every, claim) in [("900", "660"), ("86400", "900"), ("1200", "1199")] {
            config(&["--backup-every-secs", every, "--backup-claim-secs", claim])
                .settings(NodeId::generate("node"), None)
                .unwrap();
        }
        let equal = config(&["--backup-every-secs", "1200", "--backup-claim-secs", "1200"])
            .settings(NodeId::generate("node"), None);
        assert!(equal.is_err());
    }

    #[test]
    fn a_backup_claim_too_short_to_hold_or_too_long_is_refused() {
        assert!(config(&[]).checked().is_ok());
        assert_eq!(config(&[]).backup_claim_secs, 900);
        let claimed = |secs: &str| config(&["--backup-claim-secs", secs]).checked();
        // Three times what one request to the store may take, as the node
        // is set up to make them, and the store is given to apply one the
        // node gave up.
        let request = StoreClient::default().transfers().request_within;
        let least = 3 * (request + vellev_node::LANDED_AFTER).as_secs();
        assert_eq!(
            least,
            10 * 60 + 51,
            "as the README and the release notes say"
        );
        assert_eq!(
            request,
            vellev_node::RequestBounds::default().store,
            "the one default the node and the store client share"
        );
        assert!(claimed(&least.to_string()).is_ok());
        let refused = format!(
            "{:#}",
            claimed(&(least - 1).to_string()).map(drop).unwrap_err()
        );
        assert!(refused.contains("VELLEV_BACKUP_CLAIM_SECS"), "{refused}");
        assert!(refused.contains("a third of it"), "{refused}");
        let too_long = [
            "vellev",
            "--database-url",
            "x",
            "--store",
            "memory://",
            "--backup-claim-secs",
            "86401",
        ];
        assert!(Parsed::try_parse_from(too_long).is_err());
    }

    #[test]
    fn a_grace_below_fifteen_minutes_or_three_requests_to_the_store_is_refused() {
        assert_eq!(config(&[]).grace_secs, 60 * 60);
        assert!(config(&[]).checked().is_ok());
        // Fifteen minutes at the least, which is more than three requests
        // to the store as a node is set up to make them: refused as soon
        // as it is read.
        let least = vellev_node::RequestBounds::default()
            .least_grace()
            .as_secs();
        assert_eq!(least, 15 * 60, "as the README and the release notes say");
        assert!(config(&["--grace-secs", &least.to_string()])
            .checked()
            .is_ok());
        let parsed = |secs: u64| {
            let (secs, required) = (secs.to_string(), ["vellev", "--database-url", "x"]);
            let rest = ["--store", "memory://", "--grace-secs", &secs];
            Parsed::try_parse_from(required.iter().chain(&rest)).map(drop)
        };
        assert!(parsed(least).is_ok());
        let refused = parsed(least - 1).unwrap_err().to_string();
        assert!(refused.contains("--grace-secs"), "{refused}");
        assert!(refused.contains("899 is not in 900.."), "{refused}");
        assert!(parsed(0).is_err());

        // A store given longer to answer in takes longer over a request,
        // and three of them are then the least: with a backup claim long
        // enough for that store, so that nothing but the grace is refused.
        let graced = |secs: u64| {
            let (secs, slow) = (secs.to_string(), ["--store-timeout-secs", "120"]);
            let rest = ["--backup-claim-secs", "3600", "--grace-secs", &secs];
            let config = config(&[slow.as_slice(), rest.as_slice()].concat());
            let request = config.store_client().transfers().request_within;
            (config.checked().map(drop), request)
        };
        let (checked, request) = graced(60 * 60);
        assert!(checked.is_ok());
        let least = 3 * request.as_secs();
        assert_eq!(least, 27 * 60 + 21);
        assert!(graced(least).0.is_ok());
        let refused = format!("{:#}", graced(least - 1).0.unwrap_err());
        assert!(refused.contains("VELLEV_GRACE_SECS"), "{refused}");
        assert!(refused.contains("at least 1641s"), "{refused}");
        assert!(!refused.contains("VELLEV_BACKUP_CLAIM_SECS"), "{refused}");
        let refused = format!("{:#}", graced(15 * 60).0.unwrap_err());
        assert!(refused.contains("VELLEV_GRACE_SECS"), "{refused}");
        // And a backup claim too short is still said to be that.
        let claimed = config(&["--backup-claim-secs", "600"]).checked();
        let refused = format!("{:#}", claimed.map(drop).unwrap_err());
        assert!(refused.contains("VELLEV_BACKUP_CLAIM_SECS"), "{refused}");
        assert!(!refused.contains("VELLEV_GRACE_SECS"), "{refused}");
        // With both wrong it is the grace that is spoken of, as by
        // `Settings::check`.
        let slow = ["--store-timeout-secs", "120", "--grace-secs", "900"];
        let both = config(&slow).settings(NodeId::generate("node"), None);
        let refused = format!("{:#}", both.map(drop).unwrap_err());
        assert!(refused.contains("VELLEV_GRACE_SECS"), "{refused}");
        assert!(!refused.contains("VELLEV_BACKUP_CLAIM_SECS"), "{refused}");
    }

    #[test]
    fn a_store_is_named_by_its_url() {
        assert!(store("memory://", StoreClient::default()).is_ok());
        let dir = std::env::temp_dir().join(format!("vellev-store-{}", std::process::id()));
        assert!(store(&format!("file://{}", dir.display()), StoreClient::default()).is_ok());
        assert!(dir.is_dir());
        std::fs::remove_dir_all(dir).unwrap();
        for unknown in [
            "",
            "ftp://host/path",
            "bucket",
            "file://host/path",
            "s3://",
            "s3://bucket/prefix",
        ] {
            assert!(store(unknown, StoreClient::default()).is_err(), "{unknown}");
        }
        assert!(store("s3://bucket", StoreClient::default()).is_ok());
        assert!(store("s3://bucket/", StoreClient::default()).is_ok());
        assert_eq!(config(&[]).max_limit, 1_000);
        let zero = [
            "vellev",
            "--database-url",
            "x",
            "--store",
            "memory://",
            "--max-limit",
            "0",
        ];
        assert!(Parsed::try_parse_from(zero).is_err());
    }
}
