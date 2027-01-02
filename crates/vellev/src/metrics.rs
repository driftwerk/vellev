//! What a node measures of the requests it answers, served for Prometheus
//! on a listener of its own (`VELLEV_METRICS_LISTEN`), never on the API's.
//!
//! Every request to a keyed route is timed whole, and in the stages that
//! make it up (see [`Stage`]), so that a slow answer says where its time
//! went. A search also reports the work it did: the rows it scored, the
//! postings it read and how much of what it searched its filter allowed.
//! Time depends on what else the node is doing; the work does not, so the
//! two together tell a costly search from a starved one.
//!
//! A stage is recorded from wherever it happens on the request's task,
//! through a task-local the timing middleware sets for the request, so no
//! handler passes anything along. Outside a request, recording does
//! nothing.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::body::{Body, HttpBody};
use axum::extract::{MatchedPath, Request, State as Shared};
use axum::http::header::CONTENT_TYPE;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use http_body_util::BodyExt;
use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeLabelSet, EncodeMetric};
use prometheus_client::encoding::{MetricEncoder, NoLabelSet};
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::{ConstGauge, Gauge};
use prometheus_client::metrics::histogram::{exponential_buckets, Histogram};
use prometheus_client::metrics::MetricType;
use prometheus_client::registry::Registry;
use vellev_node::{BackupStage, Node};
use vellev_storage::cache_counts::CacheCounts;
use vellev_storage::failures::{CoordinatorFault, CoordinatorOp, Failures, StoreFault, StoreOp};
use vellev_storage::timings::{CommitKind, Holder, KeptFor, MergeEnd, MergePhase, Seconds, Timed};
use vellev_storage::Work;

use crate::allocator::Allocator;
use crate::cache_watch::CacheWatch;

/// What the node reports of its cache's size limit: that of the cache it has
/// made, or, before it has (it waits for Postgres first), zeros, so that the
/// counters read 0 from the first scrape and an alert on their absence does
/// not fire. A node with no cache directory does not use this.
pub fn node_cache_stats() -> Option<vellev_storage::budget::CacheStats> {
    Some(vellev_storage::budget::current_stats().unwrap_or_default())
}

/// Where the cache's size limit says what it has done.
#[derive(Clone)]
pub struct CacheStatsSource(
    Arc<dyn Fn() -> Option<vellev_storage::budget::CacheStats> + Send + Sync>,
);

impl CacheStatsSource {
    pub fn new(
        stats: impl Fn() -> Option<vellev_storage::budget::CacheStats> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(stats))
    }

    fn read(&self) -> Option<vellev_storage::budget::CacheStats> {
        (self.0)()
    }
}

impl std::fmt::Debug for CacheStatsSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CacheStatsSource")
    }
}
use crate::memory::{Memory, MemoryFiles};
use crate::server::App;
use crate::turns::Turns;

/// A part of answering a request, timed on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Stage {
    /// Finding the tenant a tenant key reaches: from what the node
    /// remembers, or by asking the coordinator. An admin key has none.
    Auth,
    /// Receiving and parsing a JSON body.
    Body,
    /// Finding what a read is answered from: the tenant's writer, or a
    /// copy, opened or brought up to date if it must be. The tenant's
    /// rate is checked here too.
    Reader,
    /// Embedding a query's text, for a search the node embeds for.
    Embed,
    /// Waiting for one of the node's turns to read.
    Turn,
    /// Waiting, with a turn, for a thread to read on.
    Queue,
    /// The read itself: a search, a page or a count, on its thread.
    Read,
    /// From the read's end to the response being made: what the handler
    /// does with the results, and encoding them.
    Serialise,
}

impl Stage {
    /// Every stage, in the order a read passes through them.
    pub const ALL: [Stage; 8] = [
        Stage::Auth,
        Stage::Body,
        Stage::Reader,
        Stage::Embed,
        Stage::Turn,
        Stage::Queue,
        Stage::Read,
        Stage::Serialise,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Stage::Auth => "auth",
            Stage::Body => "body",
            Stage::Reader => "reader",
            Stage::Embed => "embed",
            Stage::Turn => "turn",
            Stage::Queue => "queue",
            Stage::Read => "read",
            Stage::Serialise => "serialise",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct RequestLabels {
    route: String,
    method: String,
    status: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct BodyLabels {
    route: String,
    outcome: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct StageLabels {
    route: String,
    stage: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct WorkLabels {
    route: String,
    kind: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct RouteLabels {
    route: String,
}

type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

/// The edges of a histogram of seconds: from 100 µs to about 3.3 s,
/// doubling, and besides them an edge at each of section 6's stage targets
/// (0.5, 1, 2, 5, 10 and 25 ms), so that a p99 is under a target or over
/// it, not somewhere inside a bucket. Every edge there was stays, so what
/// is keyed on one keeps working.
fn seconds_edges() -> Vec<f64> {
    let mut edges: Vec<f64> = exponential_buckets(0.0001, 2.0, 16).collect();
    edges.extend([0.0005, 0.001, 0.002, 0.005, 0.010, 0.025]);
    edges.sort_by(f64::total_cmp);
    edges.dedup();
    edges
}

/// Seconds, from 100 µs to about 3.3 s.
fn seconds() -> Histogram {
    Histogram::new(seconds_edges())
}

/// Counts of work, from 1 to about 4 million.
fn counts() -> Histogram {
    Histogram::new(exponential_buckets(1.0, 4.0, 12))
}

/// Shares, from a thousandth to the whole.
fn shares() -> Histogram {
    Histogram::new([0.001, 0.01, 0.05, 0.1, 0.2, 0.3, 0.5, 0.7, 0.9, 1.0])
}

/// Bytes of a request's body, from 1 KiB to the default limit of 32 MiB.
fn body_sizes() -> Histogram {
    let kib = [1, 16, 256, 1024, 4096, 8192, 16384, 24576, 32768];
    Histogram::new(kib.map(|kib| f64::from(kib) * 1024.0))
}

/// Where a node reads what memory it really holds: the allocator it runs
/// on, if it was told, and the process's and its cgroup's files.
#[derive(Debug, Clone)]
pub(crate) struct Sources {
    pub allocator: Option<&'static Allocator>,
    pub files: MemoryFiles,
    /// Requests that are no one's act, counted as the audit layer meets them.
    pub audit: Arc<crate::audit::Counts>,
    /// How often such a request is written of.
    pub audit_limiter: Arc<crate::audit::Limiter>,
    /// The cache directory's size and disk, if the node has a cache.
    pub cache: Option<Arc<CacheWatch>>,
    /// What the cache's size limit has done, if there is one.
    pub cache_stats: Option<CacheStatsSource>,
    /// The waits for other nodes that stop.
    pub handovers: Arc<crate::handovers::HandOvers>,
    /// The sampler of recall, if the node samples any.
    pub recall: Option<crate::sampler::Sampler>,
    /// The node from when it is made, which may be before it is served
    /// from: see [`crate::server::App::waiting`].
    pub waiting: Arc<std::sync::OnceLock<Arc<Node>>>,
}

impl Default for Sources {
    fn default() -> Self {
        Self {
            allocator: None,
            files: MemoryFiles::of_this_process(),
            audit: Arc::default(),
            audit_limiter: Arc::new(crate::audit::Limiter::new(std::time::Duration::from_secs(
                1,
            ))),
            cache: None,
            cache_stats: None,
            handovers: Arc::default(),
            recall: None,
            waiting: Arc::default(),
        }
    }
}

/// What the process and its cgroup held as the node started, before it
/// opened any tenant: what its tenants' memory comes on top of.
#[derive(Debug, Clone, Default)]
struct Baseline {
    memory: Memory,
    allocated: Option<usize>,
}

/// The node's measures.
#[derive(Debug)]
pub struct Metrics {
    registry: Registry,
    sources: Sources,
    baseline: Arc<OnceLock<Baseline>>,
    requests: Histograms<RequestLabels>,
    bodies: Histograms<BodyLabels>,
    stages: Histograms<StageLabels>,
    work: Histograms<WorkLabels>,
    selectivity: Histograms<RouteLabels>,
}

impl Metrics {
    /// The measures of a node to be served from `node` once there is
    /// one, its reads taking `turns`.
    pub(crate) fn new(node: Arc<OnceLock<Arc<Node>>>, turns: Arc<Turns>, sources: Sources) -> Self {
        let requests = Histograms::new_with_constructor(seconds as fn() -> Histogram);
        let bodies = Histograms::new_with_constructor(body_sizes as fn() -> Histogram);
        let stages = Histograms::new_with_constructor(seconds as fn() -> Histogram);
        let work = Histograms::new_with_constructor(counts as fn() -> Histogram);
        let selectivity = Histograms::new_with_constructor(shares as fn() -> Histogram);
        let mut registry = Registry::with_prefix("vellev");
        // Which program is answering, for whoever measures it (DW-1094). A
        // gauge: Prometheus' text format has no `info` type, and refuses a
        // whole scrape that names one.
        let build = Family::<Vec<(&str, &str)>, Gauge>::default();
        build.get_or_create(&vec![("commit", crate::COMMIT)]).set(1);
        registry.register(
            "build_info",
            "The commit the node was built from, or \"unknown\"",
            build,
        );
        registry.register(
            "request_seconds",
            "How long a request to a keyed route took, from its arrival to its response being made",
            requests.clone(),
        );
        registry.register(
            "request_body_bytes",
            "The size of the body of a request to a keyed route, by outcome (ok; too_large for a 413, which a write refused for what it would hold in memory is too, whatever its body's size; error for any other refusal or failure): its declared length, whether read or not, counted as one byte over the body limit where it declares more, or, where it declares none, what was read of it when the answer was made, which is short of its size if the request was answered before all of it was read. Requests with no body are left out, and one sent on to another node is recorded by both",
            bodies.clone(),
        );
        registry.register(
            "reads_in_flight_at_start",
            "How many reads had a turn, its own included, as each read was given one: how many were being answered at once as reads began, which a gauge read at a scrape cannot show for bursts shorter than the scrape interval",
            turns.at_start(),
        );
        registry.register(
            "stage_seconds",
            "How long each stage of a request took",
            stages.clone(),
        );
        registry.register(
            "search_work",
            "What a search did: rows scored exactly (exact_memtable, exact_segments), rows a clustered index estimated (estimated), postings read and rows scored by the keyword leg (postings, keyword_rows)",
            work.clone(),
        );
        registry.register(
            "filter_selectivity",
            "The share of the rows a filtered search searched that its filter allowed",
            selectivity.clone(),
        );
        let baseline = Arc::<OnceLock<Baseline>>::default();
        registry.register_collector(Box::new(Counted {
            node,
            turns,
            sources: sources.clone(),
            baseline: baseline.clone(),
        }));
        Self {
            registry,
            sources,
            baseline,
            requests,
            bodies,
            stages,
            work,
            selectivity,
        }
    }

    /// Keep what the process and its cgroup hold now as the node's
    /// baseline: called as the node starts, before it opens any tenant.
    /// Only the first call keeps anything.
    pub(crate) fn started(&self) {
        let _ = self.baseline.set(Baseline {
            memory: self.sources.files.read(),
            allocated: self
                .sources
                .allocator
                .and_then(Allocator::held)
                .map(|held| held.allocated),
        });
    }

    /// Everything measured, in Prometheus' text format.
    pub fn encoded(&self) -> String {
        let mut text = String::new();
        prometheus_client::encoding::text::encode(&mut text, &self.registry)
            .expect("writing to a string");
        text
    }

    fn stage(&self, route: &str, stage: Stage, took: Duration) {
        self.stages
            .get_or_create(&StageLabels {
                route: route.to_string(),
                stage: stage.name(),
            })
            .observe(took.as_secs_f64());
    }

    fn work(&self, route: &str, work: &Work) {
        let kinds = [
            ("exact_memtable", work.exact_memtable),
            ("exact_segments", work.exact_segments),
            ("estimated", work.estimated),
            ("postings", work.postings),
            ("keyword_rows", work.keyword_rows),
            // A vector search's parts: more than 1 where it was split.
            ("split_parts", work.split_parts),
        ];
        for (kind, count) in kinds {
            self.work
                .get_or_create(&WorkLabels {
                    route: route.to_string(),
                    kind,
                })
                .observe(count as f64);
        }
        if let Some(share) = work.selectivity() {
            self.selectivity
                .get_or_create(&RouteLabels {
                    route: route.to_string(),
                })
                .observe(share);
        }
    }
}

/// What the node and its turns count, read when the metrics are.
#[derive(Debug)]
struct Counted {
    node: Arc<OnceLock<Arc<Node>>>,
    turns: Arc<Turns>,
    sources: Sources,
    baseline: Arc<OnceLock<Baseline>>,
}

/// A gauge of `value`, as large as a gauge goes if it is larger.
fn gauge_of(value: impl TryInto<i64>) -> ConstGauge<i64> {
    ConstGauge::new(value.try_into().unwrap_or(i64::MAX))
}

impl Counted {
    /// What the process, its cgroup and its allocator hold, and held as the
    /// node started, as far as each can be read: what cannot is left out.
    fn memory(&self, encoder: &mut DescriptorEncoder) -> Result<(), std::fmt::Error> {
        if let Some(held) = self.sources.allocator.and_then(Allocator::held) {
            for (name, help, value) in [
                (
                    "allocator_allocated_bytes",
                    "Bytes the node's Rust code has allocated through jemalloc and not freed; not what libraries allocate through the C library's malloc, as the local embedding model does",
                    held.allocated,
                ),
                (
                    "allocator_resident_bytes",
                    "Bytes in the pages jemalloc holds resident: allocated, its metadata, and freed pages not yet given back",
                    held.resident,
                ),
            ] {
                let gauge = gauge_of(value);
                gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
            }
        }
        let memory = self.sources.files.read();
        labelled(
            encoder,
            "process_resident_bytes",
            "The process's resident memory, as Linux says: anonymous (RssAnon), and backed by files (RssFile), which mapped vectors are",
            "kind",
            [("anon", memory.anon), ("file", memory.file)],
        )?;
        for (name, help, value) in [
            (
                "cgroup_memory_bytes",
                "The memory the node's cgroup holds now (memory.current): what its limit is held to",
                memory.current,
            ),
            (
                "cgroup_memory_peak_bytes",
                "The most memory the node's cgroup has held (memory.peak), where the kernel keeps it",
                memory.peak,
            ),
            (
                "cgroup_memory_max_bytes",
                "The node's cgroup's own memory limit (memory.max), if it has one: the leaf's, not a lower one an ancestor may set, which binds it too",
                memory.max,
            ),
            (
                "cgroup_memory_high_bytes",
                "The node's cgroup's own high mark (memory.high), past which it is throttled and reclaimed from, if it has one",
                memory.high,
            ),
        ] {
            if let Some(value) = value {
                let gauge = gauge_of(value);
                gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
            }
        }
        if !memory.events.is_empty() {
            let counter = ConstCounter::new(0u64);
            let mut family = encoder.encode_descriptor(
                "cgroup_memory_events",
                "Times the node's cgroup was throttled over its high mark (high), met its limit (max), ran out (oom), and had a process killed for it (oom_kill), as memory.events says",
                None,
                counter.metric_type(),
            )?;
            for (event, count) in &memory.events {
                ConstCounter::new(*count).encode(family.encode_family(&[("event", *event)])?)?;
            }
        }
        labelled(
            encoder,
            "cgroup_memory_stat_bytes",
            "The node's cgroup's anonymous and file-backed memory, and how much of the file-backed is still to be written to disk (file_dirty), as memory.stat says",
            "kind",
            memory
                .stat
                .iter()
                .map(|(kind, bytes)| (*kind, Some(*bytes))),
        )?;
        if let Some(baseline) = self.baseline.get() {
            labelled(
                encoder,
                "memory_baseline_bytes",
                "What the process and its cgroup held as the node started, before it opened any tenant: its cgroup's memory, the process's anonymous memory, and what it had allocated through jemalloc. The local embedding model is loaded when first used, so it is not in these: see vellev_local_models_loaded",
                "kind",
                [
                    ("cgroup", baseline.memory.current),
                    ("process_anon", baseline.memory.anon),
                    (
                        "allocator_allocated",
                        baseline.allocated.map(|bytes| bytes as u64),
                    ),
                ],
            )?;
        }
        Ok(())
    }
}

/// A histogram of seconds as the node's timings hold it, encoded as it is.
struct ConstSeconds(Seconds);

impl prometheus_client::encoding::EncodeMetric for ConstSeconds {
    fn encode(&self, mut encoder: MetricEncoder) -> Result<(), std::fmt::Error> {
        // The encoder adds the buckets up itself: each is given what it
        // holds over the one before, and the last, past every bound, what
        // is past them all.
        let Seconds {
            count,
            sum,
            buckets,
        } = self.0;
        let mut each = Vec::with_capacity(buckets.len() + 1);
        let mut below = 0;
        for (bound, cumulative) in buckets {
            each.push((bound, cumulative - below));
            below = cumulative;
        }
        each.push((f64::MAX, count - below));
        encoder.encode_histogram::<NoLabelSet>(sum, count, &each, None)
    }

    fn metric_type(&self) -> MetricType {
        MetricType::Histogram
    }
}

/// A family of histograms `name`, one for each of `values`, labelled
/// `label`.
fn histograms(
    encoder: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    label: &str,
    values: impl IntoIterator<Item = (&'static str, Seconds)>,
) -> Result<(), std::fmt::Error> {
    let mut family = encoder.encode_descriptor(name, help, None, MetricType::Histogram)?;
    for (key, seconds) in values {
        ConstSeconds(seconds).encode(family.encode_family(&[(label, key)])?)?;
    }
    Ok(())
}

/// How continuous backup is going: how far behind the commits it has yet
/// to ship are, and the runs it cannot ship on. Only on a node that ships.
fn shipping(encoder: &mut DescriptorEncoder, node: &Node) -> Result<(), std::fmt::Error> {
    let report = node.shipping_report();
    let Some(lag) = report.lag else {
        return Ok(());
    };
    ConstGauge::new(lag.as_secs_f64()).encode(encoder.encode_descriptor(
        "shipping_lag_seconds",
        "How long the oldest commit not yet shipped to the backup store had waited, of the partitions this node ships, as its last sweep found it: 0 if none waited. A commit is lost if the primary store is lost before it is shipped, so this is the recovery point in time",
        None,
        MetricType::Gauge,
    )?)?;
    for (name, help, value) in [
        (
            "shipping_partitions_behind",
            "Partitions this node ships that had commits waiting, as its last sweep found them",
            report.behind,
        ),
        (
            "shipping_partitions_waiting_for_flush",
            "Partitions waiting to begin shipping until the node that holds their tenant flushes it once",
            report.waiting_for_flush,
        ),
        (
            "shipping_partitions_stalled",
            "Partitions whose run of shipping has stalled and waits for an operator, of every partition as the node's last look at them found",
            report.stalled,
        ),
        (
            "shipping_partitions_stopped",
            "Partitions this node has stopped shipping for a reason of its own (its store, how it is set up), as its last sweep found them",
            report.stopped,
        ),
    ] {
        gauge_of(value).encode(encoder.encode_descriptor(name, help, None, MetricType::Gauge)?)?;
    }
    let counter = ConstCounter::new(report.failed);
    counter.encode(encoder.encode_descriptor(
        "shipping_failures",
        "Batches of continuous backup that failed, since the node started: the backup store, the primary or the coordinator did not answer",
        None,
        counter.metric_type(),
    )?)?;
    Ok(())
}

/// What the plans of the log clean-up found (DW-668, step 1), which deletes
/// nothing. Only on a node that plans, and never with a tenant's name.
fn log_plan(encoder: &mut DescriptorEncoder, node: &Node) -> Result<(), std::fmt::Error> {
    if !node.log_plan_on() {
        return Ok(());
    }
    let report = node.log_plan_report();
    for (name, help, value) in [
        (
            "log_plan_tenants",
            "Tenants whose last plan of the log clean-up found a floor",
            report.tenants,
        ),
        (
            "log_plan_candidate_links",
            "Log links the plan of the log clean-up lists below the start, by the last plan of each tenant, added up: an upper bound, not safe to delete from. Nothing is deleted",
            report.candidate_links,
        ),
        (
            "log_plan_candidate_frames",
            "Spilled log frames the plan lists below the start, by the last plan of each tenant, added up: an upper bound, not safe to delete from",
            report.candidate_frames,
        ),
        (
            "log_plan_candidate_bytes",
            "Bytes of the frames the plan lists below the start, by the last plan of each tenant, added up: an upper bound, not safe to delete from",
            report.candidate_bytes,
        ),
        (
            "log_plan_complete_tenants",
            "Tenants whose last plan looked at every link below its start; the others were cut short by their budget (and go on at the tenant's next turn), hit the candidate cap, or found a link listed and gone when read (until its next plan)",
            report.complete,
        ),
        (
            "log_plan_last_reads",
            "Requests the last plan made",
            report.last_reads,
        ),
    ] {
        gauge_of(value).encode(encoder.encode_descriptor(name, help, None, MetricType::Gauge)?)?;
    }
    ConstGauge::new(report.last_took.as_secs_f64()).encode(encoder.encode_descriptor(
        "log_plan_last_took_seconds",
        "How long the last plan took",
        None,
        MetricType::Gauge,
    )?)?;
    let counter = ConstCounter::new(report.plans);
    counter.encode(encoder.encode_descriptor(
        "log_plans",
        "Plans of the log clean-up made, since the node started",
        None,
        counter.metric_type(),
    )?)?;
    let counter = ConstCounter::new(report.failed);
    counter.encode(encoder.encode_descriptor(
        "log_plans_failed",
        "Plans of the log clean-up that failed on a read that did not answer, since the node started",
        None,
        counter.metric_type(),
    )?)?;
    let counter = ConstCounter::new(0u64);
    let mut family = encoder.encode_descriptor(
        "log_plans_stopped",
        "Plans of the log clean-up that stopped and listed nothing, since the node started, by reason; none carries a tenant, a position or a key",
        None,
        counter.metric_type(),
    )?;
    for (reason, count) in &report.stopped {
        ConstCounter::new(*count).encode(family.encode_family(&[("reason", *reason)])?)?;
    }
    Ok(())
}

/// How backups are going: how long tenants have gone without one, the pass
/// that makes them and how they fail. The tenants are counted of every
/// tenant of the cluster, overdue or not, and named only as the worst are,
/// so that a tenant's series is there only while it is among them.
fn backups(encoder: &mut DescriptorEncoder, node: &Node) -> Result<(), std::fmt::Error> {
    let report = node.backup_report();
    let seconds = |age: Duration| ConstGauge::new(age.as_secs_f64());
    if let Some(ages) = &report.ages {
        gauge_of(ages.tenants).encode(encoder.encode_descriptor(
            "backup_tenants",
            "Tenants of the cluster that hold data, and so are to be backed up, as the node last read them",
            None,
            MetricType::Gauge,
        )?)?;
        gauge_of(ages.overdue).encode(encoder.encode_descriptor(
            "backups_overdue",
            "Tenants that hold data and have gone without a backup for over twice the time tenants are backed up at, counted of every tenant, not only those named; a tenant never backed up is counted from its first commit kept. Every node reads the cluster's, so a node's is as good as another's",
            None,
            MetricType::Gauge,
        )?)?;
        if let Some((_, oldest)) = ages.worst.first() {
            seconds(*oldest).encode(encoder.encode_descriptor(
                "backup_oldest_age_seconds",
                "How long the tenant that has gone longest without a backup has, as the node last read it and aged by the time since",
                None,
                MetricType::Gauge,
            )?)?;
        }
        let mut family = encoder.encode_descriptor(
            "backup_age_seconds",
            "How long each of the tenants that have gone longest without a backup has, the worst few only: a tenant has a series only while it is among them",
            None,
            MetricType::Gauge,
        )?;
        for (tenant, age) in &ages.worst {
            seconds(*age).encode(family.encode_family(&[("tenant", tenant.as_str())])?)?;
        }
    }
    if let Some(took) = report.last_pass {
        seconds(took).encode(encoder.encode_descriptor(
            "backup_pass_seconds",
            "How long the node's last pass over its tenants for those due a backup took: one over half the time tenants are backed up at is warned of",
            None,
            MetricType::Gauge,
        )?)?;
    }
    if let Some(took) = report.longest_recent_pass {
        seconds(took).encode(encoder.encode_descriptor(
            "backup_pass_longest_recent_seconds",
            "How long the longest pass of the node over its tenants for those due a backup took, of those in the last ten minutes: the node looks as often as every 30 seconds where tenants are backed up often, and a pass that finds nothing due takes next to no time, so this is the one to alert on being over half the time tenants are backed up at",
            None,
            MetricType::Gauge,
        )?)?;
    }
    if let Some(took) = report.longest_backup {
        seconds(took).encode(encoder.encode_descriptor(
            "backup_longest_seconds",
            "How long the longest backup of the node's last pass took, from taking its claim to letting it go; not there if the pass made none",
            None,
            MetricType::Gauge,
        )?)?;
    }
    let counter = ConstCounter::new(0u64);
    let mut family = encoder.encode_descriptor(
        "backup_failures",
        "Backups that failed since the node started, by where: taking the claim (claim), the backup itself from holding the claim to its files and record made and looked at again (backup), pruning the older ones once one was made (prune), or reading how long tenants have gone without one (ages). A tenant removed meanwhile or with nothing to back up is not a failure",
        None,
        counter.metric_type(),
    )?;
    for stage in BackupStage::ALL {
        ConstCounter::new(report.failures(stage))
            .encode(family.encode_family(&[("stage", stage.name())])?)?;
    }
    summaries(encoder, node)
}

/// What the node remembers of backup records so as not to read them every
/// pass (DW-1005), and where that did not help.
fn summaries(encoder: &mut DescriptorEncoder, node: &Node) -> Result<(), std::fmt::Error> {
    let counts = node.backup_summaries();
    let counter = ConstCounter::new(0u64);
    let mut family = encoder.encode_descriptor(
        "backup_prune_held_back",
        "Passes that deleted nothing for want of a sure view of the records, by why: a record listed was gone when read (gone), counted whether or not there was anything to prune; a record always kept read otherwise than before (differed), or the records listed changed while the pass ran (listing), both counted only when there was something to delete",
        None,
        counter.metric_type(),
    )?;
    for (why, count) in [
        ("gone", counts.held_back_gone),
        ("differed", counts.held_back_differed),
        ("listing", counts.held_back_listing),
    ] {
        ConstCounter::new(count).encode(family.encode_family(&[("why", why)])?)?;
    }
    ConstCounter::new(counts.unfit).encode(encoder.encode_descriptor(
        "backup_summaries_unfit",
        "Times what was remembered of a tenant's backup records was not kept, or was dropped, for want of memory: its records are all read on its next pass",
        None,
        counter.metric_type(),
    )?)?;
    ConstCounter::new(counts.unproven).encode(encoder.encode_descriptor(
        "backup_records_unproven",
        "Backup records read and not remembered because the store's ETag was not their MD5: where this grows with every pass, passes read every record",
        None,
        counter.metric_type(),
    )?)?;
    gauge_of(counts.bytes).encode(encoder.encode_descriptor(
        "backup_summary_bytes",
        "About how many bytes the node remembers of backup records, counted in its memory budget",
        None,
        MetricType::Gauge,
    )?)?;
    Ok(())
}

/// What the node times of its background work (merge note, §9.4).
fn background(encoder: &mut DescriptorEncoder, node: &Node) -> Result<(), std::fmt::Error> {
    let timings = node.timings();
    let by_holder = |kind: fn(Holder) -> Timed| {
        Holder::ALL.map(|holder| (holder.name(), timings.seconds(kind(holder))))
    };
    histograms(
        encoder,
        "building_wait_seconds",
        "How long a tenant's work waited for its partition's building lock, by what it was: a flush, a merge committing, curves committed, cleaning up, or a restore",
        "holder",
        by_holder(Timed::BuildingWait),
    )?;
    histograms(
        encoder,
        "building_held_seconds",
        "How long a tenant's work held its partition's building lock, by what it was, as for vellev_building_wait_seconds: what flushes of the tenant wait behind",
        "holder",
        by_holder(Timed::BuildingHeld),
    )?;
    histograms(
        encoder,
        "merge_phase_seconds",
        "How long each phase of a merge took, that it came through: waiting for a turn among the node's merge builds, each wait for the building lock with a turn held, which nothing else may use meanwhile, however it ended (turn_idle), then for a thread off the async ones, gathering the run's rows with no lock held, building the merged segment, encoding its clustered index, uploading it, and loading it back",
        "phase",
        MergePhase::ALL.map(|phase| (phase.name(), timings.seconds(Timed::Merge(phase)))),
    )?;
    histograms(
        encoder,
        "merge_given_up_seconds",
        "How long each phase of a merge ran or waited before it was stopped or failed, by phase as for vellev_merge_phase_seconds, a turn among the node's merge builds and a wait with one apart, which are not timed once given up: what no merge came of",
        "phase",
        MergePhase::GIVEN_UP.map(|phase| (phase.name(), timings.seconds(Timed::MergeGivenUp(phase)))),
    )?;
    for (name, help, timed) in [
        (
            "flush_due_seconds",
            "How long rows waited from when a flush of them fell due to the commit of the checkpoint that took them: a flush, or a merge or curves flushing along",
            Timed::FlushDue,
        ),
        (
            "backlog_seconds",
            "Each spell a tenant held as many rows unflushed as it may, refusing writes: from reaching that to the commit that took it below",
            Timed::Backlog,
        ),
    ] {
        let seconds = ConstSeconds(timings.seconds(timed));
        seconds.encode(encoder.encode_descriptor(name, help, None, MetricType::Histogram)?)?;
    }
    histograms(
        encoder,
        "sweep_kept_seconds",
        "Spells sweeps over budget kept a tenant written for, first keeping sweep to last, so to one sweep's resolution, by reason: held (a request, a restore, a merge that has planned or a rows pass) or building (its building lock busy)",
        "reason",
        KeptFor::ALL.map(|why| (why.name(), timings.seconds(Timed::Kept(why)))),
    )?;
    histograms(
        encoder,
        "commit_seconds",
        "Each try of a commit to the coordinator, from handing it over to its answer, or to the bound that gave it up, by kind: a write's log file, a flush, the curves of segments, a merge, a restore. A refused commit is as slow as the database was to refuse it",
        "kind",
        CommitKind::ALL.map(|kind| (kind.name(), timings.seconds(Timed::Commit(kind)))),
    )?;
    histograms(
        encoder,
        "flush_to_let_go_seconds",
        "A let-go's flush: its wait for a slot (wait; split as queued and not_reached) and its hold (held)",
        "part",
        [
            ("wait", timings.seconds(Timed::LetGoFlushWait)),
            ("queued", timings.seconds(Timed::LetGoFlushQueued)),
            ("not_reached", timings.seconds(Timed::LetGoFlushNotReached)),
            ("held", timings.seconds(Timed::LetGoFlushHeld)),
        ],
    )?;
    let counter = ConstCounter::new(0u64);
    let mut family = encoder.encode_descriptor(
        "merges_ended",
        "Merges that had a turn among the node's merge builds, by how they ended: committed; with nothing to merge once planned again, or refused as their tenant was being kept to be let go; dropped as a restore came between or was under way (stale), as the run was not as planned (changed), or as a row it held live was missing from what was built (uncovered); stopped; skipped for want of room for its vectors on local disk (no_room); or failed",
        None,
        counter.metric_type(),
    )?;
    for end in MergeEnd::ALL {
        ConstCounter::new(timings.merges_ended(end))
            .encode(family.encode_family(&[("outcome", end.name())])?)?;
    }
    for (name, help, rows) in [
        (
            "merge_rows_written",
            "Rows of the segments merges committed",
            timings.merge_rows_written(),
        ),
        (
            "merge_rows_lost",
            "Rows of segments merges built and then did not commit, or whose commit was not known to have landed; a build that ended before its segment was whole is not counted",
            timings.merge_rows_lost(),
        ),
    ] {
        let counter = ConstCounter::new(rows);
        counter.encode(encoder.encode_descriptor(name, help, None, counter.metric_type())?)?;
    }
    backups(encoder, node)?;
    shipping(encoder, node)?;
    log_plan(encoder, node)?;
    let stalls = vellev_storage::shipper::stalls_taken();
    let mut family = encoder.encode_descriptor(
        "shipping_stalls",
        "Stalls the shippers of continuous backup have taken, by reason: a run that stalls ships nothing more until it is looked into. corrupt is a head, link or checkpoint file that is not a whole frame, which no link is made over",
        None,
        counter.metric_type(),
    )?;
    for (reason, count) in vellev_storage::shipper::STALL_REASONS
        .into_iter()
        .zip(stalls)
    {
        ConstCounter::new(count).encode(family.encode_family(&[("reason", reason)])?)?;
    }
    let let_go = node.let_go();
    let mut family = encoder.encode_descriptor(
        "tenants_let_go",
        "Tenants, written for or copied, that were let go: idle for longer than a tenant is kept unused, or for the memory budget, by a sweep; or at the hard line on measured memory",
        None,
        counter.metric_type(),
    )?;
    for (reason, count) in [
        ("idle", let_go.idle),
        ("budget", let_go.for_budget),
        ("hard_line", let_go.for_hard_line),
    ] {
        ConstCounter::new(count).encode(family.encode_family(&[("reason", reason)])?)?;
    }
    let counter = ConstCounter::new(let_go.flushes_skipped);
    counter.encode(encoder.encode_descriptor(
        "let_go_flushes_skipped",
        "Let-go flushes not made or not known to have landed: cut or not reached by the sweep's deadline, cut in the commit, or with the writer already closed; and every flush not made as the hard line let a tenant go, or as one kept too long was taken with its building lock busy. Their rows replay unless that commit landed",
        None,
        counter.metric_type(),
    )?)?;
    Ok(())
}

/// A family of gauges `name`, one for each value there is, labelled
/// `label`; none at all if there is no value.
fn labelled(
    encoder: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    label: &str,
    values: impl IntoIterator<Item = (&'static str, Option<u64>)>,
) -> Result<(), std::fmt::Error> {
    let present: Vec<(&str, u64)> = values
        .into_iter()
        .filter_map(|(key, value)| Some((key, value?)))
        .collect();
    if present.is_empty() {
        return Ok(());
    }
    let mut family = encoder.encode_descriptor(name, help, None, gauge_of(0).metric_type())?;
    for (key, value) in present {
        gauge_of(value).encode(family.encode_family(&[(label, key)])?)?;
    }
    Ok(())
}

impl Collector for Counted {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let (reading, waiting) = self.turns.counts();
        for (name, help, value) in [
            ("reads_in_flight", "Reads that have a turn now", reading),
            ("reads_waiting", "Reads waiting for a turn now", waiting),
            (
                "reads_at_once",
                "How many reads may have a turn at once",
                self.turns.most(),
            ),
        ] {
            let gauge = ConstGauge::new(value as i64);
            gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
        }
        let gauge = ConstGauge::new(0i64);
        let mut family = encoder.encode_descriptor(
            "threads",
            "The threads of each pool the node runs on: the async runtime's workers, and Rayon's, which builds indexes",
            None,
            gauge.metric_type(),
        )?;
        let workers = tokio::runtime::Handle::try_current()
            .map_or(0, |runtime| runtime.metrics().num_workers());
        for (pool, count) in [
            ("tokio_workers", workers),
            ("rayon", rayon::current_num_threads()),
        ] {
            ConstGauge::new(i64::try_from(count).unwrap_or(i64::MAX))
                .encode(family.encode_family(&[("pool", pool)])?)?;
        }
        for (name, help, count) in [
            (
                "unauthenticated_requests",
                "Requests to a route that needs a key, made with none (or not as a bearer token); a probe, and no audit event",
                &self.sources.audit.unauthenticated,
            ),
            (
                "unknown_key_requests",
                "Requests made with a key that is no admin's and no tenant's; no audit event, and the key is never written down",
                &self.sources.audit.unknown_key,
            ),
        ] {
            let counter = ConstCounter::new(count.load(std::sync::atomic::Ordering::Relaxed));
            counter.encode(encoder.encode_descriptor(name, help, None, counter.metric_type())?)?;
        }
        let mut family = encoder.encode_descriptor(
            "hand_over_waits",
            "Waits of a write for a node that was stopping to let its tenant go, by how each ended: let_go, or given up as the time was up (timed_out), too much waited already (no_room) or this node was stopping too (stopping); a caller that stopped waiting is not counted, and a write that waits for one node after another is counted for each",
            None,
            MetricType::Counter,
        )?;
        for (outcome, count) in self.sources.handovers.ended() {
            ConstCounter::new(count).encode(family.encode_family(&[("outcome", outcome)])?)?;
        }
        gauge_of(self.sources.handovers.waiting_bytes()).encode(encoder.encode_descriptor(
            "hand_over_waiting_bytes",
            "Bytes of the bodies of writes that wait now for a node that is stopping to let their tenant go, each counted as at least 64 KiB",
            None,
            MetricType::Gauge,
        )?)?;
        if let Some(stats) = self
            .sources
            .cache_stats
            .as_ref()
            .and_then(|stats| stats.read())
        {
            // Not known until the node has made its cache, and then never 0.
            let budget = (stats.budget_bytes > 0).then_some((
                "cache_budget_bytes",
                "The cache's size limit (VELLEV_CACHE_MAX) as resolved: the files in the cache directory, those a merge writes beside them and those lent for want of room count inside it",
                stats.budget_bytes,
            ));
            for (name, help, value) in budget.into_iter().chain([(
                "cache_held_unnamed_bytes",
                "Bytes of files this process has mapped whose names are gone from the cache directory (replaced or taken away), which count inside the limit, as of the last pass over the directory (passes run when a write does not fit, so this stays where it was between them)",
                stats.held_unnamed_bytes,
            )]) {
                let gauge = gauge_of(value);
                gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
            }
            for (name, help, value) in [
                (
                    "cache_evictions",
                    "Files taken out of the cache directory to keep to its size limit, since the node started",
                    stats.evictions,
                ),
                (
                    "cache_evicted_bytes",
                    "Bytes of the files taken out of the cache directory to keep to its size limit, since the node started",
                    stats.evicted_bytes,
                ),
                (
                    "cache_writes_skipped",
                    "Files not copied into the cache directory (read from the store each time instead), since the node started: for want of room under the size limit, or while the directory is being walked (the first walk after a start, or another process's); a figure that climbs for long says the limit is too small for what is read, or the directory is shared and busy",
                    stats.writes_skipped,
                ),
            ] {
                let counter = ConstCounter::new(value);
                counter.encode(encoder.encode_descriptor(name, help, None, counter.metric_type())?)?;
            }
        }
        if let Some(seen) = self.sources.cache.as_ref().and_then(|watch| watch.seen()) {
            for (name, help, value) in seen.held.into_iter().flat_map(|held| [
                (
                    "cache_bytes",
                    "Bytes of the finished files in the cache directory (not those part written, nor merges' spills; a file with two names once), as of the last walk of it (see cache_walk_age_seconds). Files are evicted at the cache's size limit (VELLEV_CACHE_MAX), so once the cache is full this stays near it, and falls as files are evicted or deleted; the directory may be shared with other processes",
                    held.bytes,
                ),
                (
                    "cache_entries",
                    "Finished files in the cache directory (not those part written, nor merges' spills), as of the last walk of it",
                    held.entries,
                ),
            ]) {
                let gauge = gauge_of(value);
                gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
            }
            let age = ConstGauge::new(seen.at.elapsed().as_secs_f64());
            age.encode(encoder.encode_descriptor(
                "cache_walk_age_seconds",
                "How long ago the cache directory was last walked for its size: it is walked every minute, so a figure far above that says the walk has stopped",
                None,
                age.metric_type(),
            )?)?;
            for (name, help, value) in [
                (
                    "cache_disk_free_bytes",
                    "Room left on the file system the cache writes to, for a process with no privilege, as of the last walk. A disk that fills stops the cache writing; alert on it",
                    seen.disk.map(|(free, _)| free),
                ),
                (
                    "cache_disk_bytes",
                    "Size of the file system the cache writes to",
                    seen.disk.map(|(_, size)| size),
                ),
            ] {
                if let Some(value) = value {
                    let gauge = gauge_of(value);
                    gauge.encode(encoder.encode_descriptor(
                        name,
                        help,
                        None,
                        gauge.metric_type(),
                    )?)?;
                }
            }
        }
        let failures = Failures::process();
        let counter = ConstCounter::new(0u64);
        let mut family = encoder.encode_descriptor(
            "store_errors",
            "Requests to the object store that failed, each attempt counted (a request tried again counts every try that failed), by what was asked and how: the store did not answer in time (timeout), the file was not there (missing, often a normal answer), or any other error. Alert on kind other and timeout; a missing file is often an expected answer",
            None,
            counter.metric_type(),
        )?;
        for op in StoreOp::ALL {
            for fault in StoreFault::ALL {
                ConstCounter::new(failures.store(op, fault)).encode(
                    family.encode_family(&[("operation", op.name()), ("kind", fault.name())])?,
                )?;
            }
        }
        let mut family = encoder.encode_descriptor(
            "coordinator_errors",
            "Requests to the coordinator's database that failed in the database or the connection, by what was asked and how: no answer in time (timeout) or any other failure (including a backend error that did not come from the database itself). `other` as an operation is every call but the five named. A fenced lease or a refused commit is an answer, and is not counted",
            None,
            counter.metric_type(),
        )?;
        for op in CoordinatorOp::ALL {
            for fault in CoordinatorFault::ALL {
                ConstCounter::new(failures.coordinator(op, fault)).encode(
                    family.encode_family(&[("operation", op.name()), ("kind", fault.name())])?,
                )?;
            }
        }
        // As the cache's other series, only of a node that has one.
        if self.sources.cache.is_some() {
            let cache = CacheCounts::process();
            for (name, help, count) in [
                (
                    "cache_copy_failures",
                    "Copies of files (links of one to a new name among them) the cache failed to make on local disk, as the disk refused (full, or a directory it may not write) or did not answer in time; merges' vectors as they are gathered or read back to go up are counted apart, in merge_spill_failures. A turn to write a copy that is not had is left out, and files not copied for want of room are in cache_writes_skipped",
                    cache.copies_failed(),
                ),
                (
                    "cache_vectors_held",
                    "Times a segment's vectors were not read from the cache's copy, taken away each time it was fetched, as a cache with too little room may do, and were held instead: read whole into memory on a load, or as built (a merge's in the mapping of the file it was gathered in)",
                    cache.vectors_held(),
                ),
            ] {
                let counter = ConstCounter::new(count);
                counter.encode(encoder.encode_descriptor(name, help, None, counter.metric_type())?)?;
            }
            let waits = ConstSeconds(cache.loading_waits());
            waits.encode(encoder.encode_descriptor(
                "cache_loading_wait_seconds",
                "How long each wait for a turn to read or write a whole large file on local disk took, however it ended: with a turn, told to ask again, or given up by whoever waited",
                None,
                waits.metric_type(),
            )?)?;
        }
        if let Some(recall) = &self.sources.recall {
            recall.encode(&mut encoder)?;
        }
        self.memory(&mut encoder)?;
        if let Some(node) = self.sources.waiting.get() {
            if let Some(age) = node.mark_age() {
                let behind = ConstGauge::new(i64::from(node.database_behind()));
                behind.encode(encoder.encode_descriptor(
                    "database_behind",
                    "1 while the coordinator's database is behind the store: restored to an earlier time, or with commits lost. Nothing is served until `vellev coordinator renew-era` is run. Alert above 0",
                    None,
                    behind.metric_type(),
                )?)?;
                let age = ConstGauge::new(age.as_secs_f64());
                age.encode(encoder.encode_descriptor(
                    "database_mark_age_seconds",
                    "How long since this node last put a mark of the database in the store, or since it started: a restore of the database to within that long is not noticed. Alert above 60",
                    None,
                    age.metric_type(),
                )?)?;
            }
        }
        let Some(node) = self.node.get() else {
            return Ok(());
        };
        if let Some(ledger) = node.ledger() {
            let held = gauge_of(ledger.held_for_bodies());
            held.encode(encoder.encode_descriptor(
                "write_bodies_being_read_bytes",
                "Bytes of the bound on waiting writes held for bodies still being read. Much of the bound held so for long means writes arrive slowly",
                None,
                held.metric_type(),
            )?)?;
        }
        // As the last sweep found the node, which reading holds no tenant
        // for: a sweep lets go only what nothing else holds.
        let census = node.census();
        let holding = census.holding;
        let age = ConstGauge::new(node.census_age().as_secs_f64());
        age.encode(encoder.encode_descriptor(
            "census_age_seconds",
            "How long ago the last sweep took the census the tenant gauges come from, or since the node started if none has: a sweep that has stopped, and with it the memory budget, shows as this grows",
            None,
            age.metric_type(),
        )?)?;
        let gauge0 = ConstGauge::new(0i64);
        let mut family = encoder.encode_descriptor(
            "tenants_open",
            "Tenants this node holds open, as their writer or as a copy to read from, as the last sweep found them",
            None,
            gauge0.metric_type(),
        )?;
        for (kind, count) in [("writer", holding.writers), ("copy", holding.copies)] {
            gauge_of(count).encode(family.encode_family(&[("kind", kind)])?)?;
        }
        for (name, help, value) in [
            (
                "tenants_resident_bytes",
                "About how many bytes the tenants this node holds take in memory together, as the last sweep counted them: each from its rows' sizes, put right by what opening it took. Tenants being opened, abandoned merges and what is kept of backup records are not in it. The memory budget is held to this with those added, and to what the rows alone come to. Its label by=\"rows\" says what it starts from: it is not the rows alone",
                holding.resident,
            ),
            (
                "tenant_resident_largest_bytes",
                "About how many bytes the one tenant this node holds that takes the most takes, counted as in tenants_resident_bytes, from its rows' sizes put right by what opening it took, as the last sweep found it",
                holding.largest,
            ),
        ] {
            let mut family = encoder.encode_descriptor(name, help, None, gauge0.metric_type())?;
            gauge_of(value).encode(family.encode_family(&[("by", "rows")])?)?;
        }
        if let Some(loading) = node.loading() {
            let gauge = ConstGauge::new(i64::try_from(loading).unwrap_or(i64::MAX));
            gauge.encode(encoder.encode_descriptor(
                "loading_bytes",
                "About how many bytes the loads under way hold: each tenant being opened, or loading a checkpoint again, what the allocator has given out for it and not had back, the buffers being filled for it from local files (counted from when they are asked for), and 64 KiB for what that misses; nothing once a load and the work it sent off have ended, whatever is still held of it",
                None,
                gauge.metric_type(),
            )?)?;
        }
        let counter = ConstCounter::new(node.replays_without_lots());
        counter.encode(encoder.encode_descriptor(
            "replays_without_lots",
            "Openings of a tenant that replayed its backlog without building lots, as starts that built them ended early three times within a day: if such an open kills the node, start it with more memory. A node killed soon after may not have been scraped: the warning in its log, which names the tenant, is the reliable sign",
            None,
            counter.metric_type(),
        )?)?;
        let gauge = gauge_of(node.opens_abandoned_bytes());
        gauge.encode(encoder.encode_descriptor(
            "opens_abandoned_bytes",
            "About how many bytes are held by openings of tenants given up for getting no further, whose work has not ended: while they leave no room, tenants with a backlog are not opened",
            None,
            gauge.metric_type(),
        )?)?;
        if let Some(budget) = node.memory_budget() {
            let gauge = gauge_of(budget);
            gauge.encode(encoder.encode_descriptor(
                "memory_budget_bytes",
                "About how many bytes the tenants this node holds may take in memory together, as it reckons them, before it lets the least recently used go",
                None,
                gauge.metric_type(),
            )?)?;
        }
        let gauge = ConstGauge::new(i64::try_from(node.unsettled()).unwrap_or(i64::MAX));
        gauge.encode(encoder.encode_descriptor(
            "tenants_unsettled",
            "Tenants this node writes for with a flush or merge due or under way; a merge there is no room for stays due until there is, with no time limit (for memory, see vellev_merges_skipped_total{reason=\"no_room_in_memory\"})",
            None,
            gauge.metric_type(),
        )?)?;
        let held = node.segments();
        for (name, help, value) in [
            (
                "segments_unmerged",
                "Segments the tenants this node writes hold as flushes and restores wrote them, which no merge has taken in yet",
                held.unmerged as u64,
            ),
            (
                "segment_rows_unmerged",
                "Rows in those segments, as the segments were written: the rows awaiting a merge",
                held.unmerged_rows,
            ),
            (
                "segments_full_unclustered",
                "Segments too large to be merged with others, by their rows or by the cap on a merge's build, whose vectors have no clustered index: searched by a scan",
                held.full_unclustered as u64,
            ),
            (
                "segments_index_missing",
                "Segments with vectors due a clustered index that lack its index file, as after a restore that passed a damaged one over: until it is built, searched by a scan, or by an index held in memory alone. One too large to build under the node's limits stays counted",
                held.index_missing as u64,
            ),
            (
                "merge_cap_short",
                "1 while a merge build's share of VELLEV_MERGE_BUILD_BYTES holds too few rows for a merge to reach twice what gets a clustered index, 0 otherwise",
                u64::from(node.merge_cap_short()),
            ),
        ] {
            let gauge = gauge_of(value);
            gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
        }
        for (name, help, values) in [
            (
                "segments",
                "Segments the tenants this node writes hold, by whether they have an index file: clustered counts those with one (a clustered vector index for at least one of their collections), plain the rest",
                [("clustered", held.clustered as u64), ("plain", held.plain as u64)],
            ),
            (
                "segment_rows",
                "Rows in the segments the tenants this node writes hold, by whether the segment has an index file, as the segments were written: rows since replaced or deleted are still counted, and rows of every collection in the segment, indexed or not",
                [("clustered", held.clustered_rows), ("plain", held.plain_rows)],
            ),
        ] {
            let gauge = ConstGauge::new(0i64);
            let mut family = encoder.encode_descriptor(name, help, None, gauge.metric_type())?;
            for (index, value) in values {
                ConstGauge::new(i64::try_from(value).unwrap_or(i64::MAX))
                    .encode(family.encode_family(&[("index", index)])?)?;
            }
        }
        let gauge = ConstGauge::new(0i64);
        let mut family = encoder.encode_descriptor(
            "segment_probes",
            "Clustered indexes of the segments the tenants this node writes hold, one for each, by where their probes come from: a curve of the index's rows, one of questions asked, a curve of a source this version does not know (scanning by the index's own count), a curve of a known source that does not fit its index (corruption or a bug, scanning by the index's own count), or no curve at all (a segment from before curves, scanning by its index's own count until its rows pass)",
            None,
            gauge.metric_type(),
        )?;
        for (source, value) in [
            ("rows", held.probes.rows),
            ("queries", held.probes.queries),
            ("unknown", held.probes.unknown),
            ("unfit", held.probes.unfit),
            ("index", held.probes.index),
        ] {
            ConstGauge::new(i64::try_from(value).unwrap_or(i64::MAX))
                .encode(family.encode_family(&[("source", source)])?)?;
        }
        let keys = node.key_lookups();
        let counter = ConstCounter::new(0u64);
        let mut family = encoder.encode_descriptor(
            "key_lookups",
            "Tenant keys presented, by how they were answered: from what the node remembered, by asking the coordinator, by joining a lookup under way, or turned away as busy",
            None,
            counter.metric_type(),
        )?;
        for (outcome, count) in [
            ("remembered", keys.remembered),
            ("looked_up", keys.looked_up),
            ("shared", keys.shared),
            ("busy", keys.busy),
        ] {
            ConstCounter::new(count).encode(family.encode_family(&[("outcome", outcome)])?)?;
        }
        let opens = node.opens();
        let mut family = encoder.encode_descriptor(
            "tenant_opens",
            "Tenants this node opened, as their writer or as a copy to read from",
            None,
            counter.metric_type(),
        )?;
        for (kind, count) in [("writer", opens.writers), ("copy", opens.copies)] {
            ConstCounter::new(count).encode(family.encode_family(&[("kind", kind)])?)?;
        }
        let (opened, failed) = node.reads_waited_for_writer();
        let mut family = encoder.encode_descriptor(
            "reads_waited_for_writer",
            "Reads that waited for a writer's opening rather than open a copy beside it, by whether the opening opened or failed",
            None,
            counter.metric_type(),
        )?;
        for (outcome, count) in [("opened", opened), ("failed", failed)] {
            ConstCounter::new(count).encode(family.encode_family(&[("outcome", outcome)])?)?;
        }
        let counter = ConstCounter::new(node.opens_given_up_for_a_copy());
        counter.encode(encoder.encode_descriptor(
            "opens_given_up_for_a_copy",
            "Writers not opened as the node's copy of the tenant was still in use",
            None,
            counter.metric_type(),
        )?)?;
        let counter = ConstCounter::new(node.copies_reopened());
        counter.encode(encoder.encode_descriptor(
            "read_copy_reopened",
            "Copies for reads let go as they were ahead of the committed state, as after the coordinator's database was restored to an earlier time, and opened afresh by the next read: at most one for each tenant in a minute",
            None,
            counter.metric_type(),
        )?)?;
        let merges = node.merges();
        let counter = ConstCounter::new(node.sweeps());
        counter.encode(encoder.encode_descriptor(
            "sweeps",
            "Sweeps begun: those asked for while one ran are coalesced into one more",
            None,
            counter.metric_type(),
        )?)?;
        let kept = node.kept_by_sweeps();
        let counter = ConstCounter::new(0u64);
        let mut family = encoder.encode_descriptor(
            "sweep_tenants_kept",
            "Tenants and copies sweeps kept, by reason: held (a request, a restore, a merge that has planned or a rows pass) or building (its building lock busy)",
            None,
            counter.metric_type(),
        )?;
        for why in KeptFor::ALL {
            let reason = [("reason", why.name())];
            ConstCounter::new(kept.of(why)).encode(family.encode_family(&reason)?)?;
        }
        let counter = ConstCounter::new(node.tenants_given_up());
        counter.encode(encoder.encode_descriptor(
            "tenants_given_up",
            "Tenants given up as their maintenance or their flush task panicked, and opened afresh for the next caller: a merge lost so is in no count of merges stopped",
            None,
            counter.metric_type(),
        )?)?;
        let gauge = gauge_of(node.tenants_waiting_to_reopen());
        gauge.encode(encoder.encode_descriptor(
            "tenants_waiting_to_reopen",
            "Tenants not opened here for now, as their opens or their tasks panicked more than once lately",
            None,
            gauge.metric_type(),
        )?)?;
        let counter = ConstCounter::new(merges.stopped_for_budget);
        counter.encode(encoder.encode_descriptor(
            "merges_stopped_for_budget",
            "Merges sweeps stopped for the memory budget: none since a tenant is kept for its merge instead, and always 0",
            None,
            counter.metric_type(),
        )?)?;
        let spares = node.let_go_spares();
        let counter = ConstCounter::new(0u64);
        let mut family = encoder.encode_descriptor(
            "let_go_spares",
            "Tenants sweeps kept for a merge or a busy building lock, by how that ended: let go once no merge held it (merge_ended), kept on as it was used or the node was back within its budget (used), taken as it was kept too long (bound), or taken at the hard line on measured memory (line)",
            None,
            counter.metric_type(),
        )?;
        for (how, count) in [
            ("merge_ended", spares.merge_ended),
            ("used", spares.used),
            ("bound", spares.bound),
            ("line", spares.line),
        ] {
            ConstCounter::new(count).encode(family.encode_family(&[("how", how)])?)?;
        }
        let spared = node.tenants_spared_bytes();
        let gauge = ConstGauge::new(i64::try_from(spared).unwrap_or(i64::MAX));
        gauge.encode(encoder.encode_descriptor(
            "tenants_spared_bytes",
            "About how many bytes the tenants sweeps are keeping for a merge or a busy building lock hold",
            None,
            gauge.metric_type(),
        )?)?;
        let over = node.over_budget();
        let gauge = ConstGauge::new(i64::try_from(over).unwrap_or(i64::MAX));
        gauge.encode(encoder.encode_descriptor(
            "memory_over_budget",
            "Bytes the last sweep left the node over its memory budget with nothing more it would let go: the more of its tenants' rows' reckoning, and what their loads took with the loads under way, each with abandoned merges; 0 within it. Tenants in use or kept for a merge stay, as do, when only loads put it over, those used of late or last. A load ending mid-sweep counts twice that once, which can also let go tenants: alert only on several sweeps in a row",
            None,
            gauge.metric_type(),
        )?)?;
        let mut family = encoder.encode_descriptor(
            "merges_stopped",
            "Merges stopped, or cut off with their task past where a stop ends them, each counted once, by what first stopped it: a sweep letting its tenant go (one whose merge had not planned, which includes an attempt yet to find it had nothing to do, or one kept for its merge as long as it is kept at the most) or the hard line on measured memory (counted as let_go, though a tenant something holds is kept), its lease lost or its writer unable to write, its tenant dropped, or the node shutting down",
            None,
            counter.metric_type(),
        )?;
        for (reason, count) in [
            ("let_go", merges.stopped.let_go),
            ("lease", merges.stopped.lease),
            ("drop", merges.stopped.drop),
            ("shutdown", merges.stopped.shutdown),
        ] {
            ConstCounter::new(count).encode(family.encode_family(&[("reason", reason)])?)?;
        }
        let leases = node.leases();
        let mut family = encoder.encode_descriptor(
            "lease_changes",
            "Leases on tenants this node took (acquired), lost (its renewal was refused or ran out, or its writer could write no more) and gave back (released), each lease once: a lease lost is not also counted as given back. A node that keeps losing tenants shows here as a rate",
            None,
            counter.metric_type(),
        )?;
        for (change, count) in [
            ("acquired", leases.acquired),
            ("lost", leases.lost),
            ("released", leases.released),
        ] {
            ConstCounter::new(count).encode(family.encode_family(&[("change", change)])?)?;
        }
        let counter = ConstCounter::new(merges.hard_line_stops);
        counter.encode(encoder.encode_descriptor(
            "hard_line_stops",
            "Merges stopped because the measured anonymous memory was at the hard line, each once: among merges_stopped as let_go too",
            None,
            counter.metric_type(),
        )?)?;
        let mut family = encoder.encode_descriptor(
            "merges_skipped",
            "Merges not started, by why: over_cap, a half-dead segment whose rewrite is reckoned over the cap on a merge's build, counted at most once for each opening of its tenant; no_room_in_memory, the merge due passed over as its build had no room, each time",
            None,
            ConstCounter::new(0u64).metric_type(),
        )?;
        ConstCounter::new(merges.over_cap)
            .encode(family.encode_family(&[("reason", "over_cap")])?)?;
        ConstCounter::new(node.merge_builds().waited_for_room())
            .encode(family.encode_family(&[("reason", "no_room_in_memory")])?)?;
        let counter = ConstCounter::new(merges.over_plan);
        counter.encode(encoder.encode_descriptor(
            "merge_reckoning_over_plan",
            "Merges whose gathered reckoning came to more than 2.6 times what was planned, none dropped for it",
            None,
            counter.metric_type(),
        )?)?;
        let spills = node.spills();
        let gauge = gauge_of(spills.bytes);
        gauge.encode(encoder.encode_descriptor(
            "merge_spill_bytes",
            "Bytes of merges' vectors on local disk in files of their own, each file counted whole from when it begins until the cache takes it up as a copy or it is removed",
            None,
            gauge.metric_type(),
        )?)?;
        let counter = ConstCounter::new(spills.skipped);
        counter.encode(encoder.encode_descriptor(
            "merge_spills_skipped",
            "Merges skipped for want of room on local disk for their vectors, and what must be left there: nothing written, and tried again in a later round",
            None,
            counter.metric_type(),
        )?)?;
        let counter = ConstCounter::new(spills.failed);
        counter.encode(encoder.encode_descriptor(
            "merge_spill_failures",
            "Times a local disk failed a merge's vectors as they were written or read back to go up",
            None,
            counter.metric_type(),
        )?)?;
        let gauge = gauge_of(node.freeing());
        gauge.encode(encoder.encode_descriptor(
            "tenants_freeing_bytes",
            "About how many bytes the tenants this node writes, and any it has let go since, have taken out of their state, as a merge's commit does what it replaced, and have yet to free: in the process's memory, not in what they are reckoned to hold, and held to no budget, as it goes by itself",
            None,
            gauge.metric_type(),
        )?)?;
        let timings = node.embed_timings();
        let mut family = encoder.encode_descriptor(
            "embed_seconds",
            "Each call to an embedding model, by who runs it (local, http, bedrock) and what it is for (search: a query; write: documents to store), timed where the model is called: a text answered from a vector kept, from one another call is having made, or blank asks the model nothing and is not counted. A call that fails is counted, as slow as it was",
            None,
            MetricType::Histogram,
        )?;
        for provider in vellev_embed::ProviderKind::ALL {
            for path in vellev_embed::EmbedPath::ALL {
                let seconds = timings.seconds(provider, path);
                let seconds = Seconds {
                    count: seconds.count,
                    sum: seconds.sum,
                    buckets: seconds.buckets,
                };
                ConstSeconds(seconds).encode(
                    family
                        .encode_family(&[("provider", provider.name()), ("path", path.name())])?,
                )?;
            }
        }
        let waiting = node.waiting_for_vectors();
        let gauge = gauge_of(waiting.writes);
        gauge.encode(encoder.encode_descriptor(
            "writes_waiting_for_vectors",
            "Writes waiting now for their vectors to be made, before they are committed",
            None,
            gauge.metric_type(),
        )?)?;
        let gauge = ConstGauge::new(waiting.oldest.as_secs_f64());
        gauge.encode(encoder.encode_descriptor(
            "oldest_write_waiting_for_vectors_seconds",
            "How long the write longest waiting for its vectors has waited; zero with none waiting. It adds no time limit: an embedding provider's own still apply",
            None,
            gauge.metric_type(),
        )?)?;
        let gauge = gauge_of(node.merge_builds().flush_build_bytes());
        gauge.encode(encoder.encode_descriptor(
            "flush_build_bytes",
            "About how many bytes the flushes under way are reckoned to hold at their peaks, past the rows in memory they write: held to no budget",
            None,
            gauge.metric_type(),
        )?)?;
        let gauge = gauge_of(node.unusable_models());
        gauge.encode(encoder.encode_descriptor(
            "embedding_models_unusable",
            "Embedding models collections asked this node for that it could not run, by its build or setup or a lasting fault, and has not run since",
            None,
            gauge.metric_type(),
        )?)?;
        let gauge = gauge_of(node.local_models_loaded());
        gauge.encode(encoder.encode_descriptor(
            "local_models_loaded",
            "Local embedding models loaded or loading: each takes memory outside jemalloc, which shows as a step in the process's anonymous memory as it loads",
            None,
            gauge.metric_type(),
        )?)?;
        let counter = ConstCounter::new(merges.held_let_go);
        counter.encode(encoder.encode_descriptor(
            "merge_turns_let_go",
            "Merge turns let go as a store held what a stopped or failed merge uploaded \
             longer than any write of it may take",
            None,
            counter.metric_type(),
        )?)?;
        background(&mut encoder, node)?;
        let gauge = gauge_of(merges.largest);
        gauge.encode(encoder.encode_descriptor(
            "merge_build_largest_bytes",
            "About how many bytes the largest merge build since the node started was reckoned to hold at its peak: the node's memory may pass its budget by this, times the merges it builds at once",
            None,
            gauge.metric_type(),
        )?)?;
        for (name, help, value) in [
            (
                "merge_draining_bytes",
                "About how many bytes merges stopped and not yet ended hold, and stores keep \
                 of abandoned ones; only the latter is counted against the memory budget",
                merges.draining,
            ),
            (
                "merge_commits_waiting_bytes",
                "About how many bytes merges hold now that gave their turns back to wait to \
                 commit, as of what they hold, not their peak: going on, and in no total a \
                 sweep answers",
                merges.waiting_to_commit,
            ),
            (
                "merge_abandoned_bytes",
                "About how many bytes stores keep of merges whose turns were let go for it, \
                 counted against the memory budget",
                merges.abandoned,
            ),
        ] {
            let gauge = ConstGauge::new(i64::try_from(value).unwrap_or(i64::MAX));
            gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
        }
        let flushing = node.flushing();
        for (name, help, count) in [
            (
                "flush_failures",
                "Flushes that failed, their rows left in memory for the next try",
                flushing.failed,
            ),
            (
                "writes_backlogged",
                "Writes refused as their tenant held as many rows unflushed as it may",
                flushing.backlogged,
            ),
            (
                "writes_held_for_memory",
                "Writes refused as the node had no memory for them",
                flushing.full,
            ),
            (
                "writes_held_at_memory_line",
                "Those of writes_held_for_memory refused as the whole node's memory was at its line, whatever their own tenant held",
                flushing.full_at_line,
            ),
            (
                "writes_held_for_vectors",
                "Writes refused while as many waited for their vectors to be made as may",
                flushing.vectors_full,
            ),
            (
                "writes_held_for_unflushable",
                "Writes refused as rows that could not be flushed, their tenant's flushes failing or its hold out, held as much as they may",
                flushing.unflushable,
            ),
            (
                "writes_over_capacity",
                "Writes refused for good as their tenant's data would not fit its share of the node",
                flushing.over_capacity,
            ),
            (
                "writes_held_for_own_writes",
                "Writes refused for now as they would fit their tenant's share of the node but for its writes not yet flushed or still being made",
                flushing.own_writes,
            ),
            (
                "writes_held_for_dead_rows",
                "Writes refused for now while rows deleted or replaced take their tenant past its share of the node",
                flushing.full_of_dead,
            ),
            (
                "writes_never_fitting",
                "Writes refused for good as their tenant holds dead rows that no merge on this node can give back",
                flushing.never_fit,
            ),
        ] {
            let counter = ConstCounter::new(count);
            counter.encode(encoder.encode_descriptor(
                name,
                help,
                None,
                counter.metric_type(),
            )?)?;
        }
        for (name, help, value) in [
            (
                "unflushed_rows",
                "Rows written to the tenants this node writes and not flushed yet",
                flushing.unflushed_rows,
            ),
            (
                "unflushed_bytes",
                "About how many bytes the rows not flushed yet take in memory",
                flushing.unflushed_bytes,
            ),
        ] {
            let gauge = ConstGauge::new(i64::try_from(value).unwrap_or(i64::MAX));
            gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
        }
        Ok(())
    }
}

/// The request being answered on this task.
#[derive(Debug)]
struct Timing {
    metrics: Arc<Metrics>,
    route: String,
    /// When a read of it ended, from which [`Stage::Serialise`] is timed.
    read_ended: Mutex<Option<Instant>>,
}

tokio::task_local! {
    static TIMING: Arc<Timing>;
}

fn with(f: impl FnOnce(&Timing)) {
    let _ = TIMING.try_with(|timing| f(timing));
}

/// Record that `stage` of the request on this task took `took`.
pub(crate) fn record(stage: Stage, took: Duration) {
    with(|timing| timing.metrics.stage(&timing.route, stage, took));
}

/// `future`, recorded as `stage` of the request on this task, however it
/// ends; not if it is dropped unfinished.
pub(crate) async fn timed<F: Future>(stage: Stage, future: F) -> F::Output {
    let began = Instant::now();
    let output = future.await;
    record(stage, began.elapsed());
    output
}

/// A stage a request goes through in more than one part, as one that takes
/// its reader again once its text is embedded: recorded once, the parts
/// added up, when this is dropped.
pub(crate) struct InParts {
    stage: Stage,
    took: Option<Duration>,
}

impl InParts {
    pub(crate) fn of(stage: Stage) -> Self {
        Self { stage, took: None }
    }

    /// `future`, as one part of the stage; not if it is dropped unfinished.
    pub(crate) async fn timed<F: Future>(&mut self, future: F) -> F::Output {
        let began = Instant::now();
        let output = future.await;
        *self.took.get_or_insert(Duration::ZERO) += began.elapsed();
        output
    }
}

impl Drop for InParts {
    fn drop(&mut self) {
        if let Some(took) = self.took {
            record(self.stage, took);
        }
    }
}

/// Record what a read of the request on this task did, and that the read
/// is over.
pub(crate) fn read_ended(work: &Work) {
    with(|timing| {
        timing.metrics.work(&timing.route, work);
        *timing.read_ended.lock().expect("timing lock") = Some(Instant::now());
    });
}

/// The answer is to be another node's: what follows a read here is the
/// wait for it, not the serialising of this node's own.
pub(crate) fn sent_on() {
    with(|timing| *timing.read_ended.lock().expect("timing lock") = None);
}

fn status_class(response: &Response) -> &'static str {
    match response.status().as_u16() / 100 {
        1 => "1xx",
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        _ => "5xx",
    }
}

/// What a request's body comes to: its declared length, as far as one byte
/// over the limit, which is as much as the caller's word is taken for, or else
/// what has been read of it.
enum BodySize {
    Declared(u64),
    Read(Arc<AtomicU64>),
}

impl BodySize {
    /// `request`, and how its body's size is told, if it brings one. A body
    /// of no declared length is counted as it is read, and none of it is read
    /// for this.
    fn of(request: Request, limit: usize) -> (Request, Option<Self>) {
        match request.body().size_hint().exact() {
            Some(0) => (request, None),
            Some(length) => {
                let most = (limit as u64).saturating_add(1);
                (request, Some(Self::Declared(length.min(most))))
            }
            None => {
                let read = Arc::new(AtomicU64::new(0));
                let counted = read.clone();
                let request = request.map(|body| {
                    Body::new(body.map_frame(move |frame| {
                        if let Some(data) = frame.data_ref() {
                            counted.fetch_add(data.len() as u64, Ordering::Relaxed);
                        }
                        frame
                    }))
                });
                (request, Some(Self::Read(read)))
            }
        }
    }

    fn bytes(&self) -> u64 {
        match self {
            Self::Declared(length) => *length,
            Self::Read(read) => read.load(Ordering::Relaxed),
        }
    }
}

/// How a request came out, as its body's size is labelled.
fn outcome(status: StatusCode) -> &'static str {
    match status {
        StatusCode::PAYLOAD_TOO_LARGE => "too_large",
        status if status.is_client_error() || status.is_server_error() => "error",
        _ => "ok",
    }
}

/// Time a request to a keyed route, whole and in its stages, and record the
/// size of its body. Layered outside every other route layer, so that
/// authorising it is timed too, and one refused by any of them is counted.
pub(crate) async fn timing(Shared(app): Shared<App>, request: Request, next: Next) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "unmatched".to_string(), |path| path.as_str().to_string());
    let method = request.method().to_string();
    let timing = Arc::new(Timing {
        metrics: app.metrics().clone(),
        route,
        read_ended: Mutex::default(),
    });
    let (request, body) = BodySize::of(request, app.body_limit());
    let began = Instant::now();
    let response = TIMING.scope(timing.clone(), next.run(request)).await;
    let now = Instant::now();
    if let Some(ended) = *timing.read_ended.lock().expect("timing lock") {
        let serialised = now.saturating_duration_since(ended);
        timing
            .metrics
            .stage(&timing.route, Stage::Serialise, serialised);
    }
    if let Some(body) = body {
        timing
            .metrics
            .bodies
            .get_or_create(&BodyLabels {
                route: timing.route.clone(),
                outcome: outcome(response.status()),
            })
            .observe(body.bytes() as f64);
    }
    timing
        .metrics
        .requests
        .get_or_create(&RequestLabels {
            route: timing.route.clone(),
            method,
            status: status_class(&response),
        })
        .observe(now.duration_since(began).as_secs_f64());
    response
}

/// What the metrics listener serves: `GET /metrics` and nothing else.
pub fn router(app: App) -> Router {
    Router::new().route(
        "/metrics",
        get(move || async move {
            (
                [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
                app.metrics().encoded(),
            )
                .into_response()
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_seconds_buckets_keep_every_old_edge_and_have_an_edge_at_each_stage_target() {
        let edges = seconds_edges();
        // Sorted, no edge twice.
        assert!(edges.windows(2).all(|w| w[0] < w[1]), "{edges:?}");
        // Every edge a dashboard or alert may already name stays.
        for k in 0..16 {
            let old = 0.0001 * 2f64.powi(k);
            assert!(
                edges.iter().any(|e| (e - old).abs() < old * 1e-9),
                "the old edge {old} is gone"
            );
        }
        // Section 6's stage targets, so a p99 is held or over, never inside
        // a bucket: 0.5, 1, 2, 5, 10 and 25 ms.
        for target in [0.0005, 0.001, 0.002, 0.005, 0.010, 0.025] {
            assert!(
                edges.iter().any(|e| (e - target).abs() < target * 1e-9),
                "no edge at {target} s"
            );
        }
    }

    #[test]
    fn every_stage_has_its_own_name() {
        let names: std::collections::HashSet<_> = Stage::ALL.iter().map(|s| s.name()).collect();
        assert_eq!(names.len(), Stage::ALL.len());
    }

    #[tokio::test]
    async fn outside_a_request_nothing_is_recorded_and_nothing_fails() {
        record(Stage::Read, Duration::from_millis(1));
        read_ended(&Work::default());
        assert_eq!(timed(Stage::Auth, async { 7 }).await, 7);
    }
}
