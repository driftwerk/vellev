//! `vellev-bench`: runs both engines, one after the other, on one runner,
//! and writes `results.json`, the Markdown summary and vellev's
//! `/metrics` snapshot (design r2, §6).

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use eyre::{ensure, Result, WrapErr};
use serde_json::{json, Value};
use vellev_bench::docker::{self, Pinning};
use vellev_bench::engine::{Engine, Vellev, Weaviate};
use vellev_bench::fixture::{check_truth, Case, Filter, Fixture, Query, Truth, DIMENSIONS};
use vellev_bench::report::{self, Size};
use vellev_bench::run::{self, Measured, Phases, Plan};
use vellev_bench::sample::{self, Sampler};
use vellev_bench::tenants;

#[derive(Parser, Debug)]
struct Args {
    /// The unpacked fixture.
    #[arg(long)]
    fixture: PathBuf,
    /// The truth for the rows loaded.
    #[arg(long)]
    truth: PathBuf,
    /// How many of the fixture's passages to load, from the first.
    #[arg(long)]
    rows: u64,
    /// Where results.json, summary.md and the metrics go.
    #[arg(long)]
    out: PathBuf,
    /// Where the engines keep their data on the runner's disk.
    #[arg(long)]
    data: PathBuf,
    #[arg(long)]
    vellev_image: String,
    /// The commit vellev's image is meant to be: the image is asked, and
    /// nothing is measured unless it names this one. Needed to run vellev;
    /// on GitHub it is the run's commit unless given.
    #[arg(long, env = "GITHUB_SHA")]
    vellev_commit: Option<String>,
    #[arg(long)]
    weaviate_image: String,
    #[arg(long)]
    postgres_image: String,
    /// `vellev,weaviate`, `weaviate,vellev`, or `alternate`: vellev first
    /// on even days of the year (§2).
    #[arg(long, default_value = "alternate")]
    order: String,
    #[arg(long, value_delimiter = ',', default_value = "10,100")]
    limits: Vec<usize>,
    #[arg(long, value_delimiter = ',', default_value = "broad,mid,narrow,owner")]
    cases: Vec<String>,
    #[arg(long, default_value_t = 3)]
    reps: usize,
    #[arg(long, default_value = "0-2")]
    cpuset: String,
    #[arg(long, default_value_t = 3)]
    cpus: u32,
    #[arg(long, default_value_t = 10_240)]
    memory_mb: u64,
    #[arg(long, default_value_t = 500)]
    batch: usize,
    #[arg(long, default_value_t = 4)]
    in_flight: usize,
    /// Weaviate's tuned build (§1): maxConnections 64, efConstruction 256.
    #[arg(long)]
    tuned: bool,
    /// The SQuAD recall fixture (memories.jsonl, queries.vectors.jsonl), for
    /// the many-tenants measure (§3e); left out, it is not run.
    #[arg(long)]
    tenants: Option<PathBuf>,
    /// More environment for vellev's container, as KEY=VALUE: for a
    /// diagnosis, never a published run.
    #[arg(long)]
    vellev_env: Vec<String>,
    /// More volumes for vellev's container, as HOST:CONTAINER: for a
    /// diagnosis, such as somewhere for a profile to be written.
    #[arg(long)]
    vellev_mount: Vec<String>,
    /// Fail unless vellev holds at least one segment with a clustered
    /// index once measured: for a gate meant to exercise that index, which
    /// only a segment of more than 200,000 rows has.
    #[arg(long)]
    require_clustered: bool,
    /// Run one engine alone (`vellev` or `weaviate`), for a timing or a
    /// diagnosis: no comparison, no gate.
    #[arg(long)]
    only: Option<String>,
    /// The pull-request gate (§8): vellev alone, at its defaults, limit 10;
    /// no bursts, restarts or many tenants. Its exit says whether it held.
    #[arg(long)]
    gate_only: bool,
    /// Concurrent queries in a burst (§4).
    #[arg(long, value_delimiter = ',', default_value = "16,64")]
    burst_sizes: Vec<usize>,
    /// Bursts of each size.
    #[arg(long, default_value_t = 50)]
    bursts: usize,
    /// Time only what a match needs (DW-638, for a size where every knob
    /// at every repetition takes hours): one recall pass of every knob,
    /// then repetitions and bursts for the default and the first knob to
    /// reach each target only. The matched table reads the same list. The
    /// hybrid measure is the default point only, so its `matched_0_99` is
    /// "not reached" whenever the default is under 0.99: not a result.
    #[arg(long)]
    matched_only: bool,
    /// Record what each of the engine's directories (store, cache,
    /// postgres) holds once settled and once measured: bytes, files and
    /// the largest, in results.json under the engine's settings.
    #[arg(long)]
    disk_report: bool,
    /// The longest a load may take to settle, in seconds: the run stops
    /// with an error when it does not (DW-638: a rented server is paid by the
    /// hour, so run.sh gives 1.8 h, 6480).
    #[arg(long, default_value_t = 3 * 3600, value_parser = clap::value_parser!(u64).range(60..))]
    settle_within_secs: u64,
    /// Measure only the first N queries (a smoke run); all by default.
    #[arg(long)]
    queries: Option<usize>,
    /// F5's recheck (burst plan r2, addendum 2026-10-23): bursts of hybrid
    /// searches idle and while writers have the node embed, after the
    /// ordinary run, vellev only. Written to f5.md and results.json.
    #[arg(long)]
    f5: bool,
    /// Burst sizes of the recheck.
    #[arg(long, value_delimiter = ',', default_value = "16,32")]
    f5_sizes: Vec<usize>,
    /// Writers of the recheck's phases; the first, 0, is the idle one.
    #[arg(long, value_delimiter = ',', default_value = "0,1,2")]
    f5_writers: Vec<usize>,
    /// Section 6's stage B (burst plan r2): the stages' p99 of bursts of 16
    /// with a tenant's key and a writer going, against the plan's targets,
    /// after the ordinary run, vellev only. Written to stageb.md and
    /// results.json.
    #[arg(long)]
    stage_b: bool,
    /// Writers going while stage B's bursts are asked; 0 is the other half
    /// of the A/B, the same bursts with no writes.
    #[arg(long, default_value_t = 1)]
    stage_b_writers: usize,
    /// Queries asked at once in stage B, one phase for each size in the
    /// order given (a size may come twice, to show drift; no spaces): 16 is
    /// section 6's condition, and the default. Each size asks as many
    /// requests per repetition as `--bursts` bursts of 16 do.
    #[arg(
        long,
        value_delimiter = ',',
        default_values_t = [16usize],
        value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..=256)
    )]
    stage_b_burst: Vec<usize>,
}

fn shell(command: &str) -> String {
    Command::new("sh")
        .args(["-c", command])
        .output()
        .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .unwrap_or_default()
}

/// What the run ran on (§2).
fn environment() -> Value {
    json!({
        "lscpu": shell("lscpu"),
        "kernel": shell("uname -a"),
        "cgroup": shell("stat -fc %T /sys/fs/cgroup"),
        "docker": shell("docker version --format '{{json .Server}}'"),
        "runner_image": std::env::var("ImageVersion").ok(),
        "runner_os": std::env::var("ImageOS").ok(),
        // The harness's own run, not the image measured: see the image's.
        "harness_commit": std::env::var("GITHUB_SHA").ok(),
        "run": std::env::var("GITHUB_RUN_ID").ok(),
        "client_cpus": shell("taskset -pc $$ 2>/dev/null"),
    })
}

/// vellev first on even days of the year.
fn vellev_first(order: &str) -> Result<bool> {
    Ok(match order {
        "vellev,weaviate" => true,
        "weaviate,vellev" => false,
        "alternate" => {
            let day: u32 = shell("date -u +%j")
                .trim_start_matches('0')
                .parse()
                .unwrap_or(0);
            day.is_multiple_of(2)
        }
        other => eyre::bail!("no order {other:?}"),
    })
}

struct EngineRun {
    settings: Value,
    phases: Phases,
    measured: Vec<Measured>,
    floor: run::Floor,
    hybrid: Vec<run::HybridPoint>,
    hybrid_reference: &'static str,
    keyword: Vec<run::KeywordPoint>,
    memory: Value,
    opened: Vec<run::Opened>,
    image: Value,
    extra: Value,
}

/// What every engine goes through once it is up: load, settle, warm up,
/// measure, the fixed cost of a query; each phase sampled for memory and
/// disk.
async fn measured(
    engine: Arc<dyn Engine>,
    sampler: &Sampler,
    fixture: &Fixture,
    truth: &Truth,
    plan: &Plan,
    queries: &[Query],
    warmup: &[Query],
) -> Result<(Phases, Vec<Measured>, run::Floor, Value)> {
    let dirs = sampler.dirs.as_slice();
    engine.create(fixture.dimensions()).await?;
    sampler.phase("load");
    // A run that cannot report its disk fails at once, not after hours: the
    // directories must be there and measurable within 45 s of the load
    // starting, or when it ends if that is sooner.
    let load = run::load(engine.clone(), fixture, plan);
    tokio::pin!(load);
    let load_seconds = match plan.disk_report {
        true => {
            tokio::select! {
                loaded = &mut load => {
                    let loaded = loaded?;
                    require_directories(dirs, false).await?;
                    loaded
                }
                () = tokio::time::sleep(Duration::from_secs(45)) => {
                    // The check runs beside the load, which is polled all
                    // the while: it is not paused for the walk.
                    let check = require_directories(dirs, false);
                    tokio::pin!(check);
                    tokio::select! {
                        loaded = &mut load => {
                            let loaded = loaded?;
                            check.await?;
                            loaded
                        }
                        checked = &mut check => {
                            checked?;
                            load.await?
                        }
                    }
                }
            }
        }
        false => load.await?,
    };
    sampler.phase("settle");
    let settle_seconds = run::settle(engine.as_ref(), plan.settle_within).await?;
    eprintln!(
        "{}: loaded in {load_seconds:.0} s, settled {settle_seconds:.0} s later",
        engine.name()
    );
    let settled = engine.layout().await?;
    let mut disk = serde_json::Map::new();
    if plan.disk_report {
        // Settled, every directory holds something: before the long part.
        disk.insert(
            "after_settle".into(),
            require_directories(dirs, true).await?,
        );
    }
    sampler.phase("warmup");
    let (warmup_seconds, warmup_refused) = run::warm(engine.as_ref(), warmup).await?;
    sampler.phase("measure");
    let started = std::time::Instant::now();
    let measured = run::measure(engine.as_ref(), queries, truth, plan).await?;
    let floor = run::floor(engine.as_ref(), queries, plan.reps).await?;
    eprintln!(
        "{}: a query of the empty collection, p50 {:.2} ms p99 {:.2} ms",
        engine.name(),
        floor.p50_ms.median,
        floor.p99_ms.median
    );
    if plan.disk_report {
        // Hours of measure are never thrown away for a figure: a problem now
        // is recorded in the report under "problems", not raised.
        disk.insert("after_measure".into(), recorded_directories(dirs).await?);
    }
    Ok((
        Phases {
            load_seconds,
            settle_seconds,
            warmup_seconds,
            warmup_refused,
            measure_seconds: started.elapsed().as_secs_f64(),
            rows_per_second_loading: plan.rows as f64 / load_seconds,
            disk: plan.disk_report.then_some(Value::Object(disk)),
        },
        measured,
        floor,
        settled,
    ))
}

/// What the engine's directories hold (`--disk-report`), logged, and an
/// error naming every directory that is missing, unmeasurable or (with
/// `filled`) empty: a run does not go on without its disk figures.
async fn require_directories(dirs: &[(String, std::path::PathBuf)], filled: bool) -> Result<Value> {
    let dirs = dirs.to_vec();
    let found = tokio::task::spawn_blocking(move || sample::directories(&dirs)).await?;
    eprintln!("disk report: {found}");
    let problems = sample::unmeasured(&found, filled);
    ensure!(
        problems.is_empty(),
        "--disk-report: {}",
        problems.join("; ")
    );
    Ok(found)
}

/// The same report, never an error for what it finds: the directories'
/// problems, if any, are in it under "problems" and on stderr.
async fn recorded_directories(dirs: &[(String, std::path::PathBuf)]) -> Result<Value> {
    let dirs = dirs.to_vec();
    let mut found = tokio::task::spawn_blocking(move || sample::directories(&dirs)).await?;
    eprintln!("disk report: {found}");
    let problems = sample::unmeasured(&found, true);
    if !problems.is_empty() {
        eprintln!(
            "--disk-report (not fatal, the run is measured): {}",
            problems.join("; ")
        );
        found["problems"] = json!(problems);
    }
    Ok(found)
}

/// The engine's anonymous memory at rest: read once settled, warmed and
/// measured, after a few quiet seconds.
async fn steady(cgroups: &[std::path::PathBuf], disk: &std::path::Path) -> Result<sample::Reading> {
    tokio::time::sleep(Duration::from_secs(5)).await;
    sample::read(cgroups, disk)
}

/// Restart the engine `reps` times in `state` and time it until ready and
/// its first query answered (§4).
async fn reopened(
    state: &str,
    reps: usize,
    restart: &(dyn Fn() -> Result<()> + Sync),
    ready_url: &str,
    container: &docker::Container,
    engine: &dyn Engine,
    query: &Query,
) -> Result<run::Opened> {
    let (mut ready, mut first) = (Vec::new(), Vec::new());
    for _ in 0..reps {
        restart()?;
        let ready_in = docker::ready(ready_url, Duration::from_secs(600), container).await?;
        let started = std::time::Instant::now();
        let default = engine.points(10)[0];
        engine
            .nearest(
                &query.vector,
                Filter::of(Case::Broad, query.owner),
                10,
                default,
            )
            .await?;
        ready.push(ready_in.as_secs_f64());
        first.push(started.elapsed().as_secs_f64() * 1e3);
    }
    let opened = run::Opened {
        state: state.into(),
        ready_seconds: run::Repeated::of(&ready),
        first_query_ms: run::Repeated::of(&first),
    };
    eprintln!(
        "{}: reopened ({state}): ready in {:.1} s, first query {:.1} ms",
        engine.name(),
        opened.ready_seconds.median,
        opened.first_query_ms.median
    );
    Ok(opened)
}

fn memory(
    steady: sample::Reading,
    phases: std::collections::BTreeMap<String, sample::PhaseMemory>,
) -> Value {
    json!({
        "steady": {
            "anon_bytes": steady.anon,
            "file_cache_bytes": steady.file,
            "memory_peak_bytes_including_cache": steady.peak_including_cache,
        },
        "phases": phases,
        "note": "anon is memory.stat anon, the engine's own; the file cache is reported apart; memory.peak includes the cache",
    })
}

async fn vellev(
    args: &Args,
    fixture: &Fixture,
    truth: &Truth,
    plan: &Plan,
    pinning: &Pinning,
    queries: &[Query],
    warmup: &[Query],
) -> Result<EngineRun> {
    docker::pull(&args.postgres_image).ok();
    let data = args.data.join("vellev");
    let up = docker::vellev_up(
        &args.vellev_image,
        &args.postgres_image,
        &data,
        pinning,
        &diagnosis_env(args)?,
        &args.vellev_mount,
    )?;
    let outcome = async {
        let url = format!("http://127.0.0.1:{}", docker::VELLEV_PORT);
        let ready_url = format!("{url}/health/ready");
        docker::ready(&ready_url, Duration::from_secs(120), &up.vellev).await?;
        let engine = Arc::new(Vellev::new(
            &url,
            &format!("http://127.0.0.1:{}", docker::VELLEV_METRICS_PORT),
            docker::VELLEV_KEY,
            "bench",
        )?);
        // The pools were set by environment (§2): read back before anything
        // is loaded, or the run fails.
        Vellev::threads_as_set(&engine.metrics().await?, pinning.cpus)?;
        let cgroups = vec![up.vellev.cgroup()?, up.postgres.cgroup()?];
        let mut sampler = Sampler::start(
            cgroups.clone(),
            args.data.clone(),
            "create",
            Some(format!("http://127.0.0.1:{}/metrics", docker::VELLEV_METRICS_PORT)),
        );
        sampler.dirs = vec![
            ("store".to_string(), up.store.clone()),
            ("cache".to_string(), up.cache.clone()),
            ("postgres".to_string(), data.join("postgres")),
        ];
        let (phases, measured, floor, settled) =
            measured(engine.clone(), &sampler, fixture, truth, plan, queries, warmup).await?;
        let at_rest = steady(&cgroups, &args.data).await?;
        sampler.phase("hybrid");
        let reference = run::vellev_reference(&engine, queries, truth).await?;
        let hybrid = run::hybrid(engine.as_ref(), queries, &reference, plan.reps, plan.defaults_only || plan.matched_only).await?;
        sampler.phase("keyword");
        let keyword = run::keyword(engine.as_ref(), queries, plan).await?;
        let mut settings = engine.settings().await?;
        // The segments once the writes settled, beside those after
        // measuring: the gate holds them to be the same.
        settings["segments_settled"] = settled;
        std::fs::write(args.out.join("vellev-metrics.txt"), engine.metrics().await?)?;
        sampler.phase("open");
        let cold = || {
            up.vellev.stop()?;
            docker::emptied(&up.cache)?;
            docker::drop_caches()?;
            up.vellev.start()
        };
        let warm = || {
            up.vellev.stop()?;
            up.vellev.start()
        };
        let opened = match plan.defaults_only {
            true => vec![],
            false => vec![
                reopened("empty local disk (its cache directory emptied, the store kept) and the OS page cache dropped", plan.reps, &cold, &ready_url, &up.vellev, engine.as_ref(), &queries[0]).await?,
                reopened("warm OS page cache", plan.reps, &warm, &ready_url, &up.vellev, engine.as_ref(), &queries[0]).await?,
            ],
        };
        let f5 = match args.f5 {
            true => {
                sampler.phase("f5");
                let report = vellev_bench::f5::run(
                    &engine,
                    queries,
                    &args.f5_sizes,
                    &args.f5_writers,
                    args.bursts,
                    plan.reps,
                )
                .await?;
                let table = vellev_bench::f5::markdown(&report);
                std::fs::write(args.out.join("f5.md"), &table)?;
                println!("{table}");
                serde_json::to_value(&report)?
            }
            false => Value::Null,
        };
        settings["f5"] = f5;
        let stage_b = match args.stage_b {
            true => {
                sampler.phase("stage_b");
                let mut reports = Vec::new();
                let mut table = String::new();
                for (place, size) in args.stage_b_burst.iter().enumerate() {
                    if place > 0 {
                        // The last phase's flushes and merges end before
                        // the next one is measured.
                        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                    }
                    let report = vellev_bench::stageb::run(
                        &engine,
                        queries,
                        args.bursts,
                        plan.reps,
                        args.stage_b_writers,
                        *size,
                        place + 1,
                    )
                    .await?;
                    table.push_str(&vellev_bench::stageb::markdown(&report));
                    table.push('\n');
                    reports.push(report);
                    // What has been measured survives a later phase failing.
                    std::fs::write(args.out.join("stageb.md"), &table)?;
                    std::fs::write(
                        args.out.join("stageb.json"),
                        serde_json::to_vec_pretty(&reports)?,
                    )?;
                }
                println!("{table}");
                serde_json::to_value(&reports)?
            }
            false => Value::Null,
        };
        settings["stage_b"] = stage_b;
        let memory = memory(at_rest, sampler.stop());
        eyre::Ok(EngineRun {
            settings,
            phases,
            measured,
            floor,
            hybrid,
            keyword,
            hybrid_reference: "the truth's exact top 100 as the vector leg, vellev's keyword search as the keyword leg, fused by vellev's own fusion (vellev_index::fusion::fuse) at alpha 0.75 with relative scores; fused in f32 from f64 cosines, so fused scores within about 1e-6 may swap at the 10th place",
            memory,
            opened,
            image: json!({ "image": args.vellev_image, "commit": args.vellev_commit, "digest": docker::digest(&args.vellev_image)?, "postgres": args.postgres_image, "postgres_digest": docker::digest(&args.postgres_image)? }),
            extra: json!({ "postgres": "runs on the same CPUs as vellev, within the same memory (512 MiB of it), and its memory is counted with vellev's" }),
        })
    }
    .await;
    if outcome.is_err() {
        eprintln!("vellev logs:\n{}", up.vellev.logs());
    }
    docker::down(&up.containers(), &data)?;
    outcome
}

async fn weaviate(
    args: &Args,
    fixture: &Fixture,
    truth: &Truth,
    plan: &Plan,
    pinning: &Pinning,
    queries: &[Query],
    warmup: &[Query],
) -> Result<EngineRun> {
    docker::pull(&args.weaviate_image).ok();
    let data = args.data.join("weaviate");
    let container = docker::weaviate_up(&args.weaviate_image, &data, pinning, &[])?;
    let outcome = async {
        let url = format!("http://127.0.0.1:{}", docker::WEAVIATE_PORT);
        let ready_url = format!("{url}/v1/.well-known/ready");
        docker::ready(&ready_url, Duration::from_secs(120), &container).await?;
        let index = match args.tuned {
            true => json!({ "maxConnections": 64, "efConstruction": 256 }),
            false => json!({}),
        };
        let engine = Arc::new(Weaviate::new(&url, index)?);
        let cgroups = vec![container.cgroup()?];
        let mut sampler = Sampler::start(cgroups.clone(), args.data.clone(), "create", None);
        sampler.dirs = vec![("weaviate".to_string(), data.clone())];
        let (phases, measured, floor, _) =
            measured(engine.clone(), &sampler, fixture, truth, plan, queries, warmup).await?;
        let at_rest = steady(&cgroups, &args.data).await?;
        sampler.phase("hybrid");
        let reference = run::weaviate_reference(engine.as_ref(), queries, plan.rows).await?;
        let hybrid = run::hybrid(engine.as_ref(), queries, &reference, plan.reps, plan.defaults_only || plan.matched_only).await?;
        sampler.phase("keyword");
        let keyword = run::keyword(engine.as_ref(), queries, plan).await?;
        let settings = engine.settings().await?;
        sampler.phase("open");
        engine.set(engine.points(10)[0]).await?;
        let cold = || {
            container.stop()?;
            docker::drop_caches()?;
            container.start()
        };
        let warm = || {
            container.stop()?;
            container.start()
        };
        let opened = vec![
            reopened("the OS page cache dropped (Weaviate keeps its data on the local disk alone, so there is no emptier state)", plan.reps, &cold, &ready_url, &container, engine.as_ref(), &queries[0]).await?,
            reopened("warm OS page cache", plan.reps, &warm, &ready_url, &container, engine.as_ref(), &queries[0]).await?,
        ];
        let memory = memory(at_rest, sampler.stop());
        eyre::Ok(EngineRun {
            settings,
            phases,
            measured,
            floor,
            hybrid,
            keyword,
            hybrid_reference: "Weaviate's own hybrid (alpha 0.75, relativeScoreFusion) with ef set to the number of rows: near-exhaustive, not proven exact",
            memory,
            opened,
            image: json!({ "image": args.weaviate_image, "digest": docker::digest(&args.weaviate_image)?, "tuned": args.tuned }),
            extra: json!({
                "env": { "GOMAXPROCS": pinning.cpus, "LIMIT_RESOURCES": true },
                "settled": "the vector queue of every shard empty and its indexing READY; Weaviate exposes no signal for compaction, so compaction is not waited for",
            }),
        })
    }
    .await;
    if outcome.is_err() {
        eprintln!("weaviate logs:\n{}", container.logs());
    }
    docker::down(&[&container], &data)?;
    outcome
}

/// The many-tenants measure (§3e) on one engine, sampled for anonymous
/// memory once loaded, settled and searched.
#[allow(clippy::too_many_arguments)]
async fn many_tenants(
    engine: &dyn tenants::Tenanted,
    cgroups: &[std::path::PathBuf],
    disk: &std::path::Path,
    memories: &[tenants::Memory],
    queries: &[Vec<f32>],
    reps: usize,
    index: &str,
    headline: bool,
) -> Result<tenants::Measured> {
    let (load_seconds, settle_seconds, p50_ms, p99_ms, refused) =
        tenants::measure(engine, memories, queries, reps, Duration::from_secs(3600)).await?;
    let anon = steady(cgroups, disk).await?.anon;
    eprintln!(
        "many tenants ({index}): loaded in {load_seconds:.0} s, settled {settle_seconds:.0} s later; p50 {:.2} ms p99 {:.2} ms; anon {:.0} MiB",
        p50_ms.median,
        p99_ms.median,
        anon as f64 / (1024.0 * 1024.0)
    );
    Ok(tenants::Measured {
        index: index.into(),
        headline,
        load_seconds,
        settle_seconds,
        p50_ms,
        p99_ms,
        anon_bytes: anon,
        refused,
    })
}

async fn vellev_tenants(
    args: &Args,
    dir: &std::path::Path,
    pinning: &Pinning,
    reps: usize,
) -> Result<Vec<tenants::Measured>> {
    let memories = tenants::read_memories(&dir.join("memories.jsonl"))?;
    let queries = tenants::read_queries(&dir.join("queries.vectors.jsonl"))?;
    let data = args.data.join("vellev-tenants");
    // A tenant not searched for 10 minutes is let go (§3e).
    let env = [("VELLEV_TENANT_IDLE_SECS".to_string(), "600".to_string())];
    let up = docker::vellev_up(
        &args.vellev_image,
        &args.postgres_image,
        &data,
        pinning,
        &[env.to_vec(), diagnosis_env(args)?].concat(),
        &args.vellev_mount,
    )?;
    let outcome = async {
        let url = format!("http://127.0.0.1:{}", docker::VELLEV_PORT);
        docker::ready(
            &format!("{url}/health/ready"),
            Duration::from_secs(120),
            &up.vellev,
        )
        .await?;
        let engine = tenants::VellevTenants {
            url,
            key: docker::VELLEV_KEY.into(),
            metrics: format!("http://127.0.0.1:{}", docker::VELLEV_METRICS_PORT),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(600))
                .build()?,
        };
        let cgroups = vec![up.vellev.cgroup()?, up.postgres.cgroup()?];
        let measured = many_tenants(
            &engine,
            &cgroups,
            &args.data,
            &memories,
            &queries,
            reps,
            "vellev, a tenant each",
            true,
        )
        .await?;
        eyre::Ok(vec![measured])
    }
    .await;
    if outcome.is_err() {
        eprintln!("vellev logs:\n{}", up.vellev.logs());
    }
    docker::down(&up.containers(), &data)?;
    outcome
}

async fn weaviate_tenants(
    args: &Args,
    dir: &std::path::Path,
    pinning: &Pinning,
    reps: usize,
) -> Result<Vec<tenants::Measured>> {
    let memories = tenants::read_memories(&dir.join("memories.jsonl"))?;
    let queries = tenants::read_queries(&dir.join("queries.vectors.jsonl"))?;
    let mut measured = Vec::new();
    // Weaviate's guidance for small tenants: dynamic as the headline, flat
    // beside it; default HNSW reported but not as the headline (§3e). Each
    // in a Weaviate of its own, so that each one's memory is its own.
    for (index, headline) in [("dynamic", true), ("flat", false), ("hnsw", false)] {
        let data = args.data.join(format!("weaviate-tenants-{index}"));
        let env = [("ASYNC_INDEXING".to_string(), "true".to_string())];
        let container = docker::weaviate_up(&args.weaviate_image, &data, pinning, &env)?;
        let outcome = async {
            let url = format!("http://127.0.0.1:{}", docker::WEAVIATE_PORT);
            docker::ready(
                &format!("{url}/v1/.well-known/ready"),
                Duration::from_secs(120),
                &container,
            )
            .await?;
            let engine = tenants::WeaviateTenants {
                url,
                http: reqwest::Client::builder()
                    .timeout(Duration::from_secs(600))
                    .build()?,
                index: index.into(),
            };
            let cgroups = vec![container.cgroup()?];
            let label = format!("weaviate, {index}");
            many_tenants(
                &engine, &cgroups, &args.data, &memories, &queries, reps, &label, headline,
            )
            .await
        }
        .await;
        if outcome.is_err() {
            eprintln!("weaviate logs:\n{}", container.logs());
        }
        docker::down(&[&container], &data)?;
        measured.push(outcome?);
    }
    Ok(measured)
}

/// The resources section of the summary: memory, load and settle, open
/// times, and bursts at each engine's matched broad point.
fn resources(runs: &[(&str, &EngineRun)], matches: &[report::Match]) -> String {
    let mib = |bytes: &Value| bytes.as_f64().unwrap_or(0.0) / (1024.0 * 1024.0);
    let mut out = String::from(
        "\n## Memory, load and open time\n\nAnonymous memory is the engine's own (`memory.stat` anon); vellev's includes its Postgres. Load to settled is not a headline measure: the engines put the work in different places.\n\n| Engine | anon at rest MiB | anon peak MiB (phase) | disk peak GiB | load s | settle s | rows/s |\n|---|---|---|---|---|---|---|\n",
    );
    for (name, run) in runs {
        let phases = run.memory["phases"]
            .as_object()
            .cloned()
            .unwrap_or_default();
        let (peak_phase, peak) = phases
            .iter()
            .map(|(phase, m)| (phase.clone(), mib(&m["anon_peak"])))
            .fold((String::new(), 0.0), |a, b| if b.1 > a.1 { b } else { a });
        let disk = phases
            .values()
            .map(|m| m["disk_used_peak"].as_f64().unwrap_or(0.0))
            .fold(0.0, f64::max)
            / (1024.0 * 1024.0 * 1024.0);
        out.push_str(&format!(
            "| {name} | {:.0} | {peak:.0} ({peak_phase}) | {disk:.1} | {:.0} | {:.0} | {:.0} |\n",
            mib(&run.memory["steady"]["anon_bytes"]),
            run.phases.load_seconds,
            run.phases.settle_seconds,
            run.phases.rows_per_second_loading,
        ));
    }
    out.push_str("\nQueries turned away as busy (429 or 503), counted beside the times and never taken as answers:\n\n");
    for (name, run) in runs {
        let points: u64 = run.measured.iter().map(|m| m.refused).sum();
        let bursts: u64 = run
            .measured
            .iter()
            .flat_map(|m| &m.bursts)
            .map(|b| b.refused)
            .sum();
        let hybrid: u64 = run.hybrid.iter().map(|h| h.refused).sum();
        let keyword: u64 = run.keyword.iter().map(|k| k.refused).sum();
        out.push_str(&format!(
            "- {name}: {points} of the single queries, {bursts} in bursts, {hybrid} hybrid, {keyword} keyword, {} warm-up, {} of the empty collection\n",
            run.phases.warmup_refused, run.floor.refused
        ));
    }
    out.push_str("\n| Engine | Restart state | ready s | first query ms |\n|---|---|---|---|\n");
    for (name, run) in runs {
        for opened in &run.opened {
            out.push_str(&format!(
                "| {name} | {} | {:.1} | {:.1} |\n",
                opened.state, opened.ready_seconds.median, opened.first_query_ms.median
            ));
        }
    }
    out.push_str("\n### Bursts at each engine's matched point (broad, limit 10, 0.99)\n\nQueries an engine turned away as busy (429 or 503) are left out of the times and counted beside them.\n\n| Engine | Point | Size | p50 ms | p99 ms | max ms | refused |\n|---|---|---|---|---|---|---|\n");
    for m in matches
        .iter()
        .filter(|m| m.case == Case::Broad && m.target == 0.99)
    {
        if let Some(point) = &m.point {
            for burst in &point.bursts {
                out.push_str(&format!(
                    "| {} | {} | {} | {:.2} | {:.2} | {:.2} | {} of {} |\n",
                    m.engine,
                    point.label,
                    burst.size,
                    burst.p50_ms.median,
                    burst.p99_ms.median,
                    burst.max_ms.median,
                    burst.refused,
                    burst.asked
                ));
            }
        }
    }
    out
}

/// The `--vellev-env` settings as pairs.
fn diagnosis_env(args: &Args) -> Result<Vec<(String, String)>> {
    let mut env: Vec<(String, String)> = args
        .vellev_env
        .iter()
        .map(|pair| {
            pair.split_once('=')
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .ok_or_else(|| eyre::eyre!("--vellev-env {pair:?} is not KEY=VALUE"))
        })
        .collect::<Result<_>>()?;
    if args.f5 {
        // The benchmark's node has no local model (VELLEV_LOCAL_MODEL is
        // blank); the recheck needs one to embed what its writers put. The
        // last of a repeated variable is the one the container gets.
        env.push(("VELLEV_LOCAL_MODEL".into(), "BAAI/bge-base-en-v1.5".into()));
    }
    Ok(env)
}

/// One engine alone, for a timing or a diagnosis: its whole run, written
/// out, with no comparison and no gate.
#[allow(clippy::too_many_arguments)]
async fn alone(
    args: &Args,
    engine: &str,
    fixture: &Fixture,
    truth: &Truth,
    plan: &Plan,
    pinning: &Pinning,
    queries: &[Query],
    warmup: &[Query],
    environment: Value,
) -> Result<()> {
    let (run, many) = match engine {
        "vellev" => {
            let run = vellev(args, fixture, truth, plan, pinning, queries, warmup).await?;
            let many = match &args.tenants {
                Some(dir) => vellev_tenants(args, dir, pinning, args.reps).await?,
                None => vec![],
            };
            (run, many)
        }
        "weaviate" => {
            let run = weaviate(args, fixture, truth, plan, pinning, queries, warmup).await?;
            let many = match &args.tenants {
                Some(dir) => weaviate_tenants(args, dir, pinning, args.reps).await?,
                None => vec![],
            };
            (run, many)
        }
        other => eyre::bail!("no engine {other:?}"),
    };
    let size = size_of(args, fixture);
    let results = results_of(
        size,
        environment,
        !many.is_empty(),
        json!({
            "kind": format!("{engine} alone: no comparison, no gate"),
            "vellev_diagnosis_env": args.vellev_env,
            "engine": {
                "image": run.image, "settings": run.settings, "phases": run.phases, "points": run.measured,
                "query_floor": run.floor, "memory": run.memory, "opened": run.opened, "hybrid": run.hybrid, "keyword": run.keyword,
            },
            "many_tenants": many,
        }),
    )?;
    std::fs::write(
        args.out.join("results.json"),
        serde_json::to_string_pretty(&results)?,
    )?;
    std::fs::write(args.out.join("summary.md"), report::alone(engine, size))?;
    Ok(())
}

/// What a run on `fixture` searches.
fn size_of(args: &Args, fixture: &Fixture) -> Size {
    Size {
        rows: args.rows,
        dimensions: fixture.dimensions(),
    }
}

/// A run's results.json: what every one says of its run, `said`, its kind's
/// own, and, where many tenants were measured, their dimensions.
fn results_of(size: Size, environment: Value, many_ran: bool, said: Value) -> Result<Value> {
    let many = many_ran.then(|| ("many_tenants_dimensions".to_string(), json!(DIMENSIONS)));
    let head = json!({
        "schema": 1,
        "rows": size.rows,
        "dimensions": size.dimensions,
        "environment": environment,
    });
    match (head, said) {
        (Value::Object(head), Value::Object(said)) => Ok(Value::Object(
            head.into_iter().chain(said).chain(many).collect(),
        )),
        (_, said) => eyre::bail!("a run's own results are an object, not {said}"),
    }
}

/// The pull-request gate (§8): vellev alone at its defaults on the slice
/// loaded, held to the same thresholds as the nightly.
#[allow(clippy::too_many_arguments)]
async fn gate_only(
    args: &Args,
    fixture: &Fixture,
    truth: &Truth,
    plan: &Plan,
    pinning: &Pinning,
    queries: &[Query],
    warmup: &[Query],
    cases: &[Case],
    environment: Value,
) -> Result<()> {
    let run = vellev(args, fixture, truth, plan, pinning, queries, warmup).await?;
    let segments = run.settings["segments"].clone();
    let settled = run.settings["segments_settled"].clone();
    eprintln!("vellev's segments once settled: {settled}; once measured: {segments}");
    let gate = report::gate(
        &run.measured,
        cases,
        report::hybrid_check(&run.hybrid).into_iter().collect(),
    );
    let size = size_of(args, fixture);
    let results = results_of(
        size,
        environment,
        false,
        json!({
            "kind": "pull-request gate",
            "queries": queries.len(),
            "vellev_diagnosis_env": args.vellev_env,
            "vellev": { "image": run.image, "settings": run.settings, "phases": run.phases, "points": run.measured, "hybrid": run.hybrid },
            "gate": gate,
        }),
    )?;
    std::fs::write(
        args.out.join("results.json"),
        serde_json::to_string_pretty(&results)?,
    )?;
    let header = format!(
        "The pull-request gate: vellev at its defaults, limit 10. Segments once measured: {} clustered ({} rows), {} without a clustered index ({} rows).",
        segments["clustered"], segments["clustered_rows"], segments["plain"], segments["plain_rows"]
    );
    let summary = report::summary(&[], &[], &[], &[], &gate, size, &header);
    std::fs::write(args.out.join("summary.md"), &summary)?;
    println!("{summary}");
    Vellev::same_segments(&settled, &segments)?;
    if args.require_clustered {
        let clustered = segments["clustered"].as_f64();
        ensure!(
            clustered.is_some_and(|clustered| clustered >= 1.0),
            "no segment with a clustered index was measured ({segments}): the gate did not exercise it"
        );
    }
    ensure!(gate.passed, "the hard gate failed: see summary.md");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    std::fs::create_dir_all(&args.out)?;
    let fixture = Fixture::at(&args.fixture)?;
    let truth = Truth::read(&args.truth).wrap_err("the truth")?;
    let cases = args
        .cases
        .iter()
        .map(|name| Case::from_name(name))
        .collect::<Result<Vec<_>>>()?;
    let mut queries = fixture.queries("queries")?;
    // Against every question of the fixture, before any are left out.
    check_truth(&args.truth, fixture.dimensions(), args.rows, queries.len())?;
    if let Some(n) = args.queries {
        queries.truncate(n);
    }
    let warmup = fixture.queries("warmup")?;
    let plan = Plan {
        rows: args.rows,
        limits: args.limits.clone(),
        cases: cases.clone(),
        reps: args.reps,
        batch: args.batch,
        in_flight: args.in_flight,
        settle_within: Duration::from_secs(args.settle_within_secs),
        defaults_only: args.gate_only,
        matched_only: args.matched_only,
        disk_report: args.disk_report,
        burst_sizes: match args.gate_only {
            true => vec![],
            false => args.burst_sizes.clone(),
        },
        bursts: args.bursts,
    };
    let pinning = Pinning {
        cpuset: args.cpuset.clone(),
        cpus: args.cpus,
        memory_mb: args.memory_mb,
    };
    let environment = environment();
    ensure!(
        !args.f5 || (!args.gate_only && args.only.as_deref().is_none_or(|only| only == "vellev")),
        "--f5 is a recheck of vellev's, in an ordinary run: not with --gate-only, and not with --only weaviate"
    );
    ensure!(
        !args.f5
            || (!args.f5_sizes.is_empty()
                && args.f5_writers.first() == Some(&0)
                && args.f5_writers.iter().any(|&writers| writers > 0)),
        "--f5 needs a burst size, and --f5-writers starting with 0, the idle phase the others are held to, and then a count above 0"
    );
    ensure!(
        !args.stage_b
            || (!args.gate_only && args.only.as_deref().is_none_or(|only| only == "vellev")),
        "--stage-b is a measure of vellev's, in an ordinary run: not with --gate-only, and not with --only weaviate"
    );
    // Before either engine is up or anything is loaded (DW-1094).
    if args.only.as_deref() != Some("weaviate") {
        let meant = args.vellev_commit.as_deref().ok_or_else(|| {
            eyre::eyre!("--vellev-commit: say which commit {} is", args.vellev_image)
        })?;
        docker::built_from(&args.vellev_image, meant)?;
    }
    if args.gate_only {
        return gate_only(
            &args,
            &fixture,
            &truth,
            &plan,
            &pinning,
            &queries,
            &warmup,
            &cases,
            environment,
        )
        .await;
    }
    if let Some(engine) = &args.only {
        return alone(
            &args,
            engine,
            &fixture,
            &truth,
            &plan,
            &pinning,
            &queries,
            &warmup,
            environment,
        )
        .await;
    }
    let first_vellev = vellev_first(&args.order)?;
    let (mut vellev_run, mut weaviate_run) = (None, None);
    let (mut vellev_many, mut weaviate_many) = (Vec::new(), Vec::new());
    for turn in 0..2 {
        if (turn == 0) == first_vellev {
            vellev_run =
                Some(vellev(&args, &fixture, &truth, &plan, &pinning, &queries, &warmup).await?);
            if let Some(dir) = &args.tenants {
                vellev_many = vellev_tenants(&args, dir, &pinning, args.reps).await?;
            }
        } else {
            weaviate_run =
                Some(weaviate(&args, &fixture, &truth, &plan, &pinning, &queries, &warmup).await?);
            if let Some(dir) = &args.tenants {
                weaviate_many = weaviate_tenants(&args, dir, &pinning, args.reps).await?;
            }
        }
    }
    let (vellev_run, weaviate_run) = (vellev_run.expect("ran"), weaviate_run.expect("ran"));
    let mut matches = report::matches("vellev", &vellev_run.measured);
    matches.extend(report::matches("weaviate", &weaviate_run.measured));
    matches.sort_by(|a, b| {
        a.case
            .cmp(&b.case)
            .then(a.target.total_cmp(&b.target))
            .then(a.engine.cmp(&b.engine))
    });
    let gate = report::gate(
        &vellev_run.measured,
        &cases,
        report::hybrid_check(&vellev_run.hybrid)
            .into_iter()
            .collect(),
    );
    let engine_json = |run: &EngineRun| {
        json!({
            "image": run.image,
            "settings": run.settings,
            "phases": run.phases,
            "notes": run.extra,
            "query_floor": run.floor,
            "keyword": run.keyword,
            "memory": run.memory,
            "opened": run.opened,
            "hybrid": { "reference": run.hybrid_reference, "points": run.hybrid, "matched_0_99": report::hybrid_matched(&run.hybrid) },
            "points": run.measured,
        })
    };
    let size = size_of(&args, &fixture);
    let many_ran = !vellev_many.is_empty() || !weaviate_many.is_empty();
    let results = results_of(
        size,
        environment,
        many_ran,
        json!({
            "queries": queries.len(),
            "order": if first_vellev { "vellev,weaviate" } else { "weaviate,vellev" },
            "pinning": { "engine_cpuset": args.cpuset, "engine_cpus": args.cpus, "engine_memory_mb": args.memory_mb },
            "reps": args.reps,
            "targets": report::TARGETS.map(|t| t as f64 / 100.0),
            "vellev_diagnosis_env": args.vellev_env,
            "engines": { "vellev": engine_json(&vellev_run), "weaviate": engine_json(&weaviate_run) },
            "matched": matches,
            "many_tenants": {
                "vellev": vellev_many,
                "weaviate": weaviate_many,
                "tenants": "200 of 593 rows and one of 50,000, cut independently from the SQuAD recall fixture's 118,609 rows; each query asks a tenant drawn with a fixed seed",
                "settings": "vellev lets a tenant go after 10 minutes idle (VELLEV_TENANT_IDLE_SECS=600); Weaviate runs with ASYNC_INDEXING=true, which its dynamic index needs",
                "idle_tenant_open": "not published: Weaviate has no equivalent of letting a tenant go once idle (its tenants go cold only when told), so the same event cannot be measured on both sides (§3e)",
            },
            "gate": gate,
        }),
    )?;
    std::fs::write(
        args.out.join("results.json"),
        serde_json::to_string_pretty(&results)?,
    )?;
    let header = format!(
        "Order: {}. Engines pinned to CPUs {} ({} CPUs, {} MiB); the client on the rest. Each latency is the median of {} runs.",
        results["order"].as_str().unwrap_or_default(),
        args.cpuset,
        args.cpus,
        args.memory_mb,
        args.reps
    );
    let floors = [
        ("vellev", vellev_run.floor),
        ("weaviate", weaviate_run.floor),
    ];
    let hybrids = [
        ("vellev", report::hybrid_matched(&vellev_run.hybrid)),
        ("weaviate", report::hybrid_matched(&weaviate_run.hybrid)),
    ];
    let keywords = [
        ("vellev", vellev_run.keyword.as_slice()),
        ("weaviate", weaviate_run.keyword.as_slice()),
    ];
    let mut summary = report::summary(&matches, &hybrids, &keywords, &floors, &gate, size, &header);
    if many_ran {
        summary.push_str(&format!("\n## Many tenants\n\n200 tenants of 593 rows and one of 50,000, at {DIMENSIONS} dimensions, each query asking a tenant drawn with a fixed seed, limit 10. The cost of opening an idle tenant is not published: Weaviate has no equivalent of letting a tenant go once idle.\n\n| Engine | Headline | p50 ms | p99 ms | anon MiB | load s |\n|---|---|---|---|---|---|\n"));
        for m in vellev_many.iter().chain(&weaviate_many) {
            summary.push_str(&format!(
                "| {} | {} | {:.2} | {:.2} | {:.0} | {:.0} |\n",
                m.index,
                if m.headline { "yes" } else { "no" },
                m.p50_ms.median,
                m.p99_ms.median,
                m.anon_bytes as f64 / (1024.0 * 1024.0),
                m.load_seconds
            ));
        }
    }
    summary.push_str(&resources(
        &[("vellev", &vellev_run), ("weaviate", &weaviate_run)],
        &matches,
    ));
    std::fs::write(args.out.join("summary.md"), &summary)?;
    println!("{summary}");
    ensure!(gate.passed, "the hard gate failed: see summary.md");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(extra: &[&str]) -> Result<Args, clap::Error> {
        let mut argv = vec![
            "vellev-bench",
            "--fixture",
            "f",
            "--truth",
            "t",
            "--rows",
            "1",
            "--out",
            "o",
            "--data",
            "d",
            "--vellev-image",
            "v",
            "--weaviate-image",
            "w",
            "--postgres-image",
            "p",
        ];
        argv.extend_from_slice(extra);
        Args::try_parse_from(argv)
    }

    #[test]
    fn results_say_the_size_searched_apart_from_what_the_run_ran_on() {
        let size = Size {
            rows: 5000,
            dimensions: 1024,
        };
        let of = |many_ran, said| results_of(size, json!({"kernel": "k"}), many_ran, said);
        let mut expected = json!({
            "schema": 1,
            "rows": 5000,
            "dimensions": 1024,
            "environment": {"kernel": "k"},
            "kind": "a kind",
        });
        assert_eq!(of(false, json!({"kind": "a kind"})).unwrap(), expected);
        expected["many_tenants_dimensions"] = json!(DIMENSIONS);
        assert_eq!(of(true, json!({"kind": "a kind"})).unwrap(), expected);
        assert!(of(false, json!(["a kind"])).is_err());
    }

    #[test]
    fn a_settle_may_take_three_hours_unless_the_run_says_less() {
        assert_eq!(parse(&[]).unwrap().settle_within_secs, 3 * 3600);
        assert_eq!(
            parse(&["--settle-within-secs", "6480"])
                .unwrap()
                .settle_within_secs,
            6480
        );
        assert!(parse(&["--settle-within-secs", "0"]).is_err());
        assert!(parse(&["--settle-within-secs", "soon"]).is_err());
    }
}
