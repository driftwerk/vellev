//! One engine's run (design r2, §6): fetch is the workflow's; then up,
//! load, settle, warm up, measure and down, each timed.

use std::sync::Arc;
use std::time::{Duration, Instant};

use eyre::{ensure, Result};
use futures::stream::{self, StreamExt, TryStreamExt};
use serde::Serialize;

use crate::engine::{Engine, Knob};
use crate::fixture::{Case, Filter, Fixture, Query, Truth};
use crate::measure::{found_at, median, percentile, Recall};

/// What one run measures.
#[derive(Debug, Clone)]
pub struct Plan {
    /// Passages loaded, the first of the fixture's.
    pub rows: u64,
    pub limits: Vec<usize>,
    pub cases: Vec<Case>,
    /// Repetitions of each latency figure (§2): recall is deterministic
    /// and taken from the first.
    pub reps: usize,
    /// Rows a load request carries, and requests in flight at once.
    pub batch: usize,
    pub in_flight: usize,
    /// The longest a load may take to settle.
    pub settle_within: Duration,
    /// Only each engine's default point, for the pull-request gate (§8).
    pub defaults_only: bool,
    /// Time only the default and the first knob to reach each recall
    /// target (`knobs_to_time`), after one recall pass of the rest.
    pub matched_only: bool,
    /// Record the engine's directories once settled and once measured.
    pub disk_report: bool,
    /// Concurrent queries in a burst (§4), and bursts of each size.
    pub burst_sizes: Vec<usize>,
    pub bursts: usize,
}

/// A figure repeated: its median, and the spread of the repetitions.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Repeated {
    pub median: f64,
    pub min: f64,
    pub max: f64,
}

impl Repeated {
    pub fn of(values: &[f64]) -> Repeated {
        Repeated {
            median: median(values),
            min: values.iter().copied().fold(f64::INFINITY, f64::min),
            max: values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        }
    }
}

/// One knob point under one case at one limit.
#[derive(Debug, Clone, Serialize)]
pub struct Measured {
    pub limit: usize,
    pub case: Case,
    pub knob: Knob,
    pub label: String,
    pub recall: Recall,
    pub recall_share: f64,
    pub same_top_1: Recall,
    /// Milliseconds, each the median of the repetitions.
    pub p50_ms: Repeated,
    pub p99_ms: Repeated,
    /// At limit 10: queries asked `size` at once.
    pub bursts: Vec<Burst>,
    /// Queries the engine turned away as busy, over every repetition: no
    /// answer for recall, no time for the latencies.
    pub refused: u64,
}

/// Queries asked `size` at once, `bursts` times (§4): each query's time
/// from the burst's start to its answer, over every query of every burst,
/// each figure the median of the repetitions.
#[derive(Debug, Clone, Serialize)]
pub struct Burst {
    pub size: usize,
    pub bursts: usize,
    /// Queries the engine turned away as busy (429 or 503), over the
    /// repetitions: left out of the times, and published beside them.
    pub refused: u64,
    pub asked: u64,
    pub p50_ms: Repeated,
    pub p99_ms: Repeated,
    pub max_ms: Repeated,
}

#[derive(Debug, Clone, Serialize)]
pub struct Phases {
    pub load_seconds: f64,
    pub settle_seconds: f64,
    pub warmup_seconds: f64,
    /// Warm-up questions the engine turned away as busy.
    pub warmup_refused: u64,
    pub measure_seconds: f64,
    pub rows_per_second_loading: f64,
    /// `--disk-report`: what the engine's directories held once settled
    /// and once measured (`sample::directories`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk: Option<serde_json::Value>,
}

/// One query asked and timed: its answer and milliseconds, or `None` if
/// the engine turned it away as busy. Refusals are counted and published
/// beside the times, never taken as answers or as the run failing.
async fn timed<T>(ask: impl std::future::Future<Output = Result<T>>) -> Result<Option<(T, f64)>> {
    let started = Instant::now();
    match ask.await {
        Ok(answer) => Ok(Some((answer, started.elapsed().as_secs_f64() * 1e3))),
        Err(error) if crate::engine::is_refused(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The p50 and p99 of `took`, which a pass all of whose queries were
/// refused has not.
fn quantiles(took: &[f64], what: &str) -> Result<(f64, f64)> {
    ensure!(!took.is_empty(), "every query of {what} was refused");
    Ok((percentile(took, 50.0), percentile(took, 99.0)))
}

/// Load the plan's rows, as many requests in flight as it says.
pub async fn load(engine: Arc<dyn Engine>, fixture: &Fixture, plan: &Plan) -> Result<f64> {
    let started = Instant::now();
    let batches = fixture.passages(plan.rows, plan.batch)?;
    let loaded = std::sync::atomic::AtomicU64::new(0);
    let total = plan.rows;
    stream::iter(batches)
        .map(|batch| {
            let engine = engine.clone();
            let loaded = &loaded;
            async move {
                let batch = batch?;
                engine.load(&batch).await?;
                let done = loaded
                    .fetch_add(batch.len() as u64, std::sync::atomic::Ordering::SeqCst)
                    + batch.len() as u64;
                if done % 50_000 < batch.len() as u64 {
                    eprintln!(
                        "{}: {done} of {total} rows loaded, {:.0} s",
                        engine.name(),
                        started.elapsed().as_secs_f64()
                    );
                }
                eyre::Ok(())
            }
        })
        .buffer_unordered(plan.in_flight)
        .try_collect::<Vec<()>>()
        .await?;
    Ok(started.elapsed().as_secs_f64())
}

/// Wait for the engine to say the writes are in place.
pub async fn settle(engine: &dyn Engine, within: Duration) -> Result<f64> {
    let started = Instant::now();
    loop {
        if engine.settled().await? {
            return Ok(started.elapsed().as_secs_f64());
        }
        ensure!(
            started.elapsed() < within,
            "{} not settled within {within:?}",
            engine.name()
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Ask each warm-up question once, at the engine's default, unfiltered but
/// for deleted rows. Never measured.
pub async fn warm(engine: &dyn Engine, warmup: &[Query]) -> Result<(f64, u64)> {
    let started = Instant::now();
    let default = engine.points(10)[0];
    engine.set(default).await?;
    let mut refused = 0;
    for query in warmup {
        let filter = Filter::of(Case::Broad, query.owner);
        if timed(engine.nearest(&query.vector, filter, 10, default))
            .await?
            .is_none()
        {
            refused += 1;
        }
    }
    Ok((started.elapsed().as_secs_f64(), refused))
}

/// One pass over the queries, one at a time: the ids of each answer, and
/// how long each took in milliseconds.
async fn pass(
    engine: &dyn Engine,
    queries: &[Query],
    case: Case,
    limit: usize,
    knob: Knob,
) -> Result<(Vec<Vec<u64>>, Vec<f64>, u64)> {
    let mut answers = Vec::with_capacity(queries.len());
    let mut took = Vec::with_capacity(queries.len());
    let mut refused = 0;
    for query in queries {
        let filter = Filter::of(case, query.owner);
        match timed(engine.nearest(&query.vector, filter, limit, knob)).await? {
            Some((ids, ms)) => {
                took.push(ms);
                answers.push(ids);
            }
            None => {
                refused += 1;
                answers.push(Vec::new());
            }
        }
    }
    Ok((answers, took, refused))
}

/// The knobs to time for one case under `--matched-only`, from the recall
/// of each knob of `grid` (the engine's default first): the default, and
/// for each target the first knob after it, in the grid's order, whose
/// recall reaches the target. The matched point is the lowest p99 at or
/// above the target; the first knob to reach it does the least work, and
/// stands in for it without timing the rest. It relies on a grid that runs
/// from the least work to the most (the engines' `OVERSAMPLES` and `EFS`,
/// ascending, which a test holds); a knob that reaches a target in the
/// recall pass is timed, and its recall in the timed pass is the same
/// (both engines answer the same question the same way), so the match is
/// never lost between the two.
pub fn knobs_to_time(grid: &[Knob], recalls: &[Recall]) -> Vec<Knob> {
    assert_eq!(grid.len(), recalls.len(), "a recall for every knob");
    let Some(&default) = grid.first() else {
        return Vec::new();
    };
    let mut knobs = vec![default];
    for target in crate::report::TARGETS {
        let first = grid
            .iter()
            .zip(recalls)
            .skip(1)
            .find(|(_, recall)| recall.at_or_above(target))
            .map(|(knob, _)| *knob);
        if let Some(knob) = first.filter(|knob| !knobs.contains(knob)) {
            knobs.push(knob);
        }
    }
    knobs
}

/// Every knob point of the plan, under every case, at every limit.
pub async fn measure(
    engine: &dyn Engine,
    queries: &[Query],
    truth: &Truth,
    plan: &Plan,
) -> Result<Vec<Measured>> {
    let mut measured = Vec::new();
    for &limit in &plan.limits {
        let grid = points(engine, limit, plan.defaults_only);
        let timed: Vec<(Case, Vec<Knob>)> = if plan.matched_only {
            // One pass of every knob for its recall; only the knobs that
            // stand for a match are then timed.
            let mut recalls: Vec<Vec<Recall>> = vec![Vec::new(); plan.cases.len()];
            for &knob in &grid {
                engine.set(knob).await?;
                for (at, &case) in plan.cases.iter().enumerate() {
                    let started = Instant::now();
                    let (answers, _, _) = pass(engine, queries, case, limit, knob).await?;
                    let found = recall_of(limit, queries, &answers, truth, case)?.0;
                    eprintln!(
                        "{} limit {limit} {} {}: recall {:.4} (recall pass, {:.0} s)",
                        engine.name(),
                        case.name(),
                        knob.label(),
                        found.share(),
                        started.elapsed().as_secs_f64(),
                    );
                    recalls[at].push(found);
                }
            }
            plan.cases
                .iter()
                .zip(&recalls)
                .map(|(&case, recall)| (case, knobs_to_time(&grid, recall)))
                .collect()
        } else {
            plan.cases
                .iter()
                .map(|&case| (case, grid.clone()))
                .collect()
        };
        for &knob in &grid {
            let cases: Vec<Case> = timed
                .iter()
                .filter(|(_, knobs)| knobs.contains(&knob))
                .map(|(case, _)| *case)
                .collect();
            if cases.is_empty() {
                continue;
            }
            engine.set(knob).await?;
            for case in cases {
                measured.push(time_point(engine, queries, truth, plan, limit, case, knob).await?);
            }
        }
    }
    Ok(measured)
}

/// The recall, and the top-1 agreement, of `answers` to `queries`.
fn recall_of(
    limit: usize,
    queries: &[Query],
    answers: &[Vec<u64>],
    truth: &Truth,
    case: Case,
) -> Result<(Recall, Recall)> {
    let (mut recall, mut same) = (Recall::default(), Recall::default());
    for (query, ids) in queries.iter().zip(answers) {
        let truth = truth.of(query.id, case)?;
        recall = recall + found_at(limit, ids, truth);
        same = same
            + Recall {
                found: u64::from(crate::measure::same_top_1(ids, truth)),
                of: 1,
            };
    }
    Ok((recall, same))
}

/// One knob point under one case at one limit, with its repetitions and,
/// at limit 10, its bursts. The engine is already at `knob`.
async fn time_point(
    engine: &dyn Engine,
    queries: &[Query],
    truth: &Truth,
    plan: &Plan,
    limit: usize,
    case: Case,
    knob: Knob,
) -> Result<Measured> {
    let started = Instant::now();
    let (mut p50s, mut p99s) = (Vec::new(), Vec::new());
    let (mut recall, mut same) = (Recall::default(), Recall::default());
    let mut refused = 0;
    for rep in 0..plan.reps {
        let (answers, took, turned) = pass(engine, queries, case, limit, knob).await?;
        refused += turned;
        if rep == 0 {
            (recall, same) = recall_of(limit, queries, &answers, truth, case)?;
        }
        let (p50, p99) = quantiles(&took, &knob.label())?;
        p50s.push(p50);
        p99s.push(p99);
    }
    let mut bursts = Vec::new();
    if limit == 10 {
        for &size in &plan.burst_sizes {
            bursts.push(burst(engine, queries, case, knob, size, plan.bursts, plan.reps).await?);
        }
    }
    let point = Measured {
        limit,
        case,
        knob,
        label: knob.label(),
        recall,
        recall_share: recall.share(),
        same_top_1: same,
        p50_ms: Repeated::of(&p50s),
        p99_ms: Repeated::of(&p99s),
        bursts,
        refused,
    };
    eprintln!(
        "{} limit {limit} {} {}: recall {:.4} top-1 {:.3} p50 {:.2} ms p99 {:.2} ms ({:.0} s)",
        engine.name(),
        case.name(),
        point.label,
        point.recall_share,
        same.share(),
        point.p50_ms.median,
        point.p99_ms.median,
        started.elapsed().as_secs_f64(),
    );
    Ok(point)
}

/// The fixed cost of a query (§4 beside the latencies): each measured
/// question asked of the empty collection, as the searches are asked, the
/// figures each the median of the repetitions. Reported beside the
/// latencies, never taken off them.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Floor {
    pub p50_ms: Repeated,
    pub p99_ms: Repeated,
    pub refused: u64,
}

pub async fn floor(engine: &dyn Engine, queries: &[Query], reps: usize) -> Result<Floor> {
    let empty = asked(queries, reps, "the empty collection", |query| {
        engine.floor(&query.vector)
    })
    .await?;
    Ok(Floor {
        p50_ms: empty.p50_ms,
        p99_ms: empty.p99_ms,
        refused: empty.refused,
    })
}

/// What asking every query, one at a time, `reps` times came to.
struct Asked<T> {
    p50_ms: Repeated,
    p99_ms: Repeated,
    answers: Vec<T>,
    refused: u64,
}

async fn asked<'a, T, F>(
    queries: &'a [Query],
    reps: usize,
    what: &str,
    ask: impl Fn(&'a Query) -> F,
) -> Result<Asked<T>>
where
    F: std::future::Future<Output = Result<T>>,
{
    let (mut p50s, mut p99s) = (Vec::new(), Vec::new());
    let mut answers = Vec::new();
    let mut refused = 0;
    for _ in 0..reps {
        let mut took = Vec::with_capacity(queries.len());
        for query in queries {
            match timed(ask(query)).await? {
                Some((answer, ms)) => {
                    took.push(ms);
                    answers.push(answer);
                }
                None => refused += 1,
            }
        }
        let (p50, p99) = quantiles(&took, what)?;
        p50s.push(p50);
        p99s.push(p99);
    }
    Ok(Asked {
        p50_ms: Repeated::of(&p50s),
        p99_ms: Repeated::of(&p99s),
        answers,
        refused,
    })
}

/// Keyword-only searches, the words of each query with no vector, under
/// one case at limit 10. Never compared by recall: each engine tokenizes
/// and ranks its own way.
#[derive(Debug, Clone, Serialize)]
pub struct KeywordPoint {
    pub case: Case,
    /// Results an answer held, on average: a search that finds nothing is
    /// timed doing nothing.
    pub results_per_query: f64,
    pub p50_ms: Repeated,
    pub p99_ms: Repeated,
    pub refused: u64,
}

/// Keyword-only latency under each case of the plan, or under `matched_only`
/// the broad one alone, as hybrid is cut to one point; nothing for a gate,
/// which is not held to it.
pub async fn keyword(
    engine: &dyn Engine,
    queries: &[Query],
    plan: &Plan,
) -> Result<Vec<KeywordPoint>> {
    if plan.defaults_only {
        return Ok(Vec::new());
    }
    let cases: &[Case] = if plan.matched_only {
        &[Case::Broad]
    } else {
        &plan.cases
    };
    let mut measured = Vec::new();
    for &case in cases {
        let what = format!("keyword searches under {}", case.name());
        let found = asked(queries, plan.reps, &what, |query| {
            engine.keyword(&query.text, Filter::of(case, query.owner), 10)
        })
        .await?;
        let results: usize = found.answers.iter().map(Vec::len).sum();
        let point = KeywordPoint {
            case,
            results_per_query: results as f64 / found.answers.len() as f64,
            p50_ms: found.p50_ms,
            p99_ms: found.p99_ms,
            refused: found.refused,
        };
        eprintln!(
            "{} keyword {}: {:.1} results a query, p50 {:.2} ms p99 {:.2} ms",
            engine.name(),
            case.name(),
            point.results_per_query,
            point.p50_ms.median,
            point.p99_ms.median
        );
        measured.push(point);
    }
    Ok(measured)
}

/// How many results each leg of a hybrid search offers for fusing: both
/// engines' default, and the truth's depth, so that the truth's top is
/// exactly what an exact vector leg offers.
pub const CANDIDATES: usize = 100;

/// A hybrid knob point (§4): its recall@10 against the engine's own
/// exact-leg answer, and its latency. Never compared across engines.
#[derive(Debug, Clone, Serialize)]
pub struct HybridPoint {
    pub knob: Knob,
    pub label: String,
    pub recall: Recall,
    pub recall_share: f64,
    pub p50_ms: Repeated,
    pub p99_ms: Repeated,
    pub refused: u64,
}

/// vellev's own answer with an exact vector leg, at limit 10 under broad:
/// the truth's exact top 100 as the vector leg, vellev's keyword search as
/// the keyword leg (exact, as keyword search always is), fused by vellev's
/// own code at its defaults.
pub async fn vellev_reference(
    engine: &crate::engine::Vellev,
    queries: &[Query],
    truth: &Truth,
) -> Result<Vec<Vec<u64>>> {
    let mut reference = Vec::with_capacity(queries.len());
    for query in queries {
        let filter = Filter::of(Case::Broad, query.owner);
        let wording = engine.keyword(&query.text, filter, CANDIDATES).await?;
        let (ids, scores) = truth.with_scores(query.id, Case::Broad)?;
        let meaning: Vec<(u64, f32)> = ids
            .iter()
            .zip(scores)
            .take(CANDIDATES)
            .map(|(&id, &cosine)| (id, cosine as f32))
            .collect();
        let fused = vellev_index::fusion::fuse(
            vellev_index::fusion::Fusion::RelativeScore,
            0.75,
            &meaning,
            &wording,
            10,
        );
        reference.push(fused.iter().map(|f| f.key).collect());
    }
    Ok(reference)
}

/// Weaviate's own answer with a near-exhaustive vector leg (§4: `ef` =
/// rows), at limit 10 under broad.
pub async fn weaviate_reference(
    engine: &dyn Engine,
    queries: &[Query],
    rows: u64,
) -> Result<Vec<Vec<u64>>> {
    let all = Knob::Ef(u32::try_from(rows)?);
    engine.set(all).await?;
    let mut reference = Vec::with_capacity(queries.len());
    for query in queries {
        let filter = Filter::of(Case::Broad, query.owner);
        // The reference must be had: a refusal is asked again, a second
        // later, up to a minute.
        let mut tries = 0;
        let answer = loop {
            match timed(engine.hybrid(&query.text, &query.vector, filter, 10, all)).await? {
                Some((answer, _)) => break answer,
                None if tries < 60 => {
                    tries += 1;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                None => eyre::bail!("query {}: refused a minute long", query.id),
            }
        };
        reference.push(answer);
    }
    Ok(reference)
}

/// Every knob point's hybrid answers at limit 10 under broad, against the
/// engine's own `reference`.
pub async fn hybrid(
    engine: &dyn Engine,
    queries: &[Query],
    reference: &[Vec<u64>],
    reps: usize,
    defaults_only: bool,
) -> Result<Vec<HybridPoint>> {
    let mut measured = Vec::new();
    for knob in points(engine, 10, defaults_only) {
        engine.set(knob).await?;
        let (mut p50s, mut p99s) = (Vec::new(), Vec::new());
        let mut recall = Recall::default();
        let mut refused = 0;
        for rep in 0..reps {
            let mut took = Vec::with_capacity(queries.len());
            for (query, wanted) in queries.iter().zip(reference) {
                let filter = Filter::of(Case::Broad, query.owner);
                let got = match timed(engine.hybrid(&query.text, &query.vector, filter, 10, knob))
                    .await?
                {
                    Some((got, ms)) => {
                        took.push(ms);
                        got
                    }
                    None => {
                        refused += 1;
                        Vec::new()
                    }
                };
                if rep == 0 {
                    recall = recall + found_at(10, &got, wanted);
                }
            }
            let (p50, p99) = quantiles(&took, &knob.label())?;
            p50s.push(p50);
            p99s.push(p99);
        }
        let point = HybridPoint {
            knob,
            label: knob.label(),
            recall,
            recall_share: recall.share(),
            p50_ms: Repeated::of(&p50s),
            p99_ms: Repeated::of(&p99s),
            refused,
        };
        eprintln!(
            "{} hybrid {}: recall against its own exact-leg answer {:.4}, p50 {:.2} ms p99 {:.2} ms",
            engine.name(),
            point.label,
            point.recall_share,
            point.p50_ms.median,
            point.p99_ms.median
        );
        measured.push(point);
    }
    Ok(measured)
}

/// The knob points to measure at `limit`: all of them, or the default
/// alone.
fn points(engine: &dyn Engine, limit: usize, defaults_only: bool) -> Vec<Knob> {
    let mut points = engine.points(limit);
    if defaults_only {
        points.truncate(1);
    }
    points
}

/// `count` bursts of `size` queries asked at once, the queries taken in
/// turn from `queries`, at limit 10.
pub async fn burst(
    engine: &dyn Engine,
    queries: &[Query],
    case: Case,
    knob: Knob,
    size: usize,
    count: usize,
    reps: usize,
) -> Result<Burst> {
    let (mut p50s, mut p99s, mut maxes) = (Vec::new(), Vec::new(), Vec::new());
    let (mut refused, mut asked_all) = (0u64, 0u64);
    let mut next = 0;
    for _ in 0..reps {
        let mut took = Vec::with_capacity(size * count);
        for _ in 0..count {
            let asked: Vec<&Query> = (0..size)
                .map(|n| &queries[(next + n) % queries.len()])
                .collect();
            next = (next + size) % queries.len();
            let started = Instant::now();
            let answered =
                futures::future::try_join_all(asked.into_iter().map(|query| async move {
                    let filter = Filter::of(case, query.owner);
                    match engine.nearest(&query.vector, filter, 10, knob).await {
                        Ok(_) => eyre::Ok(Some(started.elapsed().as_secs_f64() * 1e3)),
                        Err(error) if error.downcast_ref::<crate::engine::Refused>().is_some() => {
                            Ok(None)
                        }
                        Err(error) => Err(error),
                    }
                }))
                .await?;
            asked_all += answered.len() as u64;
            refused += answered.iter().filter(|took| took.is_none()).count() as u64;
            took.extend(answered.into_iter().flatten());
        }
        ensure!(
            !took.is_empty(),
            "every query of {count} bursts of {size} was refused"
        );
        p50s.push(percentile(&took, 50.0));
        p99s.push(percentile(&took, 99.0));
        maxes.push(percentile(&took, 100.0));
    }
    Ok(Burst {
        size,
        bursts: count,
        refused,
        asked: asked_all,
        p50_ms: Repeated::of(&p50s),
        p99_ms: Repeated::of(&p99s),
        max_ms: Repeated::of(&maxes),
    })
}

/// The first query after a restart (§4), in one stated state: how long
/// the engine took to say it was ready, and the first query's own time.
#[derive(Debug, Clone, Serialize)]
pub struct Opened {
    pub state: String,
    pub ready_seconds: Repeated,
    pub first_query_ms: Repeated,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recall(share: f64) -> Recall {
        Recall {
            found: (share * 1000.0).round() as u64,
            of: 1000,
        }
    }

    fn grid() -> Vec<Knob> {
        vec![
            Knob::VellevDefault,
            Knob::Oversample(1),
            Knob::Oversample(2),
            Knob::Oversample(4),
            Knob::Oversample(8),
        ]
    }

    #[test]
    fn the_grids_are_cheapest_first_which_the_first_knob_to_match_relies_on() {
        use crate::engine::{EFS, OVERSAMPLES};
        assert!(OVERSAMPLES.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(EFS.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn the_default_is_timed_and_so_is_the_first_knob_to_reach_each_target() {
        let recalls = [0.80, 0.90, 0.96, 0.97, 0.995].map(recall);
        assert_eq!(
            knobs_to_time(&grid(), &recalls),
            vec![
                Knob::VellevDefault,
                Knob::Oversample(2),
                Knob::Oversample(8)
            ]
        );
    }

    #[test]
    fn a_knob_that_reaches_both_targets_is_timed_once() {
        let recalls = [0.80, 0.90, 0.995, 0.996, 0.997].map(recall);
        assert_eq!(
            knobs_to_time(&grid(), &recalls),
            vec![Knob::VellevDefault, Knob::Oversample(2)]
        );
    }

    #[test]
    fn a_target_nothing_reaches_adds_nothing() {
        let recalls = [0.50, 0.60, 0.70, 0.80, 0.90].map(recall);
        assert_eq!(knobs_to_time(&grid(), &recalls), vec![Knob::VellevDefault]);
        let recalls = [0.50, 0.60, 0.96, 0.97, 0.98].map(recall);
        assert_eq!(
            knobs_to_time(&grid(), &recalls),
            vec![Knob::VellevDefault, Knob::Oversample(2)]
        );
    }

    #[test]
    fn the_default_reaching_a_target_does_not_stop_the_first_other_knob_being_timed() {
        // Weaviate's dynamic ef need not be the cheapest to reach a target.
        let recalls = [0.96, 0.90, 0.96, 0.995, 0.996].map(recall);
        assert_eq!(
            knobs_to_time(&grid(), &recalls),
            vec![
                Knob::VellevDefault,
                Knob::Oversample(2),
                Knob::Oversample(4)
            ]
        );
    }

    fn queries(n: u64) -> Vec<Query> {
        (0..n)
            .map(|id| Query {
                id,
                text: format!("query {id}"),
                owner: 0,
                vector: Vec::new(),
            })
            .collect()
    }

    fn busy() -> eyre::Report {
        crate::engine::Refused {
            what: "a search".into(),
            status: reqwest::StatusCode::TOO_MANY_REQUESTS,
        }
        .into()
    }

    #[tokio::test]
    async fn every_query_is_asked_each_repetition_and_refusals_are_counted_apart() {
        let queries = queries(3);
        let found = asked(&queries, 2, "test", |query| async move {
            match query.id {
                1 => Err(busy()),
                id => Ok(id),
            }
        })
        .await
        .unwrap();
        assert_eq!(found.answers, [0, 2, 0, 2]);
        assert_eq!(found.refused, 2);
    }

    #[tokio::test]
    async fn a_repetition_all_refused_or_any_failure_ends_the_run() {
        let queries = queries(2);
        let refused = asked(&queries, 1, "test", |_| async { Err::<(), _>(busy()) }).await;
        assert!(refused.is_err());
        let failed = asked(&queries, 1, "test", |query| async move {
            eyre::ensure!(query.id == 0, "broken");
            eyre::Ok(())
        })
        .await;
        assert!(failed.is_err());
    }

    /// An engine asked for keyword searches only: it keeps what each asked
    /// for, turns "query 1" away, and finds two rows for any other.
    #[derive(Default)]
    struct Words {
        asked: std::sync::Mutex<Vec<(String, Filter, usize)>>,
    }

    #[async_trait::async_trait]
    impl Engine for Words {
        fn name(&self) -> &'static str {
            "words"
        }

        async fn keyword(
            &self,
            text: &str,
            filter: Filter,
            limit: usize,
        ) -> Result<Vec<(u64, f32)>> {
            self.asked
                .lock()
                .unwrap()
                .push((text.into(), filter, limit));
            match text {
                "query 1" => Err(busy()),
                _ => Ok(vec![(1, 2.0), (2, 1.0)]),
            }
        }

        async fn create(&self, _: usize) -> Result<()> {
            unreachable!("keyword searches only")
        }

        async fn load(&self, _: &[crate::fixture::Row]) -> Result<()> {
            unreachable!("keyword searches only")
        }

        async fn settled(&self) -> Result<bool> {
            unreachable!("keyword searches only")
        }

        fn points(&self, _: usize) -> Vec<Knob> {
            unreachable!("keyword searches only")
        }

        async fn set(&self, _: Knob) -> Result<()> {
            unreachable!("keyword searches only")
        }

        async fn nearest(&self, _: &[f32], _: Filter, _: usize, _: Knob) -> Result<Vec<u64>> {
            unreachable!("keyword searches only")
        }

        async fn hybrid(
            &self,
            _: &str,
            _: &[f32],
            _: Filter,
            _: usize,
            _: Knob,
        ) -> Result<Vec<u64>> {
            unreachable!("keyword searches only")
        }

        async fn floor(&self, _: &[f32]) -> Result<()> {
            unreachable!("keyword searches only")
        }

        async fn settings(&self) -> Result<serde_json::Value> {
            unreachable!("keyword searches only")
        }
    }

    fn plan(defaults_only: bool, matched_only: bool) -> Plan {
        Plan {
            rows: 0,
            limits: vec![10],
            cases: Case::ALL.to_vec(),
            reps: 2,
            batch: 1,
            in_flight: 1,
            settle_within: Duration::ZERO,
            defaults_only,
            matched_only,
            disk_report: false,
            burst_sizes: Vec::new(),
            bursts: 0,
        }
    }

    #[tokio::test]
    async fn keyword_searches_are_timed_under_the_cases_the_plan_asks_for() {
        let queries: Vec<Query> = queries(3)
            .into_iter()
            .map(|query| Query {
                owner: query.id as i64 + 5,
                ..query
            })
            .collect();
        for (matched_only, cases) in [(false, &Case::ALL[..]), (true, &[Case::Broad][..])] {
            let engine = Words::default();
            let measured = keyword(&engine, &queries, &plan(false, matched_only))
                .await
                .unwrap();
            assert_eq!(
                measured.iter().map(|point| point.case).collect::<Vec<_>>(),
                cases
            );
            for point in &measured {
                assert_eq!(point.results_per_query, 2.0);
                assert_eq!(point.refused, 2);
            }
            let wanted: Vec<(String, Filter, usize)> = cases
                .iter()
                .flat_map(|&case| {
                    queries
                        .iter()
                        .cycle()
                        .take(2 * queries.len())
                        .map(move |query| (query.text.clone(), Filter::of(case, query.owner), 10))
                })
                .collect();
            assert_eq!(*engine.asked.lock().unwrap(), wanted);
        }
    }

    #[tokio::test]
    async fn a_gate_times_no_keyword_searches() {
        let engine = Words::default();
        let measured = keyword(&engine, &queries(3), &plan(true, false))
            .await
            .unwrap();
        assert!(measured.is_empty());
        assert!(engine.asked.lock().unwrap().is_empty());
    }

    #[test]
    fn an_empty_grid_times_nothing_and_a_short_recall_list_is_refused() {
        assert!(knobs_to_time(&[], &[]).is_empty());
        let result = std::panic::catch_unwind(|| knobs_to_time(&grid(), &[recall(0.5)]));
        assert!(result.is_err());
    }
}
