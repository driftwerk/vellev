//! Section 6, stage B (burst plan r2): what each stage of a search takes at
//! the conditions the targets were set for: bursts of 16, a broad filter,
//! writes going on at the same time, a tenant's key (so that `auth` is
//! timed: an admin key has none), on the pinned cores. The stage figures
//! are the node's own histograms, taken from `/metrics` before and after
//! and subtracted, so they are those of this phase alone.
//!
//! A histogram's p99 is a bucket, not a number, and a target is not at a
//! bucket's edge. So a stage holds only when the whole bucket the p99 falls
//! in is at or under the target, is over only when the whole bucket is at
//! or over it, and is otherwise unresolved: it is not rounded either way.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use eyre::{ensure, Result, WrapErr};
use serde::Serialize;
use tokio::task::JoinHandle;

use crate::engine::{Vellev, STALLED_AFTER};
use crate::fixture::{Case, Query, Row};
use crate::run::{burst, Burst};

/// Queries asked at once by default: section 6's condition.
pub const BURST: usize = 16;

/// The requests asked, before the writer starts, to warm a phase: the
/// same for every size, so that a size asked first is not the cold one by
/// having been warmed with fewer.
pub const WARM_REQUESTS: usize = 200;

/// Bursts of `size` that ask at least [`WARM_REQUESTS`] requests.
pub fn warm_bursts(size: usize) -> usize {
    WARM_REQUESTS.div_ceil(size.max(1)).max(1)
}

/// How many bursts of `size` ask as many requests as `count` bursts of the
/// default size do, rounded up: the p99 of any size rests on as many
/// requests as another's.
pub fn bursts_for(size: usize, count: usize) -> usize {
    (count * BURST).div_ceil(size.max(1)).max(1)
}

/// Objects the writer puts in one request, and how long it waits between
/// requests: at most 160 a second, so that flushes and merges go on under
/// the searches, not a flood.
const WRITE_BATCH: usize = 8;
const WRITE_EVERY: Duration = Duration::from_millis(50);

/// The writer's objects count up from here, clear of the fixture's ids.
const FIRST_ID: u64 = 1 << 40;

/// Fewer samples than this and a stage is not judged: the p99 of twenty is
/// their maximum, and the p99.5 `queue + turn` needs is too.
pub const LEAST_SAMPLES: u64 = 200;

/// The longest the writers are given to put their first batches in: longer
/// than a refused load waits, so that its error, with the node's reason, is
/// the one reported.
const PRIME_WITHIN: Duration = Duration::from_secs(STALLED_AFTER.as_secs() + 60);

/// The writers' stop and abort, whatever way the phase ends: a failed
/// scrape, a failed burst or a timeout must not leave them writing.
struct Writing {
    stop: Arc<AtomicBool>,
    aborts: Vec<tokio::task::AbortHandle>,
}

impl Drop for Writing {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.aborts.iter().for_each(|abort| abort.abort());
    }
}

/// How long the writer is given to finish once told to stop: longer than a
/// load the node goes on refusing takes to give up.
const STOP_WITHIN: Duration = Duration::from_secs(STALLED_AFTER.as_secs() + 60);

/// Waits `within` for the writers to end. A writer that failed is reported
/// even when another is still going by then, and that report ends with what
/// `refusal` says.
async fn stopped(
    writers: Vec<JoinHandle<Result<()>>>,
    within: Duration,
    refusal: impl FnOnce() -> String,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + within;
    let mut failed = None;
    let mut late = false;
    for writer in writers {
        match tokio::time::timeout_at(deadline, writer).await {
            Ok(joined) => {
                let done = joined
                    .wrap_err("a writer panicked")
                    .and_then(|done| done.wrap_err("a writer"));
                failed = failed.or(done.err());
            }
            Err(_) => late = true,
        }
    }
    if !late {
        return failed.map_or(Ok(()), Err);
    }
    let failed = failed.map_or_else(String::new, |failed| format!("; {failed:#}"));
    Err(eyre::eyre!(
        "the writers did not stop within {within:?} of being told to{failed}{}",
        refusal()
    ))
}

/// The least the writers must have put in over a phase that lasted
/// `lasted`: a tenth of their own pace, or better. A phase in which writes
/// all but stopped is not one with writes going on. With no writer, none.
pub fn writes_floor(lasted: Duration, writers: usize) -> u64 {
    let batches = (lasted.as_secs_f64() / (WRITE_EVERY.as_secs_f64() * 10.0)).floor() as u64;
    batches * WRITE_BATCH as u64 * writers as u64
}

/// A histogram as `(upper edge in seconds, cumulative count)`, the edges
/// rising and the last `+Inf`.
pub type Buckets = Vec<(f64, f64)>;

/// What a stage's p99 may be, in milliseconds, by the plan's stage B.
pub const TARGETS: [(&str, f64); 6] = [
    ("read", 10.0),
    ("queue + turn", 5.0),
    ("auth", 1.0),
    ("reader", 0.5),
    ("serialise", 2.0),
    ("request", 25.0),
];

/// The histograms of the stages of the requests to `route_end` (the last
/// part of the route), by stage, and the request's own as `request`, in
/// the node's `/metrics` text.
pub fn histograms(text: &str, route_end: &str) -> BTreeMap<String, Buckets> {
    let mut found: BTreeMap<String, Buckets> = BTreeMap::new();
    for line in text.lines() {
        let (family, stage) = if line.starts_with("vellev_stage_seconds_bucket{") {
            ("stage", None)
        } else if line.starts_with("vellev_request_seconds_bucket{") {
            ("request", Some("request".to_string()))
        } else {
            continue;
        };
        let Some((labels, count)) = line.rsplit_once("} ") else {
            continue;
        };
        let label = |name: &str| -> Option<&str> {
            let at = labels.find(&format!("{name}=\""))? + name.len() + 2;
            labels[at..].split('"').next()
        };
        let Some(route) = label("route") else {
            continue;
        };
        if route.rsplit('/').next() != Some(route_end) {
            continue;
        }
        // A request that was not answered is not the one the target is for.
        if family == "request" && label("status") != Some("2xx") {
            continue;
        }
        let stage = match stage.or_else(|| label("stage").map(String::from)) {
            Some(stage) => stage,
            None => continue,
        };
        let Some(edge) = label("le") else { continue };
        let edge = match edge {
            "+Inf" => f64::INFINITY,
            number => match number.parse() {
                Ok(edge) => edge,
                Err(_) => continue,
            },
        };
        let Ok(count) = count.trim().parse::<f64>() else {
            continue;
        };
        found.entry(stage).or_default().push((edge, count));
    }
    for buckets in found.values_mut() {
        buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
        // Two series with one edge (another method, another route that ends
        // the same) are one histogram: their counts are summed.
        let mut merged: Buckets = Vec::with_capacity(buckets.len());
        for &(edge, count) in buckets.iter() {
            match merged.last_mut() {
                Some((last, total)) if *last == edge => *total += count,
                _ => merged.push((edge, count)),
            }
        }
        *buckets = merged;
    }
    found
}

/// What `after` counted that `before` had not: the phase's own.
pub fn since(after: &Buckets, before: &Buckets) -> Buckets {
    after
        .iter()
        .map(|(edge, count)| {
            let was = before
                .iter()
                .find(|(was, _)| was == edge)
                .map_or(0.0, |(_, count)| *count);
            (*edge, count - was)
        })
        .collect()
}

/// The requests a histogram counted.
pub fn total(buckets: &Buckets) -> f64 {
    buckets.last().map_or(0.0, |(_, count)| *count)
}

/// The bucket the `q`th quantile falls in, as its lower and upper edges in
/// seconds: none if nothing was counted. The first bucket starts at 0 and
/// the last may end at infinity.
pub fn quantile_bucket(buckets: &Buckets, q: f64) -> Option<(f64, f64)> {
    let all = total(buckets);
    if all <= 0.0 {
        return None;
    }
    let mut lower = 0.0;
    for (edge, count) in buckets {
        if *count >= q * all {
            return Some((lower, *edge));
        }
        lower = *edge;
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// The whole bucket is at or under the target.
    Held,
    /// The whole bucket is at or over it.
    Over,
    /// The target is inside the bucket: the histogram cannot say.
    Unresolved,
}

/// `lower` and `upper` are the bucket's edges and `target` what it is held
/// to, in one unit.
pub fn verdict(lower: f64, upper: f64, target: f64) -> Verdict {
    if upper <= target {
        Verdict::Held
    } else if lower >= target {
        Verdict::Over
    } else {
        Verdict::Unresolved
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct StageRow {
    pub stage: String,
    pub target_ms: f64,
    /// What the histogram counted in the phase (for `queue + turn`, the
    /// fewer of the two).
    pub count: u64,
    /// The p99's bucket, in ms; none if nothing was counted, and the upper
    /// edge none if the p99 is in the last, unbounded bucket.
    pub p99_from_ms: Option<f64>,
    pub p99_to_ms: Option<f64>,
    pub verdict: Option<Verdict>,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub rows: Vec<StageRow>,
    /// Requests the node counted in the phase.
    pub requests: u64,
    /// Objects the writers put during the phase.
    pub written: u64,
    /// How many writers there were: none is the other half of the A/B.
    pub writers: usize,
    /// Queries asked at once, and this phase's place among the run's (from
    /// 1), so that a size asked twice shows whether the node drifted.
    pub size: usize,
    pub order: usize,
    /// Bursts asked in each repetition.
    pub bursts: usize,
    /// The burst's own p99 at the client, with the harness in it, beside.
    pub client_p99_ms: crate::run::Repeated,
    pub refused: u64,
}

fn ms(seconds: f64) -> f64 {
    seconds * 1e3
}

fn row(
    stage: &str,
    target: f64,
    count: u64,
    bucket: Option<(f64, f64)>,
    verdict: Option<Verdict>,
) -> StageRow {
    StageRow {
        stage: stage.into(),
        target_ms: target,
        count,
        p99_from_ms: bucket.map(|(from, _)| ms(from)),
        p99_to_ms: bucket.map(|(_, to)| ms(to)).filter(|to| to.is_finite()),
        verdict,
    }
}

/// The table of stages against the targets, from the phase's histograms by
/// stage. A stage nothing was counted for has no verdict: it is not held.
///
/// `queue + turn` is the plan's one target for two stages. It holds when
/// the two stages' p99.5 bucket edges sum to at most the target (by the
/// union bound the sum's p99 is then under it), is over when either
/// stage's p99 bucket is wholly over it (the sum is at least each), and is
/// otherwise unresolved. The two stages are counted over every status:
/// a refused request has a turn and no queue.
pub fn table(phase: &BTreeMap<String, Buckets>, refused: u64) -> Vec<StageRow> {
    let counted = |stage: &str| phase.get(stage).map_or(0, |b| total(b) as u64);
    let bucket = |stage: &str| phase.get(stage).and_then(|b| quantile_bucket(b, 0.99));
    let at = |stage: &str| phase.get(stage).and_then(|b| quantile_bucket(b, 0.995));
    TARGETS
        .iter()
        .map(|&(stage, target)| {
            if stage == "queue + turn" {
                // Held: each stage's p99.5 is at most its bucket's upper
                // edge, so by the union bound more than 1% of the sum
                // exceeding the two edges together is not possible. Over:
                // the sum is at least each of its parts, so a stage whose
                // p99 bucket is wholly over the target puts the sum's p99
                // over it. The sum of two p99 edges alone would be a p98.
                //
                // That holds for one population. A turn is timed for a
                // request that is then refused and a queue only for one
                // that is read, so with any refusal a turn over the target
                // says nothing of the sum: it is not called over.
                let count = counted("queue").min(counted("turn"));
                return match (bucket("queue"), bucket("turn"), at("queue"), at("turn")) {
                    (Some(queue), Some(turn), Some(queue_at), Some(turn_at))
                        if count >= LEAST_SAMPLES =>
                    {
                        let (from, to) = (ms(queue.0.max(turn.0)), ms(queue_at.1 + turn_at.1));
                        let verdict = if to <= target {
                            Verdict::Held
                        } else if refused == 0 && (ms(queue.0) >= target || ms(turn.0) >= target) {
                            Verdict::Over
                        } else {
                            Verdict::Unresolved
                        };
                        StageRow {
                            stage: stage.into(),
                            target_ms: target,
                            count,
                            p99_from_ms: Some(from),
                            p99_to_ms: Some(to).filter(|to| to.is_finite()),
                            verdict: Some(verdict),
                        }
                    }
                    _ => row(stage, target, count, None, None),
                };
            }
            let count = counted(stage);
            if count < LEAST_SAMPLES {
                return row(stage, target, count, None, None);
            }
            let found = bucket(stage);
            let judged = found.map(|(from, to)| verdict(ms(from), ms(to), target));
            row(stage, target, count, found, judged)
        })
        .collect()
}

pub fn markdown(report: &Report) -> String {
    let mut out = String::from("## Stage B: the stages' p99 at the target's conditions\n\n");
    let writing = match report.writers {
        0 => "no writer".to_string(),
        1 => format!(
            "1 writer putting {WRITE_BATCH} objects every {} ms",
            WRITE_EVERY.as_millis()
        ),
        many => format!(
            "{many} writers putting {WRITE_BATCH} objects every {} ms",
            WRITE_EVERY.as_millis()
        ),
    };
    out.push_str(&format!(
        "Bursts of {} (phase {}), {} bursts a repetition, a broad filter, a tenant key, {writing}; {} requests counted, {} objects written meanwhile. A p99 is the bucket it falls in: held only if all of it is at or under the target, over only if all of it is at or over, otherwise unresolved.\n\n",
        report.size,
        report.order,
        report.bursts,
        report.requests,
        report.written,
    ));
    out.push_str("| stage | target ms | p99 falls in (ms) | | n |\n|---|---|---|---|---|\n");
    for row in &report.rows {
        let bucket = match (row.p99_from_ms, row.p99_to_ms) {
            (None, _) if row.count == 0 => "nothing counted".to_string(),
            (None, _) => format!("too few ({} of {LEAST_SAMPLES})", row.count),
            (Some(from), Some(to)) => format!("{from:.2} to {to:.2}"),
            (Some(from), None) => format!("over {from:.2}"),
        };
        let word = match row.verdict {
            Some(Verdict::Held) => "held",
            Some(Verdict::Over) => "**over**",
            Some(Verdict::Unresolved) => "unresolved",
            None => "not held",
        };
        out.push_str(&format!(
            "| {} | {} | {bucket} | {word} | {} |\n",
            row.stage, row.target_ms, row.count
        ));
    }
    out.push_str(&format!(
        "\n`queue + turn` shows from the higher of the two p99 buckets' lower edges to the sum of their p99.5 upper edges, which is what its verdict is made of. {} requests were refused (a refused request has a turn and no queue, so with any, a long turn does not make it over).\n",
        report.refused
    ));
    out.push_str(&format!(
        "\nThe burst's p99 at the client, harness included: {:.2} ms (median of the repetitions).\n",
        report.client_p99_ms.median
    ));
    out
}

/// Asks the bursts with a tenant's key while one writer puts objects in,
/// and reports the stages of just those.
pub async fn run(
    admin: &Vellev,
    queries: &[Query],
    count: usize,
    reps: usize,
    writers: usize,
    size: usize,
    order: usize,
) -> Result<Report> {
    ensure!(
        !queries.is_empty() && count > 0 && reps > 0 && size > 0 && order > 0,
        "nothing to ask"
    );
    let tenant = Arc::new(admin.with_key(&admin.issue_key().await?)?);
    // Warm: the first requests with a key look it up.
    burst(
        tenant.as_ref(),
        queries,
        Case::Broad,
        crate::engine::Knob::VellevDefault,
        size,
        warm_bursts(size),
        1,
    )
    .await
    .wrap_err("the warm-up bursts")?;
    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    // How many writers have had a first batch go in.
    let primed = Arc::new(AtomicU64::new(0));
    let writers_spawned: Vec<_> = (0..writers as u64)
        .map(|which| {
            let (tenant, stop, written, primed) = (
                tenant.clone(),
                stop.clone(),
                written.clone(),
                primed.clone(),
            );
            let queries = queries.to_vec();
            tokio::spawn(async move {
                let mut next = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let rows: Vec<Row> = (0..WRITE_BATCH as u64)
                        .map(|n| {
                            let query = &queries[((next + n) as usize) % queries.len()];
                            Row {
                                // Each writer's ids, and each phase's, are its own: a phase
                                // never upserts what an earlier one put in.
                                id: FIRST_ID + ((order as u64) << 48) + (which << 32) + next + n,
                                text: query.text.clone(),
                                bucket: 0,
                                owner: query.owner,
                                deleted: false,
                                vector: query.vector.clone(),
                            }
                        })
                        .collect();
                    crate::engine::Engine::load(tenant.as_ref(), &rows).await?;
                    next += WRITE_BATCH as u64;
                    written.fetch_add(WRITE_BATCH as u64, Ordering::Relaxed);
                    if next == WRITE_BATCH as u64 {
                        primed.fetch_add(1, Ordering::Relaxed);
                    }
                    tokio::time::sleep(WRITE_EVERY).await;
                }
                eyre::Ok(())
            })
        })
        .collect();
    // Whatever way this ends from here on, the writers are stopped.
    let _writing = Writing {
        stop: stop.clone(),
        aborts: writers_spawned.iter().map(|w| w.abort_handle()).collect(),
    };
    // The phase begins once each writer has put a batch in of its own:
    // from then writes go on under every burst, however short the bursts
    // are. A writer that fails before that ends the wait, and its error
    // comes out below beside the bursts'.
    let waiting = std::time::Instant::now();
    while primed.load(Ordering::Relaxed) < writers as u64
        && !writers_spawned.iter().any(|w| w.is_finished())
    {
        ensure!(
            waiting.elapsed() <= PRIME_WITHIN,
            "not every writer had a batch in within {PRIME_WITHIN:?}{}",
            tenant.last_refusal()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let before = histograms(&admin.metrics().await?, "nearest");
    let written_before = written.load(Ordering::Relaxed);
    let began = std::time::Instant::now();
    let asked: Result<Burst> = burst(
        tenant.as_ref(),
        queries,
        Case::Broad,
        crate::engine::Knob::VellevDefault,
        size,
        bursts_for(size, count),
        reps,
    )
    .await;
    let after = admin.metrics().await;
    let lasted = began.elapsed();
    // What the writer had put in by the time the phase ended, not what it
    // finishes putting in after.
    let written_by_end = written.load(Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);
    let wrote = stopped(writers_spawned, STOP_WITHIN, || tenant.last_refusal()).await;
    // The bursts' error first, and the writers' beside it.
    let asked = match (asked, wrote) {
        (Ok(asked), Ok(())) => asked,
        (Ok(_), Err(writer)) => return Err(writer),
        (Err(bursts), Ok(())) => return Err(bursts.wrap_err("the bursts")),
        (Err(bursts), Err(writer)) => {
            return Err(bursts.wrap_err(format!("the bursts (and the writer: {writer:#})")))
        }
    };
    let after = histograms(&after?, "nearest");
    let phase: BTreeMap<String, Buckets> = after
        .iter()
        .map(|(stage, buckets)| {
            let was = before.get(stage).cloned().unwrap_or_default();
            (stage.clone(), since(buckets, &was))
        })
        .collect();
    let written = written_by_end - written_before;
    let least = writes_floor(lasted, writers);
    ensure!(
        written >= least && (writers == 0 || written > 0),
        "the writers put {written} objects in while the bursts were asked over {lasted:?}, under a tenth of their pace ({least}): the numbers are not those of a node taking writes"
    );
    let requests = phase.get("request").map_or(0.0, total) as u64;
    ensure!(
        requests >= asked.asked - asked.refused,
        "the node counted {requests} requests of the {} asked: the histograms are not this phase's",
        asked.asked - asked.refused
    );
    Ok(Report {
        rows: table(&phase, asked.refused),
        requests,
        written,
        writers,
        size,
        order,
        bursts: bursts_for(size, count),
        client_p99_ms: asked.p99_ms,
        refused: asked.refused,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_writer_still_going_does_not_hide_why_another_failed() {
        let writers = vec![
            tokio::spawn(std::future::pending::<Result<()>>()),
            tokio::spawn(async { Err(eyre::eyre!("no rows accepted")) }),
        ];
        let within = Duration::from_millis(200);
        let error = stopped(writers, within, || "; short of memory".into())
            .await
            .unwrap_err();
        let said = error.to_string();
        assert!(said.contains("did not stop"), "{said}");
        assert!(said.contains("no rows accepted"), "{said}");
        assert!(said.contains("short of memory"), "{said}");
    }

    fn text(stage: &str, counts: &[(&str, u64)]) -> String {
        counts
            .iter()
            .map(|(le, n)| {
                format!(
                    "vellev_stage_seconds_bucket{{le=\"{le}\",route=\"/v1/tenants/{{tenant}}/collections/{{collection}}/nearest\",stage=\"{stage}\"}} {n}\n"
                )
            })
            .collect()
    }

    #[test]
    fn a_bucket_is_held_over_or_unresolved_by_all_of_it() {
        // Held: all of it at or under the target (a target on the edge too).
        assert_eq!(verdict(3.2, 6.4, 10.0), Verdict::Held);
        assert_eq!(verdict(6.4, 10.0, 10.0), Verdict::Held);
        // Over: all of it at or over it.
        assert_eq!(verdict(12.8, 25.6, 10.0), Verdict::Over);
        assert_eq!(verdict(10.0, 12.8, 10.0), Verdict::Over);
        // The target inside the bucket: the histogram cannot say.
        assert_eq!(verdict(6.4, 12.8, 10.0), Verdict::Unresolved);
        // An unbounded last bucket is over once it starts at the target.
        assert_eq!(verdict(10.0, f64::INFINITY, 10.0), Verdict::Over);
        assert_eq!(verdict(6.4, f64::INFINITY, 10.0), Verdict::Unresolved);
    }

    #[test]
    fn the_p99_is_the_first_bucket_holding_99_in_100() {
        let b: Buckets = vec![
            (0.001, 90.0),
            (0.002, 98.0),
            (0.004, 99.0),
            (f64::INFINITY, 100.0),
        ];
        // 99 of 100 are at or under the third edge: its bucket is (2, 4] ms.
        assert_eq!(quantile_bucket(&b, 0.99), Some((0.002, 0.004)));
        assert_eq!(quantile_bucket(&b, 0.5), Some((0.0, 0.001)));
        // A hundredth over, and the p99 is in the last bucket.
        let c: Buckets = vec![
            (0.001, 90.0),
            (0.002, 98.0),
            (0.004, 98.0),
            (f64::INFINITY, 100.0),
        ];
        assert_eq!(quantile_bucket(&c, 0.99), Some((0.004, f64::INFINITY)));
        assert_eq!(
            quantile_bucket(&vec![(0.001, 0.0), (f64::INFINITY, 0.0)], 0.99),
            None
        );
    }

    #[test]
    fn what_the_phase_counted_is_what_the_second_scrape_has_over_the_first() {
        let before = histograms(
            &text("read", &[("0.001", 100), ("0.002", 150), ("+Inf", 150)]),
            "nearest",
        );
        let after = histograms(
            &text("read", &[("0.001", 130), ("0.002", 250), ("+Inf", 250)]),
            "nearest",
        );
        let phase = since(&after["read"], &before["read"]);
        assert_eq!(
            phase,
            vec![(0.001, 30.0), (0.002, 100.0), (f64::INFINITY, 100.0)]
        );
        assert_eq!(total(&phase), 100.0);
    }

    #[test]
    fn only_the_nearest_routes_stages_and_its_answered_requests_are_read() {
        let mut metrics = text("read", &[("0.001", 5), ("+Inf", 5)]);
        metrics.push_str("vellev_stage_seconds_bucket{le=\"0.001\",route=\"/v1/tenants/{tenant}/collections/{collection}/hybrid\",stage=\"read\"} 99\n");
        metrics.push_str("vellev_request_seconds_bucket{le=\"0.001\",route=\"/v1/tenants/{tenant}/collections/{collection}/nearest\",method=\"POST\",status=\"4xx\"} 7\n");
        metrics.push_str("vellev_request_seconds_bucket{le=\"0.001\",route=\"/v1/tenants/{tenant}/collections/{collection}/nearest\",method=\"POST\",status=\"2xx\"} 3\n");
        metrics.push_str("vellev_stage_seconds_count{route=\"/v1/tenants/{tenant}/collections/{collection}/nearest\",stage=\"read\"} 5\n");
        let found = histograms(&metrics, "nearest");
        assert_eq!(found["read"], vec![(0.001, 5.0), (f64::INFINITY, 5.0)]);
        assert_eq!(found["request"], vec![(0.001, 3.0)]);
        assert_eq!(found.len(), 2);
    }

    #[test]
    fn queue_plus_turn_holds_only_when_both_edges_sum_under_it_and_is_over_when_either_is() {
        let phase = |queue: Buckets, turn: Buckets| {
            BTreeMap::from([("queue".to_string(), queue), ("turn".to_string(), turn)])
        };
        let all_at = |edge: f64| -> Buckets { vec![(edge, 1000.0), (f64::INFINITY, 1000.0)] };
        let queue_turn = |phase: &BTreeMap<String, Buckets>| {
            table(phase, 0)
                .into_iter()
                .find(|row| row.stage == "queue + turn")
                .unwrap()
        };
        // 1.6 + 3.2 ms edges: 4.8 ms at most, under 5.
        assert_eq!(
            queue_turn(&phase(all_at(0.0016), all_at(0.0032))).verdict,
            Some(Verdict::Held)
        );
        // 3.2 + 3.2: 6.4 ms edges could be over 5, and neither alone is.
        assert_eq!(
            queue_turn(&phase(all_at(0.0032), all_at(0.0032))).verdict,
            Some(Verdict::Unresolved)
        );
        // The queue alone starts at 6.4 ms: over, whatever the turn.
        let slow: Buckets = vec![
            (0.0032, 0.0),
            (0.0064, 0.0),
            (0.0128, 1000.0),
            (f64::INFINITY, 1000.0),
        ];
        assert_eq!(
            queue_turn(&phase(slow, all_at(0.0001))).verdict,
            Some(Verdict::Over)
        );
        // A stage nothing was counted for is not held, and says so.
        let none = table(&BTreeMap::new(), 0);
        assert!(none.iter().all(|row| row.verdict.is_none()));
        assert_eq!(none.len(), TARGETS.len());
    }

    #[test]
    fn queue_plus_turn_is_not_held_by_two_p99s_that_each_hide_a_hundredth() {
        // 1,000 requests: 10 spend 100 ms in the queue, another 10 spend 100
        // ms waiting for a turn, the rest 0.1 ms. Each stage's p99 is in
        // the first bucket, whose edges sum to 0.2 ms; 2% of the sum is
        // 100 ms. The sum's p99 is over 5 ms and must not be called held.
        let stage = |slow: f64| -> Buckets {
            vec![
                (0.0001, 1000.0 - slow),
                (0.2, 1000.0),
                (f64::INFINITY, 1000.0),
            ]
        };
        let phase = BTreeMap::from([
            ("queue".to_string(), stage(10.0)),
            ("turn".to_string(), stage(10.0)),
        ]);
        let row = table(&phase, 0)
            .into_iter()
            .find(|row| row.stage == "queue + turn")
            .unwrap();
        assert_ne!(row.verdict, Some(Verdict::Held), "{row:?}");
        // Each at 0.5% slow: the edges at p99.5 are the first bucket's, and
        // the sum is under 5 ms at p99 by the union bound.
        let phase = BTreeMap::from([
            ("queue".to_string(), stage(4.0)),
            ("turn".to_string(), stage(4.0)),
        ]);
        let row = table(&phase, 0)
            .into_iter()
            .find(|row| row.stage == "queue + turn")
            .unwrap();
        assert_eq!(row.verdict, Some(Verdict::Held), "{row:?}");
    }

    #[test]
    fn a_verdict_needs_enough_samples_and_a_refusal_loosens_turns_over() {
        let all_at = |edge: f64, n: f64| -> Buckets { vec![(edge, n), (f64::INFINITY, n)] };
        let row = |phase: &BTreeMap<String, Buckets>, refused: u64, stage: &str| {
            table(phase, refused)
                .into_iter()
                .find(|row| row.stage == stage)
                .unwrap()
        };
        // 20 samples: the p99 is the maximum of twenty. No verdict is given.
        let few = BTreeMap::from([("read".to_string(), all_at(0.0001, 20.0))]);
        let r = row(&few, 0, "read");
        assert_eq!((r.verdict, r.count), (None, 20));
        // Enough of them: judged.
        let many = BTreeMap::from([("read".to_string(), all_at(0.0001, 400.0))]);
        assert_eq!(row(&many, 0, "read").verdict, Some(Verdict::Held));
        // A turn is timed for a request that was then refused, a queue only
        // for one that was read: with refusals, a turn wholly over the
        // target does not make `queue + turn` over, only unresolved.
        let slow_turn: Buckets = vec![
            (0.0032, 0.0),
            (0.0064, 0.0),
            (0.0128, 400.0),
            (f64::INFINITY, 400.0),
        ];
        let phase = BTreeMap::from([
            ("queue".to_string(), all_at(0.0001, 400.0)),
            ("turn".to_string(), slow_turn),
        ]);
        assert_eq!(row(&phase, 0, "queue + turn").verdict, Some(Verdict::Over));
        assert_eq!(
            row(&phase, 3, "queue + turn").verdict,
            Some(Verdict::Unresolved)
        );
        // Two series with one edge (another method on the route) are summed.
        let doubled = histograms(
            &format!(
                "{}{}",
                text("read", &[("0.001", 5), ("+Inf", 5)]),
                text("read", &[("0.001", 7), ("+Inf", 7)])
            ),
            "nearest",
        );
        assert_eq!(doubled["read"], vec![(0.001, 12.0), (f64::INFINITY, 12.0)]);
    }

    #[test]
    fn the_least_a_phase_must_have_written_is_a_tenth_of_the_writers_pace_and_nothing_with_none() {
        // A writer puts 8 objects every 50 ms (and the request's time): a
        // tenth of that is 8 objects a 0.5 s.
        assert_eq!(writes_floor(Duration::from_secs(1), 1), 16);
        assert_eq!(writes_floor(Duration::from_millis(499), 1), 0);
        assert_eq!(writes_floor(Duration::from_secs(1), 2), 32);
        // No writer, no writes to ask for: the run without writes is the
        // other half of the A/B.
        assert_eq!(writes_floor(Duration::from_secs(60), 0), 0);
    }

    #[test]
    fn every_burst_size_asks_as_many_requests_as_the_default_does() {
        // 50 bursts of 16 is 800 requests a repetition, whatever the size:
        // a p99 of one size is as well founded as another's.
        assert_eq!(bursts_for(16, 50), 50);
        assert_eq!(bursts_for(1, 50), 800);
        assert_eq!(bursts_for(4, 50), 200);
        assert_eq!(bursts_for(8, 50), 100);
        // Rounded up, never down: never fewer requests than the default.
        assert_eq!(bursts_for(3, 50), 267);
        assert_eq!(bursts_for(32, 50), 25);
        assert_eq!(bursts_for(64, 1), 1);
    }

    #[test]
    fn the_warm_up_is_as_many_requests_for_every_size() {
        // Not as many bursts: two bursts of 1 would warm nothing.
        assert_eq!(warm_bursts(16), 13);
        assert_eq!(warm_bursts(1), 200);
        assert_eq!(warm_bursts(4), 50);
        assert_eq!(warm_bursts(256), 1);
        for size in [1, 2, 3, 4, 8, 16, 100, 256] {
            assert!(warm_bursts(size) * size >= WARM_REQUESTS, "{size}");
        }
    }

    #[test]
    fn the_table_says_the_size_and_the_place_of_its_phase() {
        let report = |size, order| Report {
            rows: vec![],
            requests: 10,
            written: 0,
            writers: 1,
            size,
            order,
            bursts: 50,
            client_p99_ms: crate::run::Repeated::of(&[1.0]),
            refused: 0,
        };
        let first = markdown(&report(16, 1));
        assert!(first.contains("Bursts of 16 (phase 1)"), "{first}");
        assert!(first.contains("a repetition"), "{first}");
        let again = markdown(&report(1, 6));
        assert!(again.contains("Bursts of 1 (phase 6)"), "{again}");
    }

    #[test]
    fn the_table_says_how_many_writers_there_were() {
        let report = |writers| Report {
            rows: vec![],
            requests: 10,
            written: 0,
            writers,
            size: 16,
            order: 1,
            bursts: 50,
            client_p99_ms: crate::run::Repeated::of(&[1.0]),
            refused: 0,
        };
        assert!(markdown(&report(1)).contains("1 writer putting 8 objects every 50 ms"));
        assert!(markdown(&report(2)).contains("2 writers putting 8 objects every 50 ms"));
        assert!(
            markdown(&report(0)).contains("no writer"),
            "{}",
            markdown(&report(0))
        );
    }

    #[test]
    fn the_table_says_what_each_row_is() {
        let report = Report {
            rows: vec![
                row(
                    "read",
                    10.0,
                    900,
                    Some((0.0064, 0.0128)),
                    Some(Verdict::Unresolved),
                ),
                row("auth", 1.0, 0, None, None),
                row(
                    "request",
                    25.0,
                    900,
                    Some((0.0256, f64::INFINITY)),
                    Some(Verdict::Over),
                ),
                row("reader", 0.5, 12, None, None),
            ],
            requests: 1000,
            written: 640,
            writers: 1,
            size: 16,
            order: 1,
            bursts: 50,
            client_p99_ms: crate::run::Repeated::of(&[30.0]),
            refused: 0,
        };
        let table = markdown(&report);
        assert!(
            table.contains("| read | 10 | 6.40 to 12.80 | unresolved | 900 |"),
            "{table}"
        );
        assert!(
            table.contains("| auth | 1 | nothing counted | not held | 0 |"),
            "{table}"
        );
        assert!(
            table.contains("| request | 25 | over 25.60 | **over** | 900 |"),
            "{table}"
        );
        assert!(
            table.contains("| reader | 0.5 | too few (12 of 200) | not held | 12 |"),
            "{table}"
        );
    }
}
