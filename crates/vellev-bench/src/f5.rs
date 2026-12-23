//! F5's recheck at scale (burst plan r2, addendum 2026-10-23): do hybrid
//! searches slow while the node embeds? Bursts of them are asked idle, then
//! while one writer and two writers put text into a collection the node
//! embeds itself, on the cores the searches use.
//!
//! The gate was set before the first run and is not redefined after: if the
//! p99 of a burst while the node embeds is more than 25% over the idle p99,
//! the ONNX thread cap is taken up first, as its own design.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use eyre::{ensure, Result, WrapErr};
use serde::Serialize;

use crate::engine::{Engine, Vellev};
use crate::fixture::{Case, Filter, Query};
use crate::measure::percentile;
use crate::run::Repeated;

/// A p99 while embedding over the idle p99 by more than this is the gate.
pub const GATE: f64 = 1.25;

/// Objects a writer puts in one request.
const WRITE_BATCH: usize = 8;

/// The longest the writers are given to have their first batches embedded.
const PRIME_WITHIN: std::time::Duration = std::time::Duration::from_secs(300);

/// How much over its idle p99 a loaded p99 is.
pub fn ratio(idle_p99: f64, loaded_p99: f64) -> f64 {
    loaded_p99 / idle_p99
}

/// Whether `loaded_p99` is over the gate: more than 25% over, so exactly
/// 25% is not.
pub fn exceeds(idle_p99: f64, loaded_p99: f64) -> bool {
    loaded_p99 > idle_p99 * GATE
}

/// Bursts of one size, with `writers` embedding while they were asked.
#[derive(Debug, Clone, Serialize)]
pub struct Row {
    /// `idle`, `1 writer`, `2 writers`, and `idle again`: the last, taken
    /// after the writers, shows whether the collection they filled moved
    /// the idle figure.
    pub label: String,
    pub size: usize,
    pub writers: usize,
    pub bursts: usize,
    pub refused: u64,
    pub asked: u64,
    /// Objects the writers had embedded while the bursts were asked, which
    /// may be none of a burst shorter than a batch: the node was embedding
    /// all the same, a batch always in flight (the phase begins only once
    /// every writer has had one embedded).
    pub written: u64,
    pub p50_ms: Repeated,
    pub p99_ms: Repeated,
    pub max_ms: Repeated,
    /// This p99 over the idle one of the same size; 1 for the idle row.
    pub p99_over_idle: f64,
    pub exceeds_gate: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub gate: String,
    pub rows: Vec<Row>,
    /// Whether any row with writers is over the gate.
    pub exceeded: bool,
}

/// What a phase asks: `count` bursts of `size`, `reps` times.
#[derive(Debug, Clone, Copy)]
struct Shape {
    size: usize,
    count: usize,
    reps: usize,
}

/// `count` bursts of `size` hybrid searches asked at once, `reps` times,
/// with `writers` tasks putting text into the embedding collection until
/// the last burst is answered.
async fn phase(
    engine: &Arc<Vellev>,
    queries: &[Query],
    shape: Shape,
    writers: usize,
    label: &str,
    ids: &Arc<AtomicU64>,
) -> Result<Row> {
    let Shape { size, count, reps } = shape;
    let stop = Arc::new(AtomicBool::new(false));
    // Objects written and embedded, over the whole phase, and how many
    // writers have had a first batch embedded.
    let done = Arc::new(AtomicU64::new(0));
    let primed = Arc::new(AtomicU64::new(0));
    let texts: Arc<Vec<String>> =
        Arc::new(queries.iter().map(|query| query.text.clone()).collect());
    let tasks: Vec<_> = (0..writers)
        .map(|_| {
            let (engine, stop, done, primed, texts, ids) = (
                engine.clone(),
                stop.clone(),
                done.clone(),
                primed.clone(),
                texts.clone(),
                ids.clone(),
            );
            tokio::spawn(async move {
                let mut first_batch = true;
                while !stop.load(Ordering::Relaxed) {
                    // Every object new, and its text its own: an upsert of
                    // what is stored is answered `unchanged` and embeds
                    // nothing, which would measure an idle node.
                    let first = ids.fetch_add(WRITE_BATCH as u64, Ordering::Relaxed);
                    let batch: Vec<(u64, String)> = (first..first + WRITE_BATCH as u64)
                        .map(|id| {
                            let text = &texts[id as usize % texts.len()];
                            (id + 1, format!("{text} (memory {id})"))
                        })
                        .collect();
                    engine.write_memories(&batch).await?;
                    done.fetch_add(batch.len() as u64, Ordering::Relaxed);
                    if std::mem::take(&mut first_batch) {
                        primed.fetch_add(1, Ordering::Relaxed);
                    }
                }
                eyre::Ok(())
            })
        })
        .collect();
    // The bursts begin once every writer has had a batch embedded: from
    // then each has the next in flight back to back, so the node embeds
    // throughout, whatever the length of the bursts. A writer that failed
    // before that ends the wait, and so does the time allowed; the writers
    // are stopped and joined below in every case.
    let waiting = Instant::now();
    let mut unprimed = None;
    while primed.load(Ordering::Relaxed) < writers as u64 {
        if tasks.iter().any(|task| task.is_finished()) {
            unprimed = Some(eyre::eyre!("a writer stopped before the bursts began"));
            break;
        }
        if waiting.elapsed() >= PRIME_WITHIN {
            unprimed = Some(eyre::eyre!(
                "not every writer had a batch embedded within {PRIME_WITHIN:?}: the node is not embedding, and the numbers would be idle ones"
            ));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let before = done.load(Ordering::Relaxed);
    let burst = match unprimed {
        Some(error) => Err(error),
        None => hybrid_burst(engine.as_ref(), queries, size, count, reps).await,
    };
    let written = done.load(Ordering::Relaxed) - before;
    stop.store(true, Ordering::Relaxed);
    // Every writer is waited for, whatever happened to the others and to
    // the bursts, and the bursts' error comes first.
    let mut writer_errors = Vec::new();
    for task in tasks {
        match task.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => writer_errors.push(format!("{error:#}")),
            Err(error) => writer_errors.push(format!("a writer panicked: {error}")),
        }
    }
    // The bursts' error comes first, with the writers' beside it.
    let (burst, refused, asked) = match burst {
        Ok(done) => done,
        Err(error) => {
            let error = error.wrap_err(format!("{label}, bursts of {size}"));
            return Err(match writer_errors.is_empty() {
                true => error,
                false => error.wrap_err(format!("and the writers: {}", writer_errors.join("; "))),
            });
        }
    };
    ensure!(
        writer_errors.is_empty(),
        "{label}, bursts of {size}: {}",
        writer_errors.join("; ")
    );
    Ok(Row {
        label: label.into(),
        size,
        writers,
        bursts: count,
        refused,
        asked,
        written,
        p50_ms: Repeated::of(&burst.0),
        p99_ms: Repeated::of(&burst.1),
        max_ms: Repeated::of(&burst.2),
        p99_over_idle: 1.0,
        exceeds_gate: false,
    })
}

type Quantiles = (Vec<f64>, Vec<f64>, Vec<f64>);

async fn hybrid_burst(
    engine: &Vellev,
    queries: &[Query],
    size: usize,
    count: usize,
    reps: usize,
) -> Result<(Quantiles, u64, u64)> {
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
                    let filter = Filter::of(Case::Broad, query.owner);
                    match engine
                        .hybrid(
                            &query.text,
                            &query.vector,
                            filter,
                            10,
                            crate::engine::Knob::VellevDefault,
                        )
                        .await
                    {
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
    Ok(((p50s, p99s, maxes), refused, asked_all))
}

/// Every size idle, then with each count of writers, then idle again, the
/// same queries in the same order each time. The collection the node embeds
/// is warmed first, outside the measurement: the node fetches and loads its
/// model at the first write.
pub async fn run(
    engine: &Arc<Vellev>,
    queries: &[Query],
    sizes: &[usize],
    writer_counts: &[usize],
    count: usize,
    reps: usize,
) -> Result<Report> {
    ensure!(!sizes.is_empty(), "no burst size to measure");
    ensure!(
        writer_counts.first() == Some(&0) && writer_counts.iter().any(|&writers| writers > 0),
        "the idle phase, with no writers, comes first, and then at least one count of writers"
    );
    engine.create_memories().await?;
    let ids = Arc::new(AtomicU64::new(0));
    let warm: Vec<(u64, String)> = (0..WRITE_BATCH as u64)
        .map(|n| (u64::MAX / 2 + n, format!("warming the model {n}")))
        .collect();
    engine.write_memories(&warm).await.wrap_err(
        "the node did not embed a first text: it has no local model, or could not fetch it",
    )?;
    let mut rows = Vec::new();
    for &size in sizes {
        let mut idle = None;
        let counts = writer_counts.iter().map(|&writers| (writers, writers));
        let phases: Vec<(usize, String)> = counts
            .map(|(writers, _)| {
                let label = match writers {
                    0 => "idle".to_string(),
                    1 => "1 writer".to_string(),
                    many => format!("{many} writers"),
                };
                (writers, label)
            })
            .chain([(0, "idle again".to_string())])
            .collect();
        for (writers, label) in phases {
            let shape = Shape { size, count, reps };
            let mut row = phase(engine, queries, shape, writers, &label, &ids).await?;
            let idle_p99 = *idle.get_or_insert(row.p99_ms.median);
            row.p99_over_idle = ratio(idle_p99, row.p99_ms.median);
            row.exceeds_gate = writers > 0 && exceeds(idle_p99, row.p99_ms.median);
            rows.push(row);
        }
    }
    let exceeded = rows.iter().any(|row| row.exceeds_gate);
    Ok(Report {
        gate: format!(
            "p99 of a burst while the node embeds more than {:.0}% over the idle p99: the ONNX thread cap is taken up first",
            (GATE - 1.0) * 100.0
        ),
        rows,
        exceeded,
    })
}

/// The table and the verdict, as markdown.
pub fn markdown(report: &Report) -> String {
    let mut out = String::from("## F5 recheck: hybrid bursts while the node embeds\n\n");
    out.push_str("| burst | phase | p50 ms | p99 ms | max ms | p99 / idle | written | refused | over the gate |\n|---|---|---|---|---|---|---|---|---|\n");
    for row in &report.rows {
        out.push_str(&format!(
            "| {} | {} | {:.1} | {:.1} | {:.1} | {:.2} | {} | {}/{} | {} |\n",
            row.size,
            row.label,
            row.p50_ms.median,
            row.p99_ms.median,
            row.max_ms.median,
            row.p99_over_idle,
            row.written,
            row.refused,
            row.asked,
            if row.exceeds_gate { "yes" } else { "no" },
        ));
    }
    out.push_str(&format!(
        "\n**{}.** Gate: {}.\n",
        if report.exceeded {
            "Over the gate"
        } else {
            "Within the gate"
        },
        report.gate
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_gate_is_more_than_a_quarter_over_idle_and_a_quarter_exactly_is_not() {
        assert!(!exceeds(20.0, 20.0));
        assert!(!exceeds(20.0, 24.9));
        assert!(!exceeds(20.0, 25.0), "exactly 25% is not exceeded");
        assert!(exceeds(20.0, 25.1));
        assert!(!exceeds(20.0, 10.0), "faster than idle is not over");
        assert_eq!(ratio(20.0, 25.0), 1.25);
    }

    #[test]
    fn the_markdown_names_the_rows_and_says_which_side_of_the_gate() {
        let row = |writers, p99, exceeds_gate| Row {
            label: format!("{writers} writers"),
            size: 16,
            writers,
            bursts: 20,
            refused: 0,
            asked: 320,
            written: if writers == 0 { 0 } else { 80 },
            p50_ms: Repeated::of(&[5.0]),
            p99_ms: Repeated::of(&[p99]),
            max_ms: Repeated::of(&[p99 + 1.0]),
            p99_over_idle: p99 / 20.0,
            exceeds_gate,
        };
        let within = markdown(&Report {
            gate: "g".into(),
            rows: vec![row(0, 20.0, false), row(1, 24.0, false)],
            exceeded: false,
        });
        assert!(within.contains("| 16 | 1 writers |") && within.contains("**Within the gate.**"));
        let over = markdown(&Report {
            gate: "g".into(),
            rows: vec![row(0, 20.0, false), row(2, 30.0, true)],
            exceeded: true,
        });
        assert!(over.contains("| yes |") && over.contains("**Over the gate.**"));
    }
}
