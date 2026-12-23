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

use eyre::{ensure, Result};
use serde::Serialize;

use crate::engine::{Engine, Vellev};
use crate::fixture::{Case, Filter, Query};
use crate::measure::percentile;
use crate::run::Repeated;

/// A p99 while embedding over the idle p99 by more than this is the gate.
pub const GATE: f64 = 1.25;

/// Objects a writer puts in one request.
const WRITE_BATCH: usize = 8;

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
    pub size: usize,
    pub writers: usize,
    pub bursts: usize,
    pub refused: u64,
    pub asked: u64,
    /// Objects the writers put, over every repetition: none with writers is
    /// a node that did not embed, and no result.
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

/// `count` bursts of `size` hybrid searches asked at once, `reps` times,
/// with `writers` tasks putting text into the embedding collection until
/// the last burst is answered.
async fn phase(
    engine: &Arc<Vellev>,
    queries: &[Query],
    size: usize,
    count: usize,
    reps: usize,
    writers: usize,
) -> Result<Row> {
    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    let texts: Arc<Vec<String>> =
        Arc::new(queries.iter().map(|query| query.text.clone()).collect());
    let tasks: Vec<_> = (0..writers)
        .map(|writer| {
            let (engine, stop, written, texts) =
                (engine.clone(), stop.clone(), written.clone(), texts.clone());
            tokio::spawn(async move {
                let mut next = writer * 1_000_003;
                while !stop.load(Ordering::Relaxed) {
                    let batch: Vec<(u64, String)> = (0..WRITE_BATCH)
                        .map(|n| {
                            let id = (next + n) as u64 + 1;
                            (id, texts[(next + n) % texts.len()].clone())
                        })
                        .collect();
                    next += WRITE_BATCH;
                    engine.write_memories(&batch).await?;
                    written.fetch_add(batch.len() as u64, Ordering::Relaxed);
                }
                eyre::Ok(())
            })
        })
        .collect();
    let burst = hybrid_burst(engine.as_ref(), queries, size, count, reps).await;
    stop.store(true, Ordering::Relaxed);
    for task in tasks {
        task.await??;
    }
    let (burst, refused, asked) = burst?;
    let written = written.load(Ordering::Relaxed);
    ensure!(
        writers == 0 || written > 0,
        "{writers} writers put nothing in the collection the node embeds: it did not embed, and the numbers would be idle ones"
    );
    Ok(Row {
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

/// Every size idle, then with each count of writers, the same queries in
/// the same order each time.
pub async fn run(
    engine: &Arc<Vellev>,
    queries: &[Query],
    sizes: &[usize],
    writer_counts: &[usize],
    count: usize,
    reps: usize,
) -> Result<Report> {
    ensure!(
        writer_counts.first() == Some(&0),
        "the idle phase, with no writers, comes first"
    );
    engine.create_memories().await?;
    let mut rows = Vec::new();
    for &size in sizes {
        let mut idle = None;
        for &writers in writer_counts {
            let mut row = phase(engine, queries, size, count, reps, writers).await?;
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
    out.push_str("| burst | writers | p50 ms | p99 ms | max ms | p99 / idle | written | refused | over the gate |\n|---|---|---|---|---|---|---|---|---|\n");
    for row in &report.rows {
        out.push_str(&format!(
            "| {} | {} | {:.1} | {:.1} | {:.1} | {:.2} | {} | {}/{} | {} |\n",
            row.size,
            row.writers,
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
        assert!(within.contains("| 16 | 1 |") && within.contains("**Within the gate.**"));
        let over = markdown(&Report {
            gate: "g".into(),
            rows: vec![row(0, 20.0, false), row(2, 30.0, true)],
            exceeded: true,
        });
        assert!(over.contains("| yes |") && over.contains("**Over the gate.**"));
    }
}
