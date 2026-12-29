//! What a run publishes (design r2, §5 and §8): the matched point of each
//! engine at each target, the hard gate on vellev's defaults, and a
//! Markdown summary. The whole grid goes into `results.json` beside these.

use serde::Serialize;

use crate::engine::Knob;
use crate::fixture::Case;
use crate::measure::{matched, Point};
use crate::run::Measured;

/// The recall@10 targets, in hundredths, stated before the first run.
pub const TARGETS: [u64; 2] = [95, 99];
/// The hard gate's threshold, in hundredths (§8), as the #96 gate's.
pub const GATE: u64 = 99;

#[derive(Debug, Clone, Serialize)]
pub struct Match {
    pub engine: String,
    pub case: Case,
    pub target: f64,
    /// The matched point, or `None` for "not reached".
    pub point: Option<Measured>,
}

/// The matched point of each engine, case and target, at limit 10.
pub fn matches(engine: &str, measured: &[Measured]) -> Vec<Match> {
    let mut out = Vec::new();
    for case in Case::ALL {
        let points: Vec<&Measured> = measured
            .iter()
            .filter(|m| m.limit == 10 && m.case == case)
            .collect();
        if points.is_empty() {
            continue;
        }
        let measured_points: Vec<Point> = points
            .iter()
            .map(|m| Point {
                recall: m.recall,
                p99: m.p99_ms.median,
            })
            .collect();
        for target in TARGETS {
            out.push(Match {
                engine: engine.into(),
                case,
                target: target as f64 / 100.0,
                point: matched(&measured_points, target).map(|at| points[at].clone()),
            });
        }
    }
    out
}

#[derive(Debug, Clone, Serialize)]
pub struct Check {
    pub check: String,
    pub case: Case,
    pub value: Option<f64>,
    pub required: f64,
    pub passed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct Gate {
    pub checks: Vec<Check>,
    /// Whether every check of the gate was measured and passed.
    pub passed: bool,
    pub missing: Vec<String>,
}

/// The hard gate (§8) on vellev at its defaults, at limit 10: vector-only
/// recall@10 and same-top-1 under every case. The fused hybrid check is
/// added where it is measured.
pub fn gate(vellev: &[Measured], cases: &[Case], extra: Vec<Check>) -> Gate {
    let mut checks = Vec::new();
    let mut missing = Vec::new();
    for &case in &Case::ALL {
        let point = vellev
            .iter()
            .find(|m| m.limit == 10 && m.case == case && m.knob == Knob::VellevDefault);
        let Some(point) = point else {
            if !cases.contains(&case) {
                missing.push(format!("{} not measured", case.name()));
            } else {
                missing.push(format!("{}: no default point at limit 10", case.name()));
            }
            continue;
        };
        checks.push(Check {
            check: "recall@10".into(),
            case,
            value: Some(point.recall.share()),
            required: GATE as f64 / 100.0,
            passed: point.recall.at_or_above(GATE),
        });
        checks.push(Check {
            check: "same-top-1".into(),
            case,
            value: Some(point.same_top_1.share()),
            required: GATE as f64 / 100.0,
            passed: point.same_top_1.at_or_above(GATE),
        });
    }
    let has_hybrid = extra.iter().any(|check| check.check.starts_with("hybrid"));
    checks.extend(extra);
    if !has_hybrid {
        missing.push("fused hybrid against vellev's exact-leg answer: not measured".into());
    }
    let passed = missing.is_empty() && checks.iter().all(|check| check.passed);
    Gate {
        checks,
        passed,
        missing,
    }
}

/// The hard gate's hybrid check (§8): vellev's fused hybrid at its
/// defaults against its own exact-leg answer, at limit 10 under broad.
pub fn hybrid_check(points: &[crate::run::HybridPoint]) -> Option<Check> {
    let default = points.iter().find(|p| p.knob == Knob::VellevDefault)?;
    Some(Check {
        check: "hybrid recall@10 against its exact-leg answer".into(),
        case: Case::Broad,
        value: Some(default.recall.share()),
        required: GATE as f64 / 100.0,
        passed: default.recall.at_or_above(GATE),
    })
}

/// The cheapest hybrid point whose recall against the engine's own
/// exact-leg answer reaches 0.99: where its hybrid latency is published.
pub fn hybrid_matched(points: &[crate::run::HybridPoint]) -> Option<crate::run::HybridPoint> {
    let measured: Vec<Point> = points
        .iter()
        .map(|p| Point {
            recall: p.recall,
            p99: p.p99_ms.median,
        })
        .collect();
    matched(&measured, GATE).map(|at| points[at].clone())
}

/// What a run searched, as its summary and results say it.
#[derive(Debug, Clone, Copy)]
pub struct Size {
    pub rows: u64,
    pub dimensions: usize,
}

impl std::fmt::Display for Size {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} rows at {} dimensions", self.rows, self.dimensions)
    }
}

/// The summary of a run of one engine alone.
pub fn alone(engine: &str, size: Size) -> String {
    format!("# {engine} alone, {size}\n\nNo comparison and no gate: see results.json.\n")
}

/// The Markdown summary: the matched points first, then the gate.
pub fn summary(
    matches: &[Match],
    hybrids: &[(&str, Option<crate::run::HybridPoint>)],
    keywords: &[(&str, &[crate::run::KeywordPoint])],
    floors: &[(&str, crate::run::Floor)],
    gate: &Gate,
    size: Size,
    header: &str,
) -> String {
    let mut out = format!("# vellev against Weaviate, {size}\n\n{header}\n\n");
    out.push_str("## Matched points (recall@10, vector-only, limit 10)\n\n");
    out.push_str("| Case | Target | Engine | Point | recall@10 | p50 ms | p99 ms |\n|---|---|---|---|---|---|---|\n");
    for m in matches {
        match &m.point {
            Some(p) => out.push_str(&format!(
                "| {} | {:.2} | {} | {} | {:.4} | {:.2} | {:.2} ({:.2}–{:.2}) |\n",
                m.case.name(),
                m.target,
                m.engine,
                p.label,
                p.recall_share,
                p.p50_ms.median,
                p.p99_ms.median,
                p.p99_ms.min,
                p.p99_ms.max
            )),
            None => out.push_str(&format!(
                "| {} | {:.2} | {} | not reached | | | |\n",
                m.case.name(),
                m.target,
                m.engine
            )),
        }
    }
    out.push_str(
        "\n## Hybrid latency (limit 10, broad)\n\nEach engine at its cheapest point whose hybrid answer agrees with its own exact-leg answer at recall@10 of at least 0.99. Neither engine's hybrid recall is compared with the other's.\n\n| Engine | Point | Own-leg recall@10 | p50 ms | p99 ms |\n|---|---|---|---|---|\n",
    );
    for (engine, point) in hybrids {
        match point {
            Some(p) => out.push_str(&format!(
                "| {engine} | {} | {:.4} | {:.2} | {:.2} ({:.2}–{:.2}) |\n",
                p.label,
                p.recall_share,
                p.p50_ms.median,
                p.p99_ms.median,
                p.p99_ms.min,
                p.p99_ms.max
            )),
            None => out.push_str(&format!("| {engine} | not reached | | | |\n")),
        }
    }
    out.push_str(
        "\n## Keyword-only latency (limit 10)\n\nThe words of each measured question with no vector, one at a time. Each engine tokenizes and ranks its own way, so their results are not compared.\n\n| Engine | Case | Results per query | p50 ms | p99 ms |\n|---|---|---|---|---|\n",
    );
    for (engine, points) in keywords {
        for p in *points {
            out.push_str(&format!(
                "| {engine} | {} | {:.1} | {:.2} | {:.2} ({:.2}–{:.2}) |\n",
                p.case.name(),
                p.results_per_query,
                p.p50_ms.median,
                p.p99_ms.median,
                p.p99_ms.min,
                p.p99_ms.max
            ));
        }
    }
    out.push_str(
        "\n## Fixed cost of a query\n\nEach measured question asked of an empty collection, as the searches are asked: what a query costs the client and the engine with nothing to score. Shown beside the latencies above, not taken off them.\n\n| Engine | p50 ms | p99 ms |\n|---|---|---|\n",
    );
    for (engine, floor) in floors {
        out.push_str(&format!(
            "| {engine} | {:.2} | {:.2} ({:.2}–{:.2}) |\n",
            floor.p50_ms.median, floor.p99_ms.median, floor.p99_ms.min, floor.p99_ms.max
        ));
    }
    out.push_str(&format!(
        "\n## Hard gate: {}\n\n| Check | Case | Value | Required | |\n|---|---|---|---|---|\n",
        if gate.passed { "passed" } else { "FAILED" }
    ));
    for check in &gate.checks {
        out.push_str(&format!(
            "| {} | {} | {} | {:.2} | {} |\n",
            check.check,
            check.case.name(),
            check.value.map_or("—".into(), |v| format!("{v:.4}")),
            check.required,
            if check.passed { "pass" } else { "FAIL" }
        ));
    }
    for missing in &gate.missing {
        out.push_str(&format!("\n- Missing: {missing}"));
    }
    out.push('\n');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::measure::Recall;
    use crate::run::Repeated;

    fn at(case: Case, knob: Knob, found: u64, top: u64, p99: f64) -> Measured {
        let r = |v| Repeated {
            median: v,
            min: v,
            max: v,
        };
        Measured {
            limit: 10,
            case,
            knob,
            label: knob.label(),
            recall: Recall { found, of: 10_000 },
            recall_share: found as f64 / 10_000.0,
            same_top_1: Recall {
                found: top,
                of: 1_000,
            },
            p50_ms: r(p99 / 2.0),
            p99_ms: r(p99),
            bursts: vec![],
            refused: 0,
        }
    }

    #[test]
    fn the_gate_holds_vellevs_default_point_not_its_best() {
        let measured: Vec<Measured> = Case::ALL
            .iter()
            .flat_map(|&case| {
                [
                    at(case, Knob::VellevDefault, 9_890, 995, 1.0),
                    at(case, Knob::Oversample(128), 10_000, 1_000, 2.0),
                ]
            })
            .collect();
        let hybrid = vec![Check {
            check: "hybrid recall@10".into(),
            case: Case::Broad,
            value: Some(1.0),
            required: 0.99,
            passed: true,
        }];
        let gate = gate(&measured, &Case::ALL, hybrid);
        assert!(!gate.passed);
        assert!(gate
            .checks
            .iter()
            .filter(|c| !c.passed)
            .all(|c| c.check == "recall@10"));
    }

    #[test]
    fn a_gate_missing_a_case_or_the_hybrid_check_does_not_pass() {
        let measured: Vec<Measured> = [Case::Broad, Case::Mid, Case::Narrow]
            .iter()
            .map(|&case| at(case, Knob::VellevDefault, 10_000, 1_000, 1.0))
            .collect();
        let gate = gate(&measured, &[Case::Broad, Case::Mid, Case::Narrow], vec![]);
        assert!(!gate.passed);
        assert_eq!(gate.missing.len(), 2, "{:?}", gate.missing);
    }

    #[test]
    fn same_top_1_at_99_in_100_passes_and_below_fails() {
        let pass = at(Case::Broad, Knob::VellevDefault, 10_000, 990, 1.0);
        let fail = at(Case::Broad, Knob::VellevDefault, 10_000, 989, 1.0);
        let top = |m: Measured| gate(&[m], &[Case::Broad], vec![]).checks[1].passed;
        assert!(top(pass));
        assert!(!top(fail));
    }

    fn hybrid_at(knob: Knob, found: u64, p99: f64) -> crate::run::HybridPoint {
        let r = |v| Repeated {
            median: v,
            min: v,
            max: v,
        };
        crate::run::HybridPoint {
            knob,
            label: knob.label(),
            recall: Recall { found, of: 10_000 },
            recall_share: found as f64 / 10_000.0,
            p50_ms: r(p99 / 2.0),
            p99_ms: r(p99),
            refused: 0,
        }
    }

    #[test]
    fn the_hybrid_check_holds_vellevs_default_point() {
        let points = [
            hybrid_at(Knob::VellevDefault, 9_899, 1.0),
            hybrid_at(Knob::Oversample(128), 10_000, 2.0),
        ];
        let check = hybrid_check(&points).unwrap();
        assert!(!check.passed);
        assert!(hybrid_check(&[hybrid_at(Knob::Oversample(4), 10_000, 1.0)]).is_none());
        let measured = vec![at(Case::Broad, Knob::VellevDefault, 10_000, 1_000, 1.0)];
        let gate = gate(&measured, &[Case::Broad], vec![check]);
        assert!(!gate.passed);
    }

    #[test]
    fn each_summary_is_headed_with_the_size_searched() {
        let size = Size {
            rows: 10,
            dimensions: 1024,
        };
        let out = summary(&[], &[], &[], &[], &gate(&[], &[], vec![]), size, "");
        let heading = "# vellev against Weaviate, 10 rows at 1024 dimensions\n";
        assert!(out.starts_with(heading), "{out}");
        let one = alone("vellev", size);
        assert!(
            one.starts_with("# vellev alone, 10 rows at 1024 dimensions\n"),
            "{one}"
        );
    }

    #[test]
    fn keyword_latency_has_a_row_for_each_engine_and_case() {
        let r = |v| Repeated {
            median: v,
            min: v,
            max: v,
        };
        let points = [crate::run::KeywordPoint {
            case: Case::Mid,
            results_per_query: 7.5,
            p50_ms: r(1.0),
            p99_ms: r(2.0),
            refused: 0,
        }];
        let gate = gate(&[], &[], vec![]);
        let size = Size {
            rows: 10,
            dimensions: 1024,
        };
        let out = summary(
            &[],
            &[],
            &[("vellev", &points[..]), ("weaviate", &points[..])],
            &[],
            &gate,
            size,
            "",
        );
        for engine in ["vellev", "weaviate"] {
            let row = format!("| {engine} | mid | 7.5 | 1.00 | 2.00 (2.00–2.00) |");
            assert!(out.contains(&row), "{out}");
        }
    }

    #[test]
    fn hybrid_latency_is_published_at_the_cheapest_point_reaching_its_own_099() {
        let points = [
            hybrid_at(Knob::Ef(16), 9_000, 1.0),
            hybrid_at(Knob::Ef(64), 9_900, 3.0),
            hybrid_at(Knob::Ef(128), 9_950, 2.0),
        ];
        assert_eq!(hybrid_matched(&points).unwrap().knob, Knob::Ef(128));
        assert!(hybrid_matched(&points[..1]).is_none());
    }

    #[test]
    fn matches_are_made_at_limit_10_per_case_and_target() {
        let measured = vec![
            at(Case::Broad, Knob::Ef(16), 9_400, 900, 1.0),
            at(Case::Broad, Knob::Ef(64), 9_600, 950, 2.0),
            at(Case::Broad, Knob::Ef(512), 9_950, 999, 9.0),
        ];
        let found = matches("weaviate", &measured);
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].point.as_ref().unwrap().knob, Knob::Ef(64));
        assert_eq!(found[1].point.as_ref().unwrap().knob, Knob::Ef(512));
    }
}
