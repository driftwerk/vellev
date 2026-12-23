//! What scoring a row costs, in instructions: counted by callgrind, so the
//! same on every run, and held to limits a sum that stops vectorising, a
//! look for a zero that stops at the first value, or one more pass over the
//! row would pass.
//!
//! On the AVX2 way, per row scored, measured built by Rust 1.99.1: dot 473
//! instructions, squared distance 570, cosine 960 and cosine over zero rows
//! 1,348. The limits are about 5% over the ratios between them (cosine 2.03
//! times dot, zero rows 1.40 times cosine, squared distance 1.21 times dot)
//! and 20% over the costs themselves. Planted, and each caught: the dot sum
//! of the AVX2 `dot_and_norm` no longer vectorised, cosine at 8,966; the look
//! for a zero made value by value, zero rows at 8,643; one more vectorised
//! pass over the row by cosine in `distance`, cosine at 1,398, 2.95 times dot. The
//! portable way is not held to these, so where the way is not AVX2, as on
//! aarch64, the test gates nothing, whether valgrind is required or not.
//!
//! Not seen: the tiny-row path in `f64`, the clustered index's scoring, and
//! that instructions are not time.
//!
//! Runs only optimised, and with valgrind: where `VELLEV_REQUIRE_VALGRIND`
//! is set, as in CI, its absence fails the test; elsewhere it passes
//! having run nothing.

use std::path::{Path, PathBuf};
use std::process::Command;

const COSINE_OVER_DOT: f64 = 2.13;
const ZERO_ROWS_OVER_COSINE: f64 = 1.48;
const L2_OVER_DOT: f64 = 1.27;
const DOT_PER_ROW: f64 = 565.0;
const COSINE_PER_ROW: f64 = 1_150.0;

/// A directory for the profiles, removed however the test ends.
struct Profiles(PathBuf);

impl Profiles {
    fn made() -> Self {
        let directory = std::env::temp_dir().join(format!("score-cost-{}", std::process::id()));
        std::fs::create_dir_all(&directory).expect("a directory for the profiles");
        Self(directory)
    }
}

impl Drop for Profiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// What one run of the program counted.
struct Run {
    way: String,
    scored: u64,
    instructions: u64,
}

fn required() -> bool {
    std::env::var("VELLEV_REQUIRE_VALGRIND").is_ok_and(|value| !value.is_empty() && value != "0")
}

fn example() -> PathBuf {
    let tests = std::env::current_exe().expect("the test's own path");
    let path = tests
        .parent()
        .and_then(|deps| deps.parent())
        .expect("a directory above deps")
        .join("examples")
        .join(format!("score_cost{}", std::env::consts::EXE_SUFFIX));
    assert!(
        path.exists(),
        "{} is not built: run `cargo build --release -p vellev-index --example score_cost`",
        path.display()
    );
    path
}

/// The instructions of the first `summary:` line of a callgrind file whose
/// events are instructions.
fn instructions(profile: &str) -> u64 {
    let events = profile
        .lines()
        .find_map(|line| line.strip_prefix("events:"));
    assert_eq!(events.map(str::trim), Some("Ir"), "events of the profile");
    profile
        .lines()
        .find_map(|line| line.strip_prefix("summary:"))
        .and_then(|counts| counts.split_whitespace().next())
        .and_then(|count| count.parse().ok())
        .expect("a summary of instructions in the profile")
}

/// Whether `valgrind` runs here; where it is required, it must.
fn found(valgrind: &str) -> bool {
    match Command::new(valgrind).arg("--version").output() {
        Ok(output) if output.status.success() => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && !required() => false,
        outcome => panic!("{valgrind} --version: {outcome:?}"),
    }
}

/// `kind` run under callgrind.
fn run(valgrind: &str, example: &Path, kind: &str, directory: &Path) -> Run {
    let profile = directory.join(format!("{kind}.out"));
    let output = Command::new(valgrind)
        .arg("--tool=callgrind")
        .arg(format!("--callgrind-out-file={}", profile.display()))
        .arg(example)
        .arg(kind)
        .output()
        .unwrap_or_else(|error| panic!("{valgrind} could not be run: {error}"));
    let (said, complained) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(
        output.status.success(),
        "{kind} under callgrind: {}\n{said}\n{complained}",
        output.status
    );
    let mut words = said.split_whitespace();
    let (way, scored) = (words.next(), words.next().and_then(|n| n.parse().ok()));
    let (way, scored) = (
        way.unwrap_or_else(|| panic!("{kind} said nothing of its way\n{complained}")),
        scored.unwrap_or_else(|| panic!("{kind} said no count of rows\n{complained}")),
    );
    let profile = std::fs::read_to_string(&profile).expect("the profile callgrind wrote");
    Run {
        way: way.to_string(),
        scored,
        instructions: instructions(&profile),
    }
}

#[test]
#[cfg_attr(
    debug_assertions,
    ignore = "instruction counts mean nothing unoptimised"
)]
fn scoring_by_cosine_costs_what_a_vectorised_sum_and_one_look_for_a_zero_do() {
    let valgrind = std::env::var("VELLEV_VALGRIND").unwrap_or_else(|_| "valgrind".into());
    if !found(&valgrind) {
        println!("no valgrind: nothing run");
        return;
    }
    let (example, profiles) = (example(), Profiles::made());
    let counted = |kind: &str| run(&valgrind, &example, kind, &profiles.0);
    let none = counted("none");
    let per_row = |kind: &str| {
        let run = counted(kind);
        assert_eq!(run.way, none.way, "the way the sums are made in");
        (run.instructions - none.instructions) as f64 / run.scored as f64
    };
    let (dot, l2) = (per_row("dot"), per_row("l2"));
    let (cosine, zero) = (per_row("cosine"), per_row("cosine-zero"));
    println!(
        "per row, on the {} way: dot {dot:.1}, squared distance {l2:.1}, cosine {cosine:.1}, \
         cosine over zero rows {zero:.1}",
        none.way
    );
    if cfg!(target_arch = "x86_64") && required() {
        assert_eq!(none.way, "avx2", "the limits are the AVX2 way's");
    }
    if none.way == "avx2" {
        assert!(
            cosine / dot < COSINE_OVER_DOT,
            "cosine {cosine:.1} over dot {dot:.1}"
        );
        assert!(
            zero / cosine < ZERO_ROWS_OVER_COSINE,
            "zero rows {zero:.1} over cosine {cosine:.1}"
        );
        assert!(
            l2 / dot < L2_OVER_DOT,
            "squared distance {l2:.1} over dot {dot:.1}"
        );
        assert!(dot < DOT_PER_ROW, "dot {dot:.1} a row");
        assert!(cosine < COSINE_PER_ROW, "cosine {cosine:.1} a row");
    }
}
