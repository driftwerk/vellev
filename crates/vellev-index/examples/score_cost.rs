//! Scores rows of vectors, for `tests/score_cost.rs` to count the
//! instructions of under callgrind. It times and prints nothing but the
//! way the sums are made in and how many rows it scored.
//!
//!   score_cost none | dot | l2 | cosine | cosine-zero
//!
//! Every kind builds the same rows, so that `none`, which stops there, is
//! the cost of what the others have in common.

use std::hint::black_box;

use vellev_core::Distance;
use vellev_index::vector::Scorer;

const DIMENSIONS: usize = 768;
const ROWS: usize = 32;
const ROUNDS: usize = 200;

/// The way the library chooses for its sums on this machine: AVX2 where the
/// processor has it.
fn way() -> &'static str {
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("avx2") {
        return "avx2";
    }
    "portable"
}

struct Random(u64);

impl Random {
    fn unit(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    }

    fn vector(&mut self) -> Vec<f32> {
        (0..DIMENSIONS).map(|_| self.unit()).collect()
    }
}

fn main() {
    let kind = std::env::args().nth(1).expect("a kind of scoring to make");
    let mut random = Random(1);
    let rows: Vec<Vec<f32>> = (0..ROWS).map(|_| random.vector()).collect();
    let zeros = vec![vec![0.0; DIMENSIONS]; ROWS];
    let query = random.vector();
    let (metric, rows) = match kind.as_str() {
        "none" => (None, &rows),
        "dot" => (Some(Distance::Dot), &rows),
        "l2" => (Some(Distance::L2), &rows),
        "cosine" => (Some(Distance::Cosine), &rows),
        "cosine-zero" => (Some(Distance::Cosine), &zeros),
        other => panic!("no kind of scoring called {other}"),
    };
    let scored = metric.map_or(0, |_| ROUNDS * ROWS);
    println!("{} {scored}", way());
    if let Some(metric) = metric {
        let scorer = Scorer::new(metric, &query);
        for _ in 0..ROUNDS {
            for row in rows {
                black_box(scorer.distance(black_box(row)));
            }
        }
    }
}
