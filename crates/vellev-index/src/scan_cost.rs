//! A throwaway measurement (VEL-84), not to be merged: the time a search's
//! shortlist takes with a clustered index and, as for a segment left without
//! one, by a scan of every one-bit code. As `examples/clustered_bench.rs`.

use std::io::Write;
use std::time::{Duration, Instant};

use vellev_core::Distance;

use crate::clustered::ClusteredIndex;
use crate::vector::{distance, in_row_order, BinaryIndex, VectorIndex};

const DIMENSIONS: usize = 768;
const GROUPS: usize = 1_000;
const QUERIES: usize = 50;
const PASSES: usize = 5;

struct Noise(u64);

impl Noise {
    fn unit(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    }
}

#[test]
fn what_a_search_takes_with_and_without_a_clustered_index() {
    // Written to the stream itself, which the test harness does not capture.
    let mut out = std::io::stderr();
    let mut noise = Noise(1);
    let centres: Vec<Vec<f32>> = (0..GROUPS)
        .map(|_| (0..DIMENSIONS).map(|_| noise.unit()).collect())
        .collect();
    for count in [200_000usize, 500_000, 1_000_000] {
        let vectors: Vec<Vec<f32>> = (0..count)
            .map(|n| {
                centres[n % GROUPS]
                    .iter()
                    .map(|c| c + 0.6 * noise.unit())
                    .collect()
            })
            .collect();
        let rows: Vec<(u32, &[f32])> = vectors
            .iter()
            .enumerate()
            .map(|(row, v)| (row as u32, v.as_slice()))
            .collect();
        let started = Instant::now();
        let clustered = ClusteredIndex::build(Distance::Cosine, &rows).unwrap();
        let built = started.elapsed();
        let binary = BinaryIndex::build(Distance::Cosine, &rows).unwrap();
        writeln!(
            out,
            "SCANCOST {count} vectors: clustered built in {built:.1?}, {} clusters, {} probes",
            clustered.clusters(),
            clustered.probes()
        )
        .unwrap();

        let queries: Vec<&Vec<f32>> = vectors.iter().step_by(count / QUERIES).collect();
        let exact: Vec<Vec<u32>> = queries
            .iter()
            .map(|query| {
                let mut all: Vec<(f32, u32)> = vectors
                    .iter()
                    .enumerate()
                    .map(|(row, v)| (distance(Distance::Cosine, query, v), row as u32))
                    .collect();
                all.sort_by(|a, b| a.0.total_cmp(&b.0));
                all[..10].iter().map(|(_, row)| *row).collect()
            })
            .collect();
        for oversample in [4usize, 16, 64] {
            let indexes = [&clustered as &dyn VectorIndex, &binary as &dyn VectorIndex];
            let mut times: [Vec<Duration>; 2] = [Vec::new(), Vec::new()];
            let mut found = [0usize; 2];
            // Turn about, query by query, so that what else the machine does
            // meanwhile falls on both alike.
            for pass in 0..PASSES {
                for (query, truth) in queries.iter().zip(&exact) {
                    for (which, index) in indexes.iter().enumerate() {
                        let started = Instant::now();
                        let shortlist =
                            index.shortlist(query, 10 * oversample, None, &[], &in_row_order);
                        times[which].push(started.elapsed());
                        if pass == 0 {
                            found[which] +=
                                truth.iter().filter(|row| shortlist.contains(row)).count();
                        }
                    }
                }
            }
            for (which, name) in ["clustered", "scan"].into_iter().enumerate() {
                times[which].sort();
                let all = times[which].len();
                writeln!(
                    out,
                    "SCANCOST {count} oversample {oversample:>2} {name:>9}: median {:.2?}, 95th {:.2?}, recall@10 {:.3}",
                    times[which][all / 2],
                    times[which][all * 95 / 100],
                    found[which] as f64 / (QUERIES * 10) as f64
                )
                .unwrap();
            }
        }
    }
}
