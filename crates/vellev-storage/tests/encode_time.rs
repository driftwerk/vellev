//! Scratch: how long framing a file takes.

mod common;

use std::time::Instant;

use common::*;
use serde_json::Map;
use vellev_core::Object;
use vellev_storage::format::Op;

const DIMENSIONS: usize = 768;

fn object(n: u32, words: usize, vector: bool) -> Object {
    let text: Vec<String> = (0..words)
        .map(|at| format!("pas{}", (n as usize * 7 + at * 13) % 5_000))
        .collect();
    let mut properties = Map::new();
    properties.insert("body".into(), text.join(" ").into());
    Object {
        id: ObjectId(uuid::Uuid::from_u128(u128::from(n))),
        properties,
        vector: vector.then(|| (0..DIMENSIONS).map(|at| (n as usize + at) as f32).collect()),
    }
}

fn log(rows: u32) -> LogSegment {
    LogSegment {
        position: LogPosition(1),
        prev: Some("a head".into()),
        ops: (0..rows)
            .map(|n| Op::Upsert {
                collection: CollectionId(0),
                object: object(n, 20, true),
            })
            .collect(),
        answered: vec![],
    }
}

/// The median nanoseconds one framing of `value` takes, over seven timings
/// of `each` framings.
fn timed<T: serde::Serialize>(what: &str, kind: Kind, value: &T, each: u32) {
    let mut bytes = 0;
    let mut timings: Vec<u128> = (0..7)
        .map(|_| {
            let from = Instant::now();
            for _ in 0..each {
                let value = std::hint::black_box(value);
                let frame = format::encode_as(kind, format::FORMAT_VERSION, value).unwrap();
                bytes = std::hint::black_box(frame).len();
            }
            from.elapsed().as_nanos() / u128::from(each)
        })
        .collect();
    timings.sort_unstable();
    println!("TIME {what} {} {bytes}", timings[3]);
}

#[test]
#[ignore = "a measurement, on a scratch branch"]
fn measure_encoding() {
    let segment = SegmentFile {
        position: LogPosition(1),
        rows: (0..200_000)
            .map(|n| Row {
                collection: CollectionId(0),
                object: object(n, 120, false),
            })
            .collect(),
        tombstones: vec![],
    };
    timed("segment", Kind::Segment, &segment, 1);
    timed("one-row-log", Kind::Log, &log(1), 20_000);
    timed("large-log", Kind::Log, &log(20_000), 2);
}
