//! DW-1052 scratch, not for main: decoded rows, the live-row map and the
//! filter index. MiB, three tenants. Limits fixed before any run.
//! Rows (held beyond what the node counts for the row), at 278,750 and
//! 265,750: both >= 120 confirms; both < 50 refutes; else partial.
//! Filter, load's text, 5 and 11 segments: within 30% of 17 and 34 confirms;
//! under 8 and 16 refutes; else partial.
//! Filter, all-distinct text: a measurement, no verdict.
//! Together: rows + filter within 25% of 178 (new-1) and of 205 (old-1).

use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::mem::size_of;

use tikv_jemallocator::{Jemalloc, usable_size};
use vellev_core::{Collection, DataType, Object, ObjectId, Property, Value};
use vellev_index::filter::RowIndex;
use vellev_storage::format::{CollectionId, Row};

struct Counting;
thread_local!(static HELD: Cell<isize> = const { Cell::new(0) });

fn count(by: isize) {
    let _ = HELD.try_with(|held| held.set(held.get() + by));
}

fn held() -> isize {
    HELD.with(Cell::get)
}

// SAFETY: every call goes to jemalloc as it came.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let at = unsafe { Jemalloc.alloc(layout) };
        if !at.is_null() {
            count(unsafe { usable_size(at) } as isize);
        }
        at
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        count(-(unsafe { usable_size(at) } as isize));
        unsafe { Jemalloc.dealloc(at, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

const ROWS: usize = 93_500;

/// As the private `Location` of the node's state.
#[allow(dead_code)]
#[derive(Clone, Copy)]
enum Location {
    Memtable(usize),
    Segment(usize, usize),
}

fn mib(bytes: f64) -> f64 {
    bytes / f64::from(1 << 20)
}

fn object(id: uuid::Uuid, body: String) -> Object {
    Object {
        id: ObjectId(id),
        properties: [("body".to_string(), Value::Text(body))].into(),
        vector: None,
    }
}

/// What the rows and the live map hold per row, beyond what is counted.
fn excess_per_row(texts: &[String]) -> f64 {
    let rows: Vec<Row> = (0..ROWS)
        .map(|n| Row {
            collection: CollectionId(1),
            object: object(uuid::Uuid::new_v4(), texts[n % texts.len()].clone()),
        })
        .collect();
    let text: usize = (0..ROWS).map(|n| texts[n % texts.len()].len()).sum();
    let text = text as f64 / ROWS as f64;
    let encoded = rmp_serde::to_vec_named(&rows).expect("rows encode");
    drop(rows);

    let before = held();
    let rows: Vec<Row> = rmp_serde::from_read(encoded.as_slice()).expect("rows decode");
    let decoded = (held() - before) as f64;
    assert_eq!(rows.len(), ROWS);
    let spare = ((rows.capacity() - rows.len()) * size_of::<Row>()) as f64;

    let in_row_order: Vec<(CollectionId, ObjectId)> = rows
        .iter()
        .map(|row| (row.collection, row.object.id))
        .collect();
    let mut sorted = in_row_order.clone();
    sorted.sort_unstable();

    let before = held();
    let built: BTreeMap<_, _> = sorted
        .iter()
        .map(|key| (*key, Location::Segment(0, 0)))
        .collect();
    let at_once = (held() - before) as f64;

    let before = held();
    let mut inserted = BTreeMap::new();
    for key in &in_row_order {
        inserted.insert(*key, Location::Segment(0, 0));
    }
    let one_at_a_time = (held() - before) as f64;
    assert_eq!(built.len(), inserted.len());

    let per_row = |bytes: f64| bytes / ROWS as f64;
    let counted = 224.0 + 4.0 + 80.0 + text;
    let excess = per_row(decoded - spare) + per_row(at_once) - counted;
    println!(
        "rows per_row_bytes={:.1} spare_mib={:.1} live_sorted={:.1} live_inserted={:.1} \
         counted={counted:.1} excess={excess:.1}",
        per_row(decoded - spare),
        mib(spare),
        per_row(at_once),
        per_row(one_at_a_time),
    );
    println!(
        "for information: map leaf_bytes={}",
        11 * size_of::<(String, Value)>() + 16
    );
    excess
}

fn filter_mib(of: &Collection, segments: usize, mut body: impl FnMut(usize) -> String) -> f64 {
    let each = ROWS.div_ceil(segments);
    let mut kept = Vec::with_capacity(segments);
    let (mut measured, mut estimate) = (0isize, 0usize);
    for first in (0..ROWS).step_by(each) {
        let before = held();
        let mut index = RowIndex::default();
        for row in first..ROWS.min(first + each) {
            let object = object(uuid::Uuid::nil(), body(row));
            index.insert(of, (row - first) as u32, &object);
        }
        index.summarise();
        measured += held() - before;
        estimate += index.resident();
        kept.push(index);
    }
    let measured = 3.0 * mib(measured as f64);
    println!(
        "filter segments={segments} measured_mib={measured:.1} estimate_mib={:.1}",
        3.0 * mib(estimate as f64)
    );
    measured
}

#[test]
fn what_rows_and_the_filter_index_take() {
    assert_eq!(size_of::<Location>(), 24);
    let mut collection: Collection = serde_json::from_value(serde_json::json!({
        "name": "docs",
        "properties": [],
        "embedding": {"provider": "none", "model": "", "dimensions": 768, "properties": []},
    }))
    .expect("a collection");
    // Filterable as well, which is the default.
    collection.properties = vec![Property::new("body", DataType::Text).searchable()];

    let mut seed = 1u64;
    let mut text = move || {
        (0..110)
            .map(|_| {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                format!("w{}", (seed >> 33) % 20_000)
            })
            .collect::<Vec<_>>()
            .join(" ")
    };
    let repeated: Vec<String> = (0..1000).map(|_| text()).collect();

    let excess = excess_per_row(&repeated);
    let rows_new = mib(excess * 278_750.0);
    let rows_old = mib(excess * 265_750.0);
    println!("rows excess_new_mib={rows_new:.1} excess_old_mib={rows_old:.1}");

    let five = filter_mib(&collection, 5, |row| repeated[row % 1000].clone());
    let eleven = filter_mib(&collection, 11, |row| repeated[row % 1000].clone());
    filter_mib(&collection, 5, |_| text());
    filter_mib(&collection, 11, |_| text());

    let say = |name: &str, confirmed: bool, refuted: bool| {
        let verdict = match (confirmed, refuted) {
            (true, _) => "confirmed",
            (_, true) => "refuted",
            _ => "partial",
        };
        println!("verdict {name}: {verdict}");
    };
    let within = |got: f64, of: f64, by: f64| (got - of).abs() <= by * of;
    say(
        "rows",
        rows_new >= 120.0 && rows_old >= 120.0,
        rows_new < 50.0 && rows_old < 50.0,
    );
    say(
        "filter_load",
        within(five, 17.0, 0.3) && within(eleven, 34.0, 0.3),
        five < 8.0 && eleven < 16.0,
    );
    println!(
        "together new={:.1} of 178 within={} old={:.1} of 205 within={}",
        rows_new + five,
        within(rows_new + five, 178.0, 0.25),
        rows_old + eleven,
        within(rows_old + eleven, 205.0, 0.25)
    );
}
