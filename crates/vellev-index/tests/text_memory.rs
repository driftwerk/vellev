//! DW-1052 scratch, not for main: what the text index of the steady load takes.
//!
//! These rules were set by Desk at about 20:45 UTC on 2026-12-28, before any
//! figure of this test was seen. They do not change after.
//!
//! Judged: the bytes counted at the allocator (`measured`) for three
//! tenants, in MiB, unscaled. 5 segments a tenant against the 407 MiB
//! unnamed in the saved steady run new-1, and 11 against the 498 MiB
//! unnamed in old-1:
//!  - both within 15%: the text index is the main part;
//!  - both under 225: the explanation is wrong;
//!  - anything else: partial.
//!
//! `TextIndex::resident()` (`estimate`) is printed beside it, and so is each
//! measured figure scaled to the rows its run held (278,750 and 265,750 of
//! 280,500), for information only. So is one uneven layout, which does not
//! count towards the verdict.
//!
//! The segment counts came from Desk, which read the saved samples; this
//! session has not: `segments{index="plain"}` ends at 16 in new-1 and 34 in
//! old-1, for all tenants together, so about 5 and 11 each. The unnamed and
//! row figures came from Desk too.
//!
//! Counted bytes are jemalloc's size classes; fragmentation and pages not yet
//! given back are not in them.
//!
//! An index loaded from storage is not measured apart: vellev-index cannot
//! write a `TextIndex` or read one back. A node saves no text index, and
//! builds a loaded segment's from its rows with the same inserts made here
//! (`indexed_on` in vellev-storage's `state.rs`).
//!
//! Not covered: the separate index of rows not yet flushed, and replaced
//! segments still held while a merge runs.

use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;

use tikv_jemallocator::{usable_size, Jemalloc};
use vellev_core::{Collection, DataType, Object, ObjectId, Property, Value};
use vellev_index::text::TextIndex;

/// Counts what this thread holds, as `heap.rs` does.
struct Counting;

thread_local!(static HELD: Cell<isize> = const { Cell::new(0) });

fn count(by: isize) {
    let _ = HELD.try_with(|held| held.set(held.get() + by));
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

/// A tenant's rows in the steady load.
const ROWS: usize = 93_500;
const TENANTS: f64 = 3.0;

/// Builds one tenant's segments of `sizes` rows, prints what the three
/// tenants' come to, and returns the measured MiB.
fn three_tenants(layout: &str, sizes: &[usize], collection: &Collection, texts: &[String]) -> f64 {
    assert_eq!(sizes.iter().sum::<usize>(), ROWS, "{layout}");
    let mut kept = Vec::with_capacity(sizes.len());
    let (mut measured, mut estimate, mut postings) = (0isize, 0usize, 0usize);
    let mut first = 0;
    for &size in sizes {
        let before = HELD.with(Cell::get);
        let mut index = TextIndex::default();
        for row in first..first + size {
            let body = Value::Text(texts[row % texts.len()].clone());
            let object = Object {
                id: ObjectId(uuid::Uuid::nil()),
                properties: [("body".to_string(), body)].into(),
                vector: None,
            };
            index.insert(collection, (row - first) as u32, &object);
        }
        // The rows made above are gone again: what is left is the index.
        measured += HELD.with(Cell::get) - before;
        estimate += index.resident();
        postings += index.tallies().map(|tally| tally.holders).sum::<usize>();
        kept.push(index);
        first += size;
    }
    let mib = |bytes: f64| TENANTS * bytes / f64::from(1 << 20);
    let measured = mib(measured as f64);
    println!(
        "layout={layout} segments={} postings_one_tenant={postings} \
         three_tenants_measured_mib={measured:.1} three_tenants_estimate_mib={:.1}",
        kept.len(),
        mib(estimate as f64)
    );
    measured
}

/// `ROWS` in `segments` of one size, the last taking what is left.
fn even(segments: usize) -> Vec<usize> {
    let each = ROWS.div_ceil(segments);
    (0..ROWS)
        .step_by(each)
        .map(|first| each.min(ROWS - first))
        .collect()
}

#[test]
fn the_text_index_of_the_steady_load() {
    let mut collection: Collection = serde_json::from_value(serde_json::json!({
        "name": "docs",
        "properties": [],
        "embedding": {"provider": "none", "model": "", "dimensions": 768, "properties": []},
    }))
    .expect("a collection");
    collection.properties = vec![Property::new("body", DataType::Text).searchable()];

    // As the load: 1,000 texts of 110 words from 20,000, used over and over.
    let mut seed = 1u64;
    let mut word = move || {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        format!("w{}", (seed >> 33) % 20_000)
    };
    let texts: Vec<String> = (0..1000)
        .map(|_| (0..110).map(|_| word()).collect::<Vec<_>>().join(" "))
        .collect();

    let five = three_tenants("even", &even(5), &collection, &texts);
    let eleven = three_tenants("even", &even(11), &collection, &texts);
    // Reported only.
    let uneven = [
        40_000, 25_000, 15_000, 3_000, 2_700, 2_400, 2_100, 1_800, 1_500,
    ];
    three_tenants("uneven", &uneven, &collection, &texts);

    // For information only.
    println!(
        "scaled_to_rows_held: segments_5={:.1} segments_11={:.1}",
        five * 278_750.0 / 280_500.0,
        eleven * 265_750.0 / 280_500.0
    );

    let within = |mib: f64, of: f64| (mib - of).abs() <= 0.15 * of;
    let verdict = if within(five, 407.0) && within(eleven, 498.0) {
        "the text index is the main part"
    } else if five < 225.0 && eleven < 225.0 {
        "the explanation is wrong"
    } else {
        "partial"
    };
    println!("verdict: {verdict}");
}
