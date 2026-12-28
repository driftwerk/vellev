//! DW-1052 scratch, not for main: what the text index of the steady load takes.
//!
//! The choices below were written before any figure was seen. The limits do
//! not change after.
//!
//! What the limits are held to: the bytes counted at the allocator
//! (`measured`), not `TextIndex::resident()` (`estimate`), which is worked out
//! from capacities and is printed beside it. Counted bytes are jemalloc's
//! size classes; fragmentation and pages not yet given back are not in them.
//!
//! Which segment count: none is picked. The saved steady runs do not show how
//! many segments a tenant had: their summaries and node log lines record no
//! flush or segment count. So the three totals are read together:
//!  - under 350 MiB in all three: the text index is not the whole of the
//!    unnamed 450 to 500 MiB;
//!  - 450 MiB or more in all three: big enough to account for it, which does
//!    not prove what a node holds;
//!  - under 225 MiB in any: the floor of 235 MiB reckoned on paper is wrong;
//!  - otherwise: no answer at that limit.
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

    for segments in [1, 8, 32] {
        let each = ROWS.div_ceil(segments);
        let mut kept = Vec::with_capacity(segments);
        let (mut measured, mut estimate, mut postings) = (0isize, 0usize, 0usize);
        for first in (0..ROWS).step_by(each) {
            let before = HELD.with(Cell::get);
            let mut index = TextIndex::default();
            for row in first..ROWS.min(first + each) {
                let body = Value::Text(texts[row % texts.len()].clone());
                let object = Object {
                    id: ObjectId(uuid::Uuid::nil()),
                    properties: [("body".to_string(), body)].into(),
                    vector: None,
                };
                index.insert(&collection, (row - first) as u32, &object);
            }
            // The rows made above are gone again: what is left is the index.
            measured += HELD.with(Cell::get) - before;
            estimate += index.resident();
            postings += index.tallies().map(|tally| tally.holders).sum::<usize>();
            kept.push(index);
        }
        let mib = |bytes: f64| bytes / f64::from(1 << 20);
        let measured = mib(measured as f64);
        let estimate = mib(estimate as f64);
        println!(
            "segments={segments} built={} postings={postings} \
             one_tenant_measured_mib={measured:.1} one_tenant_estimate_mib={estimate:.1} \
             three_tenants_measured_mib={:.1} three_tenants_estimate_mib={:.1}",
            kept.len(),
            TENANTS * measured,
            TENANTS * estimate
        );
    }
}
