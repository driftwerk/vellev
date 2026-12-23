//! Resident accounting, rule R2: each structure's figure is held to what
//! the allocator gives out for it, at jemalloc's size classes.

use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};

use roaring::RoaringBitmap;
use tikv_jemallocator::{usable_size, Jemalloc};
use vellev_core::{Collection, DataType, Object, ObjectId, Property, Value};
use vellev_index::filter::RowIndex;
use vellev_index::heap::{bitmap_bytes, btree_bytes, hash_map_bytes, vec_bytes, Fill};
use vellev_index::text::TextIndex;

/// Counts what this thread holds, so that tests beside each other do not
/// count each other.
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

/// What `make` returns holds on the heap, and it.
fn held<T>(make: impl FnOnce() -> T) -> (usize, T) {
    let before = HELD.with(Cell::get);
    let made = make();
    ((HELD.with(Cell::get) - before) as usize, made)
}

/// `figure` is no more than 5% under `actual`, and no more than `over`
/// times it.
#[track_caller]
fn holds(figure: usize, actual: usize, over: f64, what: &str) {
    if figure == 0 && actual == 0 {
        return;
    }
    let ratio = figure as f64 / actual.max(1) as f64;
    assert!(
        (0.95..=over).contains(&ratio),
        "{what}: {figure} for {actual} held, {ratio:.2}"
    );
}

/// `0..n` in an order that looks random and is the same every run.
fn shuffled(n: u64) -> Vec<u64> {
    let mut all: Vec<u64> = (0..n).collect();
    all.sort_by_key(|at| at.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    all
}

#[test]
fn a_vec_is_counted_at_its_class() {
    for capacity in [1, 5, 9, 33, 129, 1_000, 5_000, 100_000] {
        let (actual, made) = held(|| Vec::<u8>::with_capacity(capacity));
        holds(vec_bytes::<u8>(made.capacity()), actual, 1.0, "bytes");
        let (actual, made) = held(|| Vec::<u64>::with_capacity(capacity));
        holds(vec_bytes::<u64>(made.capacity()), actual, 1.0, "words");
    }
}

#[test]
fn a_hash_map_is_counted_across_its_growth() {
    for len in [1, 3, 4, 7, 8, 14, 15, 29, 100, 1_000, 30_000] {
        let (actual, made) = held(|| {
            let mut map = HashMap::new();
            (0..len).for_each(|at: u64| _ = map.insert(at, [at; 4]));
            map
        });
        holds(
            hash_map_bytes::<u64, [u64; 4]>(made.capacity()),
            actual,
            1.05,
            "a map",
        );
    }
}

#[test]
fn a_tree_is_counted_however_it_was_built() {
    for len in [1, 11, 12, 16, 100, 1_000, 100_000] {
        let entry = |at: u64| (at, [at; 3]);
        let inserted = |keys: Vec<u64>| {
            held(|| {
                let mut map = BTreeMap::new();
                keys.iter().for_each(|&at| _ = map.insert(at, [at; 3]));
                map
            })
        };
        let sparse = btree_bytes::<u64, [u64; 3]>(len, Fill::Sparse);
        let (ascending, _map) = inserted((0..len as u64).collect());
        // A tree of a few nodes is out by a node, which is most of it.
        let over = match len {
            0..100 => 2.0,
            100..1_000 => 1.2,
            _ => 1.05,
        };
        holds(sparse, ascending, over, "ascending");
        let (random, _map) = inserted(shuffled(len as u64));
        holds(sparse, random, 2.0, "random");
        let (bulk, _map) = held(|| (0..len as u64).map(entry).collect::<BTreeMap<_, _>>());
        let over = if len < 100 { 2.0 } else { 1.05 };
        holds(
            btree_bytes::<u64, [u64; 3]>(len, Fill::Dense),
            bulk,
            over,
            "bulk",
        );
    }
}

#[test]
fn a_bitmap_of_runs_is_counted() {
    let (actual, made) = held(|| {
        let mut bitmap = RoaringBitmap::new();
        (0..200).for_each(|at| _ = bitmap.insert_range(at * 65_536..at * 65_536 + 3_000));
        bitmap.optimize();
        bitmap
    });
    assert_eq!(made.statistics().n_run_containers, 200);
    holds(bitmap_bytes(&made), actual, 1.1, "runs");
}

#[test]
fn a_bitmap_is_counted_in_each_kind_of_container() {
    let rows: [(&str, Vec<u32>); 6] = [
        ("one", vec![7]),
        ("a few", (0..40).collect()),
        ("an array", (0..3_000).map(|at| at * 7).collect()),
        ("bitsets", (0..100_000).collect()),
        ("spread", (0..500).map(|at| at * 70_000).collect()),
        ("none", Vec::new()),
    ];
    for (what, rows) in rows {
        let (actual, made) = held(|| {
            let mut bitmap = RoaringBitmap::new();
            rows.iter().for_each(|&row| _ = bitmap.insert(row));
            bitmap
        });
        holds(bitmap_bytes(&made), actual, 1.1, what);
    }
}

fn collection(properties: &[(&str, DataType)], searched: bool) -> Collection {
    let mut collection: Collection = serde_json::from_value(serde_json::json!({
        "name": "docs",
        "properties": [],
        "embedding": {"provider": "none", "model": "", "dimensions": 8, "properties": []},
    }))
    .expect("a collection");
    collection.properties = properties
        .iter()
        .map(|(name, data_type)| match searched {
            true => Property {
                filterable: false,
                ..Property::new(name, *data_type).searchable()
            },
            false => Property::new(name, *data_type),
        })
        .collect();
    collection
}

fn object(properties: Vec<(&str, Value)>) -> Object {
    Object {
        id: ObjectId(uuid::Uuid::nil()),
        properties: properties
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect(),
        vector: None,
    }
}

#[test]
fn a_text_index_holds_what_it_says() {
    let collection = collection(&[("body", DataType::Text)], true);
    type Word = fn(u64, u64) -> String;
    let shapes: [(&str, Word); 4] = [
        ("long", |row, at| {
            format!("{:x>100}", format!("l{row}y{at}"))
        }),
        ("unique", |row, at| format!("u{row}x{at}")),
        ("few", |_, at| format!("f{}", at % 20)),
        ("spread", |row, at| {
            format!("w{}", (row * 31 + at * at * 17) % 5_000)
        }),
    ];
    for (what, word) in shapes {
        let objects: Vec<Object> = (0..3_000)
            .map(|row| {
                let text: Vec<String> = (0..50).map(|at| word(row, at)).collect();
                object(vec![("body", Value::Text(text.join(" ")))])
            })
            .collect();
        let (actual, index) = held(|| {
            let mut index = TextIndex::default();
            for (row, object) in objects.iter().enumerate() {
                index.insert(&collection, row as u32, object);
            }
            index
        });
        holds(index.resident(), actual, 1.05, what);
    }
}

#[test]
fn a_filter_index_holds_what_it_says() {
    let collection = collection(
        &[
            ("id", DataType::Text),
            ("kind", DataType::Text),
            ("count", DataType::Int),
            ("tags", DataType::TextArray),
        ],
        false,
    );
    let objects: Vec<Object> = shuffled(5_000)
        .into_iter()
        .enumerate()
        .map(|(row, id)| {
            let row = row as i64;
            object(vec![
                ("id", Value::Text(format!("{id:036}"))),
                ("kind", Value::Text(format!("kind{}", row % 8))),
                ("count", Value::Int(row)),
                (
                    "tags",
                    Value::TextArray(
                        (0..3)
                            .map(|at| format!("tag{}", (row * 7 + at) % 300))
                            .collect(),
                    ),
                ),
            ])
        })
        .collect();
    let (actual, mut index) = held(|| {
        let mut index = RowIndex::default();
        for (row, object) in objects.iter().enumerate() {
            index.insert(&collection, row as u32, object);
        }
        index
    });
    // Its trees are counted at their sparsest, and these keys came in no
    // order but the counts'.
    holds(index.resident(), actual, 1.3, "as inserted");
    // By what summarising added alone: the summaries are too small a part
    // of the whole to be seen in it.
    let before = index.resident();
    let (summaries, ()) = held(|| index.summarise());
    assert!(summaries > 0, "nothing to range over was summarised");
    holds(index.resident() - before, summaries, 1.3, "summaries");
}
