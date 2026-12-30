//! DW-1052 scratch, not for main: test 1. Which way of holding a segment's
//! text compactly qualifies, converting today's index or building directly,
//! and how large a resting node each could bear. All figures are MiB.
//!
//! WHAT CHANGED SINCE RUN 52701793255 (head c0e50d7e): the compact forms are
//! held in parts, as points 5 and 7 of design draft 3 have them. A part ends
//! before the word that would take it past 1,048,576 postings or 8 MiB of
//! reserved arrays. Convert reserves a part's arrays only when its turn comes,
//! each word's old postings freed as copied. Direct cuts the same parts, so
//! that rule 5 can still ask both ways for the same finished form; it
//! reserves them all at once, as it did its one. The one-segment rule below is
//! now judged, and the parts are counted and printed. Rules 1 to 5, the
//! limits, the rounds and the layouts are as they were.
//!
//! Kingsley allowed this run on 30 December. It runs ONCE, and is not repeated
//! for a better result.
//!
//! Run 52701793255 was itself made with a check removed, after the run before
//! it failed it (today's median reload peak near that of run 52407949105), on
//! Kingsley's decision; it stays removed.
//!
//! The run counts only if the job runs to its end within its time, every round
//! completes, all built-in checks hold, and today's arm rests (median) within
//! 1 of 304.0 at 5 segments and 332.3 at 11. Anything else does not count: no
//! verdict, and no further run without a new decision. Today's peak is
//! printed, with no range. The checks in the merges at the end are among them,
//! though no figure there is judged. They run after the verdicts are printed,
//! so a verdict stands only if the whole test then passes.
//!
//! Each layout is reloaded in 18 rounds: all six orders of the three forms,
//! three times each.
//!
//! For each way and layout:
//! - T, text saved at rest, and R, rows saved at rest, weighed here;
//! - for each reload, its adjusted peak: the highest of (peak at a stage less
//!   the rows saving of the rows decoded by then);
//! - for each round, G = today's peak less that way's adjusted peak;
//! - the largest S it bears = 1591 + 1.7 T + 2 R less the larger of (a) the
//!   median adjusted peak and (b) the reference peak less the median G, the
//!   reference being 418.4 at 5 segments and 388.2 at 11, from run
//!   52407949105 (1.4 T is printed beside it).
//!
//! A way qualifies only if all hold, and fails otherwise:
//! 1. it bears 1446 at 5 segments and 1418 at 11, clear of its band;
//! 2. the band is half the range of its 18 peaks; a result inside it fails;
//! 3. its time per segment, all its work, is at most 10% over today's;
//! 4. at both layouts the median of its load ratios, each reload against
//!    today's of the same round, is at most 1.05;
//! 5. both ways give the same lookups and finished size, and every word the
//!    same rows, frequencies and lengths as today's form, in the weighed
//!    text and in a small case of two properties.
//!
//! One real merge of a whole customer for each way is measured against its
//! estimate. Reported only: it picks no way.
//!
//! One segment of a whole customer, today's merge reloaded six times each way,
//! in all six orders. Convert is not taken if the highest held from the start
//! of its conversion to the reload's end, in any of its reloads, is over the
//! lowest peak of today's, whatever it says above. There is no allowance.
//! Before the conversion both ways run the same code, so whole-reload peaks
//! are printed and not judged: there they differ only by noise. Judged only
//! if the run counts.
//!
//! Only Convert's figures replace any of run 52701793255's. If Direct fails a
//! rule here, that is reported, and Direct is not chosen without a new review.

mod common;

use std::alloc::{GlobalAlloc, Layout};
use std::fmt;
use std::sync::atomic::AtomicUsize;
use std::time::Instant;

use common::*;
use object_store::local::LocalFileSystem;
use rayon::prelude::*;
use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use tikv_jemallocator::{usable_size, Jemalloc};
use vellev_core::Object;
use vellev_index::text::probe::{self, Way};
use vellev_index::text::TextIndex;
use vellev_storage::account::Account;
use vellev_storage::{MergeBuilds, Merging, TOKENIZED_AT_ONCE};

/// Stages of a reload, by how many segments are decoded.
const STAGES: usize = 16;

struct Counting;
static NOW: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static HIGH: [AtomicUsize; STAGES] = [const { AtomicUsize::new(0) }; STAGES];
static ROWS: [AtomicUsize; STAGES] = [const { AtomicUsize::new(0) }; STAGES];
/// The highest since a marked conversion began.
static AFTER: AtomicUsize = AtomicUsize::new(0);

fn added(size: usize) {
    let now = NOW.fetch_add(size, Ordering::SeqCst) + size;
    PEAK.fetch_max(now, Ordering::SeqCst);
    let (segments, rows) = probe::decoded();
    let stage = segments.min(STAGES - 1);
    HIGH[stage].fetch_max(now, Ordering::SeqCst);
    ROWS[stage].fetch_max(rows, Ordering::SeqCst);
    if probe::converting() {
        AFTER.fetch_max(now, Ordering::SeqCst);
    }
}

// SAFETY: every call goes to jemalloc as it came.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let at = unsafe { Jemalloc.alloc(layout) };
        if !at.is_null() {
            added(unsafe { usable_size(at) });
        }
        at
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let at = unsafe { Jemalloc.alloc_zeroed(layout) };
        if !at.is_null() {
            added(unsafe { usable_size(at) });
        }
        at
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        NOW.fetch_sub(unsafe { usable_size(at) }, Ordering::SeqCst);
        unsafe { Jemalloc.dealloc(at, layout) }
    }

    unsafe fn realloc(&self, at: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let old = unsafe { usable_size(at) };
        let moved = unsafe { Jemalloc.realloc(at, layout, new_size) };
        if !moved.is_null() {
            added(unsafe { usable_size(moved) });
            NOW.fetch_sub(old, Ordering::SeqCst);
        }
        moved
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

const DIMENSIONS: usize = 768;
const CUSTOMER: usize = 93_500;
const ROUNDS: usize = 6;
const RELOAD_ROUNDS: usize = 18;
/// All six orders of the three forms, taken in turn: each three times.
const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];
const WAYS: [Way; 3] = [Way::Today, Way::Convert, Way::Direct];
/// As `ROWS_IN_BLOCK`, which the estimate counts tokens by.
const EVERY: usize = 1_024;

fn now() -> usize {
    NOW.load(Ordering::SeqCst)
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / f64::from(1 << 20)
}

fn median(mut of: Vec<f64>) -> f64 {
    of.sort_by(f64::total_cmp);
    (of[(of.len() - 1) / 2] + of[of.len() / 2]) / 2.0
}

fn next(seed: &mut u64) -> u64 {
    *seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    *seed >> 33
}

fn texts(seed: &mut u64) -> Vec<String> {
    (0..1000)
        .map(|_| {
            (0..110)
                .map(|_| format!("w{}", next(seed) % 20_000))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

fn docs() -> Collection {
    Collection {
        name: name("docs"),
        properties: vec![Property::new("body", DataType::Text).searchable()],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "m".into(),
            dimensions: DIMENSIONS as u32,
            query_prefix: None,
            document_prefix: None,
            properties: vec![],
        },
        distance: Distance::Cosine,
        bm25: Bm25::default(),
        access_rule: None,
        backup: true,
    }
}

fn objects(texts: &[String], first: usize, rows: usize) -> Vec<Object> {
    (first..first + rows)
        .map(|row| Object {
            id: ObjectId(uuid::Uuid::new_v4()),
            properties: [("body".to_string(), Value::Text(texts[row % 1000].clone()))].into(),
            vector: None,
        })
        .collect()
}

/// One segment's text built each way as a load builds it: split a chunk at a
/// time on several threads, taken in row order, then the estimate's walk. The
/// index is today's, or the rows and lengths left beside the compact form.
fn built(of: &Collection, objects: &[Object], way: Way) -> TextIndex {
    let mut text = TextIndex::default();
    let mut direct = probe::Builder::default();
    let mut tokens = vec![0; objects.len().div_ceil(EVERY)];
    for (chunk, rows) in objects.chunks(TOKENIZED_AT_ONCE).enumerate() {
        let tokenized: Vec<_> = rows
            .par_iter()
            .map(|object| TextIndex::tokenize(of, object))
            .collect();
        for (row, tokenized) in (chunk * TOKENIZED_AT_ONCE..).zip(tokenized) {
            if way == Way::Direct {
                direct.push(row as u32, tokenized);
            } else {
                text.insert_tokenized(row as u32, tokenized);
            }
        }
    }
    match way {
        Way::Direct => text = direct.finish(EVERY, &mut tokens),
        Way::Convert => probe::convert(&mut text, EVERY, &mut tokens),
        Way::Today | Way::Off => {}
    }
    // As a load walks whatever index it is left with.
    std::hint::black_box(text.shapes(EVERY, &mut tokens));
    text
}

/// What one segment's text takes in today's form, then converted and built
/// directly; and whether both compact forms give what today's does and what
/// each other does, `words` looked up in each of `properties`.
fn compared(
    of: &Collection,
    rows: &[Object],
    properties: &[&str],
    words: &[String],
) -> (usize, [usize; 2], bool) {
    probe::drop_held();
    let before = now();
    let today = built(of, rows, Way::Today);
    let today_held = now() - before;
    let mut held = [0; 2];
    let mut matched = true;
    let mut made = Vec::new();
    for (arm, way) in [Way::Convert, Way::Direct].into_iter().enumerate() {
        probe::drop_held();
        let before = now();
        let kept = built(of, rows, way);
        held[arm] = now() - before;
        let mut compact = probe::take_held();
        assert_eq!(compact.len(), 1, "one compact index a build");
        let compact = compact.remove(0);
        matched &= compact.same_as(&kept, &today);
        println!(
            "parts way={way:?} rows={} parts_by_property={:?}",
            rows.len(),
            compact.parts()
        );
        // Looked up as a reader would.
        for property in properties {
            for token in words {
                let expected: Vec<_> = today
                    .field(property)
                    .map(|field| field.holding(token).collect())
                    .unwrap_or_default();
                matched &= compact.holding(&kept, property, token) == expected;
            }
        }
        made.push((kept, compact));
    }
    matched &= made[0] == made[1] && made[0].1.bytes() == made[1].1.bytes();
    (today_held, held, matched)
}

/// Each way's T for a customer in segments of `sizes`, and whether both ways
/// match today's form and each other.
fn weighed_text(texts: &[String], sizes: &[usize]) -> ([f64; 2], bool) {
    let of = docs();
    let words: Vec<String> = (0..20_000).map(|word| format!("w{word}")).collect();
    let (mut today_held, mut held) = (0, [0, 0]);
    let mut matched = true;
    let mut first = 0;
    for &size in sizes {
        let rows = objects(texts, first, size);
        first += size;
        let (today, compact, same) = compared(&of, &rows, &["body"], &words);
        today_held += today;
        held = [held[0] + compact[0], held[1] + compact[1]];
        matched &= same;
    }
    println!(
        "weigh text sizes={sizes:?} today_mib={:.1} convert_mib={:.1} direct_mib={:.1} same={matched}",
        mib(today_held),
        mib(held[0]),
        mib(held[1]),
    );
    (held.map(|held| mib(today_held) - mib(held)), matched)
}

/// Checked, not weighed, for what the weighed text cannot show: two
/// searchable properties, one a text array; rows with no text, so that a
/// row's number is not its place; lengths that differ from block to block;
/// and words held 254, 255 and 300 times by a row.
fn small_case() -> bool {
    let mut of = docs();
    of.properties
        .push(Property::new("tags", DataType::TextArray).searchable());
    let repeated = |times: usize| "common ".repeat(times);
    let rows: Vec<Object> = (0..2_000usize)
        .map(|row| {
            let mut properties = BTreeMap::new();
            if row % 5 != 0 {
                let body = match row {
                    7 => repeated(300),
                    11 => String::new(),
                    1_203 => repeated(255),
                    1_204 => repeated(254),
                    _ => std::iter::once("common".to_string())
                        .chain((0..row / 100 + row % 7).map(|n| format!("w{}", (row * 7 + n) % 50)))
                        .collect::<Vec<_>>()
                        .join(" "),
                };
                properties.insert("body".to_string(), Value::Text(body));
            }
            if row % 3 != 0 {
                let tags = match row {
                    8 => vec![repeated(150), repeated(150)],
                    _ => (0..row % 3 + row / 500)
                        .map(|n| format!("common w{}", (row + n) % 50))
                        .collect(),
                };
                properties.insert("tags".to_string(), Value::TextArray(tags));
            }
            Object {
                id: ObjectId(uuid::Uuid::new_v4()),
                properties,
                vector: None,
            }
        })
        .collect();
    let words: Vec<String> = (0..50)
        .map(|word| format!("w{word}"))
        .chain(["common".to_string(), "absent".to_string()])
        .collect();
    let (.., same) = compared(&of, &rows, &["body", "tags"], &words);
    probe::drop_held();
    println!("check small case: same={same}");
    same
}

/// Properties as a boxed slice in name order, the last of a name winning.
struct Sorted(Box<[(String, Value)]>);

impl<'de> Deserialize<'de> for Sorted {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        struct Entries;
        impl<'de> Visitor<'de> for Entries {
            type Value = Sorted;

            fn expecting(&self, to: &mut fmt::Formatter<'_>) -> fmt::Result {
                to.write_str("a map of properties")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Sorted, A::Error> {
                let mut all = Vec::with_capacity(map.size_hint().unwrap_or(0));
                while let Some(entry) = map.next_entry::<String, Value>()? {
                    all.push(entry);
                }
                all.sort_by(|a, b| a.0.cmp(&b.0));
                all.dedup_by(|later, kept| {
                    let same = later.0 == kept.0;
                    if same {
                        std::mem::swap(later, kept);
                    }
                    same
                });
                Ok(Sorted(all.into_boxed_slice()))
            }
        }
        from.deserialize_map(Entries)
    }
}

#[derive(serde::Deserialize)]
#[allow(dead_code)]
struct CompactObject {
    id: ObjectId,
    properties: Sorted,
    vector: Option<Vec<f32>>,
}

#[derive(serde::Deserialize)]
#[allow(dead_code)]
struct CompactRow {
    collection: CollectionId,
    object: CompactObject,
}

/// Bytes a row held, and at the decode's peak, above the start.
fn decoded<T: serde::de::DeserializeOwned>(encoded: &[u8], count: usize) -> (f64, f64, Vec<T>) {
    let before = now();
    PEAK.store(before, Ordering::SeqCst);
    let rows: Vec<T> = rmp_serde::from_read(encoded).expect("rows decode");
    let peak = PEAK.load(Ordering::SeqCst) - before;
    let held = now() - before;
    assert_eq!(rows.len(), count);
    (held as f64 / count as f64, peak as f64 / count as f64, rows)
}

/// R for a customer, from rows of one property; those of 7 and 11 printed.
fn weighed_rows(texts: &[String]) -> f64 {
    let mut saving = 0.0;
    for (properties, count) in [(1, CUSTOMER), (7, 20_000), (11, 20_000)] {
        let mut rows: Vec<Row> = objects(texts, 0, count)
            .into_iter()
            .map(|object| Row {
                collection: CollectionId(1),
                object,
            })
            .collect();
        for row in &mut rows {
            for n in 1..properties {
                row.object.properties.insert(format!("p{n:02}"), Value::Int(n));
            }
        }
        let encoded = rmp_serde::to_vec_named(&rows).expect("rows encode");
        drop(rows);
        let (today, today_peak, of_today) = decoded::<Row>(&encoded, count);
        let (compact, compact_peak, of_compact) = decoded::<CompactRow>(&encoded, count);
        for (a, b) in of_today.iter().zip(&of_compact) {
            assert!(a
                .object
                .properties
                .iter()
                .eq(b.object.properties.0.iter().map(|(name, value)| (name, value))));
        }
        let customer = (today - compact) * CUSTOMER as f64 / f64::from(1 << 20);
        println!(
            "weigh rows properties={properties} today_bytes={today:.1} compact_bytes={compact:.1} \
             decode_peak_today={today_peak:.1} decode_peak_compact={compact_peak:.1} \
             customer_saving_mib={customer:.1}"
        );
        if properties == 1 {
            saving = customer;
        }
    }
    saving
}

/// Each way's time on one segment of `rows` rows, against today's: the
/// medians of six, rotating which goes first.
fn timed(texts: &[String], rows: usize) -> [f64; 3] {
    let of = docs();
    let objects = objects(texts, 0, rows);
    let mut seconds: [Vec<f64>; 3] = Default::default();
    for round in 0..ROUNDS {
        for turn in 0..3 {
            let arm = (round + turn) % 3;
            probe::drop_held();
            let started = Instant::now();
            let text = built(&of, &objects, WAYS[arm]);
            seconds[arm].push(started.elapsed().as_secs_f64());
            drop(text);
        }
    }
    probe::drop_held();
    let medians = seconds.map(median);
    println!(
        "time segment rows={rows} today_s={:.3} convert_s={:.3} direct_s={:.3}",
        medians[0], medians[1], medians[2]
    );
    medians
}

struct Store {
    cluster: Cluster,
    _dir: tempfile::TempDir,
    _cache: tempfile::TempDir,
}

/// Wait until the count stands still, as `flush_memory` does before it
/// measures a merge: what was let go before is freed off the async threads.
async fn count_settled() {
    let (mut last, mut still) = (now(), 0);
    for _ in 0..3_000 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let count = now();
        still = match count.abs_diff(last) < 16 * 1024 {
            true => still + 1,
            false => 0,
        };
        last = count;
        if still >= 5 {
            return;
        }
    }
    panic!("the count did not settle");
}

/// What a merge held at its highest above its start, and was estimated to.
struct Merged {
    highest: f64,
    planned: f64,
    reckoned: f64,
}

/// One tenant flushed into segments of `sizes` rows; with `merge`, those
/// then merged into one that way, and the merge measured.
async fn written(sizes: &[usize], merge: Option<Way>) -> (Store, Option<Merged>) {
    let dir = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let local = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let disk = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir.path()));
    let mut cluster = Cluster::new().await;
    cluster.blobs = Arc::new(CachedBlobs::new(disk, cache.path()));
    let builds = MergeBuilds::new(1);
    let mut writer = cluster.writer().await;
    if merge.is_some() {
        writer = writer
            .merging_with(Merging {
                fanout: sizes.len(),
                clustered_above: usize::MAX,
                ..Merging::default()
            })
            .merging_among(builds.clone());
    }
    let create = Mutation::CreateCollection(Box::new(docs()));
    writer.commit(vec![create]).await.unwrap();

    let mut seed = 1u64;
    let texts = texts(&mut seed);
    let mut row = 0;
    for &size in sizes {
        let mut left = size;
        while left > 0 {
            let batch = left.min(500);
            let commit = (0..batch)
                .map(|_| {
                    let body = &texts[row % texts.len()];
                    row += 1;
                    Mutation::Upsert {
                        collection: name("docs"),
                        id: ObjectId(uuid::Uuid::new_v4()),
                        properties: json!({ "body": body }).as_object().unwrap().clone(),
                        vector: Some(
                            (0..DIMENSIONS)
                                .map(|_| (next(&mut seed) % 1000) as f32 / 1000.0)
                                .collect(),
                        ),
                        only_if_version: None,
                    }
                })
                .collect();
            writer.commit(commit).await.unwrap();
            left -= batch;
        }
        writer.flush().await.unwrap();
    }
    let mut merged = None;
    if let Some(way) = merge {
        count_settled().await;
        probe::drop_held();
        probe::reset_decoded();
        let before = now();
        PEAK.store(before, Ordering::SeqCst);
        probe::set(way);
        let done = writer.merge().await;
        probe::set(Way::Off);
        let highest = PEAK.load(Ordering::SeqCst).saturating_sub(before);
        done.unwrap().expect("the halves merge");
        let compact = probe::held();
        probe::drop_held();
        assert_eq!(
            compact,
            usize::from(way != Way::Today),
            "the switch did not take in the merge"
        );
        merged = Some(Merged {
            highest: mib(highest),
            planned: mib(builds.last_planned()),
            reckoned: mib(builds.last_reckoned()),
        });
    }
    let store = Store {
        cluster,
        _dir: dir,
        _cache: cache,
    };
    (store, merged)
}

struct Reload {
    peak: f64,
    rest: f64,
    seconds: f64,
    /// At each stage reached: the rows decoded by then and the highest held.
    stages: Vec<(usize, f64)>,
    /// The highest from the conversion's start on; 0 where none is marked.
    after: f64,
}

async fn reload(store: &Store, way: Way, segments: usize, held_at_once: usize) -> Reload {
    let cluster = &store.cluster;
    let committed = cluster.committed().await;
    let account = Account::new();
    probe::drop_held();
    probe::reset_decoded();
    probe::set(way);
    let before = now();
    PEAK.store(before, Ordering::SeqCst);
    for stage in 0..STAGES {
        HIGH[stage].store(0, Ordering::SeqCst);
        ROWS[stage].store(0, Ordering::SeqCst);
    }
    AFTER.store(0, Ordering::SeqCst);
    probe::mark_conversion(segments == 1);
    let started = Instant::now();
    let open = Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
    let follower = account.of(open).await.unwrap();
    let seconds = started.elapsed().as_secs_f64();
    let peak = PEAK.load(Ordering::SeqCst).saturating_sub(before);
    let after = AFTER.load(Ordering::SeqCst);
    probe::mark_conversion(false);
    let rest = now().saturating_sub(before);
    let stages: Vec<(usize, f64)> = (0..STAGES)
        .filter(|stage| HIGH[*stage].load(Ordering::SeqCst) > 0)
        .map(|stage| {
            let high = HIGH[stage].load(Ordering::SeqCst);
            (ROWS[stage].load(Ordering::SeqCst), mib(high.saturating_sub(before)))
        })
        .collect();
    let tokens = follower.partition().replayed().tokenized_at_once;
    let compact = probe::held();
    let parts = probe::held_parts();
    drop(follower);
    probe::drop_held();
    let left = now().saturating_sub(before);
    probe::set(Way::Off);
    drop(account);
    let by_rows: Vec<String> = stages
        .iter()
        .map(|(rows, high)| format!("{rows}:{high:.1}"))
        .collect();
    println!(
        "reload way={way:?} peak_mib={:.1} rest_mib={:.1} seconds={seconds:.2} \
         tokens_held={tokens} parts={parts} left_mib={:.1} highest_by_rows_decoded={}",
        mib(peak),
        mib(rest),
        mib(left),
        by_rows.join(",")
    );
    assert_eq!(tokens, held_at_once, "the chunk size did not take");
    assert!(peak > 0 && rest > 0, "nothing was counted: {peak}, {rest}");
    let expected = match way {
        Way::Convert | Way::Direct => segments,
        Way::Today | Way::Off => 0,
    };
    assert_eq!(compact, expected, "the switch did not take");
    let marked = segments == 1 && way == Way::Convert;
    assert_eq!(after > 0, marked, "the conversion was not marked as it should be");
    Reload {
        after: mib(after.saturating_sub(before)),
        peak: mib(peak),
        rest: mib(rest),
        seconds,
        stages,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_one() {
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    assert_eq!(cores, 3, "run under taskset -c 0-2");
    let mut seed = 1u64;
    let texts = texts(&mut seed);

    // What a first build sets up for the process is not weighed.
    drop(built(&docs(), &objects(&texts, 0, 1_000), Way::Today));

    // The finished forms, weighed.
    // Segments, their rows, the rows' tokens held at once, the S to bear,
    // what today's arm must rest at with how near, and the reference peak.
    type Near = (f64, f64);
    let layouts: [(usize, Vec<usize>, usize, f64, Near, f64); 2] = [
        (5, vec![18_700; 5], 16_384, 1446.0, (304.0, 1.0), 418.4),
        (11, vec![8_500; 11], 8_500, 1418.0, (332.3, 1.0), 388.2),
    ];
    let small_same = small_case();
    let rows_saved = weighed_rows(&texts);
    let text_saved: Vec<([f64; 2], bool)> = layouts
        .iter()
        .map(|layout| weighed_text(&texts, &layout.1))
        .collect();

    // Time per segment.
    let times = [timed(&texts, 18_700), timed(&texts, 8_500)];
    let time_holds = [1, 2].map(|arm| times.iter().all(|of| of[arm] <= 1.10 * of[0]));

    // The reloads.
    let mut counts = true;
    let mut bears = [[false; 2]; 2];
    let mut loads = [[false; 2]; 2];
    for (at, (segments, sizes, held, needed, rests, reference)) in layouts.iter().enumerate() {
        println!("layout {segments}: {sizes:?}");
        let (store, _) = written(sizes, None).await;
        // What a first open sets up for the process is not counted.
        reload(&store, Way::Today, *segments, *held).await;
        let mut measured: [Vec<Reload>; 3] = Default::default();
        for round in 0..RELOAD_ROUNDS {
            for arm in ORDERS[round % ORDERS.len()] {
                measured[arm].push(reload(&store, WAYS[arm], *segments, *held).await);
            }
        }
        let peaks = |arm: usize| measured[arm].iter().map(|r| r.peak).collect::<Vec<_>>();
        let today = median(peaks(0));
        let rest = median(measured[0].iter().map(|r| r.rest).collect());
        let rest_holds = (rest - rests.0).abs() <= rests.1;
        counts &= rest_holds;
        println!(
            "median {segments} today rest={rest:.1} within_{}_of_{}={rest_holds} peak={today:.1}",
            rests.1, rests.0
        );
        let each_row = rows_saved / CUSTOMER as f64;
        for arm in [1, 2] {
            let way = WAYS[arm];
            let t = text_saved[at].0[arm - 1];
            let at_stages: Vec<f64> = measured[arm]
                .iter()
                .map(|r| {
                    r.stages
                        .iter()
                        .map(|(rows, high)| high - each_row * *rows as f64)
                        .fold(f64::MIN, f64::max)
                })
                .collect();
            println!("adjusted {segments} {way:?} peaks={at_stages:.1?}");
            // Each round's G: today's peak less this way's adjusted peak.
            let g: Vec<f64> = measured[0]
                .iter()
                .zip(&at_stages)
                .map(|(today, adjusted)| today.peak - adjusted)
                .collect();
            println!("g {segments} {way:?} by_round={g:.1?}");
            let adjusted = median(at_stages);
            let median_g = median(g);
            let from_reference = reference - median_g;
            let used = adjusted.max(from_reference);
            let largest = 1591.0 + 1.7 * t + 2.0 * rows_saved - used;
            let largest_30 = 1591.0 + 1.4 * t + 2.0 * rows_saved - used;
            let low = peaks(arm).into_iter().fold(f64::MAX, f64::min);
            let high = peaks(arm).into_iter().fold(f64::MIN, f64::max);
            let band = (high - low) / 2.0;
            let margin = largest - needed;
            bears[arm - 1][at] = margin > band;
            // Each round's reload against today's of the same round.
            let ratios: Vec<f64> = measured[arm]
                .iter()
                .zip(&measured[0])
                .map(|(of, today)| of.seconds / today.seconds)
                .collect();
            println!("load {segments} {way:?} ratios_by_round={ratios:.3?}");
            let ratio = median(ratios);
            loads[arm - 1][at] = ratio <= 1.05;
            println!(
                "sum {segments} {way:?} T={t:.1} R={rows_saved:.1} \
                 median_adjusted={adjusted:.1} median_G={median_g:.1} \
                 reference_less_G={from_reference:.1} today_peak={today:.1} \
                 largest_S={largest:.1} largest_S_30={largest_30:.1} needs={needed} \
                 margin={margin:.1} band={band:.1} peaks={:?} load_ratio={ratio:.3} rest={:.1}",
                peaks(arm),
                median(measured[arm].iter().map(|r| r.rest).collect()),
            );
        }
    }

    // The verdicts.
    let same = small_same && text_saved.iter().all(|(_, same)| *same);
    println!("verdict run_counts: {counts}");
    for (arm, way) in [Way::Convert, Way::Direct].into_iter().enumerate() {
        let all = bears[arm].iter().chain(&loads[arm]).all(|holds| *holds);
        let verdict = if !counts {
            "not judged: the run does not count"
        } else if time_holds[arm] && same && all {
            "qualifies"
        } else {
            "does not qualify"
        };
        let word = |holds: bool| if holds { "holds" } else { "fails" };
        println!(
            "verdict {way:?}: {verdict} (bears {} {}, load {} {}, time_per_segment {}, same {same})",
            word(bears[arm][0]),
            word(bears[arm][1]),
            word(loads[arm][0]),
            word(loads[arm][1]),
            time_holds[arm],
        );
    }
    if !counts {
        println!("THE RUN DOES NOT COUNT: today's arm is outside its resting range");
    }

    // A merge of a whole customer into one segment, each way, against its
    // estimate.
    let mut merged_today = None;
    for way in WAYS {
        let (store, merged) = written(&[46_750, 46_750], Some(way)).await;
        let of = merged.expect("the merge was measured");
        println!(
            "merge {way:?} highest_mib={:.1} merge_planned_mib={:.1} merge_reckoned_mib={:.1} \
             over_the_estimate={}",
            of.highest,
            of.planned,
            of.reckoned,
            of.highest > of.reckoned
        );
        if way == Way::Today {
            merged_today = Some(store);
        }
    }

    // And that one segment reloaded.
    let store = merged_today.expect("today's merge");
    reload(&store, Way::Today, 1, TOKENIZED_AT_ONCE).await;
    let (mut today_low, mut convert_high) = (f64::MAX, f64::MIN);
    for order in ORDERS {
        for arm in order {
            let way = WAYS[arm];
            let of = reload(&store, way, 1, TOKENIZED_AT_ONCE).await;
            println!(
                "one segment {way:?} reload_peak_mib={:.3} from_conversion_mib={:.3}",
                of.peak, of.after
            );
            match way {
                Way::Today => today_low = today_low.min(of.peak),
                Way::Convert => convert_high = convert_high.max(of.after),
                Way::Direct | Way::Off => {}
            }
        }
    }
    let verdict = if !counts {
        "not judged: the run does not count"
    } else if convert_high <= today_low {
        "holds"
    } else {
        "fails: Convert is not taken"
    };
    println!(
        "verdict one_segment Convert: {verdict} \
         (convert_highest_from_conversion={convert_high:.3} today_low={today_low:.3})"
    );
}
