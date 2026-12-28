//! DW-1052 scratch, not for main: test 1. Which way of holding a segment's
//! text compactly qualifies, converting today's index or building directly,
//! and how large a resting node each could bear. All figures are MiB.
//!
//! Every rule below was fixed before any run.
//!
//! The run counts only if today's median reload peak is within 406.4 to
//! 421.1 at 5 segments and 379.1 to 405.5 at 11.
//!
//! For each way and layout:
//! - T, text saved at rest, and R, rows saved at rest, weighed here;
//! - D, today's median reload peak less this way's, with its sign;
//! - for each reload, the highest of (peak at a stage less the rows saving of
//!   the rows decoded by then); K, the way's median peak less the median of
//!   those;
//! - saving = 1.7 T + 2 R + K + D (1.4 T is printed beside it);
//! - the largest S it bears = 1741 - 100 - 50 - today's median peak + saving.
//!
//! A way qualifies only if all hold:
//! 1. it bears 1446 at 5 segments and 1418 at 11, clear of its band;
//! 2. the band is half the range of its six peaks; inside it, either side, is
//!    undecided, settled by one unchanged repeat, pooled, keeping the first
//!    band; still inside counts as not clearing;
//! 3. its time per segment, all its work, is at most 10% over today's;
//! 4. a load is at most 5% slower; above 15% fails; 5 to 15% is undecided,
//!    settled by the same repeat; still over 5% pooled fails;
//! 5. both ways give the same lookups and finished size, and every word the
//!    same rows, frequencies and lengths as today's form.
//!
//! This test starts no repeat: it says what is undecided.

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

fn added(size: usize) {
    let now = NOW.fetch_add(size, Ordering::SeqCst) + size;
    PEAK.fetch_max(now, Ordering::SeqCst);
    let (segments, rows) = probe::decoded();
    let stage = segments.min(STAGES - 1);
    HIGH[stage].fetch_max(now, Ordering::SeqCst);
    ROWS[stage].fetch_max(rows, Ordering::SeqCst);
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

/// Each way's T for a customer in segments of `sizes`, and whether both ways match
/// today's form and each other.
fn weighed_text(texts: &[String], sizes: &[usize]) -> ([f64; 2], bool) {
    let of = docs();
    let (mut today_held, mut held) = (0, [0, 0]);
    let mut matched = true;
    let mut first = 0;
    for &size in sizes {
        let rows = objects(texts, first, size);
        first += size;
        probe::drop_held();
        let before = now();
        let today = built(&of, &rows, Way::Today);
        today_held += now() - before;
        let mut made = Vec::new();
        for (arm, way) in [Way::Convert, Way::Direct].into_iter().enumerate() {
            probe::drop_held();
            let before = now();
            let kept = built(&of, &rows, way);
            held[arm] += now() - before;
            let mut compact = probe::take_held();
            assert_eq!(compact.len(), 1, "one compact index a build");
            let compact = compact.remove(0);
            matched &= compact.same_as(&kept, &today);
            // Every word of the text, looked up as a reader would.
            for word in 0..20_000 {
                let token = format!("w{word}");
                let expected: Vec<_> = today
                    .field("body")
                    .map(|field| field.holding(&token).collect())
                    .unwrap_or_default();
                matched &= compact.holding(&kept, "body", &token) == expected;
            }
            made.push((kept, compact));
        }
        matched &= made[0] == made[1] && made[0].1.bytes() == made[1].1.bytes();
    }
    println!(
        "weigh text sizes={sizes:?} today_mib={:.1} convert_mib={:.1} direct_mib={:.1} same={matched}",
        mib(today_held),
        mib(held[0]),
        mib(held[1]),
    );
    (held.map(|held| mib(today_held) - mib(held)), matched)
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

/// One tenant flushed into segments of `sizes` rows; with `merged`, those
/// then merged into one, the merge's estimate given as planned and reckoned.
async fn written(sizes: &[usize], merged: bool) -> (Store, usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let local = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let disk = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir.path()));
    let mut cluster = Cluster::new().await;
    cluster.blobs = Arc::new(CachedBlobs::new(disk, cache.path()));
    let builds = MergeBuilds::new(1);
    let mut writer = cluster.writer().await;
    if merged {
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
    let (mut planned, mut reckoned) = (0, 0);
    if merged {
        writer.merge().await.unwrap().expect("the halves merge");
        (planned, reckoned) = (builds.last_planned(), builds.last_reckoned());
    }
    let store = Store {
        cluster,
        _dir: dir,
        _cache: cache,
    };
    (store, planned, reckoned)
}

struct Reload {
    peak: f64,
    rest: f64,
    seconds: f64,
    /// At each stage reached: the rows decoded by then and the highest held.
    stages: Vec<(usize, f64)>,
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
    let started = Instant::now();
    let open = Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
    let follower = account.of(open).await.unwrap();
    let seconds = started.elapsed().as_secs_f64();
    let peak = PEAK.load(Ordering::SeqCst).saturating_sub(before);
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
         tokens_held={tokens} left_mib={:.1} highest_by_rows_decoded={}",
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
    Reload {
        peak: mib(peak),
        rest: mib(rest),
        seconds,
        stages,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Verdict {
    Holds,
    Undecided,
    Fails,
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
    let layouts: [(usize, Vec<usize>, usize, f64, (f64, f64)); 2] = [
        (5, vec![18_700; 5], 16_384, 1446.0, (406.4, 421.1)),
        (11, vec![8_500; 11], 8_500, 1418.0, (379.1, 405.5)),
    ];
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
    let mut bears = [[Verdict::Holds; 2]; 2];
    let mut loads = [[Verdict::Holds; 2]; 2];
    for (at, (segments, sizes, held, needed, today_range)) in layouts.iter().enumerate() {
        println!("layout {segments}: {sizes:?}");
        let (store, ..) = written(sizes, false).await;
        // What a first open sets up for the process is not counted.
        reload(&store, Way::Today, *segments, *held).await;
        let mut measured: [Vec<Reload>; 3] = Default::default();
        for round in 0..ROUNDS {
            for turn in 0..3 {
                let arm = (round + turn) % 3;
                measured[arm].push(reload(&store, WAYS[arm], *segments, *held).await);
            }
        }
        let peaks = |arm: usize| measured[arm].iter().map(|r| r.peak).collect::<Vec<_>>();
        let seconds = |arm: usize| median(measured[arm].iter().map(|r| r.seconds).collect());
        let today = median(peaks(0));
        let within = today >= today_range.0 && today <= today_range.1;
        counts &= within;
        println!(
            "median {segments} today peak={today:.1} within_{}_to_{}={within}",
            today_range.0, today_range.1
        );
        let each_row = rows_saved / CUSTOMER as f64;
        for arm in [1, 2] {
            let way = WAYS[arm];
            let t = text_saved[at].0[arm - 1];
            let peak = median(peaks(arm));
            let d = today - peak;
            let at_stages = measured[arm]
                .iter()
                .map(|r| {
                    r.stages
                        .iter()
                        .map(|(rows, high)| high - each_row * *rows as f64)
                        .fold(f64::MIN, f64::max)
                })
                .collect();
            let k = peak - median(at_stages);
            let saving = 1.7 * t + 2.0 * rows_saved + k + d;
            let saving_30 = 1.4 * t + 2.0 * rows_saved + k + d;
            let largest = 1741.0 - 100.0 - 50.0 - today + saving;
            let low = peaks(arm).into_iter().fold(f64::MAX, f64::min);
            let high = peaks(arm).into_iter().fold(f64::MIN, f64::max);
            let band = (high - low) / 2.0;
            let margin = largest - needed;
            bears[arm - 1][at] = if margin > band {
                Verdict::Holds
            } else if margin < -band {
                Verdict::Fails
            } else {
                Verdict::Undecided
            };
            let slower = seconds(arm) / seconds(0) - 1.0;
            loads[arm - 1][at] = if slower <= 0.05 {
                Verdict::Holds
            } else if slower > 0.15 {
                Verdict::Fails
            } else {
                Verdict::Undecided
            };
            println!(
                "sum {segments} {way:?} T={t:.1} R={rows_saved:.1} D={d:.1} K={k:.1} \
                 saving={saving:.1} saving_30={saving_30:.1} today_peak={today:.1} \
                 largest_S={largest:.1} largest_S_30={:.1} needs={needed} margin={margin:.1} \
                 band={band:.1} peaks={:?} slower={:.1}% rest={:.1}",
                largest - saving + saving_30,
                peaks(arm),
                slower * 100.0,
                median(measured[arm].iter().map(|r| r.rest).collect()),
            );
        }
    }

    // One segment of a whole customer, made by a merge, against its estimate.
    let (store, planned, reckoned) = written(&[46_750, 46_750], true).await;
    reload(&store, Way::Today, 1, TOKENIZED_AT_ONCE).await;
    for way in WAYS {
        for _ in 0..2 {
            let of = reload(&store, way, 1, TOKENIZED_AT_ONCE).await;
            let indexing = of
                .stages
                .iter()
                .filter(|(rows, _)| *rows > 0)
                .fold(0.0, |high, (_, of)| f64::max(high, *of));
            println!(
                "one segment {way:?} highest_while_indexing_mib={indexing:.1} \
                 reload_peak_mib={:.1} merge_planned_mib={:.1} merge_reckoned_mib={:.1} \
                 over_the_estimate={}",
                of.peak,
                mib(planned),
                mib(reckoned),
                indexing > mib(reckoned)
            );
        }
    }

    // The verdicts.
    let same = text_saved.iter().all(|(_, same)| *same);
    println!("verdict run_counts: {counts}");
    for (arm, way) in [Way::Convert, Way::Direct].into_iter().enumerate() {
        let all: Vec<Verdict> = bears[arm].into_iter().chain(loads[arm]).collect();
        let verdict = if !counts {
            "not judged: the run does not count"
        } else if !time_holds[arm] || !same || all.contains(&Verdict::Fails) {
            "does not qualify"
        } else if all.contains(&Verdict::Undecided) {
            "undecided: one unchanged repeat, started by Desk"
        } else {
            "qualifies"
        };
        let word = |of: Verdict| match of {
            Verdict::Holds => "holds",
            Verdict::Undecided => "undecided",
            Verdict::Fails => "fails",
        };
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
        println!("THE RUN DOES NOT COUNT: today's median peak is outside its range");
    }
}
