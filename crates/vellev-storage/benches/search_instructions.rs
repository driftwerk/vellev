//! The instructions one search runs, for `scripts/bench-instructions`.
//!
//!   search_instructions --list          the cases, one a line
//!   search_instructions --kernel        the f32 sums this machine uses
//!   search_instructions CASE            builds CASE's fixture, then runs
//!                                       its one search in
//!                                       `vellev_measured_search`
//!
//! The script runs each case under callgrind with collection switched on
//! only inside `vellev_measured_search`, so what is counted is that search
//! and what it calls, and the fixture's own work is not. The fixture is
//! made the same every time: fixed ids and vectors, a runtime that is
//! finished and dropped before the search, and every search pinned to one
//! thread (`split: 1`), so two runs of a commit count alike.
//!
//! Which path each case takes:
//! - `vector_default`: a segment too big to score whole, which shortlists
//!   by one-bit codes and rescores `limit × oversample` rows, plus the
//!   memtable's rows.
//! - `vector_hybrid_pool`: the same, at hybrid's pool of 100.
//! - `vector_filtered_mid`: a filter allowing about a tenth of the rows,
//!   fewer than a layer scores whole, so an exact scan of them.
//! - `vector_clustered`: a segment with a clustered index.
//! - `keyword`: three terms, one with a posting list of every row.
//! - `hybrid_broad`: both legs, with a filter allowing nine in ten.

use std::hint::black_box;
use std::mem::ManuallyDrop;
use std::sync::Arc;
use std::time::Duration;

use object_store::memory::InMemory;
use serde_json::json;
use uuid::Uuid;
use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Partition, Property, TenantId,
};
use vellev_index::filter::Filter;
use vellev_storage::blobs::{Blobs, CachedBlobs, ObjectBlobs};
use vellev_storage::coordinator::{Acquired, Coordinator, MemoryCoordinator, PartitionKey};
use vellev_storage::{
    default_oversample, Hybrid, Keywords, Merging, Mutation, Query, Work, Writer,
};

const DIMENSIONS: usize = 768;
const SEGMENT_ROWS: usize = 12_000;
const MEMTABLE_ROWS: usize = 2_000;
const VOCABULARY: f64 = 2_000.0;
const WORDS: usize = 8;

const CASES: [&str; 6] = [
    "vector_default",
    "vector_hybrid_pool",
    "vector_filtered_mid",
    "vector_clustered",
    "keyword",
    "hybrid_broad",
];

struct Noise(u64);

impl Noise {
    fn unit(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    }

    /// A word of a vocabulary whose use falls off as one over its rank.
    fn word(&mut self) -> usize {
        let share = f64::from(self.unit() + 0.5);
        (VOCABULARY.powf(share) as usize).clamp(1, VOCABULARY as usize)
    }
}

fn vector(n: usize, salt: u64) -> Vec<f32> {
    let mut noise = Noise((n as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ salt);
    (0..3).for_each(|_| {
        noise.unit();
    });
    (0..DIMENSIONS).map(|_| noise.unit()).collect()
}

fn text(n: usize) -> String {
    let mut noise = Noise((n as u64 + 1).wrapping_mul(0xD1B5_4A32_D192_ED03));
    let words: Vec<String> = (0..WORDS).map(|_| format!("w{}", noise.word())).collect();
    // Every row holds `w1`, so its posting list is the longest there is.
    format!("w1 {}", words.join(" "))
}

/// Read from JSON rather than written as a literal, so that it builds on a
/// base whose `Collection` has other fields: the gate builds this bench on
/// the base too.
fn collection() -> Collection {
    let properties = vec![
        Property::new("content", DataType::Text).searchable(),
        Property::new("line", DataType::Int),
    ];
    let embedding = Embedding {
        provider: EmbeddingProvider::None,
        model: "supplied".into(),
        dimensions: DIMENSIONS as u32,
        query_prefix: None,
        document_prefix: None,
        properties: vec![],
    };
    serde_json::from_value(json!({
        "name": "Entities",
        "properties": properties,
        "embedding": embedding,
        "distance": Distance::Cosine,
        "bm25": Bm25::default(),
    }))
    .expect("a collection")
}

fn upsert(name: &CollectionName, n: usize) -> Mutation {
    Mutation::Upsert {
        collection: name.clone(),
        id: ObjectId(Uuid::from_u128(n as u128 + 1)),
        properties: json!({ "content": text(n), "line": n as i64 })
            .as_object()
            .expect("an object")
            .clone(),
        vector: Some(vector(n, 0)),
        only_if_version: None,
    }
}

/// What a case searches: its writer, kept open, and the directory its
/// files are in.
struct Fixture {
    writer: Writer,
    name: CollectionName,
    _dir: tempfile::TempDir,
}

/// A segment of `segments` flushes of `SEGMENT_ROWS / segments` rows,
/// merged into one when there are several, and `MEMTABLE_ROWS` rows left
/// in the memtable. `clustered_above` is what a merge indexes by.
fn build(segments: usize, clustered_above: usize) -> Fixture {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(2)
        .build()
        .expect("a runtime");
    let fixture = runtime.block_on(async {
        let key = PartitionKey {
            tenant: TenantId::new("bench").expect("valid tenant"),
            partition: Partition::DEFAULT,
        };
        let coordinator = Arc::new(MemoryCoordinator::default());
        coordinator.register(&key).await.expect("registered");
        let dir = tempfile::tempdir().expect("a directory");
        let memory = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let blobs: Arc<dyn Blobs> = Arc::new(CachedBlobs::new(memory, dir.path()));
        let Acquired::Lease { lease, committed } = coordinator
            .acquire(&key, &NodeId::generate("bench"), Duration::from_secs(3600))
            .await
            .expect("acquired")
        else {
            panic!("the lease is held")
        };
        let writer = Writer::open(blobs, coordinator.clone(), lease, &committed)
            .await
            .expect("opened")
            .merging_with(Merging {
                fanout: 2,
                clustered_above,
                ..Merging::default()
            });
        let schema = collection();
        let name = schema.name.clone();
        writer
            .commit(vec![Mutation::CreateCollection(Box::new(schema))])
            .await
            .expect("created");
        let per = SEGMENT_ROWS / segments;
        for segment in 0..segments {
            for first in (segment * per..(segment + 1) * per).step_by(1_000) {
                let last = (first + 1_000).min((segment + 1) * per);
                let mutations = (first..last).map(|n| upsert(&name, n)).collect();
                writer.commit(mutations).await.expect("committed");
            }
            writer.flush().await.expect("flushed");
            writer.clean(Duration::ZERO).await.expect("cleaned");
        }
        while writer.merge().await.expect("merged").is_some() {
            writer.clean(Duration::ZERO).await.expect("cleaned");
        }
        for first in (SEGMENT_ROWS..SEGMENT_ROWS + MEMTABLE_ROWS).step_by(1_000) {
            let mutations = (first..first + 1_000).map(|n| upsert(&name, n)).collect();
            writer.commit(mutations).await.expect("committed");
        }
        Fixture {
            writer,
            name,
            _dir: dir,
        }
    });
    // Finished and dropped before anything is counted.
    runtime.shutdown_timeout(Duration::from_secs(30));
    fixture
}

fn shape(fixture: &Fixture) -> Vec<(u64, bool)> {
    fixture.writer.partition().read(|state| {
        state
            .segments()
            .map(|segment| (segment.rows, segment.index.is_some()))
            .collect()
    })
}

/// What a case runs: nothing but its search, so that the instructions
/// counted while this function runs are the search's.
#[inline(never)]
#[no_mangle]
pub fn vellev_measured_search(run: &dyn Fn() -> usize) -> usize {
    black_box(run())
}

fn main() {
    let case = std::env::args().nth(1).unwrap_or_default();
    match case.as_str() {
        "--list" => return CASES.iter().for_each(|case| println!("{case}")),
        "--kernel" => return println!("{}", vellev_index::vector::scoring_way()),
        _ => {}
    }
    assert!(CASES.contains(&case.as_str()), "unknown case {case:?}");
    let clustered = case == "vector_clustered";
    let fixture = ManuallyDrop::new(if clustered {
        build(2, SEGMENT_ROWS / 2 - 1)
    } else {
        build(1, usize::MAX)
    });
    let shape = shape(&fixture);
    let want = if clustered {
        vec![(SEGMENT_ROWS as u64, true)]
    } else {
        vec![(SEGMENT_ROWS as u64, false)]
    };
    assert_eq!(shape, want, "the fixture is not the one the case names");

    let query = vector(7, 99);
    let name = &fixture.name;
    // About a tenth of the rows, and nine in ten.
    let mid = Filter::Lt {
        property: "line".into(),
        value: json!(SEGMENT_ROWS / 10),
    };
    let broad = Filter::Lt {
        property: "line".into(),
        value: json!(SEGMENT_ROWS * 9 / 10),
    };
    let run = |work: &mut Work| -> usize {
        fixture
            .writer
            .partition()
            .read(|state| match case.as_str() {
                "vector_default" | "vector_clustered" => {
                    let asked = Query::nearest(&query, 10);
                    state
                        .search_counted(name, &asked, work)
                        .expect("searched")
                        .len()
                }
                "vector_hybrid_pool" => {
                    let mut asked = Query::nearest(&query, 100);
                    asked.oversample = default_oversample(100);
                    state
                        .search_counted(name, &asked, work)
                        .expect("searched")
                        .len()
                }
                "vector_filtered_mid" => {
                    let asked = Query::nearest(&query, 10).filtered(&mid);
                    state
                        .search_counted(name, &asked, work)
                        .expect("searched")
                        .len()
                }
                "keyword" => {
                    let asked = Keywords::matching("w1 w7 w300", 10);
                    state
                        .keyword_counted(name, &asked, work)
                        .expect("searched")
                        .len()
                }
                _ => {
                    let mut asked = Hybrid::matching("w1 w7 w300", Some(&query), 10);
                    asked.filter = Some(&broad);
                    asked.oversample = default_oversample(10);
                    state
                        .hybrid_counted(name, &asked, work)
                        .expect("searched")
                        .len()
                }
            })
    };
    // Once outside the count, so that what the measured run does for the
    // first time (a page, a lazy table) is not in it.
    black_box(run(&mut Work::default()));
    let work = std::cell::RefCell::new(Work::default());
    let found = vellev_measured_search(&|| run(&mut work.borrow_mut()));
    assert!(found > 0, "the case's search found nothing");
    let work = work.into_inner();
    eprintln!("{case}: {found} results, {work:?}");
    // The path the case's description says it takes, so that a change to a
    // threshold cannot move it to another and leave it passing.
    let path = match case.as_str() {
        "vector_default" => {
            work.exact_memtable == MEMTABLE_ROWS as u64
                && work.exact_segments == 1_280
                && work.estimated == 0
        }
        "vector_hybrid_pool" => {
            work.exact_memtable == MEMTABLE_ROWS as u64 && work.exact_segments == 2_000
        }
        "vector_filtered_mid" => {
            work.allowed == (SEGMENT_ROWS / 10) as u64
                && work.exact_segments == work.allowed
                && work.estimated == 0
        }
        "vector_clustered" => work.estimated > 0 && work.exact_segments == 1_280,
        "keyword" => work.postings > 0 && work.keyword_rows > 0,
        _ => work.keyword_rows > 0 && work.exact_segments == 1_280 && work.allowed > 0,
    };
    assert!(path, "{case} did not take the path it names: {work:?}");
}
