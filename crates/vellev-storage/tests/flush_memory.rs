//! What a flush or a merge holds in memory while it runs (vellev memory
//! note, fixes 2 and 4).
//!
//! A flush of a memtable of N rows of d-dimensional vectors writes them to
//! a segment. It used to copy every memtable row, vector and properties,
//! into a snapshot, gather the vectors again into a column grown by
//! doubling, and encode them a third time into the column's frame: four to
//! five copies of the vectors at its peak, which a node with one large
//! tenant could not afford. Here a counting allocator measures the peak.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use bytes::Bytes;
use common::shapes::*;
use common::*;
use serde_json::Map;
use vellev_storage::backups::{Backups, Held, Owner, Places};

/// The system allocator, counting what is held now and at most since the
/// peak was last reset.
struct Counting {
    now: AtomicUsize,
    peak: AtomicUsize,
}

impl Counting {
    const fn new() -> Self {
        Self {
            now: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }

    fn now(&self) -> usize {
        self.now.load(Ordering::SeqCst)
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    fn reset_peak(&self) {
        self.peak.store(self.now(), Ordering::SeqCst);
    }

    fn added(&self, size: usize) {
        if stages::inside() {
            return;
        }
        let now = self.now.fetch_add(size, Ordering::SeqCst) + size;
        self.peak.fetch_max(now, Ordering::SeqCst);
    }
}

// SAFETY: every call is the system allocator's, counted on the way.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            self.added(layout.size());
            stages::took(ptr, layout.size(), self.now());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            self.added(layout.size());
            stages::took(ptr, layout.size(), self.now());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        if !stages::inside() {
            stages::gave(ptr, layout.size());
            self.now.fetch_sub(layout.size(), Ordering::SeqCst);
        }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(ptr, layout, new_size) };
        if !moved.is_null() {
            // Both are held while the old is copied into the new.
            self.added(new_size);
            if !stages::inside() {
                stages::took(moved, new_size, self.now());
                stages::gave(ptr, layout.size());
                self.now.fetch_sub(layout.size(), Ordering::SeqCst);
            }
        }
        moved
    }
}

#[global_allocator]
static COUNTING: Counting = Counting::new();

/// One measurement at a time: the count is the whole process's.
static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Rows flushed or merged: two counts, so that what is held whatever the
/// rows (coding's sample of rotated vectors and its rotation, say) falls
/// out of the difference.
const FEWER: usize = 10_000;
const MORE: usize = 20_000;
/// Rows merged where each holds long text: fewer, as each holds far more.
const TEXTS: usize = 4_000;
/// Rows merged just past where their vectors are given an index, so that
/// a clustered index's training is much of what the merge holds.
const TRAINED: usize = 6_000;
/// Rows merged whose tokens are held a chunk at a time, not all at once:
/// well past a chunk, and few enough to be a measure of seconds.
const CHUNKED: usize = 3 * vellev_storage::TOKENIZED_AT_ONCE;
/// Rows merged of which a chunk is a small share: where every row's tokens
/// reckoned at once would be far more than the merge ever held.
const CHUNKED_MORE: usize = 6 * vellev_storage::TOKENIZED_AT_ONCE;
/// The width measured, and one so narrow that its vectors cost next to
/// nothing: the difference between their peaks is what the vectors cost,
/// whatever each row costs besides.
const WIDE: usize = 768;
const NARROW: usize = 8;
/// How long a merge's rows may take to write and flush, and how long it
/// may take to merge them, in seconds, on a runner far slower than asked.
const WRITTEN_WITHIN: u64 = 600;
const MERGED_WITHIN: u64 = 600;

/// A writer on a store that is a local directory, as a node's cache is:
/// nothing the store keeps is held in memory.
async fn on_disk(dir: &std::path::Path) -> (Cluster, Writer) {
    let mut cluster = Cluster::new().await;
    let local = object_store::local::LocalFileSystem::new_with_prefix(dir).unwrap();
    cluster.blobs = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir));
    let writer = cluster.writer().await;
    (cluster, writer)
}

/// As [`on_disk`], with a cache in `cache` over the store, as a node has:
/// so that a merge's vectors are gathered there, and nothing the store or
/// its cache keeps is held in memory. With `part`, the store's uploads go in
/// parts of that many bytes, and the cache's disk fetches in them, as a
/// node's `upload_part_mib` sets both; else in the default parts.
async fn cached_on_disk(
    dir: &std::path::Path,
    cache: &std::path::Path,
    part: Option<usize>,
) -> (Cluster, Writer) {
    let mut cluster = Cluster::new().await;
    let local = object_store::local::LocalFileSystem::new_with_prefix(dir).unwrap();
    let store = ObjectBlobs::on_disk(Arc::new(local), dir);
    cluster.blobs = Arc::new(match part {
        None => CachedBlobs::new(Arc::new(store), cache),
        Some(part_bytes) => {
            let transfers = vellev_storage::Transfers {
                part_bytes,
                ..vellev_storage::Transfers::default()
            };
            let disk = vellev_storage::Disk::shared().clone().fetching(&transfers);
            CachedBlobs::new(Arc::new(store.transferring(transfers)), cache).on(disk)
        }
    });
    let writer = cluster.writer().await;
    (cluster, writer)
}

/// What a flush of `rows` rows of `dimensions` holds at its peak beyond
/// what was held before it.
async fn flush_peak(rows: usize, dimensions: usize) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let opened = within(WRITTEN_WITHIN, "the writer opened", on_disk(dir.path()));
    let (_cluster, writer) = opened.await;
    let mut random = Random(7);
    let writes = Writes {
        rows,
        dimensions,
        first: 0,
        place: 0,
        text: Text::Short,
        rewriting: None,
        collections: 1,
    };
    let written = async {
        writer
            .commit(vec![collection(0, dimensions)])
            .await
            .unwrap();
        committed(&writer, &mut random, writes).await;
    };
    within(WRITTEN_WITHIN, "the rows written", written).await;
    COUNTING.reset_peak();
    let before = COUNTING.now();
    let flushed = within(MERGED_WITHIN, "the flush ended", writer.flush()).await;
    flushed.unwrap();
    COUNTING.peak() - before
}

/// A merge to measure: of how many rows, what they hold, and how they fall
/// into the segments of its run.
#[derive(Debug, Clone, Copy)]
struct Shape {
    rows: usize,
    dimensions: usize,
    text: Text,
    clustered: bool,
    /// A quarter of each segment's rows rewrite the segment's before.
    rewriting: bool,
    /// Each segment's share of the rows.
    shares: &'static [usize],
    /// The rows, by their place in the run, deleted before it is merged:
    /// from this one up to that one.
    dying: (usize, usize),
    /// How many collections the rows go to.
    collections: usize,
    /// A collection whose rows are spared if a row dying is of another.
    sparing: Option<usize>,
    /// The bytes of each part a store's upload goes in, gathered on disk,
    /// if not the default's.
    part: Option<usize>,
}

impl Shape {
    /// Of `rows` rows, in four equal segments.
    const fn of(rows: usize, dimensions: usize, text: Text) -> Self {
        Self {
            rows,
            dimensions,
            text,
            clustered: false,
            rewriting: false,
            shares: &[1, 1, 1, 1],
            dying: (0, 0),
            collections: 1,
            sparing: None,
            part: None,
        }
    }

    const fn clustered(self) -> Self {
        Self {
            clustered: true,
            ..self
        }
    }

    const fn rewriting(self) -> Self {
        Self {
            rewriting: true,
            ..self
        }
    }

    const fn shared(self, shares: &'static [usize]) -> Self {
        Self { shares, ..self }
    }

    const fn dying(self, from: usize, to: usize) -> Self {
        Self {
            dying: (from, to),
            ..self
        }
    }

    /// Every collection's rows dying, but for the first's.
    const fn sparing_one(self) -> Self {
        Self {
            dying: (0, self.rows),
            sparing: Some(0),
            ..self
        }
    }

    const fn over(self, collections: usize) -> Self {
        Self {
            collections,
            ..self
        }
    }

    /// Gathered on disk, its frame going up in parts of `part` bytes.
    const fn going_up_in(self, part: usize) -> Self {
        Self {
            part: Some(part),
            ..self
        }
    }
}

/// What a merge of four flushed segments of `rows` rows in all, of
/// `dimensions`, holds at its peak beyond what was held before it.
async fn merge_peak(rows: usize, dimensions: usize) -> usize {
    let at_once = vellev_storage::TOKENIZED_AT_ONCE;
    merge_measured(
        Shape::of(rows, dimensions, Text::Short),
        at_once,
        Gathered::InMemory,
    )
    .await
    .peak
}

/// Where a merge's vectors are gathered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gathered {
    /// In memory, as on a store that keeps no copies of its own.
    InMemory,
    /// In a file of the store's cache, read in place.
    OnDisk,
}

/// A writer ready to merge, and what must outlive it.
struct Ready {
    writer: vellev_storage::Writer,
    builds: std::sync::Arc<vellev_storage::MergeBuilds>,
    _kept: (Tokenizing, tempfile::TempDir, tempfile::TempDir, Cluster),
}

/// What a merge is measured to hold, and reckoned to.
#[derive(Debug, Clone, Copy)]
struct Measured {
    /// What it held at its peak.
    peak: usize,
    /// What it reckoned it would once its rows were gathered.
    reckoned: usize,
    /// What it reckoned it would as it was planned.
    planned: usize,
    /// How many rows' tokens it held at once, at the most.
    tokenized_at_once: usize,
    /// How many bytes of vectors it gathered on local disk.
    spilled: usize,
}

/// What `work` comes to within `limit`: a merge that never ends fails the
/// rule rather than hanging it.
async fn within<T>(limit: u64, what: &str, work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(limit), work)
        .await
        .unwrap_or_else(|_| panic!("{what} within {limit} s"))
}

/// Every build tokenizes `rows` rows at a time while this is held.
struct Tokenizing;

impl Tokenizing {
    fn at_once(rows: usize) -> Self {
        vellev_storage::tokenize_at_once(rows);
        Self
    }
}

impl Drop for Tokenizing {
    fn drop(&mut self) {
        vellev_storage::tokenize_at_once(vellev_storage::TOKENIZED_AT_ONCE);
    }
}

/// Wait until the count stands still: what the merges before this one let
/// go is freed off the async threads, and nothing waits for it. Measured
/// while that falls, a merge reads as holding less than it does, by whatever
/// fell before its peak: 3 collections' merge, the same to the byte alone,
/// read 13 MB of its 47 MB short in the rule's order, and looked like a
/// spread as threads fell.
async fn count_settled() {
    within(WRITTEN_WITHIN, "the count settled", async {
        let (mut last, mut still) = (COUNTING.now(), 0);
        while still < COUNT_STILL_FOR {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let now = COUNTING.now();
            still = match now.abs_diff(last) < COUNT_STILL_WITHIN {
                true => still + 1,
                false => 0,
            };
            last = now;
        }
    })
    .await;
}

/// How many readings 20 ms apart show the count standing still, and how
/// little it may move between them: a task's few allocations go on.
const COUNT_STILL_FOR: usize = 5;
const COUNT_STILL_WITHIN: usize = 16 * 1024;

/// A writer holding `shape`'s segments, ready to be merged, and what must
/// outlive it.
async fn ready_to_merge(shape: Shape, at_once: usize, gathered: Gathered) -> Ready {
    let tokenizing = Tokenizing::at_once(at_once);
    let (dir, cache) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (_cluster, writer) = within(WRITTEN_WITHIN, "the writer opened", async {
        match gathered {
            Gathered::InMemory => on_disk(dir.path()).await,
            Gathered::OnDisk => cached_on_disk(dir.path(), cache.path(), shape.part).await,
        }
    })
    .await;
    let builds = vellev_storage::MergeBuilds::new(1);
    let writer = writer
        .merging_with(vellev_storage::Merging {
            fanout: shape.shares.len(),
            clustered_above: match shape.clustered {
                true => 1_000,
                false => vellev_storage::Merging::default().clustered_above,
            },
            ..vellev_storage::Merging::default()
        })
        .merging_among(builds.clone());
    let mut random = Random(11);
    let written = async {
        let collections = (0..shape.collections).map(|of| collection(of, shape.dimensions));
        writer.commit(collections.collect()).await.unwrap();
        let (mut place, all) = (0, shape.shares.iter().sum::<usize>());
        let mut dying = Vec::new();
        for (segment, share) in shape.shares.iter().enumerate() {
            let rows = shape.rows * share / all;
            let writes = Writes {
                rows,
                dimensions: shape.dimensions,
                first: segment * shape.rows,
                place,
                text: shape.text,
                rewriting: shape.rewriting.then_some(shape.rows),
                collections: shape.collections,
            };
            committed(&writer, &mut random, writes).await;
            writer.flush().await.unwrap();
            let (from, to) = shape.dying;
            let these = from.max(place)..to.min(place + rows);
            dying.extend(these.map(|at| (at - place + writes.first, writes)));
            place += rows;
        }
        dying.retain(|(n, writes)| shape.sparing != Some(n % writes.collections));
        for batch in dying.chunks(500) {
            let deletes = batch.iter().map(|(n, writes)| Mutation::Delete {
                collection: docs(n % writes.collections),
                id: writes.id(*n),
                only_if_version: None,
            });
            writer.commit(deletes.collect()).await.unwrap();
        }
    };
    within(WRITTEN_WITHIN, "the rows written and flushed", written).await;
    Ready {
        writer,
        builds,
        _kept: (tokenizing, dir, cache, _cluster),
    }
}

/// What a merge of `shape`, `at_once` rows' text tokenized at a time, is
/// [`Measured`] to hold.
async fn merge_measured(shape: Shape, at_once: usize, gathered: Gathered) -> Measured {
    let ready = ready_to_merge(shape, at_once, gathered).await;
    let (writer, builds) = (&ready.writer, &ready.builds);
    count_settled().await;
    COUNTING.reset_peak();
    let before = COUNTING.now();
    stages::arm(before);
    let merged = within(MERGED_WITHIN, "the merge ended", writer.merge()).await;
    stages::report();
    merged.unwrap().expect("the segments merge");
    Measured {
        peak: COUNTING.peak() - before,
        reckoned: builds.last_reckoned(),
        planned: builds.last_planned(),
        tokenized_at_once: writer.last_tokenized_at_once(),
        spilled: writer.last_spilled(),
    }
}

/// Hold what a further row's vector costs at the peak against `copies`
/// copies of it, with a tenth of one for what else grows with the width:
/// the slope between `FEWER` and `MORE` rows of what the wide peak holds
/// over the narrow, in which whatever is held whatever the rows cancels.
async fn held_to<F, P>(what: &str, peak: F, copies: usize)
where
    F: Fn(usize, usize) -> P,
    P: std::future::Future<Output = usize>,
{
    let theirs = |wide: usize, narrow: usize| wide as f64 - narrow as f64;
    let fewer = theirs(peak(FEWER, WIDE).await, peak(FEWER, NARROW).await);
    let more = theirs(peak(MORE, WIDE).await, peak(MORE, NARROW).await);
    let per_row = (more - fewer) / (MORE - FEWER) as f64;
    let vector = ((WIDE - NARROW) * 4) as f64;
    eprintln!(
        "{what} held {:.2} times each further row's vector at its peak ({per_row:.0} bytes a row)",
        per_row / vector
    );
    assert!(
        per_row <= vector * (copies as f64 + 0.1),
        "{what} held {per_row:.0} bytes for each further row's vector at its peak, {:.2} times its {vector}",
        per_row / vector
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_flush_holds_its_vectors_once() {
    let _alone = ALONE.lock().await;
    // The column the segment keeps, which is its encoded frame too.
    held_to("a flush", flush_peak, 1).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_merge_holds_its_vectors_once() {
    let _alone = ALONE.lock().await;
    // The merged segment's column, which is its encoded frame too.
    held_to("a merge", merge_peak, 1).await;
}

/// What a merge waiting to commit is charged against the node's allowance,
/// should it give its turn back, reads no more than a quarter short of what
/// it holds.
///
/// As the rules below: run optimised, in CI's Test job.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_merge_waiting_to_commit_holds_no_more_than_it_is_charged() {
    let _alone = ALONE.lock().await;
    let mut measured = Vec::new();
    for shape in [
        Shape::of(20_000, WIDE, Text::Short),
        Shape::of(20_000, WIDE, Text::Short).clustered(),
        Shape::of(20_000, NARROW, Text::Short),
    ] {
        let ready = ready_to_merge(shape, AT_ONCE, Gathered::InMemory).await;
        let gate = ready.writer.hold_merges_before_commit();
        count_settled().await;
        let before = COUNTING.now();
        let held = async {
            gate.reached.notified().await;
            count_settled().await;
            let held = COUNTING.now().saturating_sub(before);
            let charged = gate.weighed.load(std::sync::atomic::Ordering::SeqCst);
            gate.release.notify_one();
            (held, charged)
        };
        let both = async { tokio::join!(ready.writer.merge(), held) };
        let (merged, (held, charged)) = within(MERGED_WITHIN, "the merge ended", both).await;
        merged.unwrap().expect("the segments merge");
        eprintln!("a merge of {shape:?} waiting to commit held {held} bytes, charged {charged}");
        assert!(held > 1 << 20, "{held} bytes held reads as none");
        measured.push((shape, held, charged));
    }
    for (shape, held, charged) in measured {
        assert!(
            held <= charged + charged / 3,
            "a merge of {shape:?} was charged {charged} bytes, held {held}"
        );
    }
}

/// M3-R3: the same bounds at the size a cap is for, 200,000 rows of 768
/// dimensions and a short text, clustered: in memory and gathered on disk.
///
/// As the rules below: run optimised, in CI's Test job.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_merge_at_the_size_of_a_cap_reckons_what_it_holds() {
    let _alone = ALONE.lock().await;
    let shape = Shape::of(200_000, WIDE, Text::Short).clustered();
    for gathered in [Gathered::InMemory, Gathered::OnDisk] {
        let merge = merge_measured(shape, AT_ONCE, gathered).await;
        eprintln!("a merge of {shape:?}, {gathered:?}: {merge:?}");
        within_bounds(
            &format!("{shape:?}, {gathered:?}"),
            merge.peak,
            merge.reckoned,
            merge.planned,
        );
    }
}

/// How much a reckoning may be off what was held: within 30% once the rows
/// are gathered, and within half as it is planned.
fn within_bounds(shape: &str, peak: usize, reckoned: usize, planned: usize) {
    let off = |by: usize| (by as f64 - peak as f64) / peak as f64;
    assert!(
        off(reckoned).abs() <= 0.3,
        "a merge of {shape} reckoned {reckoned} bytes, held {peak} at its peak: {:+.0}%",
        off(reckoned) * 100.0
    );
    assert!(
        off(planned).abs() <= 0.5,
        "a merge of {shape} was planned at {planned} bytes, held {peak} at its peak: {:+.0}%",
        off(planned) * 100.0
    );
}

/// The merges the reckoning is held to.
const RECKONED: [Shape; 28] = [
    Shape::of(FEWER, WIDE, Text::Short),
    Shape::of(MORE, WIDE, Text::Short),
    Shape::of(FEWER, NARROW, Text::Short),
    Shape::of(MORE, NARROW, Text::Short),
    Shape::of(TEXTS, NARROW, Text::Unique),
    Shape::of(TEXTS, WIDE, Text::Unique),
    Shape::of(TEXTS, NARROW, Text::LongUnique),
    Shape::of(TEXTS, NARROW, Text::Wide),
    Shape::of(TEXTS, NARROW, Text::Few),
    // A quarter of each segment's rows dead by the merge.
    Shape::of(FEWER, NARROW, Text::Short).rewriting(),
    // Few enough rows that training is much of the peak.
    Shape::of(TRAINED, WIDE, Text::Short).clustered(),
    Shape::of(FEWER, WIDE, Text::Short).clustered(),
    Shape::of(MORE, WIDE, Text::Short).clustered(),
    Shape::of(FEWER, NARROW, Text::Short).clustered(),
    // Past a chunk, so that most of the tokens are never held together.
    Shape::of(CHUNKED, NARROW, Text::Short),
    Shape::of(CHUNKED, NARROW, Text::Few),
    Shape::of(CHUNKED_MORE, NARROW, Text::Wide),
    Shape::of(CHUNKED, NARROW, Text::Even),
    Shape::of(CHUNKED, NARROW, Text::Passage),
    Shape::of(CHUNKED, WIDE, Text::Passage),
    Shape::of(CHUNKED, NARROW, Text::Unique),
    // A chunk's rows of long documents together, not spread over the run:
    // in its last segments, across two, and a small share of many rows.
    Shape::of(
        CHUNKED,
        NARROW,
        Text::Block {
            from: CHUNKED - AT_ONCE,
            to: CHUNKED,
            words: 200,
            short: false,
            unfiltered: false,
        },
    ),
    Shape::of(
        CHUNKED,
        NARROW,
        Text::Block {
            from: 16_000,
            to: 16_000 + AT_ONCE,
            words: 200,
            short: false,
            unfiltered: false,
        },
    ),
    Shape::of(
        CHUNKED_MORE,
        NARROW,
        Text::Block {
            from: CHUNKED_MORE - AT_ONCE,
            to: CHUNKED_MORE,
            words: 800,
            short: false,
            unfiltered: false,
        },
    ),
    Shape::of(
        CHUNKED_MORE,
        NARROW,
        Text::Block {
            from: CHUNKED_MORE - AT_ONCE,
            to: CHUNKED_MORE,
            words: 800,
            short: true,
            unfiltered: false,
        },
    ),
    // Tokens past all else a row comes to, in a property no filter holds,
    // and enough of them that encoding them does not stand in for them: a
    // chunk's are what the peak is, reckoned spread evenly over the run or
    // not at all, past the bound.
    Shape::of(
        CHUNKED_MORE,
        NARROW,
        Text::Block {
            from: CHUNKED_MORE - AT_ONCE,
            to: CHUNKED_MORE,
            words: 1_600,
            short: true,
            unfiltered: true,
        },
    ),
    // Rows mostly of what nothing indexes, and encoded all the same.
    Shape::of(TEXTS, NARROW, Text::Bodied),
    Shape::of(MORE, WIDE, Text::Bodied),
];

/// Long rows, a chunk of them, at the head of what follows.
const LONG_FIRST: Text = Text::Block {
    from: 0,
    to: AT_ONCE,
    words: 800,
    short: false,
    unfiltered: false,
};

/// Runs of other than four equal segments, whose indexes add up otherwise.
const RECKONED_RUNS: [Shape; 4] = [
    Shape::of(3_000, NARROW, Text::Unique).shared(&[1, 1, 1]),
    Shape::of(TEXTS, NARROW, Text::Unique).shared(&[1, 1]),
    Shape::of(MORE, NARROW, Text::Wide).shared(&[8, 1, 1, 1, 1]),
    Shape::of(CHUNKED, NARROW, Text::Passage).shared(&[6, 1, 1]),
];

/// Rows that die together, not evenly, and a stale segment's rewrite.
const RECKONED_DEATHS: [Shape; 7] = [
    // All the deaths one collection's but for the first: what is left is
    // coded and trained as a whole collection, not a share of each of eight.
    Shape::of(40_000, WIDE, Text::Short)
        .over(8)
        .shared(&[1])
        .sparing_one(),
    // Long rows stay as short rows die, whose run is a third long at plan.
    Shape::of(CHUNKED, NARROW, LONG_FIRST)
        .shared(&[1])
        .dying(AT_ONCE, CHUNKED),
    Shape::of(2 * AT_ONCE, NARROW, LONG_FIRST)
        .shared(&[1])
        .dying(AT_ONCE, 2 * AT_ONCE),
    // Long rows die as short rows stay.
    Shape::of(CHUNKED, NARROW, LONG_FIRST)
        .shared(&[1, 1])
        .dying(0, AT_ONCE),
    Shape::of(2 * AT_ONCE, NARROW, LONG_FIRST)
        .shared(&[1])
        .dying(0, AT_ONCE),
    // Half and nine tenths of a segment of its own words gone: its map is
    // what its live rows hold, not what the segment did.
    Shape::of(8_192, NARROW, Text::Unique)
        .shared(&[1])
        .dying(0, 4_096),
    Shape::of(8_192, NARROW, Text::Unique)
        .shared(&[1])
        .dying(0, 7_373),
];

/// Collections, of which a build trains one at a time, and rows of many
/// properties and many values filtered on, which hold what their maps do.
const RECKONED_WIDE: [Shape; 6] = [
    Shape::of(15_000, WIDE, Text::Short).over(3),
    Shape::of(40_000, WIDE, Text::Short).over(8),
    Shape::of(FEWER, NARROW, Text::Properties(WIDEST_SCHEMA)),
    Shape::of(FEWER, NARROW, Text::Properties(12)),
    Shape::of(2_000, NARROW, Text::Tags(100)),
    Shape::of(FEWER, NARROW, Text::Tags(12)),
];

/// Merges whose peak is their frame going up: few rows of short text, wide
/// vectors, and parts of 64 MiB, which a node may be set to upload in.
/// Going up, a merge holds what was built, the segment's frame and a part
/// of the vectors' frame: here more than building does, so that a
/// reckoning that left the part out would read short of the peak by more
/// than 30%. One frame is under a part, held whole as it goes up; the other
/// is over one, held at most a part and a piece at a time. At the default
/// 16 MiB, going up sets the peak of a few shapes above, those of wide
/// vectors and short text, but by too little for the bounds to tell: left
/// out, `part` reads them 10 to 12% short (run 41227992644).
const RECKONED_GOING_UP: [Shape; 2] = [
    Shape::of(FEWER, WIDER, Text::Short).going_up_in(LARGER_PART),
    Shape::of(15_000, WIDER, Text::Short).going_up_in(LARGER_PART),
];

/// Vectors as wide as some models make them.
const WIDER: usize = 1_536;

/// A part a node's uploads may be set to go in, by `upload_part_mib`, which
/// takes 5 to 5,120 MiB: larger than its default of 16.
const LARGER_PART: usize = 64 * 1024 * 1024;

/// A merge reckons what it holds at its peak to within 30% of what it is
/// measured to hold once its rows are gathered, and to within half as it
/// is planned, from what its run's segments hold (merge note, §7.6 and
/// §7.7): the node counts what a stopped merge was reckoned to hold as
/// draining, until it has ended. Over short text and long, passages, text
/// of words each in one row, over a large vocabulary, drawn by rank or
/// evenly, and a small one, long documents all together, rows mostly of
/// what nothing indexes, vectors clustered or not, runs of other than four
/// equal segments, rows dying together, several collections, many properties
/// and values filtered on, up to and past what a build tokenizes at once.
///
/// What the bounds cover is these shapes: the note's §2.1 says what lies
/// outside them.
///
/// A score of merges and more, too slow built for debugging: run optimised,
/// in CI's Test job, as
/// `cargo test --release -p vellev-storage --test flush_memory -- --ignored`.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_merge_reckons_what_it_holds_at_its_peak_within_thirty_percent() {
    let _alone = ALONE.lock().await;
    let mut measured = Vec::new();
    let shapes = RECKONED
        .iter()
        .chain(&RECKONED_RUNS)
        .chain(&RECKONED_DEATHS)
        .chain(&RECKONED_WIDE);
    for shape in shapes {
        let merge = merge_measured(*shape, AT_ONCE, Gathered::InMemory).await;
        let off = |by: usize| (by as f64 - merge.peak as f64) / merge.peak as f64 * 100.0;
        eprintln!(
            "a merge of {shape:?} held {} bytes at its peak, reckoned {} ({:+.0}%), planned {} \
             ({:+.0}%)",
            merge.peak,
            merge.reckoned,
            off(merge.reckoned),
            merge.planned,
            off(merge.planned)
        );
        measured.push((shape, merge));
    }
    for (shape, merge) in measured {
        within_bounds(
            &format!("{shape:?}"),
            merge.peak,
            merge.reckoned,
            merge.planned,
        );
    }
}

/// M8-R5. The same bounds, over the same merges, of a merge whose vectors
/// are gathered in the store's cache: reckoned, planned and gathered, at
/// what it holds on the heap, which leaves its vectors out.
///
/// As the rule above: run optimised, in CI's Test job.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_merge_gathered_on_disk_reckons_what_it_holds_within_thirty_percent() {
    let _alone = ALONE.lock().await;
    let mut measured = Vec::new();
    let shapes = RECKONED
        .iter()
        .chain(&RECKONED_RUNS)
        .chain(&RECKONED_DEATHS)
        .chain(&RECKONED_WIDE)
        .chain(&RECKONED_GOING_UP);
    for shape in shapes {
        let merge = merge_measured(*shape, AT_ONCE, Gathered::OnDisk).await;
        let off = |by: usize| (by as f64 - merge.peak as f64) / merge.peak as f64 * 100.0;
        eprintln!(
            "a merge gathered on disk of {shape:?} held {} bytes at its peak, reckoned {} \
             ({:+.0}%), planned {} ({:+.0}%), {} bytes spilled",
            merge.peak,
            merge.reckoned,
            off(merge.reckoned),
            merge.planned,
            off(merge.planned),
            merge.spilled,
        );
        measured.push((shape, merge));
    }
    for (shape, merge) in &measured {
        assert!(merge.spilled > 0, "{shape:?} gathered in memory");
        within_bounds(
            &format!("{shape:?}"),
            merge.peak,
            merge.reckoned,
            merge.planned,
        );
    }
    // Each merge set by going up is, by more than the bounds: reckoned at
    // the default parts, which hold less of it, it reads more than 30%
    // short of the peak measured at its own, so R5 at the default parts
    // would fail it; without `part` it would read shorter still.
    for (shape, merge) in measured.iter().filter(|(shape, _)| shape.part.is_some()) {
        let default = Shape {
            part: None,
            ..**shape
        };
        let at_default = merge_measured(default, AT_ONCE, Gathered::OnDisk).await;
        let short = (merge.peak as f64 - at_default.reckoned as f64) / merge.peak as f64;
        eprintln!(
            "a merge gathered on disk of {shape:?} reckoned {} at the default parts, \
             {:.0}% of its peak short",
            at_default.reckoned,
            short * 100.0
        );
        assert!(
            short > 0.3,
            "{shape:?} is set by going up by {:.0}% of its peak, within the bounds",
            short * 100.0
        );
    }
}

/// M8-R17: a clustered index's file, encoded as a merge encodes it once its
/// build is done, holds at its peak what the merge reckons it to, within
/// thirty percent: its frame, at files of several sizes and widths.
///
/// As the rules above: run optimised, in CI's Test job.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn an_index_file_holds_as_it_is_encoded_what_a_merge_reckons_it_to() {
    use vellev_core::Distance;
    use vellev_index::clustered::ClusteredIndex;
    let _alone = ALONE.lock().await;
    for (rows, width) in [(5_000, 4), (4_096, 384), (20_000, 64), (12_000, 768)] {
        let vectors: Vec<Vec<f32>> = (0..rows)
            .map(|n| {
                (0..width)
                    .map(|at| ((n * 31 + at * 17) % 97) as f32 / 97.0 - 0.5)
                    .collect()
            })
            .collect();
        let rows_of: Vec<(u32, &[f32])> = vectors
            .iter()
            .enumerate()
            .map(|(n, vector)| (n as u32, vector.as_slice()))
            .collect();
        let index = ClusteredIndex::build(Distance::Cosine, &rows_of).unwrap();
        let file = SegmentIndex {
            segment: "k".into(),
            vectors: vec![(CollectionId(0), Arc::new(index))],
        };
        COUNTING.reset_peak();
        let before = COUNTING.now();
        let encoded = format::encode_as(Kind::Index, format::FORMAT_VERSION, &file).unwrap();
        let held = COUNTING.peak() - before;
        // The very factor the merge reckons it at, as its frame's.
        let reckoned = encoded.len() as f64 * vellev_storage::ENCODED_AT_PEAK;
        let off = (reckoned - held as f64) / held as f64;
        eprintln!(
            "an index file of {rows} x {width}, {} bytes, held {held} as it was \
             encoded, reckoned {reckoned:.0} ({:+.0}%)",
            encoded.len(),
            off * 100.0
        );
        assert!(
            off.abs() <= 0.3,
            "an index file of {rows} x {width} held {held} as it was encoded, \
             reckoned {reckoned:.0}: {:+.0}%",
            off * 100.0
        );
    }
}

/// The merges whose vectors' heap is weighed: passages at three sizes, and
/// a clustered one, whose training reads what is gathered.
const SPILLED_BUILDS: [Shape; 4] = [
    Shape::of(20_000, WIDE, Text::Passage),
    Shape::of(100_000, WIDE, Text::Passage),
    Shape::of(200_000, WIDE, Text::Passage),
    Shape::of(20_000, WIDE, Text::Short).clustered(),
];

/// How much of its vectors' bytes a merge's heap peak must fall by, gathered
/// on disk: they are all gone from it, but for what is held as the frame's
/// last piece, where each row starts.
const SPILL_SAVES_AT_LEAST: f64 = 0.9;

/// M8-R2. A merge gathered on disk holds, at its peak on the heap, less than
/// the same merge gathered in memory by at least 0.9 of its vectors' bytes,
/// by the counting allocator: whatever stage sets the peak, its vectors
/// are held at none of them.
///
/// As the reckoning's rule: run optimised, in CI's Test job.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_merge_gathered_on_disk_holds_none_of_its_vectors_on_the_heap() {
    let _alone = ALONE.lock().await;
    let mut measured = Vec::new();
    for shape in SPILLED_BUILDS {
        let in_memory = merge_measured(shape, AT_ONCE, Gathered::InMemory).await;
        let on_disk = merge_measured(shape, AT_ONCE, Gathered::OnDisk).await;
        let vectors = shape.rows * shape.dimensions * 4;
        let saved = in_memory.peak as f64 - on_disk.peak as f64;
        eprintln!(
            "a merge of {shape:?} held {} bytes in memory and {} on disk, {:.3} of its {vectors} \
             bytes of vectors less, {} bytes spilled",
            in_memory.peak,
            on_disk.peak,
            saved / vectors as f64,
            on_disk.spilled,
        );
        measured.push((shape, in_memory, on_disk));
    }
    for (shape, in_memory, on_disk) in measured {
        let vectors = shape.rows * shape.dimensions * 4;
        assert_eq!(in_memory.spilled, 0, "{shape:?}");
        assert_eq!(on_disk.spilled, vectors, "{shape:?} gathered in memory");
        let saved = in_memory.peak as f64 - on_disk.peak as f64;
        assert!(
            saved >= SPILL_SAVES_AT_LEAST * vectors as f64,
            "{shape:?} saved {saved} of {vectors} bytes of vectors: {} in memory, {} on disk",
            in_memory.peak,
            on_disk.peak
        );
    }
}

/// What a build tokenizes at once.
const AT_ONCE: usize = vellev_storage::TOKENIZED_AT_ONCE;

/// The merges whose whole build is measured: passages at three sizes, and
/// text of 200 words over a large vocabulary, whose tokens hold more than
/// what later stages come to, past a chunk, so that it is measured to save
/// them.
const WHOLE_BUILDS: [Shape; 4] = [
    Shape::of(20_000, WIDE, Text::Passage),
    Shape::of(100_000, WIDE, Text::Passage),
    Shape::of(200_000, WIDE, Text::Passage),
    Shape::of(CHUNKED, NARROW, Text::Wide),
];

/// How much of a merge whose tokens set its peak the chunks must save, of
/// the 17.5–21.3% measured: a quarter of a chunk's tokens kept on would take
/// it under.
const MERGE_SAVES_AT_LEAST: f64 = 0.15;

/// How much two builds' peaks may differ with nothing to tell them by: see
/// the rule below.
const PEAK_TOLD_TO: f64 = 0.001;

/// M1-R1. A merge's build holds at most `TOKENIZED_AT_ONCE` rows' tokens at
/// once, however many it merges, and over the whole of it, stage by stage,
/// holds no more at its peak for that than the same build tokenizing every
/// row at once, as it did before it took chunks (node memory note, §2.1).
///
/// What this holds of the tokens themselves differs by shape, and only Wide
/// text's peak tells of them. At 768 dimensions, passages lose a quarter from
/// the stage that indexes them, and another stage may then set the peak, so
/// that a build keeping a chunk's tokens on for longer stays under it unseen
/// here: the peak of an open, which encodes nothing, is what bites on tokens
/// at passages (see below). Wide text's tokens set the peak of their build,
/// and chunks must save 15% of it. The count of
/// rows held is what the build says: it cannot see tokens kept on after they
/// are indexed. Each merge holds the reckoning's bounds too.
///
/// "No more" is to within [`PEAK_TOLD_TO`], a thousandth. Where a stage
/// after the tokens sets the peak, the two builds make the same allocations
/// there, and differ only by which thread frees what first: 64 bytes of
/// 181 MB has been seen. Compared to the byte the rule would fail at random.
/// The all-at-once build's own peak has run 2% apart from itself as its
/// indexing stage and encoding tie, which helps nothing here: a thousandth
/// of 1.7 GB is 1.7 MB, against the 42 MB of a chunk of passages' tokens.
///
/// As the reckoning's rule: run optimised, in CI's Test job, as
/// `cargo test --release -p vellev-storage --test flush_memory -- --ignored`.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_merge_holds_a_chunk_of_tokens_at_once_and_its_whole_build_no_more_for_it() {
    let _alone = ALONE.lock().await;
    let mut measured = Vec::new();
    for shape in WHOLE_BUILDS {
        let all = merge_measured(shape, usize::MAX, Gathered::InMemory).await;
        let chunked = merge_measured(shape, AT_ONCE, Gathered::InMemory).await;
        let saved = (all.peak as f64 - chunked.peak as f64) / all.peak as f64;
        let off = |by: usize| (by as f64 - chunked.peak as f64) / chunked.peak as f64 * 100.0;
        eprintln!(
            "a merge of {} rows of {}, {:?} text, held {} bytes at its peak with every row \
             tokenized at once ({} rows' tokens held), {} in chunks ({} rows' tokens held), \
             {:.1}% less, reckoned {} ({:+.0}%), planned {} ({:+.0}%)",
            shape.rows,
            shape.dimensions,
            shape.text,
            all.peak,
            all.tokenized_at_once,
            chunked.peak,
            chunked.tokenized_at_once,
            saved * 100.0,
            chunked.reckoned,
            off(chunked.reckoned),
            chunked.planned,
            off(chunked.planned),
        );
        measured.push((shape, all, chunked, saved));
    }
    for (shape, all, chunked, saved) in measured {
        let rows = shape.rows;
        assert!(
            (AT_ONCE.min(rows / 2)..=AT_ONCE).contains(&chunked.tokenized_at_once),
            "a merge of {rows} rows held {} rows' tokens at once",
            chunked.tokenized_at_once
        );
        assert!(
            chunked.peak as f64 <= all.peak as f64 * (1.0 + PEAK_TOLD_TO),
            "a merge of {rows} rows held {} bytes in chunks, {} tokenizing every row at once",
            chunked.peak,
            all.peak
        );
        if matches!(shape.text, Text::Wide) {
            assert!(
                saved >= MERGE_SAVES_AT_LEAST,
                "a merge of {rows} rows saved {:.1}% of its peak, its tokens setting it",
                saved * 100.0
            );
        }
        within_bounds(
            &format!("{shape:?}"),
            chunked.peak,
            chunked.reckoned,
            chunked.planned,
        );
    }
}

/// A flush and then an open of the rows it wrote.
#[derive(Debug, Clone, Copy)]
struct Built {
    /// How many rows' tokens the flush held at once, and what it held at
    /// its peak.
    flush_tokens: usize,
    flush_peak: usize,
    /// How many of its one segment's rows' tokens the open held at once,
    /// and what it held at its peak.
    open_tokens: usize,
    open_peak: usize,
}

/// A flush of `rows` rows of `dimensions` titled as `text` says, and an open
/// of what it wrote, `at_once` rows' text tokenized at a time.
async fn flush_and_open(rows: usize, dimensions: usize, text: Text, at_once: usize) -> Built {
    let _tokenizing = Tokenizing::at_once(at_once);
    let dir = tempfile::tempdir().unwrap();
    let opened = within(WRITTEN_WITHIN, "the writer opened", on_disk(dir.path()));
    let (cluster, writer) = opened.await;
    let mut random = Random(11);
    let writes = Writes {
        rows,
        dimensions,
        first: 0,
        place: 0,
        text,
        rewriting: None,
        collections: 1,
    };
    let written = async {
        writer
            .commit(vec![collection(0, dimensions)])
            .await
            .unwrap();
        committed(&writer, &mut random, writes).await;
    };
    within(WRITTEN_WITHIN, "the rows written", written).await;
    COUNTING.reset_peak();
    let before = COUNTING.now();
    let flushed = within(MERGED_WITHIN, "the flush ended", writer.flush()).await;
    flushed.unwrap();
    let flush_peak = COUNTING.peak() - before;
    let flush_tokens = writer.last_tokenized_at_once();
    drop(writer);
    COUNTING.reset_peak();
    let before = COUNTING.now();
    let copy = within(MERGED_WITHIN, "the open ended", cluster.open()).await;
    Built {
        flush_tokens,
        flush_peak,
        open_tokens: copy.partition().replayed().tokenized_at_once,
        open_peak: COUNTING.peak() - before,
    }
}

const MB: usize = 1_000_000;

/// The flushes and opens measured, and what each may hold at its peak in
/// chunks: a ceiling, 2% over what was measured, where a chunk's peak
/// repeats to a few hundred kilobytes. A ratio to the all-at-once arm would
/// carry that arm's spread of a tenth, and leave room for tokens kept on:
/// a chunk of passages' tokens is 42 MB, past each of these.
const FLUSHED_AND_OPENED: [(usize, usize, Text, usize, usize); 3] = [
    (100_000, WIDE, Text::Passage, 868 * MB, 471 * MB),
    (200_000, WIDE, Text::Passage, 1_727 * MB, 917 * MB),
    (CHUNKED, NARROW, Text::Wide, 385 * MB, 386 * MB),
];

/// M1-R5. A flush and an open tokenize a chunk at a time, as a merge does,
/// each of an open's segments its own chunk, and hold no more than their
/// ceilings. An open encodes nothing, so its peak is the stage that indexes
/// its rows: the allocator's count of what the count of rows above takes on
/// trust, at passages as at Wide text. What an open saves is each segment's,
/// and each of those it loads at once holds its own chunk.
///
/// As the reckoning's rule: run optimised, in CI's Test job, as
/// `cargo test --release -p vellev-storage --test flush_memory -- --ignored`.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_flush_and_an_open_hold_a_chunk_of_tokens_at_once_and_an_open_saves_them() {
    let _alone = ALONE.lock().await;
    let mut measured = Vec::new();
    for (rows, dimensions, text, flush_at_most, open_at_most) in FLUSHED_AND_OPENED {
        let all = flush_and_open(rows, dimensions, text, usize::MAX).await;
        let chunked = flush_and_open(rows, dimensions, text, AT_ONCE).await;
        let saved = |all: usize, chunked: usize| (all as f64 - chunked as f64) / all as f64 * 100.0;
        eprintln!(
            "{rows} rows of {dimensions}, {text:?} text: a flush held {} bytes at its peak with \
             every row tokenized at once, {} in chunks, {:.1}% less; an open {}, {}, {:.1}% less",
            all.flush_peak,
            chunked.flush_peak,
            saved(all.flush_peak, chunked.flush_peak),
            all.open_peak,
            chunked.open_peak,
            saved(all.open_peak, chunked.open_peak),
        );
        measured.push((rows, all, chunked, flush_at_most, open_at_most));
    }
    for (rows, all, chunked, flush_at_most, open_at_most) in measured {
        assert_eq!(all.flush_tokens, rows, "the flush tokenized all at once");
        assert_eq!(all.open_tokens, rows, "the open tokenized all at once");
        assert!(
            (1..=AT_ONCE).contains(&chunked.flush_tokens),
            "a flush of {rows} rows held {} rows' tokens at once",
            chunked.flush_tokens
        );
        assert!(
            (1..=AT_ONCE).contains(&chunked.open_tokens),
            "an open of {rows} rows held {} rows' tokens at once",
            chunked.open_tokens
        );
        assert!(
            chunked.flush_peak <= flush_at_most,
            "a flush of {rows} rows held {}, past {flush_at_most}",
            chunked.flush_peak
        );
        assert!(
            chunked.open_peak <= open_at_most,
            "an open of {rows} rows held {}, past {open_at_most}",
            chunked.open_peak
        );
    }
}

/// Rows in memory to flush: how many, of how many dimensions, what they
/// hold, how many collections they go to, and what else is so of them.
type Unflushed = (usize, usize, Text, usize, So);

/// What else is so of rows in memory to flush.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum So {
    /// Nothing else.
    Plain,
    /// This many of the first written are then deleted, dead in memory.
    Dead(usize),
    /// As many rows again go to a second collection and are all deleted:
    /// the dead lie in one collection and the live in the other.
    AnotherDead,
    /// Past this many rows a flush's segment is clustered.
    Clustered(usize),
    /// A flush before, of as many rows, during which these were written:
    /// what is measured is the second flush.
    Second,
}

/// The rows at a tenant's backlog, four flushes' worth, as a node's default
/// settings have it.
const BACKLOG: usize = 200_000;

/// The flushes the reckoning is held to: of the shapes the merges are (M3's
/// R9), each held in memory whole, and one at the backlog.
const FLUSHED: [Unflushed; 27] = [
    (FEWER, WIDE, Text::Short, 1, So::Plain),
    (MORE, WIDE, Text::Short, 1, So::Plain),
    (FEWER, NARROW, Text::Short, 1, So::Plain),
    (MORE, NARROW, Text::Short, 1, So::Plain),
    (TEXTS, NARROW, Text::Unique, 1, So::Plain),
    (TEXTS, WIDE, Text::Unique, 1, So::Plain),
    (TEXTS, NARROW, Text::LongUnique, 1, So::Plain),
    (TEXTS, NARROW, Text::Wide, 1, So::Plain),
    (TEXTS, NARROW, Text::Few, 1, So::Plain),
    (FEWER, NARROW, Text::Short, 1, So::Dead(FEWER / 2)),
    (7_000, WIDE, Text::Short, 1, So::AnotherDead),
    (MORE, WIDE, Text::Short, 1, So::Clustered(5_000)),
    (TRAINED, WIDE, Text::Short, 1, So::Clustered(5_000)),
    (MORE, WIDE, Text::Short, 1, So::Second),
    (TEXTS, NARROW, Text::Unique, 1, So::Second),
    // Few tokens in the dictionary, and many in the rows.
    (CHUNKED, NARROW, Text::Few, 1, So::Plain),
    // Long documents written together, whose tokens one chunk holds all of.
    (
        CHUNKED_MORE,
        NARROW,
        Text::Block {
            from: CHUNKED_MORE - AT_ONCE,
            to: CHUNKED_MORE,
            words: 1_600,
            short: true,
            unfiltered: true,
        },
        1,
        So::Plain,
    ),
    (CHUNKED, NARROW, Text::Passage, 1, So::Plain),
    (CHUNKED, WIDE, Text::Passage, 1, So::Plain),
    (CHUNKED, NARROW, Text::Even, 1, So::Plain),
    (TEXTS, NARROW, Text::Bodied, 1, So::Plain),
    (15_000, WIDE, Text::Short, 3, So::Plain),
    (40_000, WIDE, Text::Short, 8, So::Plain),
    (FEWER, NARROW, Text::Properties(WIDEST_SCHEMA), 1, So::Plain),
    (FEWER, NARROW, Text::Properties(12), 1, So::Plain),
    (FEWER, NARROW, Text::Tags(12), 1, So::Plain),
    (BACKLOG, WIDE, Text::Short, 1, So::Plain),
];

/// What a flush of `of` holds at its peak beyond the rows in memory it
/// writes, and what it was reckoned to hold.
async fn flush_reckoned(of: Unflushed) -> (usize, usize) {
    let (rows, dimensions, text, collections, so) = of;
    let dir = tempfile::tempdir().unwrap();
    let opened = within(WRITTEN_WITHIN, "the writer opened", on_disk(dir.path()));
    let (_cluster, writer) = opened.await;
    let builds = vellev_storage::MergeBuilds::new(1);
    let mut writer = writer.merging_among(builds.clone());
    if let So::Clustered(clustered_above) = so {
        writer = writer.merging_with(vellev_storage::Merging {
            clustered_above,
            ..vellev_storage::Merging::default()
        });
    }
    let writer = std::sync::Arc::new(writer);
    let mut random = Random(7);
    let mut writes = Writes {
        rows,
        dimensions,
        first: 0,
        place: 0,
        text,
        rewriting: None,
        collections,
    };
    let written = async {
        let of_dead = usize::from(so == So::AnotherDead);
        let create = (0..collections + of_dead).map(|of| collection(of, dimensions));
        writer.commit(create.collect()).await.unwrap();
        let mut flushing = None;
        if so == So::Second {
            committed(&writer, &mut random, writes).await;
            builds.hold(Some(vellev_storage::Holding::FlushUntilStopped));
            let first = writer.clone();
            flushing = Some(tokio::spawn(async move { first.flush().await }));
            while builds.held() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            writes.first = rows;
        }
        committed(&writer, &mut random, writes).await;
        if let Some(flushing) = flushing {
            builds.hold(None);
            flushing.await.unwrap().unwrap();
        }
        let mut dead = Vec::new();
        if let So::Dead(many) = so {
            dead.extend((0..many).map(|n| (docs(n % collections), writes.id(n))));
        }
        if so == So::AnotherDead {
            // Its own ids, past the others'.
            let other = Writes {
                first: rows,
                collections: 1,
                ..writes
            };
            let commit = (rows..2 * rows).map(|n| Mutation::Upsert {
                collection: docs(collections),
                id: other.id(n),
                properties: text.properties(n, n, &mut random),
                vector: Some(random.vector(dimensions)),
                only_if_version: None,
            });
            for commit in commit.collect::<Vec<_>>().chunks(500) {
                writer.commit(commit.to_vec()).await.unwrap();
            }
            dead.extend((rows..2 * rows).map(|n| (docs(collections), other.id(n))));
        }
        for dead in dead.chunks(500) {
            let delete = dead.iter().map(|(collection, id)| Mutation::Delete {
                collection: collection.clone(),
                id: *id,
                only_if_version: None,
            });
            writer.commit(delete.collect()).await.unwrap();
        }
    };
    within(WRITTEN_WITHIN, "the rows written", written).await;
    count_settled().await;
    COUNTING.reset_peak();
    let before = COUNTING.now();
    stages::arm(before);
    let flushed = within(MERGED_WITHIN, "the flush ended", writer.flush()).await;
    stages::report();
    flushed.unwrap();
    (COUNTING.peak() - before, builds.last_flush_reckoned())
}

/// M9-R1. A flush's reckoning is within 30% of what it holds at its peak
/// beyond the rows in memory it writes.
///
/// As the merges' rule: run optimised, in CI's Test job.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_flush_reckons_what_it_holds_at_its_peak_within_thirty_percent() {
    let _alone = ALONE.lock().await;
    let mut measured = Vec::new();
    for of in FLUSHED {
        let (peak, reckoned) = flush_reckoned(of).await;
        let off = (reckoned as f64 - peak as f64) / peak as f64;
        eprintln!(
            "a flush of {of:?} held {peak} bytes at its peak, reckoned {reckoned} ({:+.0}%)",
            off * 100.0
        );
        measured.push((of, peak, reckoned, off));
    }
    for (of, peak, reckoned, off) in measured {
        assert!(
            off.abs() <= 0.3,
            "a flush of {of:?} reckoned {reckoned} bytes, held {peak} at its peak: {:+.0}%",
            off * 100.0
        );
    }
}

/// A backup store that notes the most held when it is first written to: by
/// then a backup has been planned, and nothing of it copied.
#[derive(Debug)]
struct Planned {
    inner: Arc<dyn Blobs>,
    peak: AtomicUsize,
}

#[async_trait::async_trait]
impl Blobs for Planned {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        let peak = COUNTING.peak();
        let _ = self
            .peak
            .compare_exchange(0, peak, Ordering::SeqCst, Ordering::SeqCst);
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

struct Holding;

#[async_trait::async_trait]
impl Held for Holding {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    fn still(&self) -> bool {
        true
    }
}

/// The most held planning a backup of `commits` commits of 1,000 rows of
/// [`WIDE`] vectors each, none of them flushed.
async fn planning(commits: usize) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let (cluster, writer) = on_disk(dir.path()).await;
    writer.commit(vec![collection(0, WIDE)]).await.unwrap();
    for commit in 0..commits {
        let rows = (0..1_000)
            .map(|row| Mutation::Upsert {
                collection: docs(0),
                id: ObjectId(uuid::Uuid::from_u128((commit * 1_000 + row) as u128)),
                properties: Map::new(),
                vector: Some(vec![0.5; WIDE]),
                only_if_version: None,
            })
            .collect();
        writer.commit(rows).await.unwrap();
    }
    drop(writer);
    let identity = cluster.coordinator.identity(&cluster.key.tenant).await;
    let owner = Owner::new(
        &cluster.key.tenant,
        identity.unwrap().unwrap(),
        cluster.coordinator.cluster().await.unwrap(),
    );
    let store = Arc::new(Planned {
        inner: Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        ))),
        peak: AtomicUsize::new(0),
    });
    let backups = Backups::new(store.clone());
    let before = COUNTING.now();
    COUNTING.reset_peak();
    backups
        .copy(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner,
            std::slice::from_ref(&cluster.key),
            &Holding,
        )
        .await
        .unwrap()
        .expect("a partition that committed is backed up");
    store.peak.load(Ordering::SeqCst).saturating_sub(before)
}

#[tokio::test]
async fn planning_a_backup_holds_the_rows_of_one_unflushed_commit_at_a_time() {
    let _alone = ALONE.lock().await;
    let fewer = planning(4).await;
    let more = planning(12).await;
    println!("held planning: {fewer} bytes of 4 commits, {more} of 12");
    // Eight more commits are eight times 3 MiB of vectors and more.
    assert!(
        more < fewer + 4 * 1024 * 1024,
        "planning holds more the more is unflushed: {fewer} then {more}"
    );
}

/// A tenant's store that counts what is asked of it, and may never answer.
#[derive(Debug)]
struct Asking {
    inner: Arc<dyn Blobs>,
    answers: bool,
    asked: AtomicUsize,
}

#[async_trait::async_trait]
impl Blobs for Asking {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        if !self.answers {
            std::future::pending::<()>().await;
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_backup_being_planned_holds_a_place() {
    let _alone = ALONE.lock().await;
    let mut clusters = Vec::new();
    for answers in [false, true] {
        let cluster = Cluster::new().await;
        let writer = cluster.writer().await;
        writer.commit(vec![create("notes")]).await.unwrap();
        let identity = cluster.coordinator.identity(&cluster.key.tenant).await;
        let owner = Owner::new(
            &cluster.key.tenant,
            identity.unwrap().unwrap(),
            cluster.coordinator.cluster().await.unwrap(),
        );
        let asking = Arc::new(Asking {
            inner: cluster.blobs.clone(),
            answers,
            asked: AtomicUsize::new(0),
        });
        clusters.push((cluster, owner, asking));
    }
    let store: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let backups = Backups::new(store).copying_in(Places::new(1));
    let copy = |at: usize| {
        let (cluster, owner, asking) = &clusters[at];
        let primary: Arc<dyn Blobs> = asking.clone();
        let backups = &backups;
        async move {
            backups
                .copy(
                    &primary,
                    cluster.coordinator.as_ref(),
                    owner,
                    std::slice::from_ref(&cluster.key),
                    &Holding,
                )
                .await
        }
    };
    let mut stuck = Box::pin(copy(0));
    let mut waiting = Box::pin(copy(1));
    tokio::select! {
        biased;
        done = &mut stuck => panic!("its store never answers: {done:?}"),
        done = &mut waiting => panic!("planned beside another, with one place: {done:?}"),
        () = tokio::time::sleep(Duration::from_millis(500)) => {}
    }
    assert_eq!(clusters[1].2.asked.load(Ordering::SeqCst), 0);
    drop(stuck);
    let done = tokio::time::timeout(Duration::from_secs(30), waiting).await;
    assert!(done.expect("the place was given back").unwrap().is_some());
}

/// A clean walks the chain of checkpoints, each of which holds every
/// answer remembered when it was made. It needs only the files each lists,
/// so what it holds must not grow by a whole checkpoint for every one it
/// passes (DW-1052).
#[tokio::test]
async fn a_clean_does_not_hold_the_checkpoints_it_has_walked() {
    use vellev_storage::{Batch, Embedded};

    const CHECKPOINTS: usize = 20;
    const ANSWERS: usize = 2_000;
    let _alone = ALONE.lock().await;
    let mut cluster = Cluster::new().await;
    let observed = cluster.observed();
    cluster.blobs = observed.clone();
    let writer = cluster.writer().await;
    writer
        .commit(vec![Mutation::CreateCollection(Box::new(schema("notes")))])
        .await
        .unwrap();
    for round in 0..CHECKPOINTS {
        // A request answered with many outcomes and changing nothing, and a
        // row for the flush to write.
        let absent = (0..ANSWERS).map(|_| Mutation::Delete {
            collection: name("notes"),
            id: id(200),
            only_if_version: None,
        });
        let request = Batch {
            request: Some(RequestId::generate()),
            mutations: absent.collect(),
        };
        let upsert = Batch {
            request: None,
            mutations: vec![Mutation::Upsert {
                collection: name("notes"),
                id: id(round as u8),
                properties: Map::new(),
                vector: Some(vec![1.0, 2.0]),
                only_if_version: None,
            }],
        };
        writer
            .commit_batches(vec![request, upsert], Embedded::new())
            .await
            .unwrap();
        writer.flush().await.unwrap();
    }
    observed.fetched();
    COUNTING.reset_peak();
    let before = COUNTING.now();
    // Every file is younger than this, so the walk goes the whole chain.
    let deleted = writer.clean(Duration::from_secs(3600)).await.unwrap();
    let held = COUNTING.peak() - before;
    assert_eq!(deleted, 0);
    let walked = observed.fetched().len();
    assert!(walked >= CHECKPOINTS, "the walk read {walked} files");
    println!("a clean of {CHECKPOINTS} checkpoints held {held} bytes");
    // The last checkpoint alone decodes to some 1.3 MB of outcomes; all of
    // them together to some 13 MB.
    assert!(held < 5 << 20, "a clean held {held} bytes");
}

/// VEL-84: a repair, which builds the index file a segment lacks, holds at
/// its peak no more than 30% past what it was reckoned to. Both are printed,
/// to set the reckoning by.
#[tokio::test]
async fn a_repair_holds_at_its_peak_what_it_reckons() {
    let _alone = ALONE.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let opened = within(WRITTEN_WITHIN, "the writer opened", on_disk(dir.path()));
    let (cluster, writer) = opened.await;
    let merging = || vellev_storage::Merging {
        clustered_above: 1_000,
        ..vellev_storage::Merging::default()
    };
    let writer = writer.merging_with(merging());
    let mut random = Random(13);
    let writes = Writes {
        rows: TRAINED,
        dimensions: WIDE,
        first: 0,
        place: 0,
        text: Text::Short,
        rewriting: None,
        collections: 1,
    };
    let written = async {
        writer.commit(vec![collection(0, WIDE)]).await.unwrap();
        committed(&writer, &mut random, writes).await;
        writer.flush().await.unwrap();
    };
    within(WRITTEN_WITHIN, "the rows written and flushed", written).await;
    drop(writer);

    let files = cluster.blobs.list("").await.unwrap();
    let index = files
        .iter()
        .find(|file| file.key.ends_with(".index"))
        .expect("a clustered index");
    let mut bytes = cluster.blobs.get(&index.key).await.unwrap().to_vec();
    *bytes.last_mut().unwrap() ^= 0xff;
    cluster.blobs.put(&index.key, bytes.into()).await.unwrap();

    let builds = vellev_storage::MergeBuilds::new(1);
    let writer = cluster
        .writer()
        .await
        .merging_with(merging())
        .merging_among(builds.clone());
    assert_eq!(writer.partition().figures().index_missing, 1);
    count_settled().await;
    COUNTING.reset_peak();
    let before = COUNTING.now();
    let repair = writer.indexes_pass(&|| false);
    let repaired = within(MERGED_WITHIN, "the repair ended", repair).await;
    repaired.unwrap().expect("an index file committed");
    let (peak, reckoned) = (COUNTING.peak() - before, builds.last_planned());
    println!("a repair reckoned {reckoned} bytes, held {peak} at its peak");
    assert!(
        peak as f64 <= reckoned as f64 * 1.3,
        "a repair reckoned {reckoned} bytes, held {peak} at its peak"
    );
}

/// The longest run of bytes anywhere in a body: what serializing it holds
/// beside the frame, as a column or a vector is made into bytes to be
/// written.
struct Longest(usize);

impl<'de> serde::Deserialize<'de> for Longest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Longest(0))
    }
}

impl<'de> serde::de::Visitor<'de> for Longest {
    type Value = Longest;

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str("anything")
    }

    fn visit_bytes<E>(self, bytes: &[u8]) -> Result<Longest, E> {
        Ok(Longest(bytes.len()))
    }

    fn visit_str<E>(self, _: &str) -> Result<Longest, E> {
        Ok(self)
    }

    fn visit_bool<E>(self, _: bool) -> Result<Longest, E> {
        Ok(self)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Longest, E> {
        Ok(self)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Longest, E> {
        Ok(self)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Longest, E> {
        Ok(self)
    }

    fn visit_unit<E>(self) -> Result<Longest, E> {
        Ok(self)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Longest, A::Error> {
        let mut longest = 0;
        while let Some(of) = seq.next_element::<Longest>()? {
            longest = longest.max(of.0);
        }
        Ok(Longest(longest))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Longest, A::Error> {
        let mut longest = 0;
        while let Some((key, value)) = map.next_entry::<Longest, Longest>()? {
            longest = longest.max(key.0).max(value.0);
        }
        Ok(Longest(longest))
    }
}

/// What framing `value` holds, held to the frame once and what serializing
/// it holds beside, with a twentieth and 64 KiB to spare: the frame's
/// length.
fn encoded_once<T: serde::Serialize>(what: &str, kind: Kind, value: &T) -> usize {
    COUNTING.reset_peak();
    let before = COUNTING.now();
    let frame = format::encode_as(kind, format::FORMAT_VERSION, value).unwrap();
    let held = COUNTING.peak() - before;
    // Past the header: magic, kind, version, length and checksum.
    let longest = rmp_serde::from_slice::<Longest>(&frame[19..]).unwrap().0;
    let allowed = frame.len() + frame.len() / 20 + (64 << 10) + longest;
    eprintln!(
        "{what}: a frame of {} bytes held {held} as it was encoded, {:.2} times it",
        frame.len(),
        held as f64 / frame.len() as f64
    );
    assert!(
        held <= allowed,
        "{what}: a frame of {} bytes held {held} as it was encoded, over {allowed}",
        frame.len()
    );
    frame.len()
}

/// A segment, a log, a checkpoint and an index file are each held once as
/// they are framed: at sizes either side of a power of two, where a body
/// grown by doubling holds most and least.
///
/// As the rules above: run optimised, in CI's Test job.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_file_is_held_once_as_it_is_encoded() {
    use vellev_core::{Distance, Object};
    use vellev_index::clustered::ClusteredIndex;
    use vellev_storage::format::Op;
    let _alone = ALONE.lock().await;
    let text = |n: u32| BTreeMap::from([("body".to_string(), Value::Text(format!("{n:01000}")))]);
    let row = |n: u32, vector: Option<Vec<f32>>, properties| Object {
        id: ObjectId(uuid::Uuid::from_u128(u128::from(n))),
        properties,
        vector,
    };
    let either_side = |what: &str, sizes: [usize; 2]| {
        let [under, over] = sizes;
        assert!(
            under < 1 << 20 && over > 1 << 20,
            "{what}: {sizes:?} do not straddle 1 MiB"
        );
    };
    let segments = [900, 1_100].map(|rows| {
        let file = SegmentFile {
            position: LogPosition(1),
            rows: (0..rows)
                .map(|n| Row {
                    collection: CollectionId(0),
                    object: row(n, None, text(n)),
                })
                .collect(),
            tombstones: vec![],
        };
        encoded_once("a segment", Kind::Segment, &file)
    });
    either_side("segments", segments);
    let logs = [300, 360].map(|rows| {
        let log = LogSegment {
            position: LogPosition(1),
            prev: None,
            ops: (0..rows)
                .map(|n| Op::Upsert {
                    collection: CollectionId(0),
                    object: row(n, Some(vec![n as f32; WIDE]), BTreeMap::new()),
                })
                .collect(),
            answered: vec![],
        };
        encoded_once("a log", Kind::Log, &log)
    });
    either_side("logs", logs);
    let checkpoints = [1_000, 1_100].map(|logs| {
        let manifest = Manifest {
            position: LogPosition(1),
            prev: None,
            next_collection_id: 1,
            collections: vec![],
            left_out: vec![],
            segments: vec![],
            replay: (0..logs).map(|n| format!("{n:01000}")).collect(),
            replay_after: LogPosition(0),
            answered: vec![],
        };
        encoded_once("a checkpoint", Kind::Manifest, &manifest)
    });
    either_side("checkpoints", checkpoints);
    for rows in [5_000, 12_000] {
        let vectors: Vec<Vec<f32>> = (0..rows)
            .map(|n| {
                (0..WIDE)
                    .map(|at| ((n * 31 + at * 17) % 97) as f32 / 97.0 - 0.5)
                    .collect()
            })
            .collect();
        let of: Vec<(u32, &[f32])> = (0u32..).zip(vectors.iter().map(Vec::as_slice)).collect();
        let file = SegmentIndex {
            segment: "k".into(),
            vectors: vec![(
                CollectionId(0),
                Arc::new(ClusteredIndex::build(Distance::Cosine, &of).unwrap()),
            )],
        };
        encoded_once("an index", Kind::Index, &file);
    }
    let one = Random(11).vector(WIDE);
    let of: Vec<(u32, &[f32])> = (0..20_000).map(|n| (n, one.as_slice())).collect();
    let file = SegmentIndex {
        segment: "k".into(),
        vectors: vec![(
            CollectionId(0),
            Arc::new(ClusteredIndex::build(Distance::Cosine, &of).unwrap()),
        )],
    };
    encoded_once("an index of one cluster", Kind::Index, &file);
}

/// Scratch: each stage of the merges and flushes a run measured, with what
/// the large allocations live at its peak are and where they were taken.
mod stages {
    use std::backtrace::Backtrace;
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    use super::COUNTING;

    /// The least an allocation is to be told apart.
    const LEAST: usize = 128 * 1024;
    const SLOTS: usize = 2048;
    /// How much further a stage's peak must go before what is live is
    /// copied again.
    const STEP: usize = 256 * 1024;

    #[derive(Clone, Copy)]
    struct Slot {
        ptr: usize,
        size: usize,
        taken: Option<&'static Backtrace>,
    }

    const EMPTY: Slot = Slot {
        ptr: 0,
        size: 0,
        taken: None,
    };

    struct Table {
        live: [Slot; SLOTS],
        at_peak: [Slot; SLOTS],
        copied_at: usize,
        /// Large allocations there was no slot for.
        lost: usize,
    }

    static TABLE: Mutex<Table> = Mutex::new(Table {
        live: [EMPTY; SLOTS],
        at_peak: [EMPTY; SLOTS],
        copied_at: 0,
        lost: 0,
    });
    static ARMED: AtomicBool = AtomicBool::new(false);
    static WANTED: AtomicBool = AtomicBool::new(false);
    static SCENARIO: Mutex<String> = Mutex::new(String::new());

    struct Stage {
        peak: usize,
        after: usize,
        large: Vec<(usize, &'static Backtrace)>,
    }

    #[derive(Default)]
    struct Run {
        before: usize,
        stages: Vec<(String, Stage)>,
        notes: BTreeMap<String, usize>,
    }

    static RUN: Mutex<Option<Run>> = Mutex::new(None);

    thread_local! {
        static INSIDE: Cell<bool> = const { Cell::new(false) };
    }

    /// Whether this thread is doing the measurement's own work, which is
    /// neither counted nor told apart.
    pub fn inside() -> bool {
        INSIDE.with(Cell::get)
    }

    fn apart<R>(work: impl FnOnce() -> R) -> R {
        let was = INSIDE.with(|inside| inside.replace(true));
        let done = work();
        INSIDE.with(|inside| inside.set(was));
        done
    }

    pub fn took(ptr: *mut u8, size: usize, now: usize) {
        if !ARMED.load(Ordering::SeqCst) || inside() {
            return;
        }
        apart(|| {
            let taken = (size >= LEAST).then(|| &*Box::leak(Box::new(Backtrace::force_capture())));
            let mut table = TABLE.lock().unwrap();
            if taken.is_some() {
                match table.live.iter().position(|slot| slot.ptr == 0) {
                    Some(free) => {
                        table.live[free] = Slot {
                            ptr: ptr as usize,
                            size,
                            taken,
                        }
                    }
                    None => table.lost += 1,
                }
            }
            if now >= table.copied_at + STEP {
                table.copied_at = now;
                let Table { live, at_peak, .. } = &mut *table;
                at_peak.copy_from_slice(live);
            }
        });
    }

    pub fn gave(ptr: *mut u8, size: usize) {
        if size < LEAST || !ARMED.load(Ordering::SeqCst) {
            return;
        }
        apart(|| {
            let mut table = TABLE.lock().unwrap();
            let held = |slot: &&mut Slot| slot.ptr == ptr as usize && slot.size == size;
            if let Some(slot) = table.live.iter_mut().find(held) {
                *slot = EMPTY;
            }
        });
    }

    /// End the stage running now under `name`.
    fn end(run: &mut Run, name: String) {
        let mut table = TABLE.lock().unwrap();
        let peak = COUNTING.peak().saturating_sub(run.before);
        let after = COUNTING.now().saturating_sub(run.before);
        let large = table
            .at_peak
            .iter()
            .filter_map(|slot| slot.taken.map(|taken| (slot.size, taken)))
            .collect();
        let stage = Stage { peak, after, large };
        match run.stages.iter_mut().find(|(at, _)| *at == name) {
            Some((_, most)) if most.peak >= stage.peak => {}
            Some((_, most)) => *most = stage,
            None => run.stages.push((name, stage)),
        }
        COUNTING.reset_peak();
        table.copied_at = COUNTING.now();
        let Table { live, at_peak, .. } = &mut *table;
        at_peak.copy_from_slice(live);
    }

    fn told(ends_a_stage: bool, line: &dyn Fn() -> String) {
        if !ARMED.load(Ordering::SeqCst) {
            return;
        }
        apart(|| {
            let line = line();
            if let Some(run) = RUN.lock().unwrap().as_mut() {
                match ends_a_stage {
                    true => end(run, line),
                    false => *run.notes.entry(line).or_default() += 1,
                }
            }
        });
    }

    /// Measure, by stage, what the helpers arm from now on, as `scenario`.
    pub fn want(scenario: String) {
        apart(|| {
            let _ = vellev_storage::probe::SINK.set(told);
            *SCENARIO.lock().unwrap() = scenario.clone();
        });
        drop(scenario);
        WANTED.store(true, Ordering::SeqCst);
    }

    pub fn arm(before: usize) {
        if !WANTED.load(Ordering::SeqCst) {
            return;
        }
        apart(|| {
            let mut table = TABLE.lock().unwrap();
            table.live.fill(EMPTY);
            table.at_peak.fill(EMPTY);
            table.copied_at = before;
            table.lost = 0;
            *RUN.lock().unwrap() = Some(Run {
                before,
                ..Run::default()
            });
        });
        ARMED.store(true, Ordering::SeqCst);
    }

    /// The first frames of `taken` that say whose it is.
    fn site(taken: &Backtrace) -> String {
        let text = taken.to_string();
        let names: Vec<&str> = text
            .lines()
            .map(str::trim)
            .filter_map(|line| line.split_once(": ").map(|(_, name)| name))
            .collect();
        let ours: Vec<&str> = names
            .iter()
            .copied()
            .filter(|name| name.contains("vellev") || name.contains("object_store"))
            .filter(|name| !name.contains("flush_memory"))
            .take(5)
            .collect();
        match ours.is_empty() {
            false => ours.join(" < "),
            true => names
                .iter()
                .copied()
                .filter(|name| {
                    !["flush_memory::", "backtrace", "__rust", "alloc::"]
                        .iter()
                        .any(|ours| name.contains(ours))
                })
                .take(12)
                .collect::<Vec<_>>()
                .join(" < "),
        }
    }

    pub fn report() {
        if !WANTED.load(Ordering::SeqCst) {
            return;
        }
        apart(|| {
            let mut run = RUN.lock().unwrap().take().expect("armed");
            end(&mut run, "committed and adopted".into());
            ARMED.store(false, Ordering::SeqCst);
            let scenario = SCENARIO.lock().unwrap().clone();
            let most = run
                .stages
                .iter()
                .map(|(_, stage)| stage.peak)
                .max()
                .unwrap();
            println!("TOTAL {scenario} {most}");
            println!("LOST {scenario} {}", TABLE.lock().unwrap().lost);
            for (note, times) in &run.notes {
                println!("NOTE {scenario} x{times} {note}");
            }
            for (name, stage) in &run.stages {
                let large: usize = stage.large.iter().map(|(size, _)| size).sum();
                println!(
                    "STAGE {scenario} | to {name} | peak {} | after {} | large {large}",
                    stage.peak, stage.after
                );
                // Only those near the run's peak are worth their lines.
                if stage.peak + 40_000_000 < most {
                    continue;
                }
                let mut by_site: BTreeMap<String, (usize, usize)> = BTreeMap::new();
                for (size, taken) in &stage.large {
                    let of = by_site.entry(site(taken)).or_default();
                    *of = (of.0 + size, of.1 + 1);
                }
                for (site, (bytes, count)) in by_site {
                    println!("ALLOC {scenario} | to {name} | {bytes} in {count} | {site}");
                }
            }
        });
    }
}

/// Scratch: merges gathered in memory and on disk, and flushes of the same
/// rows, stage by stage.
#[tokio::test(flavor = "current_thread")]
#[ignore = "a measurement, on a scratch branch"]
async fn measure_stages() {
    let _alone = ALONE.lock().await;
    for rows in [20_000, 100_000, 200_000] {
        for (what, gathered) in [
            ("merge-in-memory", Gathered::InMemory),
            ("merge-on-disk", Gathered::OnDisk),
        ] {
            stages::want(format!("{what} {rows}"));
            let shape = Shape::of(rows, WIDE, Text::Passage);
            merge_measured(shape, vellev_storage::TOKENIZED_AT_ONCE, gathered).await;
        }
    }
    for rows in [100_000, 200_000] {
        stages::want(format!("flush {rows}"));
        flush_reckoned((rows, WIDE, Text::Passage, 1, So::Plain)).await;
    }
}
