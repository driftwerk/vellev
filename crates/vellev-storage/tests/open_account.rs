//! M6-R2 (node memory note, M6b): an open's account says what the open
//! holds, never under it and within 30% over, at every allocation the open
//! makes. What it holds is counted here over the whole process, so that a
//! thread the account misses shows.

mod common;

use std::alloc::{GlobalAlloc, Layout};
use std::io::{Read, Seek};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicPtr, Ordering};
use std::sync::Arc;

use common::shapes::*;
use common::*;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tikv_jemallocator::{usable_size, Jemalloc};
use vellev_storage::account::{self, Account};
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::coordinator::PostgresCoordinator;
use vellev_storage::{Follower, Merging, Mutation, Writer};

/// What every account starts at, for what is made elsewhere and only freed
/// or kept here.
const FLOOR: isize = 64 * 1024;

/// Counts the process's bytes, at the sizes jemalloc gives out, as a node's
/// allocator does, and at each allocation and free holds the
/// account under watch to them.
struct Watching;

/// Held across an allocation and its counting, so that no other thread's is
/// seen half told. A spin, as an allocator must not allocate.
static HELD: AtomicBool = AtomicBool::new(false);
static ACTUAL: AtomicIsize = AtomicIsize::new(0);
/// The most opens watched at once.
const AT_ONCE: usize = 8;
static WATCHED: [AtomicPtr<Account>; AT_ONCE] =
    [const { AtomicPtr::new(std::ptr::null_mut()) }; AT_ONCE];
/// The process's bytes as the watch began.
static BEFORE: AtomicIsize = AtomicIsize::new(0);
/// The furthest the account has been under, and past 30% over.
static UNDER: AtomicIsize = AtomicIsize::new(0);
static OVER: AtomicIsize = AtomicIsize::new(0);
static MOST: AtomicIsize = AtomicIsize::new(0);

fn counted(make: impl FnOnce() -> isize) {
    while HELD.swap(true, Ordering::Acquire) {
        std::hint::spin_loop();
    }
    let by = make();
    let actual = ACTUAL.fetch_add(by, Ordering::Relaxed) + by - BEFORE.load(Ordering::Relaxed);
    account::note(by);
    let (mut said, mut pending, mut floors) = (0, 0, 0);
    for account in &WATCHED {
        // SAFETY: the watch is taken down before the account it names goes.
        if let Some(account) = unsafe { account.load(Ordering::Relaxed).as_ref() } {
            floors += FLOOR;
            let (held, owed) = account.covered();
            said += held + FLOOR;
            pending += owed;
        }
    }
    if floors > 0 {
        UNDER.fetch_max(actual - said - pending, Ordering::Relaxed);
        // Each account starts at its floor, so each is allowed it.
        OVER.fetch_max(said - actual * 13 / 10 - floors, Ordering::Relaxed);
        MOST.fetch_max(actual, Ordering::Relaxed);
    }
    HELD.store(false, Ordering::Release);
}

// SAFETY: every call goes to jemalloc as it came.
unsafe impl GlobalAlloc for Watching {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let mut at = std::ptr::null_mut();
        counted(|| {
            // SAFETY: as the caller gave it; sized only where one was given.
            unsafe {
                at = Jemalloc.alloc(layout);
                match at.is_null() {
                    true => 0,
                    false => usable_size(at) as isize,
                }
            }
        });
        at
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        counted(|| {
            // SAFETY: as the caller gave it; its size asked while it is there.
            unsafe {
                let size = usable_size(at) as isize;
                Jemalloc.dealloc(at, layout);
                -size
            }
        });
    }
}

#[global_allocator]
static WATCHING: Watching = Watching;

/// One rule at a time: the count is the whole process's.
static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Debug, Clone, Copy)]
enum Rows {
    Test(Text),
    Like(Like),
}

/// Rows, their dimensions and their shape: VEL-11's, then Driftwerk's.
const SHAPES: &[(usize, usize, Rows)] = &[
    (20_000, 768, Rows::Test(Text::Short)),
    (20_000, 8, Rows::Test(Text::Short)),
    (80_000, 8, Rows::Test(Text::Short)),
    (10_000, 8, Rows::Test(Text::Unique)),
    (20_000, 8, Rows::Test(Text::Wide)),
    (20_000, 768, Rows::Test(Text::Passage)),
    (20_000, 8, Rows::Test(Text::Few)),
    (20_000, 8, Rows::Test(Text::Bodied)),
    (20_000, 8, Rows::Test(Text::Properties(30))),
    (20_000, 8, Rows::Test(Text::Tags(100))),
    (10_000, 8, Rows::Test(Text::LongUnique)),
    (20_000, 768, Rows::Like(Like::Memories)),
    (5_000, 768, Rows::Like(Like::Artifacts)),
    (20_000, 768, Rows::Like(Like::CodeEntities)),
    (20_000, 768, Rows::Like(Like::CodeSummaries)),
];

/// Write `count` rows of the shape, flushed into `segments` segments.
async fn written(writer: &Writer, count: usize, dimensions: usize, shape: Rows, segments: usize) {
    let created = match shape {
        Rows::Test(_) => collection(0, dimensions),
        Rows::Like(like) => like.collection(0, dimensions),
    };
    writer.commit(vec![created]).await.unwrap();
    let mut random = Random(7);
    let each = count / segments;
    for part in 0..segments {
        for batch in (part * each..(part + 1) * each).step_by(500) {
            let commit = (batch..(batch + 500).min((part + 1) * each)).map(|n| Mutation::Upsert {
                collection: docs(0),
                id: ObjectId(uuid::Uuid::from_u128(n as u128)),
                properties: match shape {
                    Rows::Test(text) => text.properties(n, n, &mut random),
                    Rows::Like(like) => like.properties(n, &mut random),
                },
                vector: Some(random.vector(dimensions)),
                only_if_version: None,
            });
            writer.commit(commit.collect()).await.unwrap();
        }
        writer.flush().await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn an_opens_account_says_what_it_holds_at_every_allocation() {
    let _alone = ALONE.lock().await;
    let only = std::env::var("ONLY").unwrap_or_default();
    let mut failures = Vec::new();
    for &(count, dimensions, shape) in SHAPES {
        // Its vectors mapped from a node's disk, then held on the heap.
        for (segments, mapped) in [(1, true), (4, true), (1, false)] {
            let what =
                format!("{shape:?} {count} x{dimensions}, {segments} segments, mapped {mapped}");
            if !what.contains(&only) {
                continue;
            }
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = Cluster::new().await;
            let local = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
            let local = Arc::new(local);
            cluster.blobs = match mapped {
                true => Arc::new(ObjectBlobs::on_disk(local, dir.path())),
                false => Arc::new(ObjectBlobs::new(local)),
            };
            let writer = cluster.writer().await;
            written(&writer, count, dimensions, shape, segments).await;
            drop(writer);
            let (line, broken) = measured(&cluster, &what, 1).await;
            println!("{line}");
            if broken {
                failures.push(line);
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Open the partition `opens` times at once, each with an account, watched;
/// what was seen, and whether the rule was broken.
async fn measured(cluster: &Cluster, what: &str, opens: usize) -> (String, bool) {
    let committed = cluster.committed().await;
    let open = || Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
    let (line, under, over) = watched(open, opens, what, || {}).await;
    (line, under > 0 || over > 0)
}

/// As [`measured`], of whatever `open` opens; `before` runs between the
/// warm opens and the ones watched.
async fn watched<F, Opened>(
    open: impl Fn() -> F,
    opens: usize,
    what: &str,
    before: impl FnOnce(),
) -> (String, isize, isize)
where
    F: std::future::Future<Output = vellev_storage::Result<Opened>>,
{
    // What the process makes once and keeps, such as the threads an open is
    // lent, made: it is no one open's to hold.
    let warm: Vec<_> = (0..opens).map(|_| Account::new()).collect();
    for follower in join_all(warm.iter().map(|account| account.of(open()))).await {
        drop(follower.unwrap());
    }
    before();
    // What earlier work sent off to be freed, freed.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let accounts: Vec<_> = (0..opens).map(|_| Account::new()).collect();
    let mut followers = Vec::with_capacity(opens);
    BEFORE.store(ACTUAL.load(Ordering::Relaxed), Ordering::Relaxed);
    let _ = [&UNDER, &OVER, &MOST].map(|worst| worst.store(0, Ordering::Relaxed));
    let loads = join_all(accounts.iter().map(|account| account.of(open())));
    for (slot, account) in WATCHED.iter().zip(&accounts) {
        slot.store(Arc::as_ptr(account).cast_mut(), Ordering::Relaxed);
    }
    // What `join_all` itself holds, made before the watch began, is no
    // open's.
    for follower in loads.await {
        followers.push(follower.unwrap());
    }
    for slot in &WATCHED {
        slot.store(std::ptr::null_mut(), Ordering::Relaxed);
    }
    let [under, over, most] = [&UNDER, &OVER, &MOST].map(|worst| worst.load(Ordering::Relaxed));
    let kept = ACTUAL.load(Ordering::Relaxed) - BEFORE.load(Ordering::Relaxed);
    let said: isize = accounts.iter().map(|account| account.held()).sum();
    drop(followers);
    let line =
        format!("{what}: most {most}, kept {kept}, said {said}, under by {under}, over by {over}");
    (line, under, over)
}

/// How a partition was left, besides flushed into segments.
#[derive(Debug, Clone, Copy)]
enum Left {
    /// Never flushed: all its rows are in logs.
    InLogs,
    /// Half as many rows again committed since its checkpoint.
    LogsAfter,
    /// Half its rows deleted and a quarter rewritten, then flushed.
    Dead,
    /// Four segments merged into one with a clustered index.
    Clustered,
}

async fn left(writer: &Writer, left: Left, shape: Like) {
    const COUNT: usize = 12_000;
    let mut random = Random(7);
    let upsert = |n: usize, random: &mut Random| Mutation::Upsert {
        collection: docs(0),
        id: ObjectId(uuid::Uuid::from_u128(n as u128)),
        properties: shape.properties(n, random),
        vector: Some(random.vector(768)),
        only_if_version: None,
    };
    writer.commit(vec![shape.collection(0, 768)]).await.unwrap();
    for quarter in 0..4 {
        for batch in (quarter * COUNT / 4..(quarter + 1) * COUNT / 4).step_by(500) {
            let commit = (batch..batch + 500).map(|n| upsert(n, &mut random));
            writer.commit(commit.collect()).await.unwrap();
        }
        if matches!(left, Left::Clustered) {
            writer.flush().await.unwrap();
        }
    }
    match left {
        Left::InLogs => {}
        Left::LogsAfter => {
            writer.flush().await.unwrap();
            for batch in (COUNT..COUNT * 3 / 2).step_by(500) {
                let commit = (batch..batch + 500).map(|n| upsert(n, &mut random));
                writer.commit(commit.collect()).await.unwrap();
            }
        }
        Left::Dead => {
            writer.flush().await.unwrap();
            for batch in (0..COUNT / 2).step_by(500) {
                let commit = (batch..batch + 500).map(|n| Mutation::Delete {
                    collection: docs(0),
                    id: ObjectId(uuid::Uuid::from_u128(n as u128)),
                    only_if_version: None,
                });
                writer.commit(commit.collect()).await.unwrap();
            }
            for batch in (COUNT / 2..COUNT * 3 / 4).step_by(500) {
                let commit = (batch..batch + 500).map(|n| upsert(n, &mut random));
                writer.commit(commit.collect()).await.unwrap();
            }
            writer.flush().await.unwrap();
        }
        Left::Clustered => {
            writer.merge().await.unwrap().expect("four segments merge");
        }
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn an_opens_account_holds_however_the_partition_was_left() {
    let _alone = ALONE.lock().await;
    let only = std::env::var("ONLY").unwrap_or_default();
    let mut failures = Vec::new();
    let cases = [Left::InLogs, Left::LogsAfter, Left::Dead, Left::Clustered];
    for (case, opens) in cases.into_iter().map(|case| (case, 1)).chain([
        (Left::LogsAfter, 2),
        (Left::Dead, 4),
        (Left::LogsAfter, AT_ONCE),
    ]) {
        let what = format!("{case:?}, {opens} at once");
        if !what.contains(&only) {
            continue;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut cluster = Cluster::new().await;
        let local = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
        cluster.blobs = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir.path()));
        let writer = cluster.writer().await.merging_with(Merging {
            clustered_above: 4_000,
            ..Merging::default()
        });
        left(&writer, case, Like::Memories).await;
        drop(writer);
        let (line, broken) = measured(&cluster, &what, opens).await;
        println!("{line}");
        if broken {
            failures.push(line);
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A store that answers as S3 does: a stream whose pieces are made as it is
/// read, on the reader's own thread, the file never whole in memory.
#[derive(Debug)]
struct Streamed {
    inner: LocalFileSystem,
    root: PathBuf,
}

/// The most a piece of a stream holds.
const PIECE: u64 = 64 << 10;

impl std::fmt::Display for Streamed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Streamed")
    }
}

#[async_trait]
impl ObjectStore for Streamed {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let found = self.inner.get_opts(location, options).await?;
        let (meta, range, attributes) = (
            found.meta.clone(),
            found.range.clone(),
            found.attributes.clone(),
        );
        drop(found);
        let mut file = std::fs::File::open(self.root.join(location.as_ref())).expect("the file");
        file.seek(std::io::SeekFrom::Start(range.start))
            .expect("a seek");
        let left = range.end - range.start;
        let pieces = futures::stream::unfold((file, left), |(mut file, left)| async move {
            if left == 0 {
                return None;
            }
            let mut piece = vec![0; left.min(PIECE) as usize];
            file.read_exact(&mut piece).expect("a read");
            let left = left - piece.len() as u64;
            Some((Ok(Bytes::from(piece)), (file, left)))
        });
        Ok(GetResult {
            payload: GetResultPayload::Stream(Box::pin(pieces)),
            meta,
            range,
            attributes,
        })
    }
    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }
    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn streamed(dir: &std::path::Path) -> Arc<Streamed> {
    Arc::new(Streamed {
        inner: LocalFileSystem::new_with_prefix(dir).unwrap(),
        root: dir.to_path_buf(),
    })
}

/// Where the files an open reads come from, besides a node's own disk.
#[derive(Debug, Clone, Copy)]
enum Source {
    /// A store past a disk cache holding none of them.
    ColdCache,
    /// A disk cache holding them.
    WarmCache,
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn an_opens_account_holds_whatever_it_is_read_from() {
    let _alone = ALONE.lock().await;
    let only = std::env::var("ONLY").unwrap_or_default();
    let mut failures = Vec::new();
    let sources = [Source::ColdCache, Source::WarmCache];
    for from in sources {
        for segments in [1, 4] {
            let what = format!("{from:?}, {segments} segments");
            if !what.contains(&only) {
                continue;
            }
            let dir = tempfile::tempdir().unwrap();
            let cache = tempfile::tempdir().unwrap();
            let mut cluster = Cluster::new().await;
            let local = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
            let store = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir.path()));
            cluster.blobs = Arc::new(CachedBlobs::new(store, cache.path()));
            let writer = cluster.writer().await;
            written(&writer, 20_000, 768, Rows::Like(Like::Memories), segments).await;
            drop(writer);
            let committed = cluster.committed().await;
            let open = || Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
            let (line, under, over) = watched(open, 1, &what, || {
                if matches!(from, Source::ColdCache) {
                    for entry in std::fs::read_dir(cache.path()).unwrap() {
                        let path = entry.unwrap().path();
                        match path.is_dir() {
                            true => std::fs::remove_dir_all(path).unwrap(),
                            false => std::fs::remove_file(path).unwrap(),
                        }
                    }
                }
            })
            .await;
            println!("{line}");
            if under > 0 || over > 0 {
                failures.push(line);
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Not M6-R2, which a streamed answer does not meet: a piece of a stream is
/// made as it is polled, its size known to nobody until it is in hand, so
/// between its making and its noting the account is short by it. What is
/// held of such an open: never over, and never under by more than the one
/// piece on its way.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_streamed_answer_is_counted_once_and_short_by_no_more_than_a_piece_on_its_way() {
    let _alone = ALONE.lock().await;
    let mut failures = Vec::new();
    for segments in [1, 4] {
        let what = format!("Streamed, {segments} segments");
        let dir = tempfile::tempdir().unwrap();
        let mut cluster = Cluster::new().await;
        cluster.blobs = Arc::new(ObjectBlobs::new(streamed(dir.path())));
        let writer = cluster.writer().await;
        written(&writer, 20_000, 768, Rows::Like(Like::Memories), segments).await;
        drop(writer);
        let committed = cluster.committed().await;
        let open = || Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed);
        let (line, under, over) = watched(open, 1, &what, || {}).await;
        println!("{line}");
        if under > PIECE as isize || over > 0 {
            failures.push(line);
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The commits to fetch listed by Postgres, over a pool of its own.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn an_opens_account_holds_with_its_commits_listed_by_postgres() {
    let _alone = ALONE.lock().await;
    let url = std::env::var("VELLEV_TEST_DATABASE_URL").expect("a database for this rule");
    let coordinator = PostgresCoordinator::connect(&url, 4, Duration::from_secs(10));
    let coordinator: Arc<dyn Coordinator> = Arc::new(coordinator.await.unwrap());
    let dir = tempfile::tempdir().unwrap();
    let local = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir.path()));
    let nanos = Utc::now().timestamp_nanos_opt().unwrap();
    let key = PartitionKey {
        tenant: TenantId::new(format!("loading-{nanos}")).unwrap(),
        partition: PartitionNumber::DEFAULT,
    };
    coordinator.register(&key).await.unwrap();
    let holder = NodeId::generate("node");
    let ttl = Duration::from_secs(600);
    let Acquired::Lease { lease, committed } =
        coordinator.acquire(&key, &holder, ttl).await.unwrap()
    else {
        panic!("a partition just registered is held");
    };
    let writer = Writer::open(blobs.clone(), coordinator.clone(), lease, &committed)
        .await
        .unwrap();
    // A checkpoint, and logs past it to be listed and replayed.
    written(&writer, 20_000, 768, Rows::Like(Like::Memories), 1).await;
    let mut random = Random(11);
    for batch in 0..40 {
        let commit = (batch * 50..(batch + 1) * 50).map(|n| Mutation::Upsert {
            collection: docs(0),
            id: ObjectId(uuid::Uuid::from_u128(1 << 64 | n as u128)),
            properties: Like::Memories.properties(n, &mut random),
            vector: Some(random.vector(768)),
            only_if_version: None,
        });
        writer.commit(commit.collect()).await.unwrap();
    }
    drop(writer);
    let committed = coordinator.committed(&key).await.unwrap().unwrap();
    let open =
        || Follower::open_through(key.clone(), blobs.clone(), coordinator.clone(), &committed);
    let (line, under, over) = watched(open, 1, "Postgres", || {}).await;
    println!("{line}");
    assert!(under <= 0 && over <= 0, "{line}");
}

/// A writer's open, held to the same as a follower's.
#[tokio::test(flavor = "current_thread")]
#[ignore = "measured optimised, in CI's Test job"]
async fn a_writers_account_says_what_its_open_holds_at_every_allocation() {
    let _alone = ALONE.lock().await;
    let mut failures = Vec::new();
    for case in [Left::LogsAfter, Left::Dead, Left::Clustered] {
        let what = format!("Writer, {case:?}");
        let dir = tempfile::tempdir().unwrap();
        let mut cluster = Cluster::new().await;
        let local = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
        cluster.blobs = Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir.path()));
        let writer = cluster.writer().await.merging_with(Merging {
            clustered_above: 4_000,
            ..Merging::default()
        });
        left(&writer, case, Like::Memories).await;
        drop(writer);
        let open = || async {
            let (lease, committed) = cluster.lease().await;
            let coordinator = cluster.coordinator.clone();
            Writer::open(cluster.blobs.clone(), coordinator, lease, &committed).await
        };
        let (line, under, over) = watched(open, 1, &what, || {}).await;
        println!("{line}");
        if under > 0 || over > 0 {
            failures.push(line);
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
