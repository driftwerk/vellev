//! A merge's turn among a node's merge builds (merge note, step 3, §7 and
//! §7.7): taken before it gathers a row, given up at its stop while it
//! waits, never waited for by a merge with nothing to do, and held, with
//! its count, until the last work that holds what it built has ended, an
//! upload left to settle among it.

mod common;

use common::*;
use vellev_storage::backups::Held;
use vellev_storage::coordinator::{Clock, Restore};
use vellev_storage::timings::{
    EntryState, FlushPhase, Holder, MergeEnd, MergePhase, OpenKind, OpenOutcome, Record, Timed,
    Timings,
};
use vellev_storage::{
    FlushFirst, Holding, MergeBuilds, MergeGate, MergeOutcome, MergeStage, MergesEnded, Merging,
    TURN_IDLE_AT_MOST,
};

/// Notes in each segment merged.
const NOTES: u32 = 300;

fn note(n: u32, random: &mut Random) -> Mutation {
    Mutation::Upsert {
        collection: name("notes"),
        id: ObjectId(uuid::Uuid::from_u128(u128::from(n) + 1_000)),
        properties: json!({ "title": format!("note {n} of a few"), "n": n })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(random.vector(2)),
        only_if_version: None,
    }
}

/// A writer among `builds` of `segments` flushed segments, which merge
/// into one once there are two.
async fn flushed(cluster: &Cluster, builds: &Arc<MergeBuilds>, segments: u32) -> Arc<Writer> {
    flushed_due_at(cluster, builds, segments, 0).await
}

/// As [`flushed`], its flushes falling due at `due` rows, a tenant's backlog
/// four times that, as a node has them; none, at no rows.
async fn flushed_due_at(
    cluster: &Cluster,
    builds: &Arc<MergeBuilds>,
    segments: u32,
    due: usize,
) -> Arc<Writer> {
    let merging = Merging {
        fanout: 2,
        ..Merging::default()
    };
    let writer = cluster
        .writer()
        .await
        .merging_with(merging)
        .merging_among(builds.clone())
        .flushing_due_at(due, 4 * due);
    let writer = Arc::new(writer);
    writer.commit(vec![create("notes")]).await.unwrap();
    let mut random = Random(7);
    for round in 0..segments {
        let notes = (0..NOTES).map(|n| note(round * NOTES + n, &mut random));
        writer.commit(notes.collect()).await.unwrap();
        writer.flush().await.unwrap();
    }
    writer
}

/// What `work` comes to within `limit` seconds: a merge that never gives
/// up, or a turn never given back, fails its rule in seconds rather than
/// hanging it.
async fn within<T>(limit: u64, what: &str, work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(limit), work)
        .await
        .unwrap_or_else(|_| panic!("{what} within {limit} s"))
}

/// Wait until `holds`, at most `limit` seconds.
async fn until(limit: u64, what: &str, holds: impl Fn() -> bool) {
    within(limit, what, async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// A merge waiting for a turn among the node's merge builds, all taken,
/// gives the wait up at its stop: it never builds, and the next, once a
/// turn is free, commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_waiting_for_a_turn_gives_up_at_its_stop() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let (one, other) = (Cluster::new().await, Cluster::new().await);
    let first = flushed(&one, &builds, 2).await;
    let second = flushed(&other, &builds, 2).await;
    let building = tokio::spawn({
        let first = first.clone();
        async move { first.merge().await }
    });
    until(60, "the first merge never came to build", || {
        builds.held() == 1
    })
    .await;
    let waiting = tokio::spawn({
        let second = second.clone();
        async move { second.merge().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished(), "a merge gave up unstopped");
    assert_eq!(
        builds.under_way(),
        1,
        "a merge took a turn none was free for"
    );
    second.stop_merges();
    let given_up = within(10, "a merge waiting for a turn never gave up", waiting).await;
    assert_eq!(given_up.unwrap().unwrap(), None);
    assert_eq!(second.kept_while_merging(), 0);
    builds.hold(None);
    let built = within(60, "the first merge never ended", building).await;
    assert!(built.unwrap().unwrap().is_some());
    let next = within(60, "the next merge never ended", second.merge()).await;
    assert!(
        next.unwrap().is_some(),
        "after one stopped waiting, the next commits"
    );
    assert_eq!(builds.under_way(), 0);
    assert_eq!(builds.turns_free(), 1);
}

/// A merge with nothing to do waits for no turn, however long the node's
/// merge builds run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_with_nothing_to_do_waits_for_no_turn() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let (one, other) = (Cluster::new().await, Cluster::new().await);
    let first = flushed(&one, &builds, 2).await;
    let alone = flushed(&other, &builds, 1).await;
    let building = tokio::spawn({
        let first = first.clone();
        async move { first.merge().await }
    });
    until(60, "the first merge never came to build", || {
        builds.held() == 1
    })
    .await;
    let merged = within(
        5,
        "a merge with nothing to do waited for a turn",
        alone.merge(),
    )
    .await;
    assert_eq!(merged.unwrap(), None);
    builds.hold(None);
    let built = within(60, "the first merge never ended", building).await;
    assert!(built.unwrap().unwrap().is_some());
}

/// A store whose uploads of the files `kind` says, once armed, wait,
/// holding what they were given, until let go or dropped: an upload a
/// stopped merge leaves to settle, or aborts, or a flush held part way.
/// What the merge builds stood at as the one held ended is noted.
#[derive(Debug)]
struct HeldUpload {
    inner: Arc<dyn Blobs>,
    kind: fn(&str) -> bool,
    builds: Arc<MergeBuilds>,
    armed: AtomicBool,
    putting: tokio::sync::mpsc::UnboundedSender<()>,
    let_go: tokio::sync::Notify,
    ended: Arc<Mutex<Option<Seen>>>,
}

/// The builds under way, the turns free and whether anything drained, as
/// an upload ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Seen {
    under_way: usize,
    turns_free: usize,
    draining: bool,
}

/// Notes, as it is dropped, how the builds stood as an upload ended,
/// gone up or dropped where it waited.
struct Ends {
    builds: Arc<MergeBuilds>,
    ended: Arc<Mutex<Option<Seen>>>,
}

impl Drop for Ends {
    fn drop(&mut self) {
        *self.ended.lock().unwrap() = Some(Seen {
            under_way: self.builds.under_way(),
            turns_free: self.builds.turns_free(),
            draining: self.builds.draining() > 0,
        });
    }
}

#[async_trait]
impl Blobs for HeldUpload {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if !(self.armed.load(Ordering::SeqCst) && (self.kind)(key)) {
            return self.inner.put(key, bytes).await;
        }
        let _ends = Ends {
            builds: self.builds.clone(),
            ended: self.ended.clone(),
        };
        self.putting.send(()).unwrap();
        self.let_go.notified().await;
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

/// A merge stopped while its vectors go up gives up at once. The upload
/// holds the merged vectors until it ends, aborted or let land: until
/// then the build is counted under way, holds its turn, and drains what
/// it was reckoned to hold, even once the merge itself has returned. Then
/// all three are let go.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_stopped_while_it_uploads_holds_its_turn_and_count_until_the_upload_ends() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let (putting, mut put) = tokio::sync::mpsc::unbounded_channel();
    let held = Arc::new(HeldUpload {
        inner: cluster.blobs.clone(),
        kind: |key| key.contains("-merged.vectors"),
        builds: builds.clone(),
        armed: AtomicBool::new(false),
        putting,
        let_go: tokio::sync::Notify::new(),
        ended: Arc::default(),
    });
    cluster.blobs = held.clone();
    let writer = flushed(&cluster, &builds, 2).await;
    held.armed.store(true, Ordering::SeqCst);
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    within(60, "the merge's vectors never began to go up", put.recv()).await;
    writer.stop_merges();
    let merged = within(10, "the merge never gave up", merging).await;
    assert_eq!(merged.unwrap().unwrap(), None);
    if held.ended.lock().unwrap().is_none() {
        assert_eq!(
            builds.under_way(),
            1,
            "a build was let go while its upload held what it built"
        );
        assert_eq!(
            builds.turns_free(),
            0,
            "a build's turn was given back early"
        );
        assert!(
            builds.draining() > 0,
            "a stopped build stopped draining early"
        );
    }
    held.let_go.notify_one();
    until(30, "the build was never let go", || builds.under_way() == 0).await;
    // Its turn goes just after its count.
    until(5, "the build's turn was never given back", || {
        builds.turns_free() == 1
    })
    .await;
    let seen = held.ended.lock().unwrap().expect("the upload ended");
    assert_eq!(
        seen,
        Seen {
            under_way: 1,
            turns_free: 0,
            draining: true,
        },
        "as its upload ended, its build was no longer counted, its turn was free, \
         or it no longer drained"
    );
    assert_eq!(builds.draining(), 0);
    assert_eq!(builds.turns_free(), 1);
}

/// A merge stopped once it has loaded back what it built commits, as it
/// would have: what it holds is committed, not drained, so none of it
/// counts as draining while it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_stopped_past_loading_back_drains_nothing() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let gate = writer.hold_merges_before_commit();
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    within(60, "the merge was never built", gate.reached.notified()).await;
    assert_eq!(builds.under_way(), 1);
    writer.stop_merges();
    assert_eq!(
        builds.draining(),
        0,
        "a merge past where a stop ends it counted as draining"
    );
    gate.release.notify_one();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(
        merged.unwrap().unwrap().is_some(),
        "past loading back, it commits"
    );
    assert_eq!(builds.under_way(), 0);
    assert_eq!(builds.draining(), 0);
}

/// A merge dropped where it waits for its build, its build past the last
/// place it asks its stop, leaves the build to end with what it built,
/// unawaited: the build holds its turn, and its count, until what it built
/// is dropped, never only until its work returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_nobody_awaits_holds_its_turn_until_what_it_built_is_dropped() {
    let builds = MergeBuilds::new(1);
    builds.probe(true);
    builds.hold(Some(Holding::BuiltUntilLetGo));
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    until(60, "the merge was never built", || builds.held() == 1).await;
    merging.abort();
    assert!(merging.await.unwrap_err().is_cancelled());
    builds.hold(None);
    until(30, "the build was never let go", || builds.under_way() == 0).await;
    let probed = builds
        .probed()
        .expect("what the build made was never dropped");
    assert_eq!(
        probed.under_way, 1,
        "the build's count was let go before what it built"
    );
    assert_eq!(
        probed.turns_free, 0,
        "the build's turn was free before what it built was dropped"
    );
    assert_eq!(builds.turns_free(), 1);
}

/// A merge dropped without being stopped, as when the task that runs it
/// is aborted, stops its build: the build gives up, and its turn is free,
/// at once rather than once the build would have ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_dropped_unstopped_stops_its_build() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilStopped));
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    until(60, "the merge never came to build", || builds.held() == 1).await;
    merging.abort();
    assert!(merging.await.unwrap_err().is_cancelled());
    until(
        5,
        "the build of a merge dropped unstopped ran on, holding its turn",
        || builds.under_way() == 0,
    )
    .await;
    assert_eq!(builds.turns_free(), 1);
    assert!(!writer.merge_under_way());
    builds.hold(None);
    let next = within(60, "the next merge never ended", writer.merge()).await;
    assert!(next.unwrap().is_some());
}

/// M5-R6, and #164's rule with its bound moved: a merge holds its turn while
/// it waits for its partition's building lock for no longer than
/// [`TURN_IDLE_AT_MOST`], as a flush or a restore may hold the lock for long:
/// it then gives the turn back, and another tenant's merge takes it. Once the
/// lock is free, it takes a turn again and commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_is_held_idle_for_its_partition_s_building_lock_no_longer_than_its_bound() {
    let builds = MergeBuilds::new(1);
    let (mut one, other) = (Cluster::new().await, Cluster::new().await);
    let (putting, mut put) = tokio::sync::mpsc::unbounded_channel();
    let held = Arc::new(HeldUpload {
        inner: one.blobs.clone(),
        kind: |key| key.ends_with(".vectors") && !key.contains("-merged"),
        builds: builds.clone(),
        armed: AtomicBool::new(false),
        putting,
        let_go: tokio::sync::Notify::new(),
        ended: Arc::default(),
    });
    one.blobs = held.clone();
    let first = flushed(&one, &builds, 2).await;
    first.timings().keep_events(true);
    let mut random = Random(11);
    let more = (0..NOTES).map(|n| note(10 * NOTES + n, &mut random));
    first.commit(more.collect()).await.unwrap();
    // A flush held part way, holding the partition's building lock.
    held.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let first = first.clone();
        async move { first.flush().await }
    });
    within(60, "the flush's vectors never began to go up", put.recv()).await;
    let second = flushed(&other, &builds, 2).await;
    let waiting = tokio::spawn({
        let first = first.clone();
        async move { first.merge().await }
    });
    let key = first.lease().key.clone();
    until(10, "the merge never took its turn", || {
        builds.under_way_for(&key)
    })
    .await;
    let merged = within(
        TURN_IDLE_AT_MOST.as_secs() + 1,
        "a merge waited for a turn another held while waiting for its own building lock",
        second.merge(),
    )
    .await;
    assert!(merged.unwrap().is_some());
    assert!(!waiting.is_finished());
    held.armed.store(false, Ordering::SeqCst);
    held.let_go.notify_one();
    within(60, "the held flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    let merged = within(60, "the waiting merge never ended", waiting).await;
    assert!(merged.unwrap().unwrap().is_some());
    assert_eq!(builds.under_way(), 0);
    assert_eq!(builds.turns_free(), 1);
    // A8: each wait with a turn, however it ended, timed, within its bound.
    let idle: Vec<Duration> = first
        .timings()
        .drain_events()
        .iter()
        .filter(|event| event.timed == Timed::Merge(MergePhase::TurnIdle))
        .map(|event| event.took)
        .collect();
    assert!(
        idle.iter().any(|idle| *idle >= TURN_IDLE_AT_MOST / 2),
        "the wait that ran out was not timed: {idle:?}"
    );
    let bound = TURN_IDLE_AT_MOST + Duration::from_secs(1);
    assert!(idle.iter().all(|idle| *idle <= bound), "{idle:?}");
}

/// A store whose listings, once armed, wait until it is disarmed: as a
/// clean, which holds the building lock, waits on a slow store.
#[derive(Debug)]
struct HeldListing {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
    listing: AtomicBool,
}

impl HeldListing {
    fn over(inner: Arc<dyn Blobs>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            armed: AtomicBool::new(false),
            listing: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl Blobs for HeldListing {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        while self.armed.load(Ordering::SeqCst) {
            self.listing.store(true, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// M5-R5: a tenant's flush holds its building lock, slowly, as its merge is
/// granted a turn, with a second tenant's merge queued behind. The first
/// keeps its turn, takes the lock as the flush ends, and builds first: it
/// does not lose its place to the second on each flush of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_keeps_its_turn_through_its_own_flush_and_builds_before_the_next() {
    let builds = MergeBuilds::new(1);
    let (mut one, other) = (Cluster::new().await, Cluster::new().await);
    let (putting, mut put) = tokio::sync::mpsc::unbounded_channel();
    let held = Arc::new(HeldUpload {
        inner: one.blobs.clone(),
        kind: |key| key.ends_with(".vectors") && !key.contains("-merged"),
        builds: builds.clone(),
        armed: AtomicBool::new(false),
        putting,
        let_go: tokio::sync::Notify::new(),
        ended: Arc::default(),
    });
    one.blobs = held.clone();
    let first = flushed(&one, &builds, 2).await;
    let second = flushed(&other, &builds, 2).await;
    let mut random = Random(11);
    let more = (0..NOTES).map(|n| note(10 * NOTES + n, &mut random));
    first.commit(more.collect()).await.unwrap();
    builds.hold(Some(Holding::UntilLetGo));
    held.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let first = first.clone();
        async move { first.flush().await }
    });
    within(60, "the flush's vectors never began to go up", put.recv()).await;
    let taken = builds.turns_taken();
    let merging = tokio::spawn({
        let first = first.clone();
        async move { first.merge().await }
    });
    until(10, "the merge never took a turn", || {
        builds.turns_taken() > taken
    })
    .await;
    let behind = tokio::spawn({
        let second = second.clone();
        async move { second.merge().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    held.armed.store(false, Ordering::SeqCst);
    held.let_go.notify_one();
    within(60, "the held flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    until(10, "no merge came to build", || builds.held() == 1).await;
    assert_eq!(
        builds.turns_taken(),
        taken + 1,
        "a merge asked for a turn twice, for a flush of its own"
    );
    // The build held is the first's: let go, it ends, and the second's comes.
    builds.let_one_go();
    let merged = within(
        30,
        "a merge lost its turn to one queued behind it, for a flush of its own",
        merging,
    )
    .await;
    assert!(merged.unwrap().unwrap().is_some());
    until(10, "the merge behind never came to build", || {
        builds.held() == 1
    })
    .await;
    assert!(!behind.is_finished());
    builds.hold(None);
    let merged = within(60, "the second merge never ended", behind).await;
    assert!(merged.unwrap().unwrap().is_some());
}

/// M5-R5 with a clean as the holder: cleaning up beside a tenant's merges
/// holds its building lock, and the merge comes through that as it comes
/// through a flush, its turn kept, its place ahead of the merge behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_keeps_its_turn_through_its_own_clean_and_builds_before_the_next() {
    let builds = MergeBuilds::new(1);
    let (mut one, other) = (Cluster::new().await, Cluster::new().await);
    let held = HeldListing::over(one.blobs.clone());
    one.blobs = held.clone();
    let first = flushed(&one, &builds, 2).await;
    let second = flushed(&other, &builds, 2).await;
    builds.hold(Some(Holding::UntilLetGo));
    held.armed.store(true, Ordering::SeqCst);
    let cleaning = tokio::spawn({
        let first = first.clone();
        async move { first.clean(Duration::ZERO).await }
    });
    until(10, "the clean never began", || {
        held.listing.load(Ordering::SeqCst)
    })
    .await;
    let taken = builds.turns_taken();
    let merging = tokio::spawn({
        let first = first.clone();
        async move { first.merge().await }
    });
    until(10, "the merge never took a turn", || {
        builds.turns_taken() > taken
    })
    .await;
    let behind = tokio::spawn({
        let second = second.clone();
        async move { second.merge().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    held.armed.store(false, Ordering::SeqCst);
    within(60, "the held clean never ended", cleaning)
        .await
        .unwrap()
        .unwrap();
    until(10, "no merge came to build", || builds.held() == 1).await;
    assert_eq!(
        builds.turns_taken(),
        taken + 1,
        "a merge asked for a turn twice, for a clean of its own"
    );
    // The build held is the first's: let go, it ends, and the second's comes.
    builds.let_one_go();
    let merged = within(
        30,
        "a merge lost its turn to one queued behind it, for a clean of its own",
        merging,
    )
    .await;
    assert!(merged.unwrap().unwrap().is_some());
    until(10, "the merge behind never came to build", || {
        builds.held() == 1
    })
    .await;
    assert!(!behind.is_finished());
    builds.hold(None);
    let merged = within(60, "the second merge never ended", behind).await;
    assert!(merged.unwrap().unwrap().is_some());
}

/// DW-987. A merge stopped once it holds its turn, its build held at its
/// start (rows gathered, nothing indexed or encoded), ends `None`, counted
/// once as stopped, and its turn is free. Held by a test, and not by the
/// timing of the merge against the stop: the stop would otherwise come
/// either before the merge's last look at it (this rule) or after (a merge
/// past loading is never stopped: [`MergeEnd::Stopped`] is not its end).
/// What this build made is freed off the async threads (merge note §7.7:
/// the turn goes with the last of what the build made, wherever that is
/// freed), and nothing is built yet, so the turn is free by the time the
/// merge has returned; if a gather task is found to hold it longer, wait
/// for it as the next rule does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_stopped_before_anything_is_built_gives_the_turn_back_as_it_ends() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilStopped));
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    until(60, "the merge never took its turn and was held", || {
        builds.held() == 1
    })
    .await;
    assert_eq!(builds.turns_free(), 0);
    assert!(writer.stop_merges());
    let merged = within(2, "a merge stopped with its turn went on waiting", merging).await;
    assert_eq!(merged.unwrap().unwrap(), None);
    assert_eq!(builds.turns_free(), 1);
    assert_eq!(builds.under_way(), 0);
    assert_eq!(writer.timings().merges_ended(MergeEnd::Stopped), 1);
}

/// DW-987. A merge stopped after its build has made its segment, held past
/// the last place the build asks its stop and not yet past loading, ends
/// `None`, counted once as stopped; its turn comes back once what it built
/// is freed, which is off the async threads and not waited for (merge note
/// §7.7: the turn goes with the last of what the build made), so not as the
/// merge returns. The turn is not free when what it built is dropped, and
/// is free once that is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_stopped_after_it_built_gives_the_turn_back_once_what_it_built_is_freed() {
    let builds = MergeBuilds::new(1);
    builds.probe(true);
    builds.hold(Some(Holding::BuiltUntilLetGo));
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    until(60, "the merge was never built", || builds.held() == 1).await;
    assert_eq!(builds.turns_free(), 0);
    assert!(writer.stop_merges());
    builds.hold(None);
    let merged = within(2, "a merge stopped with its turn went on waiting", merging).await;
    assert_eq!(merged.unwrap().unwrap(), None);
    assert_eq!(writer.timings().merges_ended(MergeEnd::Stopped), 1);
    until(30, "the turn was never given back", || {
        builds.turns_free() == 1 && builds.under_way() == 0
    })
    .await;
    let probed = builds
        .probed()
        .expect("what the build made was never dropped");
    assert_eq!(
        probed.turns_free, 0,
        "the build's turn was free before what it built was dropped"
    );
}

/// A merge that takes its turn as a restore is under way plans with no lock,
/// finds the restore, and is dropped as stale before it is reckoned, its turn
/// back at once; the merge after the restore commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_under_way_drops_the_merge_that_takes_its_turn_at_once() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let mut queued = queued(&cluster, &builds).await;
    let (restore, head) = restore_of(&cluster).await;
    let writer = queued.writer.clone();
    let restoring = writer
        .restore_from(
            cluster.blobs.clone(),
            head.as_ref(),
            restore,
            None,
            &Claimed,
        )
        .await
        .unwrap();
    builds.hold(None);
    within(60, "the other merge never ended", &mut queued.holding)
        .await
        .unwrap()
        .unwrap();
    let merged = within(60, "the merge never ended", &mut queued.merging).await;
    assert_eq!(merged.unwrap().unwrap(), None);
    assert_eq!(writer.timings().merges_ended(MergeEnd::Stale), 1);
    assert_eq!(builds.turns_free(), 1);
    drop(restoring);
}

/// A writer's merge queued for the one turn of `builds`, past its look for
/// a restore, behind another tenant's merge held at its build.
struct QueuedMerge {
    writer: Arc<Writer>,
    holding: tokio::task::JoinHandle<vellev_storage::Result<Option<LogPosition>>>,
    merging: tokio::task::JoinHandle<vellev_storage::Result<Option<LogPosition>>>,
}

async fn queued(cluster: &Cluster, builds: &Arc<MergeBuilds>) -> QueuedMerge {
    builds.hold(Some(Holding::UntilLetGo));
    let writer = flushed(cluster, builds, 2).await;
    let holder = flushed(&Cluster::new().await, builds, 2).await;
    let holding = tokio::spawn(async move { holder.merge().await });
    until(60, "the other merge never came to build", || {
        builds.held() == 1
    })
    .await;
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    until(60, "the merge never came to ask for its turn", || {
        builds.asking() == 1
    })
    .await;
    QueuedMerge {
        writer,
        holding,
        merging,
    }
}

/// A restore of `cluster` from its own head, as it is now.
async fn restore_of(cluster: &Cluster) -> (Restore, Option<ManifestRef>) {
    let at = cluster.committed().await;
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: at.log_position,
        from_at: cluster.clock.now(),
    };
    (restore, at.manifest)
}

/// A store whose writes of flushed vectors, once armed, each take
/// `slowly`: flushes that take longer than a merge waits with its turn.
#[derive(Debug)]
struct SlowFlushes {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
    slowly: Duration,
}

#[async_trait]
impl Blobs for SlowFlushes {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if self.armed.load(Ordering::SeqCst)
            && key.ends_with(".vectors")
            && !key.contains("-merged")
        {
            tokio::time::sleep(self.slowly).await;
        }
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

/// Flushes each longer than a merge waits with its turn, back to back, one
/// always queued behind the one under way, leave a merge the turn that is
/// free, with no other tenant after one. It waits with its turn and gives it
/// back, and keeps its place for the lock without one; holding the lock it
/// takes a turn that is free, there and then: let go to ask for one, the next
/// flush would have the lock again, and the merge would see the start of a
/// flush each time, with a turn idling each time. With every turn taken,
/// and flushes that long, it is a matter of timing: no rule says otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flushes_longer_than_a_turn_waits_leave_a_merge_the_turn_that_is_free() {
    let builds = MergeBuilds::new(1);
    builds.idle_for(Duration::from_millis(100));
    let mut cluster = Cluster::new().await;
    let slow = Arc::new(SlowFlushes {
        inner: cluster.blobs.clone(),
        armed: AtomicBool::new(false),
        slowly: Duration::from_millis(300),
    });
    cluster.blobs = slow.clone();
    let writer = flushed(&cluster, &builds, 2).await;
    slow.armed.store(true, Ordering::SeqCst);
    let flushing = Arc::new(AtomicBool::new(true));
    let flushers: Vec<_> = (0..2)
        .map(|flusher| {
            let (writer, flushing) = (writer.clone(), flushing.clone());
            tokio::spawn(async move {
                let mut random = Random(100 + flusher);
                let mut n = 100 * NOTES + flusher as u32 * 100_000;
                while flushing.load(Ordering::SeqCst) {
                    writer.commit(vec![note(n, &mut random)]).await.unwrap();
                    n += 1;
                    writer.flush().await.unwrap();
                }
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let merged = within(
        15,
        "flushes back to back starved a merge",
        writer.merge_planned_at(None),
    )
    .await;
    flushing.store(false, Ordering::SeqCst);
    for flusher in flushers {
        within(30, "a flush never ended", flusher).await.unwrap();
    }
    assert!(merged.unwrap().is_some());
    assert_eq!(builds.turns_free(), 1);
}

/// A merge held past loading back what it built, on a writer of `builds`:
/// its gate, and the merge.
async fn at_its_gate(writer: &Arc<Writer>) -> (Arc<MergeGate>, tokio::task::JoinHandle<Merged>) {
    let gate = writer.hold_merges_before_commit();
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    within(
        60,
        "the merge never came to its commit",
        gate.reached.notified(),
    )
    .await;
    (gate, merging)
}

type Merged = vellev_storage::Result<Option<LogPosition>>;

/// `rows` more notes, numbered from `from`, committed a thousand at a time.
async fn more_notes(writer: &Writer, from: u32, rows: u32) {
    let mut random = Random(13);
    for chunk in (from..from + rows).collect::<Vec<u32>>().chunks(1_000) {
        let notes = chunk.iter().map(|n| note(*n, &mut random)).collect();
        writer.commit(notes).await.unwrap();
    }
}

/// How long each hold of the lock by `holder` kept since last asked.
fn holds(events: &[vellev_storage::timings::Event], holder: Holder) -> Vec<Duration> {
    events
        .iter()
        .filter(|event| event.timed == Timed::BuildingHeld(holder))
        .map(|event| event.took)
        .collect()
}

/// How many rows each segment of `writer` holds, with the merged one's among
/// them.
fn rows_by_segment(writer: &Writer) -> Vec<u64> {
    writer
        .partition()
        .read(|state| state.segments().map(|segment| segment.rows).collect())
}

/// M5-R7: with 40k rows unflushed as a merge comes to commit, those rows go
/// first, as a plain flush of their own, and its commit flushes none of them
/// under its hold. Told by what each did, not by whose clock read less: a
/// flush of 4k rows takes tens of milliseconds, too close to a commit's hold
/// to tell the two apart on a loaded runner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_flushes_first_and_its_commit_holds_the_lock_for_no_flush_of_them() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed_due_at(&cluster, &builds, 2, 10_000).await;
    writer.timings().keep_events(true);
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 4_000).await;
    within(60, "the flush of 4k rows never ended", writer.flush())
        .await
        .unwrap();
    writer.timings().drain_events();
    more_notes(&writer, 2_000_000, 40_000).await;
    let before = rows_by_segment(&writer).len();
    gate.release.notify_one();
    let merged = within(120, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    let events = writer.timings().drain_events();
    let commit = holds(&events, Holder::MergeCommit);
    assert_eq!(commit.len(), 1, "{commit:?}");
    assert_eq!(
        holds(&events, Holder::Flush).len(),
        1,
        "the 40k were not flushed first, on their own"
    );
    let rows = rows_by_segment(&writer);
    assert!(rows.contains(&40_000), "{rows:?}");
    // The two merged into one, and the 40k: nothing else went up.
    assert_eq!(rows.len(), before, "{rows:?}");
    assert_eq!(writer.partition().read(State::unflushed), 0);
}

/// Fewer rows than a flush are left to the commit, in one checkpoint, as
/// they were: flushed first they would make two small segments of each
/// commit made under writes. So what a commit flushes under its hold stays
/// under a flush, unless its flush first could not run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_leaves_fewer_rows_than_a_flush_to_its_commit() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed_due_at(&cluster, &builds, 2, 1_000).await;
    writer.timings().keep_events(true);
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 999).await;
    gate.release.notify_one();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    let events = writer.timings().drain_events();
    assert_eq!(holds(&events, Holder::Flush), [], "flushed first, undue");
    let rows = rows_by_segment(&writer);
    assert!(rows.contains(&999), "{rows:?}");
    assert_eq!(rows.len(), 2, "{rows:?}");
}

/// A store whose next write of flushed vectors, once armed, fails.
#[derive(Debug)]
struct FlushFails {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
}

#[async_trait]
impl Blobs for FlushFails {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.ends_with(".vectors")
            && !key.contains("-merged")
            && self.armed.swap(false, Ordering::SeqCst)
        {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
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

/// A flush first that fails costs nothing: the merge commits with the whole
/// flush along, as it would have, and every row is in what it committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_first_that_fails_leaves_its_rows_to_the_commit() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let fails = Arc::new(FlushFails {
        inner: cluster.blobs.clone(),
        armed: AtomicBool::new(false),
    });
    cluster.blobs = fails.clone();
    let writer = flushed_due_at(&cluster, &builds, 2, 1_000).await;
    writer.timings().keep_events(true);
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 2_000).await;
    fails.armed.store(true, Ordering::SeqCst);
    gate.release.notify_one();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    assert!(
        !fails.armed.load(Ordering::SeqCst),
        "no flush first was made"
    );
    let rows = rows_by_segment(&writer);
    assert!(rows.contains(&2_000), "{rows:?}");
    assert_eq!(writer.partition().read(State::unflushed), 0);
}

/// A flush first's wait for the lock running out costs nothing but the
/// commit's hold: the merge gives its turn back, as it would at its commit,
/// and flushes along. A flush first under way is never cut: only the wait is
/// bounded, or what it had built would run on, with a second build of the
/// same rows beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_first_is_bounded_in_its_wait_and_never_in_its_flush() {
    let builds = MergeBuilds::new(1);
    builds.idle_for(Duration::from_millis(100));
    let mut cluster = Cluster::new().await;
    let (putting, mut put) = tokio::sync::mpsc::unbounded_channel();
    let held = Arc::new(HeldUpload {
        inner: cluster.blobs.clone(),
        kind: |key| key.ends_with(".vectors") && !key.contains("-merged"),
        builds: builds.clone(),
        armed: AtomicBool::new(false),
        putting,
        let_go: tokio::sync::Notify::new(),
        ended: Arc::default(),
    });
    cluster.blobs = held.clone();
    let writer = flushed_due_at(&cluster, &builds, 2, 1_000).await;
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 2_000).await;
    held.armed.store(true, Ordering::SeqCst);
    gate.release.notify_one();
    within(60, "the flush first never began to go up", put.recv()).await;
    // Well past the bound, and no second flush begins.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(put.try_recv().is_err(), "a second flush beside the first");
    held.armed.store(false, Ordering::SeqCst);
    held.let_go.notify_one();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    let rows = rows_by_segment(&writer);
    assert!(rows.contains(&2_000), "{rows:?}");
    assert_eq!(rows.len(), 2, "{rows:?}");
}

/// A flush first's wait running out costs nothing but the commit's hold: the
/// turn, having waited as long as it may, goes back, stays counted, and the
/// rows go with the commit, behind what held the lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_first_whose_wait_runs_out_leaves_its_rows_to_the_commit() {
    let builds = MergeBuilds::new(1);
    builds.idle_for(Duration::from_millis(200));
    let mut cluster = Cluster::new().await;
    let (putting, mut put) = tokio::sync::mpsc::unbounded_channel();
    let held = Arc::new(HeldUpload {
        inner: cluster.blobs.clone(),
        kind: |key| key.ends_with(".vectors") && !key.contains("-merged"),
        builds: builds.clone(),
        armed: AtomicBool::new(false),
        putting,
        let_go: tokio::sync::Notify::new(),
        ended: Arc::default(),
    });
    cluster.blobs = held.clone();
    let writer = flushed_due_at(&cluster, &builds, 2, 1_000).await;
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 1_000).await;
    held.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    within(60, "the flush never began to go up", put.recv()).await;
    more_notes(&writer, 2_000_000, 1_000).await;
    gate.release.notify_one();
    until(5, "a flush first's wait held its turn", || {
        builds.turns_free() == 1
    })
    .await;
    assert!(
        builds.waiting_to_commit() > 0,
        "what the merge holds is not counted"
    );
    assert_eq!(builds.draining(), 0, "a merge going on drains nothing");
    held.armed.store(false, Ordering::SeqCst);
    held.let_go.notify_one();
    within(60, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    until(10, "still counted after it committed", || {
        builds.waiting_to_commit() == 0
    })
    .await;
    let rows = rows_by_segment(&writer);
    assert!(rows.contains(&1_000), "{rows:?}");
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(writer.partition().read(State::unflushed), 0);
}

/// A flush under way as a merge comes to commit takes what was due, and the
/// flush first, once it has the lock, finds too few rows to flush: those go
/// with the commit, as fewer than a flush do, and make no segment of their
/// own, as a flush behind a flush would on every commit under writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_first_behind_a_flush_that_took_its_rows_flushes_nothing() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let (putting, mut put) = tokio::sync::mpsc::unbounded_channel();
    let held = Arc::new(HeldUpload {
        inner: cluster.blobs.clone(),
        kind: |key| key.ends_with(".vectors") && !key.contains("-merged"),
        builds: builds.clone(),
        armed: AtomicBool::new(false),
        putting,
        let_go: tokio::sync::Notify::new(),
        ended: Arc::default(),
    });
    cluster.blobs = held.clone();
    let writer = flushed_due_at(&cluster, &builds, 2, 1_000).await;
    writer.timings().keep_events(true);
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 2_000).await;
    held.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    within(60, "the flush never began to go up", put.recv()).await;
    more_notes(&writer, 2_000_000, 10).await;
    gate.release.notify_one();
    tokio::time::sleep(Duration::from_millis(200)).await;
    held.armed.store(false, Ordering::SeqCst);
    held.let_go.notify_one();
    within(60, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    let events = writer.timings().drain_events();
    assert_eq!(
        holds(&events, Holder::Flush).len(),
        1,
        "flushed behind a flush"
    );
    assert_eq!(writer.partition().read(State::unflushed), 0);
}

/// A merge that finds few rows once it has the lock commits under it: let go,
/// a flush queued behind the merge would go first, and flush the few rows the
/// commit was to take, as the small segment flushing first is held back from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_that_finds_few_rows_keeps_the_lock_it_waited_for() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let (putting, mut put) = tokio::sync::mpsc::unbounded_channel();
    let held = Arc::new(HeldUpload {
        inner: cluster.blobs.clone(),
        kind: |key| key.ends_with(".vectors") && !key.contains("-merged"),
        builds: builds.clone(),
        armed: AtomicBool::new(false),
        putting,
        let_go: tokio::sync::Notify::new(),
        ended: Arc::default(),
    });
    cluster.blobs = held.clone();
    let writer = flushed_due_at(&cluster, &builds, 2, 1_000).await;
    writer.timings().keep_events(true);
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 2_000).await;
    held.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    within(60, "the flush never began to go up", put.recv()).await;
    more_notes(&writer, 2_000_000, 10).await;
    gate.release.notify_one();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let behind = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    held.armed.store(false, Ordering::SeqCst);
    held.let_go.notify_one();
    within(60, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    within(60, "the flush behind never ended", behind)
        .await
        .unwrap()
        .unwrap();
    let events = writer.timings().drain_events();
    assert_eq!(
        holds(&events, Holder::Flush).len(),
        1,
        "a flush behind the merge went ahead of its commit"
    );
    assert!(rows_by_segment(&writer).contains(&10));
}

/// A commit's wait with its turn is raced against a restore, as a plan's is:
/// it holds the lock for far longer than the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_under_way_sends_a_commit_s_turn_back_at_once() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let (gate, merging) = at_its_gate(&writer).await;
    let at = cluster.committed().await;
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: at.log_position,
        from_at: cluster.clock.now(),
    };
    let restoring = writer
        .restore_from(
            cluster.blobs.clone(),
            at.manifest.as_ref(),
            restore,
            None,
            &Claimed,
        )
        .await
        .unwrap();
    gate.release.notify_one();
    until(3, "a commit's turn stayed idle behind a restore", || {
        builds.turns_free() == 1
    })
    .await;
    drop(restoring);
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().is_ok());
    until(10, "still counted after it ended", || {
        builds.waiting_to_commit() == 0
    })
    .await;
}

/// A merge a restore has made stale makes no flush first: it will be dropped,
/// and flushing for it is a flush nobody asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_already_stale_makes_no_flush_first() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed_due_at(&cluster, &builds, 2, 100).await;
    let (gate, merging) = at_its_gate(&writer).await;
    let at = cluster.committed().await;
    let restored = writer.restore(at.manifest.as_ref(), at.log_position);
    within(60, "the restore never ended", restored)
        .await
        .unwrap();
    writer.timings().keep_events(true);
    more_notes(&writer, 1_000_000, 200).await;
    gate.release.notify_one();
    let merged = within(60, "the merge never ended", merging).await;
    assert_eq!(merged.unwrap().unwrap(), None);
    assert_eq!(writer.timings().merges_ended(MergeEnd::Stale), 1);
    let events = writer.timings().drain_events();
    assert_eq!(
        holds(&events, Holder::Flush),
        [],
        "flushed for a stale merge"
    );
    assert_eq!(writer.partition().read(State::unflushed), 200);
}

/// A flush first's commit that fails closes the writer. The merge stops
/// there: building the rows again for a commit no turn will be given to is
/// a second flush's worth of bytes for nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_first_that_closes_its_writer_ends_the_merge_there() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let manifests = Arc::new(NoManifests {
        inner: cluster.blobs.clone(),
        armed: AtomicBool::new(false),
    });
    let store = Arc::new(OneAtATime {
        inner: manifests.clone(),
        armed: AtomicBool::new(false),
        going_up: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
        uploads: AtomicUsize::new(0),
    });
    cluster.blobs = store.clone();
    let writer = flushed_due_at(&cluster, &builds, 2, 100).await;
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 200).await;
    let before = store.uploads.load(Ordering::SeqCst);
    manifests.armed.store(true, Ordering::SeqCst);
    gate.release.notify_one();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().is_err());
    assert!(writer.is_closed(), "the rule is of a writer closed");
    assert_eq!(
        store.uploads.load(Ordering::SeqCst) - before,
        1,
        "the rows were built again for a writer closed"
    );
    // Held until what it built is freed, off the async threads.
    until(10, "the merge's turn was never given back", || {
        builds.turns_free() == 1
    })
    .await;
}

/// A restore that comes in between a flush first and its commit drops the
/// merge, and the segment the flush left has been followed by nothing: so
/// the merge says a checkpoint was made, and whoever merges asks again, as
/// it does after a merge that went through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_in_the_hand_off_after_a_flush_first_has_the_merge_asked_again() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let (putting, mut put) = tokio::sync::mpsc::unbounded_channel();
    let held = Arc::new(HeldUpload {
        inner: cluster.blobs.clone(),
        kind: |key| key.ends_with(".vectors") && !key.contains("-merged"),
        builds: builds.clone(),
        armed: AtomicBool::new(false),
        putting,
        let_go: tokio::sync::Notify::new(),
        ended: Arc::default(),
    });
    cluster.blobs = held.clone();
    let writer = flushed_due_at(&cluster, &builds, 2, 100).await;
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 200).await;
    let rows = writer.partition().read(State::rows);
    let at = cluster.committed().await;
    held.armed.store(true, Ordering::SeqCst);
    gate.release.notify_one();
    within(60, "the flush first never began to go up", put.recv()).await;
    let restoring = tokio::spawn({
        let writer = writer.clone();
        async move {
            let head = at.manifest.as_ref();
            writer.restore(head, at.log_position).await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    held.armed.store(false, Ordering::SeqCst);
    held.let_go.notify_one();
    within(60, "the restore never ended", restoring)
        .await
        .unwrap()
        .unwrap();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(
        merged.unwrap().unwrap().is_some(),
        "a merge dropped after its flush first told of no checkpoint"
    );
    assert_eq!(writer.timings().merges_ended(MergeEnd::Stale), 1);
    assert_eq!(writer.partition().read(State::rows), rows, "rows lost");
    // The gate holds each merge: this one goes straight through it.
    gate.release.notify_one();
    let again = within(60, "the next merge never ended", writer.merge()).await;
    assert!(again.unwrap().is_some(), "nothing left to merge");
}

/// What flushes goes up one flush at a time, whoever asks: a flush asked for
/// by a request or a tenant's flush task, a merge's flush first, a flush
/// before letting go, and a merge's flush along. Each holds a flush's bytes,
/// and a node reckons one flush to a tenant.
#[derive(Debug)]
struct OneAtATime {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
    going_up: AtomicUsize,
    most: AtomicUsize,
    uploads: AtomicUsize,
}

#[async_trait]
impl Blobs for OneAtATime {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if !key.ends_with(".vectors") || key.contains("-merged") {
            return self.inner.put(key, bytes).await;
        }
        let going_up = self.going_up.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(going_up, Ordering::SeqCst);
        self.uploads.fetch_add(1, Ordering::SeqCst);
        while self.armed.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let put = self.inner.put(key, bytes).await;
        self.going_up.fetch_sub(1, Ordering::SeqCst);
        put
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

/// Two flushes' worth of a tenant's bytes never overlap: with a flush held
/// part way, a merge's flush first and a flush before letting go wait behind
/// it, and the merge's flush along behind those, each with rows to flush.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_flushes_one_at_a_time_whoever_asks() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let store = Arc::new(OneAtATime {
        inner: cluster.blobs.clone(),
        armed: AtomicBool::new(false),
        going_up: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
        uploads: AtomicUsize::new(0),
    });
    cluster.blobs = store.clone();
    let writer = flushed_due_at(&cluster, &builds, 2, 100).await;
    let before = store.uploads.load(Ordering::SeqCst);
    let (gate, merging) = at_its_gate(&writer).await;
    more_notes(&writer, 1_000_000, 200).await;
    store.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    let uploads = || store.uploads.load(Ordering::SeqCst) - before;
    until(10, "the flush never began to go up", || uploads() == 1).await;
    more_notes(&writer, 2_000_000, 200).await;
    gate.release.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let letting_go = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(uploads(), 1, "a flush went up beside another");
    store.armed.store(false, Ordering::SeqCst);
    within(60, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    within(60, "the flush before letting go never ended", letting_go)
        .await
        .unwrap()
        .unwrap();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    assert_eq!(store.most.load(Ordering::SeqCst), 1, "two flushes at once");
    assert!(uploads() >= 2, "only one flushed anything");
}

/// A commit waits for the building lock with what it built held. Behind a
/// long hold, as a clean's of up to two minutes on a slow store, it holds
/// its turn no longer than a merge waiting to plan does: the turn goes back
/// and another tenant's merge takes it. It keeps its place for the lock, and
/// what it holds stays counted, as draining, as no turn stands for it now,
/// until it commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_behind_a_long_hold_gives_its_turn_back_and_stays_counted() {
    let builds = MergeBuilds::new(1);
    let (mut one, other) = (Cluster::new().await, Cluster::new().await);
    let held = HeldListing::over(one.blobs.clone());
    one.blobs = held.clone();
    let first = flushed(&one, &builds, 2).await;
    first.timings().keep_events(true);
    let (gate, committing) = at_its_gate(&first).await;
    assert_eq!(builds.turns_free(), 0);
    assert_eq!(builds.draining(), 0, "a merge under way is no draining");
    held.armed.store(true, Ordering::SeqCst);
    let cleaning = tokio::spawn({
        let first = first.clone();
        async move { first.clean(Duration::ZERO).await }
    });
    until(10, "the clean never began", || {
        held.listing.load(Ordering::SeqCst)
    })
    .await;
    gate.release.notify_one();
    let waited = std::time::Instant::now();
    let bound = TURN_IDLE_AT_MOST.as_secs() + 1;
    until(bound, "a commit held its turn behind a clean", || {
        builds.turns_free() == 1
    })
    .await;
    assert!(
        waited.elapsed() >= TURN_IDLE_AT_MOST / 2,
        "the turn went back at once, after {:?}",
        waited.elapsed()
    );
    let holding = builds.waiting_to_commit();
    let peak = builds.largest_reckoned();
    assert!(holding > 0, "what it holds is not counted");
    assert!(
        holding < peak,
        "{holding} of a peak of {peak}: it holds its peak no more"
    );
    assert_eq!(builds.draining(), 0, "a merge going on drains nothing");
    assert_eq!(builds.planned_under_way(), 0, "its turn was given back");
    assert_eq!(builds.under_way(), 0, "counted among the turns held");
    // Too late to end it: it goes on to commit, and is counted as it was.
    assert!(first.stop_merges());
    assert_eq!(builds.waiting_to_commit(), holding);
    assert_eq!(builds.draining(), 0, "a stop too late drains nothing");
    let second = flushed(&other, &builds, 2).await;
    let merged = within(60, "no other merge took the turn", second.merge()).await;
    assert!(merged.unwrap().is_some());
    assert_eq!(
        builds.waiting_to_commit(),
        holding,
        "let go before it committed"
    );
    held.armed.store(false, Ordering::SeqCst);
    within(60, "the clean never ended", cleaning)
        .await
        .unwrap()
        .unwrap();
    let merged = within(60, "the commit never ended", committing).await;
    assert!(merged.unwrap().unwrap().is_some());
    until(10, "still counted after it committed", || {
        builds.waiting_to_commit() == 0
    })
    .await;
    assert_eq!(builds.turns_free(), 1);
    let idle: Vec<Duration> = first
        .timings()
        .drain_events()
        .iter()
        .filter(|event| event.timed == Timed::Merge(MergePhase::TurnIdle))
        .map(|event| event.took)
        .collect();
    let bound = TURN_IDLE_AT_MOST + Duration::from_secs(1);
    assert!(
        idle.iter().any(|idle| *idle >= TURN_IDLE_AT_MOST / 2),
        "{idle:?}"
    );
    assert!(idle.iter().all(|idle| *idle <= bound), "{idle:?}");
}

/// A store that hands a copy of each merged vectors file it is given, once
/// armed, to a thread of its own, which holds it until let go: as a cache
/// writes its local copy on a thread of its own, or a local store writes on
/// a blocking thread, whoever stops waiting.
#[derive(Debug)]
struct Copying {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
    let_go: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

#[async_trait]
impl Blobs for Copying {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if self.armed.load(Ordering::SeqCst) && key.contains("-merged.vectors") {
            let (copy, let_go) = (bytes.clone(), self.let_go.clone());
            std::thread::spawn(move || {
                let (gone, told) = &*let_go;
                let mut gone = gone.lock().unwrap();
                while !*gone {
                    gone = told.wait(gone).unwrap();
                }
                drop(copy);
            });
        }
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

/// What a stopped merge uploaded may be held on by a store's own thread
/// after the merge, its uploads and their deletes have all ended: the build
/// holds its turn, its count and what it drains until the last copy is let
/// go, wherever it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_a_stopped_merge_s_upload_holds_its_turn_until_it_is_let_go() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let copying = Arc::new(Copying {
        inner: cluster.blobs.clone(),
        armed: AtomicBool::new(false),
        let_go: Arc::default(),
    });
    cluster.blobs = copying.clone();
    let writer = flushed(&cluster, &builds, 2).await;
    copying.armed.store(true, Ordering::SeqCst);
    // Stopped once uploaded, as it loads back what it built.
    writer.stop_merges_at(Some(MergeStage::Loading));
    let merged = within(60, "the merge never gave up", writer.merge()).await;
    assert_eq!(merged.unwrap(), None);
    for _ in 0..30 {
        assert_eq!(
            builds.under_way(),
            1,
            "a build was let go while a store's thread held what it built"
        );
        assert_eq!(
            builds.turns_free(),
            0,
            "a build's turn was given back early"
        );
        assert!(
            builds.draining() > 0,
            "a stopped build stopped draining early"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (gone, told) = &*copying.let_go;
    *gone.lock().unwrap() = true;
    told.notify_all();
    until(5, "the build was never let go once the copy was", || {
        builds.under_way() == 0 && builds.turns_free() == 1
    })
    .await;
    assert_eq!(builds.draining(), 0);
}

/// A merge that commits gives its turn back, though a store keeps what it
/// uploaded, as one in memory does: what it built is the partition's now,
/// counted as what the partition holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_merge_gives_its_turn_back_though_its_store_keeps_its_files() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let mut random = Random(13);
    for round in 0..3 {
        let merged = within(
            60,
            "a merge waited for a turn a committed one kept",
            writer.merge(),
        );
        assert!(merged.await.unwrap().is_some(), "merge {round}");
        assert_eq!(builds.under_way(), 0, "merge {round}");
        assert_eq!(builds.turns_free(), 1, "merge {round}");
        let notes = (0..NOTES).map(|n| note((20 + round) * NOTES + n, &mut random));
        writer.commit(notes.collect()).await.unwrap();
        writer.flush().await.unwrap();
    }
}

/// Holds the claim a restore is made under.
struct Claimed;

#[async_trait]
impl Held for Claimed {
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

/// A merge on a writer that is restoring takes no turn: it could only be
/// dropped, the partition put back, and the turn is another's meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_while_its_writer_restores_takes_no_turn() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let at = cluster.committed().await;
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: at.log_position,
        from_at: cluster.clock.now(),
    };
    let restoring = writer
        .restore_from(
            cluster.blobs.clone(),
            at.manifest.as_ref(),
            restore,
            None,
            &Claimed,
        )
        .await
        .unwrap();
    let merged = within(
        5,
        "a merge on a writer that is restoring waited",
        writer.merge(),
    )
    .await;
    assert_eq!(merged.unwrap(), None);
    assert_eq!(builds.under_way(), 0);
    assert_eq!(builds.turns_free(), 1);
    drop(restoring);
    let next = within(60, "the next merge never ended", writer.merge()).await;
    assert!(next.unwrap().is_some());
}

/// A store that, once armed, fails every write of a manifest.
#[derive(Debug)]
struct NoManifests {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
}

#[async_trait]
impl Blobs for NoManifests {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if self.armed.load(Ordering::SeqCst) && key.contains("/manifest/") {
            return Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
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

/// A merge whose commit fails once it has kept its files gives its turn
/// back, though its store keeps them, as one in memory does: from there
/// they are the partition's to clean up, not the merge's to delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_whose_commit_fails_once_its_files_are_kept_gives_its_turn_back() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let failing = Arc::new(NoManifests {
        inner: cluster.blobs.clone(),
        armed: AtomicBool::new(false),
    });
    cluster.blobs = failing.clone();
    let writer = flushed(&cluster, &builds, 2).await;
    failing.armed.store(true, Ordering::SeqCst);
    let merged = within(60, "the merge never ended", writer.merge()).await;
    assert!(
        merged.is_err(),
        "a merge whose manifest is refused committed"
    );
    until(5, "a merge whose commit failed kept its turn", || {
        builds.under_way() == 0 && builds.turns_free() == 1
    })
    .await;
}

/// Two writers among `builds` of one turn: the first's merge built and
/// held there, the second's waiting for the turn until `due` says its
/// flush is due, when it gives way. Returns once it has.
async fn one_gave_way(
    builds: &Arc<MergeBuilds>,
    due: &Arc<AtomicBool>,
) -> (
    Arc<Writer>,
    tokio::task::JoinHandle<vellev_storage::Result<Option<LogPosition>>>,
    Arc<Writer>,
    Cluster,
) {
    let (one, other) = (Cluster::new().await, Cluster::new().await);
    let first = flushed(&one, builds, 2).await;
    let second = flushed(&other, builds, 2).await;
    let building = tokio::spawn({
        let first = first.clone();
        async move { first.merge().await }
    });
    until(60, "the first merge never came to build", || {
        builds.held() == 1
    })
    .await;
    let waiting = tokio::spawn({
        let (second, due) = (second.clone(), due.clone());
        async move {
            second
                .merge_giving_way(
                    &|| false,
                    &|| due.load(Ordering::SeqCst),
                    FlushFirst::default(),
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished(), "a merge gave way with no flush due");
    due.store(true, Ordering::SeqCst);
    let gave_way = within(5, "a merge never gave way to a due flush", waiting).await;
    assert_eq!(gave_way.unwrap().unwrap(), MergeOutcome::Nothing);
    (first, building, second, other)
}

/// A merge that gives way to a flush while it waits for its turn keeps its
/// place: the turn that comes free next is kept for its next attempt, not
/// taken by a merge that queued behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_that_gives_way_to_a_flush_keeps_its_place_for_a_turn() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let (one, other, third) = (
        Cluster::new().await,
        Cluster::new().await,
        Cluster::new().await,
    );
    let first = flushed(&one, &builds, 2).await;
    let second = flushed(&other, &builds, 2).await;
    let behind = flushed(&third, &builds, 2).await;
    let building = tokio::spawn({
        let first = first.clone();
        async move { first.merge().await }
    });
    until(60, "the first merge never came to build", || {
        builds.held() == 1
    })
    .await;
    let due = Arc::new(AtomicBool::new(false));
    let waiting = tokio::spawn({
        let (second, due) = (second.clone(), due.clone());
        async move {
            second
                .merge_giving_way(
                    &|| false,
                    &|| due.load(Ordering::SeqCst),
                    FlushFirst::default(),
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Queued behind the second.
    let queued = tokio::spawn({
        let behind = behind.clone();
        async move { behind.merge().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    due.store(true, Ordering::SeqCst);
    let gave_way = within(5, "a merge never gave way to a due flush", waiting).await;
    assert_eq!(gave_way.unwrap().unwrap(), MergeOutcome::Nothing);
    // The turn comes free.
    builds.let_one_go();
    let built = within(60, "the first merge never ended", building).await;
    assert!(built.unwrap().unwrap().is_some());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !builds.under_way_for(&behind.lease().key),
        "a merge queued behind one that gave way to a flush took its turn"
    );
    assert_eq!(builds.held(), 0);
    // Its next attempt takes the turn kept for it.
    due.store(false, Ordering::SeqCst);
    let next = tokio::spawn({
        let (second, due) = (second.clone(), due.clone());
        async move {
            second
                .merge_giving_way(
                    &|| false,
                    &|| due.load(Ordering::SeqCst),
                    FlushFirst::default(),
                )
                .await
        }
    });
    until(10, "the merge that gave way never took its turn", || {
        builds.under_way_for(&second.lease().key)
    })
    .await;
    builds.hold(None);
    let merged = within(60, "the merge that gave way never ended", next).await;
    assert!(matches!(merged.unwrap().unwrap(), MergeOutcome::Made(_)));
    let merged = within(60, "the merge behind it never ended", queued).await;
    assert!(merged.unwrap().unwrap().is_some());
    assert_eq!(builds.under_way(), 0);
    assert_eq!(builds.turns_free(), 1);
}

/// A merge stopped while it waits for its turn says it was stopped, not
/// that there was nothing to merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_stopped_while_it_waits_for_its_turn_says_so() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let (one, other) = (Cluster::new().await, Cluster::new().await);
    let first = flushed(&one, &builds, 2).await;
    let second = flushed(&other, &builds, 2).await;
    let building = tokio::spawn({
        let first = first.clone();
        async move { first.merge().await }
    });
    until(60, "the first merge never came to build", || {
        builds.held() == 1
    })
    .await;
    let waiting = tokio::spawn({
        let second = second.clone();
        async move {
            second
                .merge_giving_way(&|| false, &|| false, FlushFirst::default())
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    second.stop_merges();
    let stopped = within(5, "a stopped merge waited on", waiting).await;
    assert_eq!(stopped.unwrap().unwrap(), MergeOutcome::Stopped);
    builds.hold(None);
    within(60, "the first merge never ended", building)
        .await
        .unwrap()
        .unwrap();
}

/// A merge refused as its tenant is spared, once it has its turn and before
/// it has planned, says it was stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_refused_at_its_plan_as_spared_says_it_was_stopped() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let gate = writer.hold_merges_at_plan();
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move {
            writer
                .merge_giving_way(&|| false, &|| false, FlushFirst::default())
                .await
        }
    });
    within(60, "the merge never came to plan", gate.reached.notified()).await;
    writer.spare_merges();
    gate.release.notify_one();
    let refused = within(5, "a refused merge went on", merging).await;
    assert_eq!(refused.unwrap().unwrap(), MergeOutcome::Stopped);
    assert_eq!(writer.merges_refused(), 1);
}

/// A turn kept for a merge that gave way to a flush is let go once its
/// writer's merges are stopped, as letting the tenant go stops them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_kept_for_a_merge_is_let_go_once_its_merges_are_stopped() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let due = Arc::new(AtomicBool::new(false));
    let (_first, building, second, _other) = one_gave_way(&builds, &due).await;
    builds.let_one_go();
    within(60, "the first merge never ended", building)
        .await
        .unwrap()
        .unwrap();
    until(
        5,
        "the turn was not kept for the merge that gave way",
        || builds.turns_free() == 0,
    )
    .await;
    second.stop_merges();
    until(
        5,
        "a turn kept for a stopped writer was never let go",
        || builds.turns_free() == 1,
    )
    .await;
}

/// A turn kept for a merge that gave way to a flush is let go once its
/// writer is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_kept_for_a_merge_is_let_go_once_its_writer_is_dropped() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let due = Arc::new(AtomicBool::new(false));
    let (_first, building, second, _other) = one_gave_way(&builds, &due).await;
    builds.let_one_go();
    within(60, "the first merge never ended", building)
        .await
        .unwrap()
        .unwrap();
    until(
        5,
        "the turn was not kept for the merge that gave way",
        || builds.turns_free() == 0,
    )
    .await;
    drop(second);
    until(
        5,
        "a turn kept for a dropped writer was never let go",
        || builds.turns_free() == 1,
    )
    .await;
}

/// A turn kept for a merge that gave way to a flush, never taken up, is let
/// go once it has been kept as long as it is kept at most.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_kept_for_a_merge_never_taken_up_is_let_go() {
    let builds = MergeBuilds::new(1);
    builds.park_for(Duration::from_millis(300));
    builds.hold(Some(Holding::UntilLetGo));
    let due = Arc::new(AtomicBool::new(false));
    let (_first, building, _second, _other) = one_gave_way(&builds, &due).await;
    builds.let_one_go();
    within(60, "the first merge never ended", building)
        .await
        .unwrap()
        .unwrap();
    until(
        5,
        "the turn was not kept for the merge that gave way",
        || builds.turns_free() == 0,
    )
    .await;
    until(5, "a turn kept and never taken up was never let go", || {
        builds.turns_free() == 1
    })
    .await;
}

/// A merge dropped with its runtime, where nothing is left to delete what
/// it uploaded from a store that keeps what it is given, as one in memory
/// does, gives its turn back all the same.
#[test]
fn a_merge_dropped_with_its_runtime_gives_its_turn_back() {
    let builds = MergeBuilds::new(1);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    // The store outlives the runtime, as a node's does its tasks.
    let store = runtime.block_on(async {
        let mut cluster = Cluster::new().await;
        let (putting, mut put) = tokio::sync::mpsc::unbounded_channel();
        let held = Arc::new(HeldUpload {
            inner: cluster.blobs.clone(),
            // Its vectors are kept by then.
            kind: |key| key.contains("-merged.segment"),
            builds: builds.clone(),
            armed: AtomicBool::new(false),
            putting,
            let_go: tokio::sync::Notify::new(),
            ended: Arc::default(),
        });
        cluster.blobs = held.clone();
        let writer = flushed(&cluster, &builds, 2).await;
        held.armed.store(true, Ordering::SeqCst);
        tokio::spawn(async move { writer.merge().await });
        within(60, "the merge's segment never began to go up", put.recv()).await;
        assert_eq!(builds.turns_free(), 0);
        held.inner.clone()
    });
    drop(runtime);
    assert_eq!(
        builds.turns_free(),
        1,
        "a merge dropped with its runtime kept its turn"
    );
    drop(store);
}

/// A store that, once armed, keeps the merged vectors it is given and
/// answers that the write failed: as a write that will land late, or a
/// thread that never ends.
#[derive(Debug)]
struct Keeping {
    inner: Arc<dyn Blobs>,
    armed: AtomicBool,
    kept: Mutex<Vec<Bytes>>,
}

#[async_trait]
impl Blobs for Keeping {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if self.armed.load(Ordering::SeqCst) && key.contains("-merged.vectors") {
            self.kept.lock().unwrap().push(bytes);
            return Err(StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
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

/// What a store keeps of a failed merge's upload holds the merge's turn,
/// but not for good: once held longer than any store's write of it may
/// take, the turn is let go, so that a writer's merges never wait forever
/// behind a write that will not end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_held_by_what_a_store_keeps_of_a_failed_merge_is_let_go_in_time() {
    let builds = MergeBuilds::new(1);
    builds.let_go_held_after(Duration::from_millis(300));
    let mut cluster = Cluster::new().await;
    let keeping = Arc::new(Keeping {
        inner: cluster.blobs.clone(),
        armed: AtomicBool::new(false),
        kept: Mutex::default(),
    });
    cluster.blobs = keeping.clone();
    let writer = flushed(&cluster, &builds, 2).await;
    keeping.armed.store(true, Ordering::SeqCst);
    let failed = within(60, "the merge never ended", writer.merge()).await;
    assert!(failed.is_err(), "a merge whose upload failed committed");
    assert_eq!(keeping.kept.lock().unwrap().len(), 1);
    keeping.armed.store(false, Ordering::SeqCst);
    let next = within(
        10,
        "a merge waited for good behind what a store keeps of a failed one",
        writer.merge(),
    )
    .await;
    assert!(next.unwrap().is_some());
    // Its turn gone, what the store keeps is counted still, as draining,
    // until the store lets it go.
    assert_eq!(builds.held_let_go(), 1);
    assert!(
        builds.draining() > 0,
        "what a store keeps past the bound was no longer counted"
    );
    keeping.kept.lock().unwrap().clear();
    until(5, "what a store let go was counted still", || {
        builds.draining() == 0
    })
    .await;
}

/// A turn kept for a merge that gave way to a flush is let go as soon as its
/// writer's next merge finds it may not merge, as with its lease taken by
/// another writer, not only once kept as long as it is kept at most.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_kept_for_a_merge_is_let_go_once_its_next_attempt_may_not_merge() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let due = Arc::new(AtomicBool::new(false));
    let (_first, building, second, other) = one_gave_way(&builds, &due).await;
    builds.let_one_go();
    within(60, "the first merge never ended", building)
        .await
        .unwrap()
        .unwrap();
    until(
        5,
        "the turn was not kept for the merge that gave way",
        || builds.turns_free() == 0,
    )
    .await;
    // Another writer takes the lease.
    let _owner = other.writer().await;
    let merged = within(10, "a merge on a lease taken never ended", second.merge()).await;
    assert_eq!(merged.unwrap(), None);
    until(
        5,
        "a turn kept for a merge whose writer may no longer merge was never let go",
        || builds.turns_free() == 1,
    )
    .await;
}

/// M7-R10, at the writer: a sweep taking the merges of a tenant none of
/// whose merges has planned stops the one queued for a turn, once, and no
/// merge begins on the writer after: not the one asked for next, which
/// takes no turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn taking_the_merges_of_a_writer_with_none_planned_stops_the_one_queued_and_begins_none() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let (one, other) = (Cluster::new().await, Cluster::new().await);
    let first = flushed(&one, &builds, 2).await;
    let second = flushed(&other, &builds, 2).await;
    let building = tokio::spawn({
        let first = first.clone();
        async move { first.merge().await }
    });
    until(60, "the first merge never came to build", || {
        builds.held() == 1
    })
    .await;
    let waiting = tokio::spawn({
        let second = second.clone();
        async move { second.merge().await }
    });
    until(10, "the second merge never queued for a turn", || {
        builds.asking() == 1
    })
    .await;
    assert_eq!(
        second.end_merges_unless_held(),
        MergesEnded::Ended { stopped: true },
        "the merge queued for a turn was not stopped"
    );
    let given_up = within(10, "the merge queued for a turn never gave up", waiting).await;
    assert_eq!(given_up.unwrap().unwrap(), None);
    assert_eq!(
        second.end_merges_unless_held(),
        MergesEnded::Ended { stopped: false },
        "one merge stopped twice"
    );
    let taken = builds.turns_taken();
    builds.hold(None);
    let built = within(60, "the first merge never ended", building).await;
    assert!(built.unwrap().unwrap().is_some());
    let next = within(10, "a merge on a writer taken never ended", second.merge()).await;
    assert_eq!(next.unwrap(), None, "a merge began on a writer taken");
    assert_eq!(builds.turns_taken(), taken, "a merge took a turn");
}

/// M7-R-C, at the writer: a merge that has planned is not taken: it is not
/// stopped, and commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn taking_the_merges_of_a_writer_whose_merge_has_planned_changes_nothing() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    until(60, "the merge never came to build", || builds.held() == 1).await;
    assert_eq!(writer.end_merges_unless_held(), MergesEnded::Planned);
    assert_eq!(builds.draining(), 0, "the merge planned was stopped");
    builds.hold(None);
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some(), "the merge was lost");
}

/// M7-R-B: a merge stopped between its plan and its mark is dropped there,
/// and was never reckoned: it adds nothing to what merges may hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_stopped_before_it_is_marked_planned_reckons_nothing() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let gate = writer.hold_merges_at_plan();
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    within(60, "the merge never planned", gate.reached.notified()).await;
    writer.stop_merges();
    gate.release.notify_one();
    let ended = within(60, "the merge never ended", merging).await;
    assert_eq!(ended.unwrap().unwrap(), None);
    assert_eq!(builds.largest_reckoned(), 0, "a merge stopped was reckoned");
    assert_eq!(builds.draining(), 0);
}

/// I13-R1: a merge plans while a flush, a clean or a restore holds its
/// partition's building lock: it waits for nothing, and holds its turn,
/// idle for no time, for a plan it makes with no lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_plans_while_the_building_lock_is_held() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    writer.timings().keep_events(true);
    let gate = writer.hold_merges_at_plan();
    let lock = writer.building_when_free().await;
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    within(
        5,
        "the merge waited for the building lock to plan",
        gate.reached.notified(),
    )
    .await;
    assert!(builds.under_way_for(&writer.lease().key));
    assert_eq!(builds.turns_free(), 0, "a turn went back for a plan");
    gate.release.notify_one();
    drop(lock);
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    let events = writer.timings().drain_events();
    assert!(
        !events
            .iter()
            .any(|event| event.timed == Timed::Merge(MergePhase::TurnIdle)
                && event.took > Duration::from_millis(100)),
        "a turn idled for a plan: {events:?}"
    );
}

/// I13-R3: a restore under way as the merge has planned drops it as stale,
/// before it is reckoned: it commits nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_under_way_at_the_plan_drops_the_merge_unreckoned() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let gate = writer.hold_merges_at_plan();
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    within(60, "the merge never planned", gate.reached.notified()).await;
    let at = cluster.committed().await;
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: at.log_position,
        from_at: cluster.clock.now(),
    };
    let restoring = within(
        5,
        "a restore waited for a merge's plan",
        writer.restore_from(
            cluster.blobs.clone(),
            at.manifest.as_ref(),
            restore,
            None,
            &Claimed,
        ),
    )
    .await
    .unwrap();
    gate.release.notify_one();
    let ended = within(60, "the merge never ended", merging).await;
    assert_eq!(ended.unwrap().unwrap(), None);
    assert_eq!(builds.largest_reckoned(), 0, "a dropped merge was reckoned");
    assert_eq!(writer.timings().merges_ended(MergeEnd::Stale), 1);
    drop(restoring);
}

/// I13-R4: a restore made after the epoch was read and before the plan is
/// checked drops the merge as stale, unreckoned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_made_at_the_plan_drops_the_merge_unreckoned() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let gate = writer.hold_merges_at_plan();
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    within(60, "the merge never planned", gate.reached.notified()).await;
    let at = cluster.committed().await;
    let restored = writer.restore(at.manifest.as_ref(), at.log_position);
    within(5, "a restore waited for a merge's plan", restored)
        .await
        .unwrap();
    gate.release.notify_one();
    let ended = within(60, "the merge never ended", merging).await;
    assert_eq!(ended.unwrap().unwrap(), None);
    assert_eq!(builds.largest_reckoned(), 0, "a dropped merge was reckoned");
    assert_eq!(writer.timings().merges_ended(MergeEnd::Stale), 1);
}

/// I13-R5: a merge at its plan holds no lock, so a take finds the lock free,
/// and the merge, not yet marked planned, is stopped there and reckons
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_at_its_plan_leaves_the_building_lock_free_to_a_take() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let gate = writer.hold_merges_at_plan();
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    within(60, "the merge never planned", gate.reached.notified()).await;
    let free = writer.building_if_free();
    assert!(free.is_some(), "a merge held the building lock to plan");
    drop(free);
    assert_eq!(
        writer.end_merges_unless_held(),
        MergesEnded::Ended { stopped: true }
    );
    gate.release.notify_one();
    let ended = within(60, "the merge never ended", merging).await;
    assert_eq!(ended.unwrap().unwrap(), None);
    assert_eq!(builds.largest_reckoned(), 0);
    assert_eq!(writer.timings().merges_ended(MergeEnd::Stopped), 1);
}

/// A store that, once armed, holds the next upload of one kind of file,
/// a merged segment's apart, until let go.
#[derive(Debug)]
struct HeldFlushes {
    inner: Arc<dyn Blobs>,
    kind: fn(&str) -> bool,
    armed: AtomicBool,
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl HeldFlushes {
    /// Holding a flushed segment's upload.
    fn over(cluster: &mut Cluster) -> Arc<Self> {
        Self::of(cluster, |key| {
            key.ends_with(".segment") && !key.contains("-merged")
        })
    }

    /// Holding a checkpoint's, which names what was uploaded before it.
    fn over_the_checkpoint(cluster: &mut Cluster) -> Arc<Self> {
        Self::of(cluster, |key| key.contains("/manifest/"))
    }

    fn of(cluster: &mut Cluster, kind: fn(&str) -> bool) -> Arc<Self> {
        let held = Arc::new(Self {
            inner: cluster.blobs.clone(),
            kind,
            armed: AtomicBool::new(false),
            reached: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        cluster.blobs = held.clone();
        held
    }
}

#[async_trait]
impl Blobs for HeldFlushes {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if (self.kind)(key) && self.armed.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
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

/// Wait until `done`, asking often.
async fn comes(what: &str, done: impl Fn() -> bool) {
    within(60, what, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// M9-R2. While a flush's build is held, what the node's flushes hold is its
/// reckoning, and two flushes' is both; nothing once they have committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_is_counted_while_it_builds_and_not_once_committed() {
    let builds = MergeBuilds::new(1);
    let (one, other) = (Cluster::new().await, Cluster::new().await);
    let writers = [
        flushed(&one, &builds, 0).await,
        flushed(&other, &builds, 0).await,
    ];
    for writer in &writers {
        more_notes(writer, 0, 1_000).await;
    }
    assert_eq!(builds.flush_build_bytes(), 0);
    builds.hold(Some(Holding::FlushUntilStopped));
    let flush = |writer: &Arc<Writer>| {
        let writer = writer.clone();
        tokio::spawn(async move { writer.flush().await })
    };
    let first = flush(&writers[0]);
    comes("the first flush never built", || builds.held() == 1).await;
    let alone = builds.flush_build_bytes();
    assert!(alone > 0, "a flush under way is not counted");
    assert_eq!(alone, builds.last_flush_reckoned());
    let second = flush(&writers[1]);
    comes("the second flush never built", || builds.held() == 2).await;
    assert_eq!(
        builds.flush_build_bytes(),
        alone + builds.last_flush_reckoned()
    );
    builds.hold(None);
    for flushing in [first, second] {
        within(60, "a flush never ended", flushing)
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(builds.flush_build_bytes(), 0);
}

/// M9-R2. A flush whose upload fails holds nothing once it has failed.
#[tokio::test]
async fn a_flush_that_fails_is_counted_no_more() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let observed = cluster.observed();
    cluster.blobs = observed.clone();
    let writer = flushed(&cluster, &builds, 0).await;
    more_notes(&writer, 0, 1_000).await;
    observed.fail_puts.store(true, Ordering::SeqCst);
    assert!(writer.flush().await.is_err());
    assert!(builds.last_flush_reckoned() > 0, "it was never counted");
    assert_eq!(builds.flush_build_bytes(), 0);
}

/// M9-R2. A flush no longer awaited, as its build runs on, is counted until
/// the build has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_dropped_is_counted_until_its_build_has_ended() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 0).await;
    more_notes(&writer, 0, 1_000).await;
    builds.hold(Some(Holding::FlushUntilStopped));
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    comes("the flush never built", || builds.held() == 1).await;
    let counted = builds.flush_build_bytes();
    assert!(counted > 0, "a flush under way is not counted");
    flushing.abort();
    assert!(flushing.await.unwrap_err().is_cancelled());
    assert_eq!(builds.flush_build_bytes(), counted);
    builds.hold(None);
    comes("the build dropped is counted still", || {
        builds.flush_build_bytes() == 0
    })
    .await;
}

/// M9-R2. The rows a merge flushes along with its commit are counted while
/// that flush is under way, and not once the merge has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_along_with_a_merge_is_counted_while_under_way() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let held = HeldFlushes::over(&mut cluster);
    let writer = flushed(&cluster, &builds, 2).await;
    let (gate, merging) = at_its_gate(&writer).await;
    let before = builds.last_flush_reckoned();
    more_notes(&writer, 10_000, 1_000).await;
    held.armed.store(true, Ordering::SeqCst);
    gate.release.notify_one();
    within(60, "the merge flushed nothing", held.reached.notified()).await;
    assert_ne!(builds.last_flush_reckoned(), before);
    assert_eq!(builds.flush_build_bytes(), builds.last_flush_reckoned());
    held.release.notify_one();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    assert_eq!(builds.flush_build_bytes(), 0);
}

/// M9-R2. A flush is counted past its upload, until its segment is adopted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_is_counted_until_its_segment_is_adopted() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let held = HeldFlushes::over_the_checkpoint(&mut cluster);
    let writer = flushed(&cluster, &builds, 0).await;
    more_notes(&writer, 0, 1_000).await;
    held.armed.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let writer = writer.clone();
        async move { writer.flush().await }
    });
    within(60, "the flush never committed", held.reached.notified()).await;
    assert!(
        builds.flush_build_bytes() > 0,
        "uploaded, and counted no more"
    );
    held.release.notify_one();
    within(60, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(builds.flush_build_bytes(), 0);
}

/// M9-R2. So is the flush a node makes of a tenant it lets go, under the
/// building lock it holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_let_go_s_flush_is_counted_while_it_builds() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 0).await;
    more_notes(&writer, 0, 1_000).await;
    builds.hold(Some(Holding::FlushUntilStopped));
    let stop = vellev_index::stop::Stop::new();
    let flushing = tokio::spawn({
        let (writer, stop) = (writer.clone(), stop.clone());
        async move {
            let mut building = writer.building_if_free().expect("nothing builds");
            building.flush(&stop).await
        }
    });
    comes("the flush never built", || builds.held() == 1).await;
    assert!(builds.flush_build_bytes() > 0, "not counted");
    builds.hold(None);
    within(60, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(builds.flush_build_bytes(), 0);
}

/// DW-1171: a clean that gives way does so to a merge waiting to commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clean_gives_way_to_a_merge_at_its_commit() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let (gate, merging) = at_its_gate(&writer).await;
    let lock = writer.building_when_free().await;
    // The lock is queued for in turn: the clean first, which one poll puts
    // there, then the merge.
    let mut cleaning = Box::pin(writer.clean_yielding(Duration::ZERO, &|| false));
    assert!(futures::poll!(&mut cleaning).is_pending());
    gate.release.notify_one();
    until(60, "the merge never came for the lock", || {
        writer.waiting_for_building() == 1
    })
    .await;
    drop(lock);
    let cleaned = within(60, "the clean never ended", cleaning).await;
    assert_eq!(cleaned.unwrap(), 0);
    assert!(writer.clean_unfinished(), "the clean did not give way");
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
}

/// PR 12, mark A5: the rows a committed merge wrote are counted, its
/// segment's and no dead row among them; none of them as lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_committed_merge_are_counted_as_written() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 4).await;
    let dead = (0..25_u32).map(|n| Mutation::Delete {
        collection: name("notes"),
        id: ObjectId(uuid::Uuid::from_u128(u128::from(n) + 1_000_u128)),
        only_if_version: None,
    });
    writer.commit(dead.collect()).await.unwrap();
    assert_eq!(writer.timings().merge_rows_written(), 0);
    assert!(writer.merge().await.unwrap().is_some());
    let rows = rows_by_segment(&writer);
    assert_eq!(writer.timings().merge_rows_written(), rows[0], "{rows:?}");
    assert_eq!(rows[0], u64::from(4 * NOTES - 25));
    assert_eq!(writer.timings().merge_rows_lost(), 0);
}

/// PR 12: rows a merge built and then lost, stopped before its commit, are
/// counted apart, and not as written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_merge_stopped_after_it_built_are_counted_as_lost() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::BuiltUntilLetGo));
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    until(60, "the merge was never built", || builds.held() == 1).await;
    assert!(writer.stop_merges());
    builds.hold(None);
    let merged = within(60, "the merge never ended", merging).await;
    assert_eq!(merged.unwrap().unwrap(), None);
    assert_eq!(writer.timings().merge_rows_written(), 0);
    assert_eq!(writer.timings().merge_rows_lost(), u64::from(2 * NOTES));
}

/// PR 12: a merge whose commit fails wrote no rows: its are lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_merge_whose_commit_fails_are_counted_as_lost() {
    let builds = MergeBuilds::new(1);
    let mut cluster = Cluster::new().await;
    let observed = cluster.observed();
    cluster.blobs = observed.clone();
    let writer = flushed(&cluster, &builds, 2).await;
    let (gate, merging) = at_its_gate(&writer).await;
    observed.fail_puts.store(true, Ordering::SeqCst);
    gate.release.notify_one();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().is_err());
    assert_eq!(writer.timings().merge_rows_written(), 0);
    assert_eq!(writer.timings().merge_rows_lost(), u64::from(2 * NOTES));
}

/// PR 12: a merge dropped once its commit landed wrote its rows: they are
/// counted as written, not lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_merge_dropped_once_adopted_are_counted_as_written() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let gate = writer.hold_checkpoints_once_adopted();
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    within(60, "the merge was never adopted", gate.reached.notified()).await;
    merging.abort();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.is_err_and(|error| error.is_cancelled()));
    assert_eq!(writer.timings().merge_rows_written(), u64::from(2 * NOTES));
    assert_eq!(writer.timings().merge_rows_lost(), 0);
}

/// PR 12, mark A1: a running build's plan is counted under way; once the
/// merge is stopped it is counted draining, and never in both; once ended,
/// in neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_s_plan_is_under_way_until_stopped_and_then_draining() {
    let builds = MergeBuilds::new(1);
    builds.hold(Some(Holding::UntilLetGo));
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let merging = tokio::spawn({
        let writer = writer.clone();
        async move { writer.merge().await }
    });
    until(60, "the merge was never built", || builds.held() == 1).await;
    let planned = builds.planned_under_way();
    assert!(planned > 0);
    assert_eq!(builds.draining(), 0);
    assert_eq!(builds.planned_and_draining(), (planned, 0));
    assert!(writer.stop_merges());
    assert_eq!(builds.planned_under_way(), 0);
    assert!(builds.draining() > 0);
    assert_eq!(builds.planned_and_draining(), (0, builds.draining()));
    builds.hold(None);
    let merged = within(60, "the merge never ended", merging).await;
    assert_eq!(merged.unwrap().unwrap(), None);
    until(30, "the turn was never given back", || {
        builds.under_way() == 0
    })
    .await;
    assert_eq!((builds.planned_under_way(), builds.draining()), (0, 0));
    assert_eq!(planned, builds.last_planned());
}

/// PR 12, mark A1: a build asked to stop once past where a stop ends it,
/// still holding its turn, is under way and drains nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_stopped_while_it_commits_is_still_counted_under_way() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    let (gate, merging) = at_its_gate(&writer).await;
    let planned = builds.planned_under_way();
    assert!(planned > 0);
    writer.stop_merges();
    assert_eq!(builds.planned_under_way(), planned);
    assert_eq!(builds.draining(), 0);
    assert_eq!(builds.planned_and_draining(), (planned, 0));
    gate.release.notify_one();
    let merged = within(60, "the merge never ended", merging).await;
    assert!(merged.unwrap().unwrap().is_some());
    until(30, "the turn was never given back", || {
        builds.under_way() == 0
    })
    .await;
    assert_eq!(builds.planned_under_way(), 0);
}

/// PR 12: a flush is recorded phase by phase, each once, their sum no more
/// than the whole of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_is_recorded_phase_by_phase() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    more_notes(&writer, 0, 1_000).await;
    writer.timings().keep_events(true);
    let begun = std::time::Instant::now();
    writer.flush().await.unwrap();
    let whole = begun.elapsed();
    let phases = flush_phases(&writer.timings().drain_records());
    let named: Vec<FlushPhase> = phases.iter().map(|(phase, _)| *phase).collect();
    assert_eq!(named, FlushPhase::ALL);
    let sum: Duration = phases.iter().map(|(_, took)| *took).sum();
    assert!(sum <= whole, "{phases:?} over {whole:?}");
}

/// PR 12: an index repair and a curve commit build and upload as a flush
/// does, and are not recorded as one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_flush_is_recorded_as_one() {
    let builds = MergeBuilds::new(1);
    let cluster = Cluster::new().await;
    let writer = flushed(&cluster, &builds, 2).await;
    writer.timings().keep_events(true);
    assert!(writer.merge().await.unwrap().is_some());
    assert_eq!(flush_phases(&writer.timings().drain_records()), []);
}

/// PR 12: a flush whose upload fails is recorded with no commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_whose_upload_fails_records_no_commit() {
    let mut cluster = Cluster::new().await;
    let observed = cluster.observed();
    cluster.blobs = observed.clone();
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    more_notes(&writer, 0, 100).await;
    writer.timings().keep_events(true);
    observed.fail_puts.store(true, Ordering::SeqCst);
    assert!(writer.flush().await.is_err());
    let phases = flush_phases(&writer.timings().drain_records());
    let named: Vec<FlushPhase> = phases.iter().map(|(phase, _)| *phase).collect();
    assert_eq!(named, [FlushPhase::Copy, FlushPhase::Build]);
}

fn flush_phases(records: &[Record]) -> Vec<(FlushPhase, Duration)> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::FlushPhase { phase, took, .. } => Some((*phase, *took)),
            _ => None,
        })
        .collect()
}

/// PR 12: an open has one start and one end, however it ends: one dropped
/// with nothing said was cancelled. Nothing is recorded while no bench
/// keeps records.
#[test]
fn an_open_has_one_start_and_one_end_however_it_ends() {
    let timings = Arc::new(Timings::default());
    let p = || "p".to_owned();
    timings.opening(p, OpenKind::Writer, None).opened(1, 2);
    assert_eq!(timings.drain_records(), []);
    timings.keep_events(true);
    timings.opening(p, OpenKind::Writer, None).opened(1, 2);
    timings
        .opening(p, OpenKind::Copy, Some(EntryState::Open))
        .failed();
    drop(timings.opening(p, OpenKind::Copy, None));
    let records = timings.drain_records();
    let ends: Vec<OpenOutcome> = records
        .iter()
        .filter_map(|record| match record {
            Record::OpenEnded { outcome, .. } => Some(*outcome),
            _ => None,
        })
        .collect();
    assert_eq!(
        ends,
        [
            OpenOutcome::Opened,
            OpenOutcome::Failed,
            OpenOutcome::Cancelled
        ]
    );
    assert_eq!(records.len(), 6, "{records:?}");
}
