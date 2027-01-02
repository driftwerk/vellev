//! A node's merges (merge note, step 3, §7 and §7.7; node memory note,
//! §2.7). Over its memory budget it keeps a tenant whose merge has planned,
//! for so long at the most, and stops no merge for the budget. It builds at
//! most `MERGE_BUILDS` merges at once, a stopped one that runs on still
//! among them until it ends, and what that one was reckoned to hold counts
//! as draining until then.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use vellev_core::{
    Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
    ObjectId, Property, RequestId, TenantId,
};
use vellev_embed::{Embedders, Settings as EmbedSettings};
use vellev_node::{LetGoSpares, MergesStopped, Node, NodeError, Settings};
use vellev_storage::blobs::{Blobs, CachedBlobs, Listed, ObjectBlobs, SpillFigures, SpillsTold};
use vellev_storage::coordinator::{Coordinator, MemoryCoordinator, Point};
use vellev_storage::timings::{Holder, MergeAt, MergeEnd, Record, Timed};
use vellev_storage::{Disk, Holding, MergeGate, Mutation, State, MERGE_BUILDS};

/// Notes written between flushes: as many as a flush is made at.
const NOTES: u128 = 10;

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

fn notes() -> Mutation {
    Mutation::CreateCollection(Box::new(Collection {
        name: CollectionName::new("notes").unwrap(),
        properties: vec![Property::new("title", DataType::Text).searchable()],
        embedding: Embedding {
            provider: EmbeddingProvider::None,
            model: "stand-in".into(),
            dimensions: 2,
            query_prefix: None,
            document_prefix: None,
            properties: vec![],
        },
        distance: Distance::Cosine,
        bm25: Bm25::default(),
        access_rule: None,
        backup: true,
    }))
}

fn note(n: u128) -> Mutation {
    Mutation::Upsert {
        collection: CollectionName::new("notes").unwrap(),
        id: ObjectId(uuid::Uuid::from_u128(n)),
        properties: serde_json::json!({ "title": format!("note {n} of a few") })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![1.0, n as f32]),
        only_if_version: None,
    }
}

/// A node, as `set` sets it up, on a coordinator and store of its own.
fn node(set: impl FnOnce(&mut Settings)) -> Node {
    let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    node_on(blobs, set)
}

/// A node, as `set` sets it up, on a coordinator of its own and `blobs`.
fn node_on(blobs: Arc<dyn Blobs>, set: impl FnOnce(&mut Settings)) -> Node {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
    let mut settings = Settings {
        warm: None,
        ..Settings::new(NodeId::generate("node"))
    };
    set(&mut settings);
    Node::new(
        coordinator,
        blobs,
        Arc::new(Embedders::new(EmbedSettings::default())),
        settings,
    )
}

/// What `work` comes to within `limit` seconds: a merge that is never
/// stopped, or a turn never given back, fails its rule in seconds rather
/// than hanging it.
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

/// Make tenant `name` through `node`, and write it four flushes' worth of
/// notes, each flushed by the node as it looks after the tenant: the round
/// after the fourth merges the four segments. The tenant is not held after.
async fn four_flushes(node: &Node, name: &str) {
    node.create_tenant(&tenant(name)).await.unwrap();
    let held = node.tenant(&tenant(name)).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        let flushed = || held.read(State::unflushed) == 0;
        until(30, "the node never flushed the tenant", flushed).await;
    }
}

/// Sweep until `node` holds no tenant.
async fn swept_away(node: &Node) {
    within(10, "never let go once its merge ended", async {
        while node.resident() > 0 {
            node.sweep_now().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
}

/// The tenants a sweep during a free finds: "freeing", held, with what its
/// merge replaced waiting to be freed; "merging", with a merge of its own
/// under way, held where it builds; and "idle", which nothing holds.
struct Freeing {
    held: Arc<vellev_node::Tenant>,
    frees: Arc<vellev_storage::FreesHeld>,
}

impl Drop for Freeing {
    fn drop(&mut self) {
        self.frees.let_go();
    }
}

/// `node`'s three tenants, as [`Freeing`] says.
async fn freeing_beside_a_merge(node: &Node) -> Freeing {
    let builds = node.merge_builds();
    node.create_tenant(&tenant("idle")).await.unwrap();
    let idle = node.tenant(&tenant("idle")).await.unwrap();
    idle.write(vec![notes(), note(1)]).await.unwrap();
    drop(idle);
    node.create_tenant(&tenant("freeing")).await.unwrap();
    let held = node.tenant(&tenant("freeing")).await.unwrap();
    let frees = held.partition().hold_frees();
    let freeing = Freeing { held, frees };
    freeing.held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        freeing.held.write(batch).await.unwrap();
        let flushed = || freeing.held.read(State::unflushed) == 0;
        until(30, "the node never flushed the tenant", flushed).await;
    }
    until(30, "the merge's free never began", || {
        freeing.frees.reached() > 0
    })
    .await;
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(node, "merging").await;
    until(30, "the other merge never began", || builds.held() == 1).await;
    freeing
}

/// What a tenant has yet to free leaves by itself: a sweep during a free
/// neither lets a tenant go nor stops a merge for it, though it would put
/// the node over its budget were it counted in what the tenants hold. The
/// budget here lies between the two, worked out on a node of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sweep_during_a_free_stops_nothing_and_lets_nothing_go() {
    let set = |settings: &mut Settings| settings.flush_rows = NOTES as usize;
    let measured = node(set);
    let freeing = freeing_beside_a_merge(&measured).await;
    let to_free = measured.freeing();
    assert!(to_free > 0, "nothing counted as being freed");
    assert_eq!(to_free, freeing.held.partition().freeing());
    let mut held = 0;
    for name in ["idle", "freeing", "merging"] {
        let tenant = measured.tenant(&tenant(name)).await.unwrap();
        held += tenant.partition().figures().resident;
    }
    measured.merge_builds().hold(None);
    drop(freeing);

    let node = node(|settings| {
        set(settings);
        settings.memory = Some(held + to_free / 2);
    });
    let freeing = freeing_beside_a_merge(&node).await;
    let builds = node.merge_builds().clone();
    // Past the least a tenant is kept for, so that it could be let go: all
    // but "freeing", used now, which were it among those chosen would cover
    // what is over, and leave the other merge be.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    node.tenant(&tenant("freeing")).await.unwrap();
    node.sweep_now().await;
    // The census is taken as a sweep begins: a second one finds what the
    // first let go.
    node.sweep_now().await;
    let merges = node.merges();
    assert_eq!(
        (node.census().holding.writers, merges.stopped_for_budget),
        (3, 0),
        "tenants held and merges stopped"
    );
    assert_eq!(merges.draining, 0, "a merge was stopped");
    assert_eq!(builds.held(), 1, "the other merge did not go on");
    assert!(node.freeing() > 0, "the free is over");
    // Nor does warming see it: what the tenants hold is what their states
    // come to.
    let mut figures = 0;
    for name in ["idle", "freeing", "merging"] {
        let tenant = node.tenant(&tenant(name)).await.unwrap();
        figures += tenant.partition().figures().resident;
    }
    assert_eq!(node.resident(), figures);
    builds.hold(None);
    drop(freeing);
}

/// M7-R1: over its budget, a node keeps a tenant whose merge has planned,
/// sweep after sweep, and stops nothing; past its bound it takes the tenant
/// and stops the merge, counted once as the let-go's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn over_its_budget_a_node_keeps_a_tenant_for_its_merge_no_longer_than_its_bound() {
    let bound = Duration::from_secs(3);
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.spared_at_most = bound;
    });
    node.timings().keep_events(true);
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilStopped));
    four_flushes(&node, "merging").await;
    until(30, "the tenant's merge never came to build", || {
        builds.held() == 1
    })
    .await;
    tokio::time::sleep(RESIDENT_PAST).await;
    for _ in 0..3 {
        node.sweep_now().await;
    }
    let chosen = Instant::now();
    assert_eq!(builds.held(), 1, "its merge was stopped");
    assert_eq!(builds.draining(), 0, "its merge was stopped");
    assert!(node.resident() > 0, "the tenant was let go mid-merge");
    assert_eq!(node.tenants_spared_bytes(), node.resident(), "M7-R20");
    tokio::time::sleep_until((chosen + bound + Duration::from_millis(200)).into()).await;
    node.sweep_now().await;
    until(2, "the merge ran on past the bound", || {
        builds.under_way() == 0
    })
    .await;
    until(5, "the tenant was never let go", || node.resident() == 0).await;
    assert_eq!(node.tenants_spared_bytes(), 0, "M7-R20");
    assert_eq!(node.merges().stopped.let_go, 1);
    assert_eq!(node.merges().stopped_for_budget, 0);
    assert_eq!(
        node.let_go_spares(),
        LetGoSpares {
            bound: 1,
            ..LetGoSpares::default()
        }
    );
    // PR 12: recorded as the merge stood when the sweep took the tenant,
    // though the take itself stopped it.
    let let_go: Vec<_> = node
        .timings()
        .drain_records()
        .into_iter()
        .filter_map(|record| match record {
            Record::LetGo { merge, stopped, .. } => Some((merge, stopped)),
            _ => None,
        })
        .collect();
    assert_eq!(let_go, [(Some(MergeAt::Building), true)]);
}

/// M7-R2: a merge a request makes is never stopped for the budget, and a
/// tenant a request holds is neither let go nor spared, so that its next
/// merge goes ahead. Once the request ends, the tenant is let go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_a_request_makes_is_never_stopped_for_the_budget() {
    let node = node(|settings| {
        // Flushed only as the request asks.
        settings.flush_rows = 1_000;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    let (held, request) = merged_by_a_request(&node, "asked").await;
    tokio::time::sleep(RESIDENT_PAST).await;
    for _ in 0..3 {
        node.sweep_now().await;
    }
    assert_eq!(builds.draining(), 0, "the request's merge was stopped");
    assert!(node.resident() > 0, "let go while a request held it");
    builds.hold(None);
    within(30, "the request never ended", request)
        .await
        .unwrap();
    assert_eq!(held.read(|state| state.segments().count()), 1);
    node.sweep_now().await;
    for flush in 4..8 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        held.flush().await.unwrap();
    }
    held.compact(Duration::from_secs(60 * 60)).await.unwrap();
    assert_eq!(
        held.read(|state| state.segments().count()),
        1,
        "a tenant a request holds was told to merge no more"
    );
    assert_eq!(node.merges().stopped_for_budget, 0);
    assert_eq!(node.merges().stopped, MergesStopped::default());
    drop(held);
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    until(10, "never let go once the request ended", || {
        node.resident() == 0
    })
    .await;
}

/// Rule 7: a node builds at most `MERGE_BUILDS` merges at once, and a
/// stopped one whose build runs on is still among them: no further merge
/// gathers beside it until it ends. What it was reckoned to hold counts as
/// draining until then, and nothing once every build has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_builds_at_most_merge_builds_at_once_a_stopped_one_among_them_until_it_ends() {
    assert_eq!(MERGE_BUILDS, 2, "the rule is written for two");
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    // Builds slow to come to where they ask their stop.
    builds.hold(Some(Holding::UntilLetGo));
    let most = Arc::new(AtomicUsize::new(0));
    let counting = Arc::new(AtomicBool::new(true));
    let watching = tokio::spawn({
        let (builds, most, counting) = (builds.clone(), most.clone(), counting.clone());
        async move {
            while counting.load(Ordering::SeqCst) {
                // Builds running in their closures, held or not, and those
                // counted under way.
                most.fetch_max(builds.held(), Ordering::SeqCst);
                most.fetch_max(builds.under_way(), Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    });
    four_flushes(&node, "first").await;
    four_flushes(&node, "second").await;
    until(30, "two merges never came to build", || builds.held() == 2).await;
    four_flushes(&node, "third").await;
    // The third waits for a turn: neither built nor counted.
    for _ in 0..50 {
        assert_eq!(builds.held(), 2, "a third merge built beside two");
        assert_eq!(builds.under_way(), 2, "a third merge took a turn");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Letting the first go stops its merge and drops it; its build, held,
    // runs on.
    node.drop_tenant(&tenant("first")).await.unwrap();
    until(5, "the stopped merge was never counted as draining", || {
        builds.draining() > 0
    })
    .await;
    for _ in 0..100 {
        assert!(
            builds.held() <= 2 && builds.under_way() <= 2,
            "a third merge built while a stopped one still ran"
        );
        assert!(
            builds.draining() > 0,
            "a stopped build that runs on stopped draining"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    builds.hold(None);
    let third = node.tenant(&tenant("third")).await.unwrap();
    let merged = || third.read(|state| state.segments().count()) == 1;
    until(60, "the third merge never committed", merged).await;
    until(30, "a build was left counted under way", || {
        builds.under_way() == 0
    })
    .await;
    assert_eq!(builds.draining(), 0, "a stopped build was left draining");
    counting.store(false, Ordering::SeqCst);
    watching.await.unwrap();
    assert!(
        most.load(Ordering::SeqCst) <= MERGE_BUILDS,
        "{} merges were built at once",
        most.load(Ordering::SeqCst)
    );
}

/// What a stopped merge drains is not counted against the budget, as a
/// stopped build holds its turn still and its bytes are the allowance's;
/// what a store keeps of an abandoned one is (decision of 31 Oct, 12).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_stopped_merge_drains_does_not_count_against_the_budget() {
    let few = || -> Vec<Mutation> {
        std::iter::once(notes())
            .chain((0..NOTES / 2).map(|n| note(10_000 + n)))
            .collect()
    };
    // What a tenant of a few notes, unflushed, holds.
    let sizing = node(|settings| settings.flush_rows = NOTES as usize);
    sizing.create_tenant(&tenant("kept")).await.unwrap();
    sizing
        .tenant(&tenant("kept"))
        .await
        .unwrap()
        .write(few())
        .await
        .unwrap();
    let one = sizing.resident();
    assert!(one > 0);

    // Just within the budget with that tenant alone.
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(one);
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    node.create_tenant(&tenant("kept")).await.unwrap();
    node.tenant(&tenant("kept"))
        .await
        .unwrap()
        .write(few())
        .await
        .unwrap();
    four_flushes(&node, "dropped").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    node.drop_tenant(&tenant("dropped")).await.unwrap();
    until(5, "the stopped merge was never counted as draining", || {
        builds.draining() > 0
    })
    .await;
    assert_eq!(node.resident(), one, "the tenant kept holds what it held");
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    assert_eq!(
        node.resident(),
        one,
        "a tenant was let go for what a stopped merge drains"
    );
    builds.count_as_abandoned(1);
    node.sweep_now().await;
    until(5, "an abandoned merge's bytes were not counted", || {
        node.resident() == 0
    })
    .await;
    builds.hold(None);
}

/// A tenant's flushes never wait behind other tenants' merges: with every
/// turn held by other tenants' builds, a tenant written to steadily, whose
/// own merge waits for a turn, goes on flushing, and none of its writes is
/// refused for its backlog. Its merge is made once a turn is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_s_flushes_never_wait_behind_other_tenants_merges() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "first").await;
    four_flushes(&node, "second").await;
    until(30, "two merges never came to build", || builds.held() == 2).await;
    // Four flushes: its merge is due, and waits for a turn.
    four_flushes(&node, "written").await;
    let written = node.tenant(&tenant("written")).await.unwrap();
    let segments = || written.read(|state| state.segments().count());
    let before = segments();
    // Fifteen flushes' worth over three seconds, steadily: the backlog,
    // four flushes' worth, is reached in under a second if none is made.
    for round in 0..30 {
        let batch: Vec<Mutation> = (0..NOTES / 2)
            .map(|n| note(1_000 + round * NOTES + n))
            .collect();
        let wrote = written.write(batch).await;
        assert!(
            wrote.is_ok(),
            "a write was refused while other tenants' merges held every turn: {wrote:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        segments() >= before + 10,
        "the tenant flushed {} times while other tenants' merges held every turn",
        segments() - before
    );
    assert_eq!(builds.held(), 2, "the tenant's merge built without a turn");
    builds.hold(None);
    until(
        60,
        "the tenant's merge was never made once a turn was free",
        || segments() == 1,
    )
    .await;
    until(30, "a build was left counted under way", || {
        builds.under_way() == 0
    })
    .await;
}

/// M7-R6: over its budget, a node lets go of what it can take out, and keeps
/// the tenant mid-merge, the least recently used, whether or not that is
/// enough: its merge goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn over_its_budget_a_node_stops_no_merge_whether_or_not_letting_others_go_is_enough() {
    let few = || -> Vec<Mutation> {
        std::iter::once(notes())
            .chain((0..NOTES / 2).map(|n| note(10_000 + n)))
            .collect()
    };
    // What the two hold together: one mid-merge, one with a few notes.
    let sizing = node(|settings| settings.flush_rows = NOTES as usize);
    sizing.merge_builds().hold(Some(Holding::UntilLetGo));
    four_flushes(&sizing, "merging").await;
    sizing.create_tenant(&tenant("idle")).await.unwrap();
    let idle = sizing.tenant(&tenant("idle")).await.unwrap();
    idle.write(few()).await.unwrap();
    drop(idle);
    let both = sizing.resident();
    sizing.merge_builds().hold(None);

    // Over by less than the idle one holds, and by more than both do.
    for budget in [both - 1, 1] {
        let node = node(|settings| {
            settings.flush_rows = NOTES as usize;
            settings.memory = Some(budget);
            settings.tenant_idle = Duration::from_secs(60 * 60);
        });
        let builds = node.merge_builds().clone();
        builds.hold(Some(Holding::UntilStopped));
        four_flushes(&node, "merging").await;
        until(30, "the merge never came to build", || builds.held() == 1).await;
        node.create_tenant(&tenant("idle")).await.unwrap();
        node.tenant(&tenant("idle"))
            .await
            .unwrap()
            .write(few())
            .await
            .unwrap();
        assert_eq!(node.resident(), both);
        tokio::time::sleep(RESIDENT_PAST).await;
        for _ in 0..3 {
            node.sweep_now().await;
        }
        until(4, "the tenant that could go was never let go", || {
            node.resident() < both
        })
        .await;
        assert!(node.resident() > 0, "the merging tenant was let go");
        assert_eq!(builds.held(), 1, "its merge was stopped");
        assert_eq!(builds.draining(), 0, "its merge was stopped");
        builds.hold(None);
        until(60, "the merge was never made", || builds.under_way() == 0).await;
    }
}

/// Losing its hold on a tenant stops a merge that a request makes, which
/// none of the hold's own tasks runs and losing the hold aborts nothing of:
/// the request has its answer at once, not once the build would have ended,
/// and the build's turn is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn losing_a_tenant_stops_a_merge_a_request_makes() {
    let node = node(|settings| {
        // Flushed only as the request asks.
        settings.flush_rows = 1_000;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    // A build that runs on until its merge is stopped.
    builds.hold(Some(Holding::UntilStopped));
    node.create_tenant(&tenant("asked")).await.unwrap();
    let held = node.tenant(&tenant("asked")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        held.flush().await.unwrap();
    }
    let request = tokio::spawn(async move {
        // Whatever it answers once the tenant is gone: it answers.
        let _ = held.compact(Duration::from_secs(60 * 60)).await;
    });
    until(30, "the request's merge never came to build", || {
        builds.held() == 1
    })
    .await;
    node.drop_tenant(&tenant("asked")).await.unwrap();
    within(
        5,
        "a merge a request makes ran on once its tenant was lost",
        request,
    )
    .await
    .unwrap();
    until(5, "the stopped build's turn was never free", || {
        builds.under_way() == 0 && builds.turns_free() == MERGE_BUILDS
    })
    .await;
}

/// Tenant `name`, with a request merging it, held where its build holds it
/// (see [`MergeBuilds::hold`]), and that request.
async fn merged_by_a_request(
    node: &Node,
    name: &str,
) -> (Arc<vellev_node::Tenant>, tokio::task::JoinHandle<()>) {
    let builds = node.merge_builds().clone();
    node.create_tenant(&tenant(name)).await.unwrap();
    let held = node.tenant(&tenant(name)).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        held.flush().await.unwrap();
    }
    let request = tokio::spawn({
        let held = held.clone();
        async move {
            // Whatever it answers once the merge is stopped: it answers.
            let _ = held.compact(Duration::from_secs(60 * 60)).await;
        }
    });
    until(30, "the request's merge never came to build", || {
        builds.held() == 1
    })
    .await;
    (held, request)
}

/// M7-R1, as far as the split shows it: a tenant's maintenance works on what
/// its tasks need, not on the tenant requests hold. So in the middle of a
/// merge, nothing holds the tenant but the node and whoever asks here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_s_maintenance_holds_no_tenant_while_it_merges() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the tenant's merge never came to build", || {
        builds.held() == 1
    })
    .await;
    let held = node.tenant(&tenant("merging")).await.unwrap();
    assert_eq!(
        Arc::strong_count(&held),
        2,
        "held by more than the node and this rule while its merge builds"
    );
    builds.hold(None);
    until(60, "the merge was never made", || builds.under_way() == 0).await;
}

/// What the split gives on its own: nothing of a tenant's maintenance keeps
/// the tenant, so that once nothing else holds it, its merge is stopped at
/// once, where it would have kept the tenant until it ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_nothing_holds_any_more_has_its_merge_stopped() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    // A build that runs on until its merge is stopped.
    builds.hold(Some(Holding::UntilStopped));
    four_flushes(&node, "merging").await;
    until(30, "the tenant's merge never came to build", || {
        builds.held() == 1
    })
    .await;
    drop(node);
    until(5, "a merge outlived all that held its tenant", || {
        builds.under_way() == 0
    })
    .await;
}

/// M7-R6, on the idle path, and so for as long as a merge that has planned keeps its tenant:
/// a tenant unused for longer than the node keeps one, with its merge
/// building, is kept until the merge ends, and let go at a sweep after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_idle_while_it_merges_is_kept_until_its_merge_ends() {
    let idle = Duration::from_secs(2);
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = idle;
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the tenant's merge never came to build", || {
        builds.held() == 1
    })
    .await;
    tokio::time::sleep(idle + Duration::from_millis(200)).await;
    // The census is taken as a sweep begins: a second one finds what the
    // first let go.
    node.sweep_now().await;
    node.sweep_now().await;
    assert_eq!(node.census().holding.writers, 1, "let go mid-merge");
    assert_eq!(builds.held(), 1, "its merge was stopped");
    assert_eq!(builds.draining(), 0, "its merge was stopped");
    builds.hold(None);
    node.sweeping();
    until(
        20,
        "the tenant was never let go once its merge ended",
        || node.resident() == 0,
    )
    .await;
    assert_eq!(builds.under_way(), 0);
}

/// M7-R4, at the node: a merge is counted as stopped once, by what first
/// stopped it. A tenant dropped mid-merge, with the build held, and a
/// request that goes on writing finds the hold lost, 20 times over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_stopped_again_and_again_is_counted_once_as_what_first_stopped_it() {
    let node = node(|settings| {
        // Flushed only as the request asks.
        settings.flush_rows = 1_000;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    let (held, request) = merged_by_a_request(&node, "asked").await;
    node.drop_tenant(&tenant("asked")).await.unwrap();
    for n in 0..20 {
        let wrote = held.write(vec![note(1_000 + n)]).await;
        assert!(
            matches!(wrote, Err(NodeError::Storage(_))),
            "a write after the hold was lost: {wrote:?}"
        );
    }
    assert_eq!(builds.held(), 1, "the build held is held still");
    assert_eq!(
        node.merges().stopped,
        MergesStopped {
            drop: 1,
            ..MergesStopped::default()
        }
    );
    builds.hold(None);
    within(30, "the request never ended", request)
        .await
        .unwrap();
}

/// M7-R4: a merge stopped by a lease lost is counted as that, and the same
/// on a node given up, each once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_stopped_by_a_lease_lost_or_a_shutdown_is_counted_as_that() {
    let lease = Duration::from_secs(1);
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
    let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let on_both = || {
        let settings = Settings {
            warm: None,
            lease,
            // Flushed only as the request asks.
            flush_rows: 1_000,
            tenant_idle: Duration::from_secs(60 * 60),
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Node::new(coordinator.clone(), blobs.clone(), embedders, settings)
    };
    let (node, other) = (on_both(), on_both());
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    let (_held, leased) = merged_by_a_request(&node, "leased").await;
    // Removed elsewhere: this node finds out as it next renews its lease.
    other.drop_tenant(&tenant("leased")).await.unwrap();
    until(5, "the lost lease stopped no merge", || {
        node.merges().stopped.lease == 1
    })
    .await;
    let lost = MergesStopped {
        lease: 1,
        ..MergesStopped::default()
    };
    assert_eq!(node.merges().stopped, lost);
    builds.hold(None);
    within(30, "the request never ended", leased).await.unwrap();
    until(5, "the stopped build's turn was never free", || {
        builds.under_way() == 0
    })
    .await;

    builds.hold(Some(Holding::UntilLetGo));
    let (_held, shutting) = merged_by_a_request(&node, "shutting").await;
    node.shutdown().await;
    assert_eq!(
        node.merges().stopped,
        MergesStopped {
            shutdown: 1,
            ..lost
        }
    );
    builds.hold(None);
    within(30, "the request never ended", shutting)
        .await
        .unwrap();
}

/// The spills in the cache directory `dir`.
fn spills(dir: &std::path::Path) -> usize {
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
    let spill =
        |entry: &std::fs::DirEntry| entry.path().extension().is_some_and(|it| it == "spill");
    entries.filter(spill).count()
}

/// M8. A tenant's writer is given the node's store as it is: a merge a node
/// runs over a cache gathers its vectors there, whatever else the storage
/// rules say of a store that spills. A store put between them that says
/// nothing of spills would leave every node gathering on the heap, with every
/// rule of the storage crate still passing. And what is gathered goes, with
/// the merge, as the node shuts down. The node reports the spill as its
/// store counts it, from when it begins until it goes.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_s_merge_gathers_in_its_store_s_cache_and_a_shutdown_leaves_nothing_of_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new()));
    // A disk of its own, so that its figures are this merge's alone: the
    // shared one counts whatever else in the process spills to it.
    let disk = Disk::new(Duration::from_secs(10), 20 * 1024 * 1024, 64);
    let cached = CachedBlobs::new(Arc::new(store), dir.path()).on(disk);
    let cached: Arc<dyn Blobs> = Arc::new(cached);
    let node = node_on(cached, |settings| {
        settings.flush_rows = NOTES as usize;
    });
    assert_eq!(node.spills(), SpillFigures::default(), "a new disk counts");
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::GatheringUntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the merge never gathered", || builds.held() == 1).await;
    assert_eq!(spills(dir.path()), 1, "gathered on the heap");
    let gathering = node.spills();
    assert!(
        gathering.bytes > 0,
        "a spill under way not counted: {gathering:?}"
    );
    node.shutdown().await;
    builds.hold(None);
    builds.let_one_go();
    until(30, "a stopped merge's spill stays", || {
        spills(dir.path()) == 0 && builds.under_way() == 0
    })
    .await;
    until(30, "a spill gone still counted", || {
        node.spills().bytes == 0
    })
    .await;
}

/// A store under a cache, counting what is deleted from it.
#[derive(Debug)]
struct DeletesCounted {
    inner: Arc<dyn Blobs>,
    deletes: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Blobs for DeletesCounted {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        self.inner.delete(key).await
    }
}

/// M8-R15. Cleaning up is the one thing that frees a disk a merge has no room
/// on, so a round whose merge fails, or is skipped for want of that room,
/// goes on to clean all the same.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_whose_merge_fails_or_is_skipped_still_cleans_up() {
    for skipped in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let deletes = Arc::new(AtomicUsize::new(0));
        let store = Arc::new(DeletesCounted {
            inner: Arc::new(ObjectBlobs::new(Arc::new(
                object_store::memory::InMemory::new(),
            ))),
            deletes: deletes.clone(),
        });
        let told = Arc::new(SpillsTold::default());
        let disk =
            Disk::new(Duration::from_secs(10), 20 * 1024 * 1024, 8).spills_told(told.clone());
        let cached = CachedBlobs::new(store, dir.path()).on(disk);
        match skipped {
            true => told.free.store(0, Ordering::SeqCst),
            false => told.at_most.store(0, Ordering::SeqCst),
        }
        let node = node_on(Arc::new(cached), |settings| {
            settings.flush_rows = NOTES as usize;
            settings.restore_window = Duration::ZERO;
            settings.grace = Duration::ZERO;
        });
        four_flushes(&node, "merging").await;
        let end = match skipped {
            true => MergeEnd::NoRoom,
            false => MergeEnd::Failed,
        };
        until(30, "no merge ended so", || {
            node.timings().merges_ended(end) > 0
        })
        .await;
        // The node reports it as its store counts it.
        let figures = node.spills();
        let (counted, other) = match skipped {
            true => (figures.skipped, figures.failed),
            false => (figures.failed, figures.skipped),
        };
        assert!(counted > 0 && other == 0, "{end:?} reported as {figures:?}");
        // The rounds before it cleaned, having no merge to fail: what counts
        // is one more flush's leavings going, with every round's merge
        // ending as this one did.
        let ended = node.timings().merges_ended(end);
        let cleaned = deletes.load(Ordering::SeqCst);
        let held = node.tenant(&tenant("merging")).await.unwrap();
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(9_000 + n)).collect();
        held.write(batch).await.unwrap();
        until(30, "no later merge ended so", || {
            node.timings().merges_ended(end) > ended
        })
        .await;
        until(30, "a round that merged nothing cleaned nothing", || {
            deletes.load(Ordering::SeqCst) > cleaned
        })
        .await;
        drop(held);
        node.shutdown().await;
    }
}

/// M7-R13: a tenant is kept for its merge from its plan, at whatever stage
/// its build is, is never stopped, and goes at a sweep after the merge has
/// committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_keeps_its_tenant_from_its_plan_at_every_stage_of_its_build() {
    for stage in [
        Holding::UntilLetGo,
        Holding::GatheringUntilLetGo,
        Holding::BuiltUntilLetGo,
    ] {
        let node = node(|settings| {
            settings.flush_rows = NOTES as usize;
            settings.memory = Some(1);
            settings.tenant_idle = Duration::from_secs(60 * 60);
        });
        let builds = node.merge_builds().clone();
        builds.hold(Some(stage));
        four_flushes(&node, "merging").await;
        until(30, "the merge never came to build", || builds.held() == 1).await;
        tokio::time::sleep(RESIDENT_PAST).await;
        for _ in 0..3 {
            node.sweep_now().await;
        }
        assert_eq!(builds.draining(), 0, "stopped at {stage:?}");
        assert!(node.resident() > 0, "let go at {stage:?}");
        builds.hold(None);
        until(30, "the merge never ended", || builds.under_way() == 0).await;
        swept_away(&node).await;
        assert_eq!(node.merges().stopped, MergesStopped::default(), "{stage:?}");
        assert_eq!(node.let_go_spares().merge_ended, 1, "{stage:?}");
        let held = node.tenant(&tenant("merging")).await.unwrap();
        let segments = held.read(|state| state.segments().count());
        assert_eq!(segments, 1, "never committed: {stage:?}");
    }
}

/// A hold lost between a request's look at it and its merge registering
/// where a stop finds it, the lease still this node's: the merge is not made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_is_not_made_on_a_hold_lost_as_it_is_asked_for() {
    let node = node(|settings| {
        // Flushed only as the test asks.
        settings.flush_rows = 1_000;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    node.create_tenant(&tenant("lost")).await.unwrap();
    let held = node.tenant(&tenant("lost")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        held.flush().await.unwrap();
    }
    let segments = || held.read(|state| state.segments().count());
    let before = segments();
    assert!(before > 1, "nothing to merge");
    let gate = held.hold_merges_as_asked();
    let request = tokio::spawn({
        let held = held.clone();
        async move { held.compact(Duration::from_secs(60 * 60)).await }
    });
    within(30, "the merge was never asked for", gate.reached.notified()).await;
    held.lose_hold();
    gate.release.notify_one();
    let answered = within(30, "the request never ended", request).await;
    assert_eq!(segments(), before, "merged on a lost hold");
    assert!(answered.unwrap().is_err(), "a lost hold was not told");
}

/// Where a requested flush is when its tenant's hold is lost.
#[derive(Clone, Copy)]
enum LostAt {
    /// Asked for, and waiting for the building lock.
    Waiting,
    /// Building what it took.
    Building,
}

/// The keys of every file in `blobs`.
async fn files(blobs: &dyn Blobs) -> BTreeSet<String> {
    let listed = blobs.list("").await.unwrap();
    listed.into_iter().map(|file| file.key).collect()
}

/// A hold lost under a request's flush, the lease still this node's: nothing
/// is committed, the request is told, and every row written is there when the
/// tenant is opened again.
async fn lost_under_a_requested_flush(at: LostAt) {
    let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let node = node_on(blobs.clone(), |settings| {
        // Flushed only as the test asks.
        settings.flush_rows = 1_000;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    node.create_tenant(&tenant("lost")).await.unwrap();
    let held = node.tenant(&tenant("lost")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    let batch: Vec<Mutation> = (0..NOTES).map(note).collect();
    held.write(batch).await.unwrap();
    let before = files(&*blobs).await;
    let writer = held.writer().clone();
    let position = writer.partition().read(State::position);
    let building = match at {
        LostAt::Waiting => Some(writer.building_when_free().await),
        LostAt::Building => {
            builds.hold(Some(Holding::FlushUntilStopped));
            None
        }
    };
    let asked = writer.flushes_asked_for_building();
    let request = tokio::spawn({
        let held = held.clone();
        async move { held.flush().await }
    });
    until(
        30,
        "the flush never came to where it is held",
        || match at {
            LostAt::Waiting => writer.flushes_asked_for_building() > asked,
            LostAt::Building => builds.held() == 1,
        },
    )
    .await;
    held.lose_hold();
    match at {
        // A flush that builds all the same is held there, and never ends.
        LostAt::Waiting => builds.hold(Some(Holding::FlushUntilStopped)),
        LostAt::Building => builds.hold(None),
    }
    drop(building);
    let answered = within(30, "the request never ended", request)
        .await
        .unwrap();
    builds.hold(None);
    assert!(answered.is_err(), "a lost hold was not told: {answered:?}");
    assert_eq!(node.flushing().failed, 0, "counted as a flush that failed");
    let now = writer.partition().read(State::position);
    assert_eq!(now, position, "committed on a lost hold");
    assert_eq!(held.read(|state| state.segments().count()), 0);
    assert!(!writer.is_closed(), "giving way closed the writer");
    // What it had uploaded is deleted, on a task of its own.
    within(30, "what the flush uploaded was left", async {
        while files(&*blobs).await != before {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let opened = node.tenant(&tenant("lost")).await.unwrap();
    assert!(!Arc::ptr_eq(&opened, &held), "not opened again");
    assert_eq!(opened.read(State::rows), NOTES as usize, "a row was lost");
    opened.flush().await.unwrap();
    assert_eq!(opened.read(State::rows), NOTES as usize, "a row was lost");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_requested_flush_waiting_to_build_gives_way_to_a_hold_lost() {
    lost_under_a_requested_flush(LostAt::Waiting).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_requested_flush_that_has_built_is_not_committed_on_a_hold_lost() {
    lost_under_a_requested_flush(LostAt::Building).await;
}

/// A hold lost while a request's cleaning waits for the building lock, the
/// lease still this node's: nothing is deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_requested_clean_gives_way_to_a_hold_lost() {
    let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let node = node_on(blobs.clone(), |settings| {
        // Flushed only as the test asks.
        settings.flush_rows = 1_000;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    node.create_tenant(&tenant("lost")).await.unwrap();
    let held = node.tenant(&tenant("lost")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        held.flush().await.unwrap();
    }
    // Merged, and what the merge replaced kept for its grace.
    held.compact(Duration::from_secs(60 * 60)).await.unwrap();
    let before = files(&*blobs).await;
    let writer = held.writer().clone();
    let building = writer.building_when_free().await;
    let asked = writer.cleans_asked_for_building();
    let request = tokio::spawn({
        let held = held.clone();
        async move { held.compact(Duration::ZERO).await }
    });
    until(30, "the clean never asked for the building lock", || {
        writer.cleans_asked_for_building() > asked
    })
    .await;
    held.lose_hold();
    drop(building);
    let answered = within(30, "the request never ended", request)
        .await
        .unwrap();
    assert!(answered.is_err(), "a lost hold was not told: {answered:?}");
    assert!(
        before.is_subset(&files(&*blobs).await),
        "deleted on a lost hold"
    );
    let opened = node.tenant(&tenant("lost")).await.unwrap();
    let deleted = opened.compact(Duration::ZERO).await.unwrap();
    assert!(deleted > 0, "there was nothing to delete");
}

/// Tenant `name`, its maintenance merging it, that merge held past loading
/// back what it built, where a stop no longer ends it. The tenant is not
/// held after.
async fn past_loading(node: &Node, name: &str) -> Arc<MergeGate> {
    node.create_tenant(&tenant(name)).await.unwrap();
    let held = node.tenant(&tenant(name)).await.unwrap();
    let gate = held.hold_merges_before_commit();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        let flushed = || held.read(State::unflushed) == 0;
        until(30, "the node never flushed the tenant", flushed).await;
    }
    within(
        30,
        "the merge never came past loading",
        gate.reached.notified(),
    )
    .await;
    gate
}

/// Two nodes on one coordinator and store, flushing every `NOTES` rows, with
/// a lease of a second, so that either learns of a tenant removed by the
/// other within a third of that.
fn two_nodes() -> (Node, Node) {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
    let blobs: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let on_both = || {
        let settings = Settings {
            warm: None,
            lease: Duration::from_secs(1),
            flush_rows: NOTES as usize,
            tenant_idle: Duration::from_secs(60 * 60),
            ..Settings::new(NodeId::generate("node"))
        };
        let embedders = Arc::new(Embedders::new(EmbedSettings::default()));
        Node::new(coordinator.clone(), blobs.clone(), embedders, settings)
    };
    (on_both(), on_both())
}

/// A stop does not end a merge past loading, but aborting its task does: it
/// is lost all the same, the dearest there is to lose, and is counted, once,
/// as what lost it. For a tenant dropped, a renewal refused and a shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_past_loading_cut_off_with_its_task_is_counted_as_what_cut_it() {
    let (node, other) = two_nodes();
    let builds = node.merge_builds().clone();
    let _gate = past_loading(&node, "dropped").await;
    assert!(node.drop_tenant(&tenant("dropped")).await.unwrap());
    let mut counted = MergesStopped {
        drop: 1,
        ..MergesStopped::default()
    };
    assert_eq!(node.merges().stopped, counted);
    until(5, "the merge cut off left its build under way", || {
        builds.under_way() == 0
    })
    .await;

    let _gate = past_loading(&node, "leased").await;
    other.drop_tenant(&tenant("leased")).await.unwrap();
    until(5, "the refused renewal counted nothing", || {
        node.merges().stopped.lease == 1
    })
    .await;
    counted.lease = 1;
    assert_eq!(node.merges().stopped, counted);
    until(5, "the merge cut off left its build under way", || {
        builds.under_way() == 0
    })
    .await;

    let _gate = past_loading(&node, "shutting").await;
    node.shutdown().await;
    counted.shutdown = 1;
    assert_eq!(node.merges().stopped, counted);
}

/// Losing a hold aborts nothing of a request's: its merge past loading goes
/// on to its commit, so that no stop ended it, and none is counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_past_loading_on_a_request_is_not_counted_when_the_hold_is_lost() {
    let node = node(|settings| {
        // Flushed only as the request asks.
        settings.flush_rows = 1_000;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    node.create_tenant(&tenant("asked")).await.unwrap();
    let held = node.tenant(&tenant("asked")).await.unwrap();
    let gate = held.hold_merges_before_commit();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        held.flush().await.unwrap();
    }
    let request = tokio::spawn({
        let held = held.clone();
        async move { held.compact(Duration::from_secs(60 * 60)).await }
    });
    within(
        30,
        "the merge never came past loading",
        gate.reached.notified(),
    )
    .await;
    node.drop_tenant(&tenant("asked")).await.unwrap();
    assert_eq!(node.merges().stopped, MergesStopped::default());
    gate.release.notify_one();
    let answered = within(30, "the request never ended", request).await;
    // Refused or not, it ran to its end, with nothing to stop it.
    let _ = answered.unwrap();
    assert_eq!(node.merges().stopped, MergesStopped::default());
}

/// M7-R14: a merge past loading back what it built is never stopped by a
/// sweep, and commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sweep_leaves_a_merge_past_loading_to_commit() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let gate = past_loading(&node, "merging").await;
    tokio::time::sleep(RESIDENT_PAST).await;
    for _ in 0..3 {
        node.sweep_now().await;
    }
    assert!(node.resident() > 0, "let go past loading");
    gate.release.notify_one();
    swept_away(&node).await;
    assert_eq!(node.merges().stopped, MergesStopped::default());
    let held = node.tenant(&tenant("merging")).await.unwrap();
    assert_eq!(held.read(|state| state.segments().count()), 1, "merged");
}

/// M7-R16: at the bound a merge past loading is cut off with its task, and
/// counted once, as the let-go's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_past_loading_at_the_bound_is_cut_off_and_counted_once() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.spared_at_most = Duration::from_secs(1);
    });
    let _gate = past_loading(&node, "merging").await;
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    until(5, "the tenant was never let go", || node.resident() == 0).await;
    assert_eq!(
        (node.merges().stopped_for_budget, node.merges().stopped),
        (
            0,
            MergesStopped {
                let_go: 1,
                ..MergesStopped::default()
            }
        )
    );
}

/// At the bound the merge is stopped as the tenant is taken, not once its
/// flush before letting go is done: it does not run on beside that flush.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn at_the_bound_a_merge_is_stopped_before_the_flush_ahead_of_letting_go() {
    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.spared_at_most = Duration::from_secs(1);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilStopped));
    four_flushes(&node, "merging").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    // A row left for the let-go to flush, that flush held.
    node.tenant(&tenant("merging"))
        .await
        .unwrap()
        .write(vec![note(9_999)])
        .await
        .unwrap();
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    tokio::time::sleep(RESIDENT_PAST).await;
    store.holding.store(true, Ordering::SeqCst);
    let sweep = tokio::spawn({
        let node = node.clone();
        async move { node.sweep_now().await }
    });
    until(10, "the flush before letting go never began", || {
        store.held.load(Ordering::SeqCst) == 1
    })
    .await;
    until(5, "the merge ran on beside the flush", || {
        builds.under_way() == 0
    })
    .await;
    store.holding.store(false, Ordering::SeqCst);
    within(30, "the sweep never ended", sweep).await.unwrap();
    assert_eq!(node.merges().stopped.let_go, 1);
}

/// No clean is begun beside the merge a tenant is spared for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spared_tenant_is_not_cleaned_up_beside_its_merge() {
    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.clean_at_least_every = Duration::from_secs(1);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    // One begun before the sweep ends first.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    store.listing.store(false, Ordering::SeqCst);
    store.holding_listings.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(!store.listing.load(Ordering::SeqCst), "it was cleaned up");
    store.holding_listings.store(false, Ordering::SeqCst);
    builds.hold(None);
}

/// A spared tenant's round ends with its merge, however the merge ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spared_tenant_is_not_cleaned_up_once_its_merge_is_dropped() {
    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    let writer = node
        .tenant(&tenant("merging"))
        .await
        .unwrap()
        .writer()
        .clone();
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    store.holding_listings.store(true, Ordering::SeqCst);
    writer.stop_merges();
    builds.hold(None);
    until(30, "the merge never ended", || builds.under_way() == 0).await;
    // Long enough for its round to come to a clean, with no sweep meanwhile.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!store.listing.load(Ordering::SeqCst), "it was cleaned up");
    store.holding_listings.store(false, Ordering::SeqCst);
}

/// At the bound a tenant whose building lock is busy is taken all the same,
/// its flush not made and counted as skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn at_the_bound_a_busy_tenant_is_taken_unflushed() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.spared_at_most = Duration::from_secs(1);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilStopped));
    four_flushes(&node, "merging").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    let writer = {
        let held = node.tenant(&tenant("merging")).await.unwrap();
        held.write(vec![note(9_999)]).await.unwrap();
        held.writer().clone()
    };
    let building = writer.building_when_free().await;
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    assert!(node.tenants_spared_bytes() > 0, "not spared");
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    assert_eq!(node.resident(), 0, "kept past its bound");
    assert_eq!(node.let_go().flushes_skipped, 1);
    assert_eq!(node.let_go_spares().bound, 1);
    drop(building);
}

/// M7-R17: a spared tenant's merge is its last: a second one due as the
/// first ends never takes a turn, and the tenant goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spared_tenant_begins_no_further_merge() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    // Four flushes more: a second merge is due.
    {
        let held = node.tenant(&tenant("merging")).await.unwrap();
        for flush in 4..8 {
            let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
            held.write(batch).await.unwrap();
            until(30, "never flushed", || held.read(State::unflushed) == 0).await;
        }
    }
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    let turns = builds.turns_taken();
    builds.hold(None);
    until(30, "the merge never ended", || builds.under_way() == 0).await;
    swept_away(&node).await;
    assert_eq!(builds.turns_taken(), turns, "a second merge began");
}

/// M7-R18: a use of a spared tenant ends the spare, and the node's own merge
/// of it goes ahead, without waiting for a flush or a round's interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_use_of_a_spared_tenant_has_its_merges_go_on() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    {
        let held = node.tenant(&tenant("merging")).await.unwrap();
        for flush in 4..8 {
            let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
            held.write(batch).await.unwrap();
            until(30, "never flushed", || held.read(State::unflushed) == 0).await;
        }
    }
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    let turns = builds.turns_taken();
    builds.hold(None);
    // The round its merge is in ends, refused the next.
    until(30, "the merge never ended", || builds.under_way() == 0).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(builds.turns_taken(), turns, "a second merge began");
    assert_eq!(node.unsettled(), 1, "a round refused counted as made");
    let held = node.tenant(&tenant("merging")).await.unwrap();
    until(10, "its merges never went on once it was used", || {
        held.read(|state| state.segments().count()) == 1
    })
    .await;
    assert_eq!(node.let_go_spares().used, 1);
}

/// M7-R18: a node back within its budget spares no tenant in use any longer,
/// and its merges go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_back_within_its_budget_ends_its_spares() {
    let over = 1 << 31;
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1 << 30);
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    // Four flushes more: a second merge is due.
    let writer = {
        let held = node.tenant(&tenant("merging")).await.unwrap();
        for flush in 4..8 {
            let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
            held.write(batch).await.unwrap();
            until(30, "never flushed", || held.read(State::unflushed) == 0).await;
        }
        held.writer().clone()
    };
    tokio::time::sleep(RESIDENT_PAST).await;
    builds.count_as_abandoned(over);
    node.sweep_now().await;
    assert!(
        node.tenants_spared_bytes() > 0,
        "not spared over the budget"
    );
    // Taken back: the count wraps.
    builds.count_as_abandoned(over.wrapping_neg());
    node.sweep_now().await;
    assert_eq!(node.tenants_spared_bytes(), 0, "spared within the budget");
    assert_eq!(node.let_go_spares().used, 1);
    builds.hold(None);
    let segments = || writer.partition().read(|state| state.segments().count());
    until(30, "its merges did not go on", || segments() == 1).await;
}

/// The round a spared tenant's merge ends makes no clean or rows pass, which
/// would keep the tenant past its merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spared_tenant_is_not_cleaned_up_as_its_merge_ends() {
    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    // Four flushes more: a second merge is due, to be refused.
    {
        let held = node.tenant(&tenant("merging")).await.unwrap();
        for flush in 4..8 {
            let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
            held.write(batch).await.unwrap();
            until(30, "never flushed", || held.read(State::unflushed) == 0).await;
        }
    }
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    // A clean lists the store, and would wait there.
    store.holding_listings.store(true, Ordering::SeqCst);
    builds.hold(None);
    swept_away(&node).await;
    assert!(!store.listing.load(Ordering::SeqCst), "it was cleaned up");
    store.holding_listings.store(false, Ordering::SeqCst);
}

/// A store under a cache that holds its writes of merged files while
/// `holding`.
#[cfg(unix)]
#[derive(Debug)]
struct MergedHeld {
    inner: Arc<dyn Blobs>,
    holding: AtomicBool,
    held: AtomicUsize,
}

#[cfg(unix)]
#[async_trait::async_trait]
impl Blobs for MergedHeld {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        if key.contains("-merged") && self.holding.load(Ordering::SeqCst) {
            self.held.fetch_add(1, Ordering::SeqCst);
            while self.holding.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Where M7-R19's merge is as its tenant is chosen.
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq)]
enum Spilled {
    /// Gathering, and left to commit.
    Commits,
    /// Gathering, and cut at the bound.
    CutGathering,
    /// Its upload held by the store, and cut at the bound.
    CutUploading,
}

/// M7-R19: a spared merge gathering in the store's cache commits, and one cut
/// at the bound, gathering or uploading, leaves no spill behind, no merged
/// file in the store when it had put none, and every row.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spared_merge_gathered_on_disk_commits_or_leaves_nothing() {
    for case in [
        Spilled::Commits,
        Spilled::CutGathering,
        Spilled::CutUploading,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(MergedHeld {
            inner: Arc::new(ObjectBlobs::new(Arc::new(
                object_store::memory::InMemory::new(),
            ))),
            holding: AtomicBool::new(case == Spilled::CutUploading),
            held: AtomicUsize::new(0),
        });
        let disk = Disk::new(Duration::from_secs(10), 20 * 1024 * 1024, 64);
        let cached = CachedBlobs::new(store.clone(), dir.path()).on(disk);
        let cut = case != Spilled::Commits;
        let node = node_on(Arc::new(cached), |settings| {
            settings.flush_rows = NOTES as usize;
            settings.memory = Some(1);
            settings.tenant_idle = Duration::from_secs(60 * 60);
            if cut {
                settings.spared_at_most = Duration::from_secs(1);
            }
        });
        let builds = node.merge_builds().clone();
        if case != Spilled::CutUploading {
            builds.hold(Some(Holding::GatheringUntilLetGo));
        }
        four_flushes(&node, "merging").await;
        until(30, "the merge never came to be held", || {
            builds.held() == 1 || store.held.load(Ordering::SeqCst) > 0
        })
        .await;
        if case != Spilled::CutUploading {
            assert_eq!(spills(dir.path()), 1, "gathered on the heap");
        }
        tokio::time::sleep(RESIDENT_PAST).await;
        node.sweep_now().await;
        if cut {
            tokio::time::sleep(RESIDENT_PAST).await;
            node.sweep_now().await;
        }
        builds.hold(None);
        builds.let_one_go();
        store.holding.store(false, Ordering::SeqCst);
        swept_away(&node).await;
        until(30, "a spill stays", || {
            spills(dir.path()) == 0 && builds.under_way() == 0 && node.spills().bytes == 0
        })
        .await;
        assert_eq!(builds.draining(), 0, "{case:?}");
        let spares = node.let_go_spares();
        assert_eq!(
            (
                node.merges().stopped.let_go,
                spares.bound,
                spares.merge_ended
            ),
            if cut { (1, 1, 0) } else { (0, 0, 1) },
            "{case:?}"
        );
        if case == Spilled::CutGathering {
            let files = store.inner.list("merging/").await.unwrap();
            assert!(!files.is_empty(), "listed nothing");
            let merged = files.iter().filter(|file| file.key.contains("-merged"));
            assert_eq!(merged.count(), 0, "a merged file left");
        }
        let held = node.tenant(&tenant("merging")).await.unwrap();
        let (segments, rows) = held.read(|state| {
            let rows = (state.segments())
                .map(|segment| (segment.rows - segment.tombstones) as usize)
                .sum::<usize>();
            (state.segments().count(), rows)
        });
        assert_eq!(segments, if cut { 4 } else { 1 }, "{case:?}");
        assert_eq!(rows, 4 * NOTES as usize, "rows lost: {case:?}");
    }
}

/// A merge queued behind its tenant's flush or clean, not yet planned, is
/// not spared: a sweep that finds the building lock busy has it make no
/// plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_yet_to_plan_behind_a_busy_tenant_does_not_plan() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.memory = Some(1);
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.merge_builds = Some(1);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "holding").await;
    until(30, "the merge never came to build", || builds.held() == 1).await;
    four_flushes(&node, "queued").await;
    until(30, "the second merge never asked for its turn", || {
        builds.asking() == 1
    })
    .await;
    let writer = node
        .tenant(&tenant("queued"))
        .await
        .unwrap()
        .writer()
        .clone();
    let building = writer.building_when_free().await;
    tokio::time::sleep(RESIDENT_PAST).await;
    node.sweep_now().await;
    builds.hold(None);
    // It takes its turn as the other ends, and is refused as it would plan.
    until(10, "it planned, though spared", || {
        writer.merges_refused() == 1
    })
    .await;
    until(30, "the merge never ended", || builds.under_way() == 0).await;
    let segments = writer.partition().read(|state| state.segments().count());
    assert_eq!(segments, 4, "it merged");
    drop(building);
}

/// Write `held` steadily, half a flush every tenth of a second, until
/// `writing` is cleared: each write must go through.
fn steadily(
    held: Arc<vellev_node::Tenant>,
    writing: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut round = 0;
        while writing.load(Ordering::SeqCst) {
            let batch: Vec<Mutation> = (0..NOTES / 2)
                .map(|n| note(100_000 + round * NOTES + n))
                .collect();
            let wrote = held.write(batch).await;
            assert!(wrote.is_ok(), "a write was refused: {wrote:?}");
            round += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
}

/// A tenant written steadily, whose flushes go on as its merge waits for a
/// turn, keeps its place: the next turn to come free is its, not that of a
/// merge that queued behind it, however often it flushes. Its writes go on,
/// and through, all the while.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_written_steadily_keeps_its_place_for_a_merge_turn() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "first").await;
    four_flushes(&node, "second").await;
    until(30, "two merges never came to build", || builds.held() == 2).await;
    // Its merge queues first, then gives way to flush after flush.
    four_flushes(&node, "written").await;
    let written = node.tenant(&tenant("written")).await.unwrap();
    let key = written.partition().key().clone();
    let writing = Arc::new(AtomicBool::new(true));
    let writes = steadily(written.clone(), writing.clone());
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Two more merges queue behind it.
    four_flushes(&node, "behind").await;
    four_flushes(&node, "further").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // One turn comes free: the written tenant's.
    builds.let_one_go();
    until(
        10,
        "the next turn went to a merge that queued behind one that gave way",
        || builds.under_way_for(&key),
    )
    .await;
    // The rest of the merges go on, and the writes with them.
    builds.hold(None);
    let merged = || written.read(|state| state.segments().count()) <= 2;
    until(60, "the written tenant's merge was never made", merged).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    writing.store(false, Ordering::SeqCst);
    within(10, "the writes never ended", writes).await.unwrap();
    until(60, "a build was left counted under way", || {
        builds.under_way() == 0
    })
    .await;
}

/// A tenant's flushes go on while its own merge waits for a turn, however
/// long: they are on a task of their own, and nothing of them waits for its
/// round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_goes_on_while_its_tenant_s_merge_waits_for_a_turn() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "first").await;
    four_flushes(&node, "second").await;
    until(30, "two merges never came to build", || builds.held() == 2).await;
    four_flushes(&node, "written").await;
    let written = node.tenant(&tenant("written")).await.unwrap();
    let before = written.read(|state| state.segments().count());
    let writing = Arc::new(AtomicBool::new(true));
    let writes = steadily(written.clone(), writing.clone());
    tokio::time::sleep(Duration::from_secs(3)).await;
    writing.store(false, Ordering::SeqCst);
    within(10, "the writes never ended", writes).await.unwrap();
    let flushed = written.read(|state| state.segments().count()) - before;
    assert!(
        flushed >= 10,
        "the tenant flushed {flushed} times while its merge waited for a turn"
    );
    builds.hold(None);
    until(60, "a build was left counted under way", || {
        builds.under_way() == 0
    })
    .await;
}

/// A clean long overdue as a round begins waits a whole interval from the
/// round's start: at once, it would take the lock a merge about to plan is
/// after. Seen with the merge queued for its turn, which leaves the clean no
/// race to lose.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clean_overdue_as_a_round_begins_waits_an_interval_from_its_start() {
    let counted = Arc::new(CountedListing {
        inner: Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        ))),
        tenant: "late",
        listed: AtomicUsize::new(0),
    });
    let every = Duration::from_secs(2);
    let node = node_on(counted.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.clean_at_least_every = every;
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "first").await;
    four_flushes(&node, "second").await;
    until(30, "two merges never came to build", || builds.held() == 2).await;
    node.create_tenant(&tenant("late")).await.unwrap();
    let held = node.tenant(&tenant("late")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..3 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        until(30, "the node never flushed the tenant", || {
            held.read(State::unflushed) == 0
        })
        .await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let settled = counted.listed.load(Ordering::SeqCst);
    tokio::time::sleep(every + Duration::from_millis(300)).await;
    assert_eq!(counted.listed.load(Ordering::SeqCst), settled, "unasked");
    let batch: Vec<Mutation> = (0..NOTES).map(|n| note(3 * NOTES + n)).collect();
    held.write(batch).await.unwrap();
    until(30, "the node never flushed the tenant", || {
        held.read(State::unflushed) == 0
    })
    .await;
    tokio::time::sleep(every / 2).await;
    assert_eq!(
        counted.listed.load(Ordering::SeqCst),
        settled,
        "a clean overdue fired as its round began"
    );
    until(10, "no clean came beside the merge", || {
        counted.listed.load(Ordering::SeqCst) > settled
    })
    .await;
    builds.hold(None);
    until(60, "a build was left counted under way", || {
        builds.under_way() == 0
    })
    .await;
}

/// A flush task woken while another flush has rows taken, not yet adopted,
/// looks again once it has the lock: what was due has gone, and the few left
/// wait for the flush they will make, not a small segment of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_task_behind_a_flush_that_took_its_rows_flushes_nothing() {
    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    node.create_tenant(&tenant("written")).await.unwrap();
    let held = node.tenant(&tenant("written")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    let batch: Vec<Mutation> = (0..NOTES - 1).map(note).collect();
    held.write(batch).await.unwrap();
    store.holding.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let held = held.clone();
        async move { held.flush().await }
    });
    until(10, "the flush never began to go up", || {
        store.held.load(Ordering::SeqCst) == 1
    })
    .await;
    // Comes to a flush's worth, counting what that flush has taken.
    held.write(vec![note(1_000), note(1_001)]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    store.holding.store(false, Ordering::SeqCst);
    within(30, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        held.read(|state| state.segments().count()),
        1,
        "a flush behind a flush made a small segment of what was left"
    );
    assert_eq!(held.read(State::unflushed), 2);
}

/// A store that counts its listings: cleaning up lists the partition.
#[derive(Debug)]
struct CountedListing {
    inner: Arc<dyn Blobs>,
    /// The tenant whose listings are counted: others' rounds list too.
    tenant: &'static str,
    listed: AtomicUsize,
}

#[async_trait::async_trait]
impl Blobs for CountedListing {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        if prefix.starts_with(self.tenant) {
            self.listed.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Under writes that never let up, with a tenant's merge queued for a turn,
/// its maintenance still cleans up, at least as often as the node is set to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn under_writes_that_never_let_up_a_tenant_is_still_cleaned_up() {
    let counted = Arc::new(CountedListing {
        inner: Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        ))),
        tenant: "written",
        listed: AtomicUsize::new(0),
    });
    let node = node_on(counted.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.clean_at_least_every = Duration::from_secs(1);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "first").await;
    four_flushes(&node, "second").await;
    until(30, "two merges never came to build", || builds.held() == 2).await;
    four_flushes(&node, "written").await;
    let written = node.tenant(&tenant("written")).await.unwrap();
    let writing = Arc::new(AtomicBool::new(true));
    let writes = steadily(written.clone(), writing.clone());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = counted.listed.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(4)).await;
    let cleaned = counted.listed.load(Ordering::SeqCst) - before;
    writing.store(false, Ordering::SeqCst);
    within(10, "the writes never ended", writes).await.unwrap();
    assert!(
        cleaned >= 1,
        "a tenant written without let-up was never cleaned up in 4 s"
    );
    builds.hold(None);
    until(60, "a build was left counted under way", || {
        builds.under_way() == 0
    })
    .await;
}

/// M5-R1 and M5-R2: with a merge of a tenant's held where `holding` says, rows
/// falling due are flushed within a flush's own time, not the build's, and
/// no write is refused up to its backlog.
async fn a_flush_goes_on_beside(holding: Holding) {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(holding));
    four_flushes(&node, "merging").await;
    until(30, "the tenant's merge never came to its hold", || {
        builds.held() == 1
    })
    .await;
    let held = node.tenant(&tenant("merging")).await.unwrap();
    let before = held.read(|state| state.segments().count());
    for round in 0..8 {
        let batch: Vec<Mutation> = (0..NOTES)
            .map(|n| note(1_000 + round * NOTES + n))
            .collect();
        held.write(batch).await.unwrap();
        until(5, "a flush due was held behind its tenant's merge", || {
            held.read(State::unflushed) == 0
        })
        .await;
    }
    assert_eq!(
        held.read(|state| state.segments().count()),
        before + 8,
        "flushed through the build"
    );
    assert_eq!(builds.held(), 1, "the merge ended for the flushes");
    assert_eq!(node.flushing().backlogged, 0, "a write was refused");
    builds.hold(None);
    until(60, "a build was left under way", || builds.under_way() == 0).await;
}

/// M5-R1: rule 1 of the build priority note's §2.5, end to end: a flush due
/// while its tenant's merge builds commits within the flush's own time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_due_as_its_tenant_s_merge_builds_commits_in_its_own_time() {
    a_flush_goes_on_beside(Holding::UntilLetGo).await;
}

/// M5-R2: and as its gather copies rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_due_as_its_tenant_s_merge_gathers_commits_in_its_own_time() {
    a_flush_goes_on_beside(Holding::GatheringUntilLetGo).await;
}

/// M5-R3: a flush that lands during a round is not what that round read:
/// it is followed by a round of its own, for what it may have made due, and
/// the tenant stays unsettled until that has gone through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_landing_during_a_round_is_followed_by_a_round() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "merging").await;
    until(30, "the tenant's merge never came to build", || {
        builds.held() == 1
    })
    .await;
    let held = node.tenant(&tenant("merging")).await.unwrap();
    for round in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES)
            .map(|n| note(1_000 + round * NOTES + n))
            .collect();
        held.write(batch).await.unwrap();
        until(10, "the flush never landed", || {
            held.read(State::unflushed) == 0
        })
        .await;
    }
    assert_eq!(
        node.unsettled(),
        1,
        "a round is under way, and four flushes"
    );
    builds.hold(None);
    until(30, "no round followed the flushes", || {
        node.unsettled() == 0
    })
    .await;
    assert_eq!(
        held.read(|state| state.segments().count()),
        1,
        "settled with a merge due"
    );
}

/// A store whose deletes, once armed, wait until it is disarmed, noting one
/// dropped where it waits, as a clean cut part way drops it.
#[derive(Debug, Default)]
struct DeletesHeld {
    armed: AtomicBool,
    deleting: AtomicUsize,
    cut: AtomicUsize,
}

#[derive(Debug)]
struct HeldDeletes {
    inner: Arc<dyn Blobs>,
    held: Arc<DeletesHeld>,
}

/// Notes a delete dropped where it waits.
struct UnlessLanded<'a>(&'a AtomicUsize, bool);

impl Drop for UnlessLanded<'_> {
    fn drop(&mut self) {
        if !self.1 {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[async_trait::async_trait]
impl Blobs for HeldDeletes {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        if self.held.armed.load(Ordering::SeqCst) {
            let mut unless = UnlessLanded(&self.held.cut, false);
            self.held.deleting.fetch_add(1, Ordering::SeqCst);
            while self.held.armed.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            unless.1 = true;
        }
        self.inner.delete(key).await
    }
}

/// A node cleaning its tenants at least every second, none of what it
/// cleans being kept for a restore, on a store that holds deletes; and a
/// tenant with a merge held building until it is stopped, and a clean beside
/// it that has come to delete what the flush after it left behind.
async fn cleaning_beside_a_merge() -> (Node, Arc<vellev_node::Tenant>, Arc<DeletesHeld>) {
    let held = Arc::new(DeletesHeld::default());
    let store = Arc::new(HeldDeletes {
        inner: Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        ))),
        held: held.clone(),
    });
    let node = node_on(store, |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.clean_at_least_every = Duration::from_secs(1);
        settings.restore_window = Duration::ZERO;
        settings.grace = Duration::ZERO;
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilStopped));
    four_flushes(&node, "merging").await;
    until(30, "the tenant's merge never came to build", || {
        builds.held() == 1
    })
    .await;
    held.armed.store(true, Ordering::SeqCst);
    let tenant_held = node.tenant(&tenant("merging")).await.unwrap();
    let batch: Vec<Mutation> = (0..NOTES).map(|n| note(1_000 + n)).collect();
    tenant_held.write(batch).await.unwrap();
    until(
        30,
        "the clean beside the merge never came to delete",
        || held.deleting.load(Ordering::SeqCst) > 0,
    )
    .await;
    (node, tenant_held, held)
}

/// A clean beside a tenant's merges is never cut, whatever ends them
/// meanwhile: it stops where it is safe to, its lot of deletes having
/// landed, and a round ends only once it has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clean_under_way_as_its_tenant_s_merges_end_is_not_cut() {
    let (node, held, deletes) = cleaning_beside_a_merge().await;
    let builds = node.merge_builds().clone();
    held.stop_merges();
    until(10, "the stopped merge never ended", || {
        builds.under_way() == 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        deletes.cut.load(Ordering::SeqCst),
        0,
        "a clean was cut as the merges beside it ended"
    );
    deletes.armed.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(deletes.cut.load(Ordering::SeqCst), 0, "cut once let go");
}

/// What ends a tenant's tasks ends a clean beside its merges with them,
/// wherever it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clean_under_way_ends_with_the_hold() {
    let (node, _held, deletes) = cleaning_beside_a_merge().await;
    within(10, "the shutdown never ended", node.shutdown()).await;
    until(5, "a clean outlived the hold on its tenant", || {
        deletes.cut.load(Ordering::SeqCst) > 0
    })
    .await;
    deletes.armed.store(false, Ordering::SeqCst);
}

/// A tenant's merge queued for a turn other tenants' builds hold, however
/// long, holds neither its cleaning up nor its pass over its rows behind it,
/// as [`Settings::clean_at_least_every`] promises: quiet or written to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_queued_for_a_turn_holds_nothing_of_its_round_behind_it() {
    let counted = Arc::new(CountedListing {
        inner: Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        ))),
        tenant: "quiet",
        listed: AtomicUsize::new(0),
    });
    let node = node_on(counted.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.clean_at_least_every = Duration::from_secs(1);
    });
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "first").await;
    four_flushes(&node, "second").await;
    until(30, "two merges never came to build", || builds.held() == 2).await;
    four_flushes(&node, "quiet").await;
    let quiet = node.tenant(&tenant("quiet")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (listed, passes) = (counted.listed.load(Ordering::SeqCst), quiet.rows_passes());
    tokio::time::sleep(Duration::from_secs(4)).await;
    let cleaned = counted.listed.load(Ordering::SeqCst) - listed;
    assert!(cleaned >= 2, "cleaned {cleaned} times in 4 s, at 1 s apart");
    assert!(quiet.rows_passes() - passes >= 2, "no pass over its rows");
    assert_eq!(node.unsettled(), 3, "read as settled with its merge due");
    builds.hold(None);
    until(60, "a build was left counted under way", || {
        builds.under_way() == 0
    })
    .await;
}

fn failing_flushes() -> Arc<FailingFlushes> {
    Arc::new(FailingFlushes {
        inner: Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        ))),
        failing: AtomicUsize::new(0),
        holding: AtomicBool::new(false),
        of_merging_only: AtomicBool::new(false),
        fail_held: AtomicUsize::new(0),
        held: AtomicUsize::new(0),
        holding_listings: AtomicBool::new(false),
        listing: AtomicBool::new(false),
    })
}

/// Tenant "merging" with its merge past loading and let go to its commit,
/// behind a clean beside it that a held listing holds the lock for; then a
/// flush's worth of rows, its flush task queued behind the merge. So that
/// the merge's flush first is the next to run, once
/// [`FailingFlushes::holding_listings`] is cleared.
async fn a_flush_first_next(node: &Node, store: &FailingFlushes) -> Arc<vellev_node::Tenant> {
    let gate = past_loading(node, "merging").await;
    let held = node.tenant(&tenant("merging")).await.unwrap();
    store.holding_listings.store(true, Ordering::SeqCst);
    until(10, "no clean came beside the merge", || {
        store.listing.load(Ordering::SeqCst)
    })
    .await;
    gate.release.notify_one();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let batch: Vec<Mutation> = (0..NOTES).map(|n| note(1_000 + n)).collect();
    held.write(batch).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    held
}

/// Settings for [`a_flush_first_next`]'s node.
fn cleaning_each_second(settings: &mut Settings) {
    settings.flush_rows = NOTES as usize;
    settings.tenant_idle = Duration::from_secs(60 * 60);
    settings.clean_at_least_every = Duration::from_secs(1);
}

/// A flush first that fails counts as any flush that fails, in the tenant's
/// backoff and the node's count, and leaves its rows to the commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_first_that_fails_counts_as_a_flush_that_failed() {
    let store = failing_flushes();
    let node = node_on(store.clone(), cleaning_each_second);
    let held = a_flush_first_next(&node, &store).await;
    store.failing.store(1, Ordering::SeqCst);
    store.holding_listings.store(false, Ordering::SeqCst);
    until(30, "the flush first's failure was not counted", || {
        node.flushing().failed == 1
    })
    .await;
    // The rows a flush takes are out of memory a moment before it is noted
    // as gone through, which ends the backoff.
    until(
        30,
        "no flush went through after the one that failed",
        || held.read(State::unflushed) == 0 && held.flushes_failing() == 0,
    )
    .await;
    assert_eq!(node.flushing().failed, 1);
    assert_eq!(held.flushes_failing(), 0, "the flush along is no flush");
}

/// A flush first that goes through ends the tenant's backoff, as any flush
/// that goes through, and the round it was made in follows it, as it follows
/// a flush along: it leaves the tenant settled in moments, with no round of
/// its own to wait for, and nothing owed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_first_that_goes_through_leaves_its_tenant_settled() {
    let store = failing_flushes();
    let backoff = Duration::from_secs(4);
    let node = node_on(store.clone(), |settings| {
        cleaning_each_second(settings);
        settings.flush_backoff = backoff;
    });
    let gate = past_loading(&node, "merging").await;
    let held = node.tenant(&tenant("merging")).await.unwrap();
    store.failing.store(1, Ordering::SeqCst);
    let batch: Vec<Mutation> = (0..NOTES).map(|n| note(1_000 + n)).collect();
    held.write(batch).await.unwrap();
    until(10, "the flush never failed", || node.flushing().failed == 1).await;
    let tried_again = std::time::Instant::now() + backoff;
    store.holding_listings.store(true, Ordering::SeqCst);
    until(3, "no clean came beside the merge", || {
        store.listing.load(Ordering::SeqCst)
    })
    .await;
    gate.release.notify_one();
    tokio::time::sleep(tried_again.saturating_duration_since(std::time::Instant::now())).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(held.flushes_failing(), 1);
    store.holding_listings.store(false, Ordering::SeqCst);
    until(10, "a flush first left its tenant unsettled", || {
        node.unsettled() == 0
    })
    .await;
    assert_eq!(held.read(State::unflushed), 0);
    assert_eq!(node.flushing().failed, 1);
    assert_eq!(
        held.flushes_failing(),
        0,
        "the backoff outlived the flush first"
    );
}

/// A flush first asks the tenant's backoff, as its flush task does: with
/// flushes failing lately it leaves the store alone, and the rows go with
/// the commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_first_is_put_off_by_a_failed_flush_as_any_flush_is() {
    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.flush_backoff = Duration::from_secs(60 * 60);
    });
    let gate = past_loading(&node, "merging").await;
    let held = node.tenant(&tenant("merging")).await.unwrap();
    store.failing.store(1, Ordering::SeqCst);
    let batch: Vec<Mutation> = (0..NOTES).map(|n| note(1_000 + n)).collect();
    held.write(batch).await.unwrap();
    until(10, "the flush never failed", || node.flushing().failed == 1).await;
    let flushes = || {
        let holds = node.timings().seconds(Timed::BuildingHeld(Holder::Flush));
        holds.count
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    let before = flushes();
    gate.release.notify_one();
    until(30, "the merge never flushed its rows along", || {
        held.read(State::unflushed) == 0
    })
    .await;
    assert_eq!(flushes(), before, "a flush first went through a backoff");
}

/// The merge of [`a_flush_first_next`], its flush first held part way up.
async fn a_flush_first_held_part_way(store: &FailingFlushes) {
    store.holding.store(true, Ordering::SeqCst);
    store.holding_listings.store(false, Ordering::SeqCst);
    until(30, "the flush first never began to go up", || {
        store.held.load(Ordering::SeqCst) == 1
    })
    .await;
}

/// A stop comes too late for a merge flushing first, past where one ends it:
/// the flush goes on, and the merge commits, as it would have at its commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_during_a_flush_first_ends_neither_it_nor_its_merge() {
    let store = failing_flushes();
    let node = node_on(store.clone(), cleaning_each_second);
    let held = a_flush_first_next(&node, &store).await;
    a_flush_first_held_part_way(&store).await;
    held.stop_merges();
    tokio::time::sleep(Duration::from_millis(200)).await;
    store.holding.store(false, Ordering::SeqCst);
    until(
        30,
        "the merge stopped during its flush first never ended",
        || node.unsettled() == 0,
    )
    .await;
    assert_eq!(held.read(State::unflushed), 0);
    assert_eq!(
        held.read(|state| state.segments().count()),
        2,
        "the merge was lost: its segment and the flush's are all there should be"
    );
    assert_eq!(node.merges().stopped, MergesStopped::default());
}

/// Two nodes in turn on `coordinator` and `store`, set as `set` says.
fn node_on_shared(
    coordinator: &Arc<dyn Coordinator>,
    store: &Arc<FailingFlushes>,
    set: impl FnOnce(&mut Settings),
) -> Node {
    let mut settings = Settings {
        warm: None,
        ..Settings::new(NodeId::generate("node"))
    };
    set(&mut settings);
    Node::new(
        coordinator.clone(),
        store.clone(),
        Arc::new(Embedders::new(EmbedSettings::default())),
        settings,
    )
}

/// Losing the hold cuts a merge flushing first with its task, as it cuts one
/// past loading anywhere: counted once, its build let go. The rows of its
/// flush went nowhere, and the next to open the tenant reads every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hold_lost_during_a_flush_first_ends_it_with_its_merge_counted_once() {
    let store = failing_flushes();
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
    let node = node_on_shared(&coordinator, &store, cleaning_each_second);
    let held = a_flush_first_next(&node, &store).await;
    let rows = held.read(State::rows);
    a_flush_first_held_part_way(&store).await;
    let builds = node.merge_builds().clone();
    within(10, "the shutdown never ended", node.shutdown()).await;
    let counted = MergesStopped {
        shutdown: 1,
        ..MergesStopped::default()
    };
    assert_eq!(node.merges().stopped, counted);
    until(5, "the merge cut off left its build under way", || {
        builds.under_way() == 0
    })
    .await;
    assert_eq!(node.merges().stopped, counted);
    store.holding.store(false, Ordering::SeqCst);
    drop(held);
    let next = node_on_shared(&coordinator, &store, cleaning_each_second);
    let opened = next.tenant(&tenant("merging")).await.unwrap();
    assert_eq!(
        opened.read(State::rows),
        rows,
        "rows lost with a flush first"
    );
}

/// A flush first and the flush along behind it that both fail leave the rows
/// where they were: the next to open the tenant reads every one. With rows
/// replayed, no write has asked for a flush, and the flush task, told of
/// the backoff, tries again as it ends, where it would sleep for its minute.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_first_that_fails_wakes_the_flush_task_and_loses_nothing() {
    let store = failing_flushes();
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
    let first = node_on_shared(&coordinator, &store, |settings| {
        settings.flush_rows = NOTES as usize;
        settings.flush_backoff = Duration::from_secs(60 * 60);
    });
    first.merge_builds().hold(Some(Holding::UntilLetGo));
    four_flushes(&first, "merging").await;
    let held = first.tenant(&tenant("merging")).await.unwrap();
    store.failing.store(1, Ordering::SeqCst);
    let batch: Vec<Mutation> = (0..NOTES).map(|n| note(1_000 + n)).collect();
    held.write(batch).await.unwrap();
    until(10, "the flush never failed", || {
        first.flushing().failed == 1
    })
    .await;
    let rows = held.read(State::rows);
    drop(held);
    within(10, "the shutdown never ended", first.shutdown()).await;
    first.merge_builds().hold(None);

    let next = node_on_shared(&coordinator, &store, |settings| {
        settings.flush_rows = NOTES as usize;
        settings.flush_backoff = Duration::from_millis(100);
    });
    let opened = next.tenant(&tenant("merging")).await.unwrap();
    assert_eq!(opened.read(State::rows), rows, "rows lost");
    assert_eq!(opened.read(State::unflushed), NOTES as usize);
    store.failing.store(2, Ordering::SeqCst);
    let compacted = within(60, "the merge never ended", opened.compact(Duration::ZERO));
    assert!(
        compacted.await.is_err(),
        "the rule is of a merge that failed"
    );
    assert_eq!(next.flushing().failed, 1, "its flush first was not made");
    until(10, "the flush task slept through the backoff", || {
        opened.read(State::unflushed) == 0
    })
    .await;
    assert_eq!(opened.read(State::rows), rows, "rows lost");
}

/// On `node`, on `store`: tenant "other" settled, and tenant "merging" with
/// its commit waiting behind a held flush, its turn given back.
async fn a_commit_waiting(
    node: &Node,
    store: &FailingFlushes,
) -> (
    Arc<vellev_node::Tenant>,
    tokio::task::JoinHandle<vellev_node::Result<vellev_storage::coordinator::LogPosition>>,
) {
    let builds = node.merge_builds().clone();
    builds.idle_for(Duration::from_millis(100));
    four_flushes(node, "other").await;
    until(30, "the node never settled", || node.unsettled() == 0).await;
    let gate = past_loading(node, "merging").await;
    let held = node.tenant(&tenant("merging")).await.unwrap();
    let batch: Vec<Mutation> = (0..NOTES / 2).map(|n| note(1_000 + n)).collect();
    held.write(batch).await.unwrap();
    store.holding.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let held = held.clone();
        async move { held.flush().await }
    });
    until(10, "the flush never began to go up", || {
        store.held.load(Ordering::SeqCst) == 1
    })
    .await;
    gate.release.notify_one();
    until(5, "the commit never gave its turn back", || {
        builds.turns_free() == MERGE_BUILDS
    })
    .await;
    (held, flushing)
}

/// A commit that gives its turn back goes on: nothing about it is for a sweep
/// to answer. Counted in the total, it would go from nothing to all it holds
/// in a moment, and a sweep would let tenants go and stop merges for bytes
/// that leave by themselves: §9.9's thrash, which A2 counts. The budget is
/// set for that to be seen: what the same state comes to on a like node, and
/// half of what the commit holds on top, so that it alone is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_giving_its_turn_back_moves_nothing_in_a_sweep() {
    let set = |settings: &mut Settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    };
    let measured = failing_flushes();
    let measuring = node_on(measured.clone(), set);
    let (_held, flushing) = a_commit_waiting(&measuring, &measured).await;
    let holds = measuring.resident();
    let waiting = measuring.merges().waiting_to_commit;
    assert!(waiting > 0, "not counted");
    measured.holding.store(false, Ordering::SeqCst);
    within(30, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();

    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        set(settings);
        settings.memory = Some(holds + waiting / 2);
    });
    let (held, flushing) = a_commit_waiting(&node, &store).await;
    assert!(
        node.merges().waiting_to_commit > waiting / 2,
        "what it holds would not take this node over its budget"
    );
    let let_go = node.let_go();
    tokio::time::sleep(RESIDENT_PAST).await;
    within(10, "the sweep never ended", node.sweep_now()).await;
    within(10, "the sweep never ended", node.sweep_now()).await;
    assert_eq!(node.let_go(), let_go, "a sweep let a tenant go for it");
    assert_eq!(node.census().holding.writers, 2, "a sweep let a tenant go");
    assert_eq!(
        node.merges().stopped_for_budget,
        0,
        "a sweep stopped a merge"
    );
    assert_eq!(node.merges().draining, 0, "a merge going on drains nothing");
    store.holding.store(false, Ordering::SeqCst);
    within(30, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
    until(30, "the commit never landed", || {
        node.merges().waiting_to_commit == 0
    })
    .await;
    assert_eq!(held.read(State::unflushed), 0);
}

/// Longer than a node keeps a tenant whatever a sweep finds.
const RESIDENT_PAST: Duration = Duration::from_millis(1_200);

/// A store whose next writes of flushed vectors, as many as are armed, fail.
#[derive(Debug)]
struct FailingFlushes {
    inner: Arc<dyn Blobs>,
    failing: AtomicUsize,
    /// Whether writes of flushed vectors wait until it is cleared.
    holding: AtomicBool,
    /// How many of those waiting are to go on, failing.
    fail_held: AtomicUsize,
    /// Whether only those of tenant "merging" wait.
    of_merging_only: AtomicBool,
    /// How many writes of flushed vectors have come to wait.
    held: AtomicUsize,
    /// Whether listings wait until it is cleared: as a clean, which holds
    /// the building lock, waits on a slow store.
    holding_listings: AtomicBool,
    /// Whether a listing has come to wait.
    listing: AtomicBool,
}

#[async_trait::async_trait]
impl Blobs for FailingFlushes {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        if key.ends_with(".vectors")
            && !key.contains("-merged")
            && self
                .failing
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
        {
            return Err(vellev_storage::StorageError::Blob {
                key: key.into(),
                source: "connection reset".into(),
            });
        }
        if key.ends_with(".vectors")
            && !key.contains("-merged")
            && self.holding.load(Ordering::SeqCst)
            && (!self.of_merging_only.load(Ordering::SeqCst) || key.contains("merging"))
        {
            self.held.fetch_add(1, Ordering::SeqCst);
            while self.holding.load(Ordering::SeqCst) {
                let failed =
                    self.fail_held
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                            left.checked_sub(1)
                        });
                if failed.is_ok() {
                    return Err(vellev_storage::StorageError::Blob {
                        key: key.into(),
                        source: "connection reset".into(),
                    });
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        while self.holding_listings.load(Ordering::SeqCst) {
            self.listing.store(true, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// A store that counts flushes going up at once, each taking a while.
#[derive(Debug)]
struct OneAtATime {
    inner: Arc<dyn Blobs>,
    going_up: AtomicUsize,
    most: AtomicUsize,
}

#[async_trait::async_trait]
impl Blobs for OneAtATime {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        if !key.ends_with(".vectors") || key.contains("-merged") {
            return self.inner.put(key, bytes).await;
        }
        let going_up = self.going_up.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(going_up, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(30)).await;
        let put = self.inner.put(key, bytes).await;
        self.going_up.fetch_sub(1, Ordering::SeqCst);
        put
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// With its flush task, its merges and a request all flushing it under
/// writes that never let up, and a flush before letting it go at the end, a
/// tenant's flushes go up one at a time: a node reckons one to a tenant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_written_tenant_s_flushes_go_up_one_at_a_time() {
    let store = Arc::new(OneAtATime {
        inner: Arc::new(ObjectBlobs::new(Arc::new(
            object_store::memory::InMemory::new(),
        ))),
        going_up: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
    });
    let idle = Duration::from_millis(300);
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = idle;
    });
    four_flushes(&node, "written").await;
    let written = node.tenant(&tenant("written")).await.unwrap();
    let writing = Arc::new(AtomicBool::new(true));
    let writes = steadily(written.clone(), writing.clone());
    for _ in 0..30 {
        let flushed = within(30, "a request's flush never ended", written.flush());
        flushed.await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    writing.store(false, Ordering::SeqCst);
    within(10, "the writes never ended", writes).await.unwrap();
    let batch: Vec<Mutation> = (0..NOTES / 2).map(|n| note(1_000_000 + n)).collect();
    written.write(batch).await.unwrap();
    drop(written);
    tokio::time::sleep(idle + Duration::from_millis(200)).await;
    node.sweeping();
    until(30, "the tenant was never let go", || node.resident() == 0).await;
    assert_eq!(store.most.load(Ordering::SeqCst), 1, "two flushes at once");
}

/// What a merge that gave its turn back holds stays against the allowance: a
/// merge that does not fit beside it waits, its turn free and all, until it
/// commits or there is room.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_given_back_merges_bytes_hold_back_a_merge_that_does_not_fit() {
    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.allow(usize::MAX - 1);
    let (_held, flushing) = a_commit_waiting(&node, &store).await;
    let held = builds.bytes_taken();
    assert!(held > 0, "nothing held against the allowance");
    // Its rows and indexes are charged beside what it weighs.
    assert!(
        held > builds.waiting_to_commit(),
        "charged as weighed alone"
    );
    assert!(builds.waiting_to_commit() > 0, "it holds nothing");
    builds.allow(held + 1);
    let taken = builds.turns_taken();
    // Another tenant's flushes go up; the first's stays held.
    store.of_merging_only.store(true, Ordering::SeqCst);
    four_flushes(&node, "third").await;
    until(10, "the third tenant's merge never queued", || {
        builds.asking() == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        builds.turns_taken(),
        taken,
        "it was built beside what is held"
    );
    assert_eq!(builds.turns_free(), MERGE_BUILDS);
    // Stopped while it waits for bytes, it leaves nothing held. Its next
    // round asks again.
    let third = node.tenant(&tenant("third")).await.unwrap();
    // Stopped as often as it asks again: a flush told of during its round
    // has it ask once more.
    until(5, "it kept its place", || {
        third.stop_merges();
        builds.asking() == 0
    })
    .await;
    assert_eq!(builds.bytes_taken(), held);
    builds.allow(usize::MAX - 1);
    // A flush's worth, so that a round follows.
    let batch: Vec<Mutation> = (0..NOTES).map(|n| note(10_000 + n)).collect();
    third.write(batch).await.unwrap();
    until(30, "it was never built", || builds.turns_taken() > taken).await;
    store.holding.store(false, Ordering::SeqCst);
    within(30, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
}

/// A build holds twice what its own plan comes to, whatever the plan it
/// queued with came to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_holds_twice_its_own_plan_not_the_one_it_queued_with() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.merge_builds = Some(1);
    });
    let builds = node.merge_builds().clone();
    builds.allow(usize::MAX - 1);
    builds.hold(Some(Holding::UntilLetGo));
    four_flushes(&node, "first").await;
    until(30, "the first merge never built", || builds.held() == 1).await;
    let first = builds.bytes_taken();
    four_flushes(&node, "second").await;
    until(10, "the second never queued", || builds.asking() == 1).await;
    // More than it queued with.
    let second = node.tenant(&tenant("second")).await.unwrap();
    for flush in 4..6 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        second.write(batch).await.unwrap();
        until(30, "no flush", || second.read(State::unflushed) == 0).await;
    }
    builds.let_one_go();
    until(30, "the second never built", || {
        builds.turns_taken() == 2 && builds.held() == 1
    })
    .await;
    // Read where the build is held, its plan recorded once it goes on, and
    // once what the first replaced is freed.
    until(10, "the first's segments were never freed", || {
        node.freeing() == 0
    })
    .await;
    let holds = builds.bytes_taken();
    assert!(holds > first, "{holds} held, {first} by the first");
    builds.hold(None);
    until(30, "the second never ended", || builds.under_way() == 0).await;
    assert_eq!(holds, 2 * builds.last_planned());
}

/// A merge whose plan grew past what it queued with, with no room for the
/// rest, is built no larger: it asks again for what the cap lets any plan
/// come to, and waits for that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_with_no_room_for_its_grown_plan_waits_for_what_any_plan_needs() {
    const ALLOWANCE: usize = 1 << 30;
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.merge_build_bytes = Some(ALLOWANCE);
    });
    let builds = node.merge_builds().clone();
    // A merge whose replaced segments stay held, to take up room.
    node.create_tenant(&tenant("freeing")).await.unwrap();
    let freeing = node.tenant(&tenant("freeing")).await.unwrap();
    let frees = freeing.partition().hold_frees();
    freeing.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        freeing.write(batch).await.unwrap();
        until(30, "no flush", || freeing.read(State::unflushed) == 0).await;
    }
    until(30, "the merge never ended", || {
        frees.reached() > 0 && builds.under_way() == 0
    })
    .await;
    let held = builds.bytes_taken();
    let planned = builds.last_planned();
    // No room, until a flush after the next merge has queued.
    builds.allow(held);
    four_flushes(&node, "second").await;
    until(10, "the second never queued", || builds.asking() == 1).await;
    let second = node.tenant(&tenant("second")).await.unwrap();
    for flush in 4..6 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        second.write(batch).await.unwrap();
        until(30, "no flush", || second.read(State::unflushed) == 0).await;
    }
    let taken = builds.turns_taken();
    // Room for what it queued with and little more.
    builds.allow(held + 2 * planned + planned / 4);
    until(30, "it was never granted", || builds.turns_taken() > taken).await;
    until(10, "it did not ask again", || {
        builds.asking() == 1 && builds.under_way() == 0
    })
    .await;
    // Room for what it grew to, short of what any plan may come to: it
    // asked for that, and waits still.
    let taken = builds.turns_taken();
    builds.allow(held + 6 * planned);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(builds.turns_taken(), taken, "it asked for less");
    // The allowance is for one build: the whole of it, once what the first
    // replaced is freed.
    builds.allow(ALLOWANCE);
    frees.let_go();
    until(30, "it was never built", || {
        second.read(|state| state.segments().count()) < 6
    })
    .await;
}

/// A merge waiting for bytes gives up its place once its writer is
/// restoring, when it would only be dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_waiting_for_bytes_gives_up_its_place_to_a_restore() {
    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.allow(usize::MAX - 1);
    let (_held, flushing) = a_commit_waiting(&node, &store).await;
    builds.allow(builds.bytes_taken());
    store.of_merging_only.store(true, Ordering::SeqCst);
    four_flushes(&node, "third").await;
    until(10, "the third tenant's merge never queued", || {
        builds.asking() == 1
    })
    .await;
    // A row past its flushes, which the restore uploads, held.
    let third = node.tenant(&tenant("third")).await.unwrap();
    let last = third.write(vec![note(9_999)]).await.unwrap().position;
    store.of_merging_only.store(false, Ordering::SeqCst);
    let uploads = store.held.load(Ordering::SeqCst);
    let restoring = tokio::spawn({
        let node = node.clone();
        async move {
            let point = Point::Position(last);
            node.restore(&tenant("third"), point, RequestId::generate())
                .await
        }
    });
    until(10, "the restore never began to upload", || {
        store.held.load(Ordering::SeqCst) > uploads
    })
    .await;
    until(5, "it kept its place", || builds.asking() == 0).await;
    store.holding.store(false, Ordering::SeqCst);
    within(30, "the restore never ended", restoring)
        .await
        .unwrap()
        .unwrap();
    builds.allow(usize::MAX - 1);
    within(30, "the flush never ended", flushing)
        .await
        .unwrap()
        .unwrap();
}

/// The settings' allowance and cap reach what builds and plans merges: with
/// room for nothing, no merge is made, and the segments left are counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_nodes_allowance_and_cap_are_the_settings() {
    // Past the rows a segment's vectors are coded above, to be scanned.
    const ROWS: u128 = 4_001;
    let node = node(|settings| {
        settings.flush_rows = ROWS as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
        settings.merge_build_bytes = Some(2);
        settings.merge_builds = Some(1);
    });
    assert!(node.merge_builds().limited());
    assert!(node.merge_cap_short());
    node.create_tenant(&tenant("capped")).await.unwrap();
    let held = node.tenant(&tenant("capped")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..ROWS).map(|n| note(flush * ROWS + n)).collect();
        held.write(batch).await.unwrap();
        until(30, "no flush", || held.read(State::unflushed) == 0).await;
    }
    until(30, "its full segments were not counted", || {
        node.segments().full_unclustered == 4
    })
    .await;
    until(30, "a round was left due", || node.unsettled() == 0).await;
    assert_eq!(node.merge_builds().turns_taken(), 0);
    assert_eq!(node.merge_builds().turns_free(), 1);
}

/// What a merge replaced stays against the allowance until it is freed: it
/// is held still, beside whatever is built.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_merge_replaced_is_held_against_the_allowance_until_freed() {
    let node = node(|settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.allow(usize::MAX - 1);
    node.create_tenant(&tenant("freeing")).await.unwrap();
    let held = node.tenant(&tenant("freeing")).await.unwrap();
    let frees = held.partition().hold_frees();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        until(30, "no flush", || held.read(State::unflushed) == 0).await;
    }
    until(30, "the merge's free never began", || frees.reached() > 0).await;
    until(30, "the merge never ended", || builds.under_way() == 0).await;
    let (taken, freeing) = (builds.bytes_taken(), node.freeing());
    frees.let_go();
    assert!(freeing > 0, "nothing was being freed");
    assert!(taken >= freeing, "{taken} taken, {freeing} being freed");
    until(30, "the free kept its bytes", || builds.bytes_taken() == 0).await;
}

/// A merge that gave its turn back is dropped once a restore is under way,
/// its bytes coming free with what it built, and not when the restore ends.
/// Should the restore fail, the same segments are merged again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_drops_a_given_back_merge_and_its_bytes() {
    let store = failing_flushes();
    let node = node_on(store.clone(), |settings| {
        settings.flush_rows = NOTES as usize;
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let builds = node.merge_builds().clone();
    builds.allow(usize::MAX - 1);
    builds.idle_for(Duration::from_millis(100));
    let gate = past_loading(&node, "merging").await;
    let held = node.tenant(&tenant("merging")).await.unwrap();
    let segments = held.read(|state| state.segments().count());
    let batch: Vec<Mutation> = (0..NOTES / 2).map(|n| note(1_000 + n)).collect();
    held.write(batch).await.unwrap();
    store.holding.store(true, Ordering::SeqCst);
    let flushing = tokio::spawn({
        let held = held.clone();
        async move { held.flush().await }
    });
    until(10, "the flush never began to go up", || {
        store.held.load(Ordering::SeqCst) == 1
    })
    .await;
    // Rows past the flush, for the restore to upload.
    let batch: Vec<Mutation> = (0..NOTES / 4).map(|n| note(2_000 + n)).collect();
    let last = held.write(batch).await.unwrap().position;
    let restoring = tokio::spawn({
        let node = node.clone();
        async move {
            let point = Point::Position(last);
            node.restore(&tenant("merging"), point, RequestId::generate())
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    gate.release.notify_one();
    until(5, "the commit never gave its turn back", || {
        builds.turns_free() == MERGE_BUILDS
    })
    .await;
    assert!(builds.bytes_taken() > 0, "it holds nothing");
    // The flush goes, failing, and the restore's own upload is held.
    store.fail_held.store(1, Ordering::SeqCst);
    until(10, "the restore never began to upload", || {
        store.held.load(Ordering::SeqCst) == 2
    })
    .await;
    until(10, "its bytes stayed through the restore", || {
        builds.bytes_taken() == 0
    })
    .await;
    store.fail_held.store(1, Ordering::SeqCst);
    let restored = within(30, "the restore never ended", restoring).await;
    assert!(restored.unwrap().is_err(), "the restore did not fail");
    let _ = within(30, "the flush never ended", flushing).await;
    store.holding.store(false, Ordering::SeqCst);
    // The next merge comes to the same gate.
    gate.release.notify_one();
    let batch: Vec<Mutation> = (0..NOTES).map(|n| note(3_000 + n)).collect();
    held.write(batch).await.unwrap();
    until(30, "the segments were never merged", || {
        held.read(|state| state.segments().count()) < segments
    })
    .await;
}

/// Flush tenant "acme" of `node` four times through its writer, past the
/// node's own flush paths, as a curve commit or a merge's flush first
/// checkpoints: the node counts none of them and asks for no round. A merge
/// of the four segments is then due.
async fn four_checkpoints_uncounted(node: &Node) -> Arc<vellev_node::Tenant> {
    node.create_tenant(&tenant("acme")).await.unwrap();
    let held = node.tenant(&tenant("acme")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    for flush in 0..4 {
        let batch: Vec<Mutation> = (0..NOTES).map(|n| note(flush * NOTES + n)).collect();
        held.write(batch).await.unwrap();
        held.writer().flush().await.unwrap();
    }
    assert_eq!(held.read(|state| state.segments().count()), 4);
    held
}

/// DW-1042: a merge due reads as unsettled whatever wrote the segments that
/// make it due, and no longer once it is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_due_from_checkpoints_the_node_did_not_count_is_unsettled() {
    let node = node(|settings| settings.tenant_idle = Duration::from_secs(60 * 60));
    let held = four_checkpoints_uncounted(&node).await;
    assert_eq!(node.unsettled(), 1, "read as settled with its merge due");
    held.compact(Duration::from_secs(60 * 60)).await.unwrap();
    assert_eq!(held.read(|state| state.segments().count()), 1);
    assert_eq!(node.unsettled(), 0);
    node.shutdown().await;
}

/// DW-1042: a tenant opened with a merge due is unsettled from the open,
/// before any round, and settled once the merge is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_opened_with_a_merge_due_is_unsettled_until_it_is_made() {
    let coordinator: Arc<dyn Coordinator> = Arc::new(MemoryCoordinator::default());
    let store = failing_flushes();
    let set = |settings: &mut Settings| settings.tenant_idle = Duration::from_secs(60 * 60);
    let first = node_on_shared(&coordinator, &store, set);
    drop(four_checkpoints_uncounted(&first).await);
    first.shutdown().await;

    let second = node_on_shared(&coordinator, &store, set);
    let held = second.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(second.unsettled(), 1, "read as settled with its merge due");
    held.compact(Duration::from_secs(60 * 60)).await.unwrap();
    assert_eq!(held.read(|state| state.segments().count()), 1);
    assert_eq!(second.unsettled(), 0);
    second.shutdown().await;
}

/// DW-1042: a restore from a backup that leaves a merge due reads as
/// unsettled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_from_a_backup_with_a_merge_due_is_unsettled() {
    let backups: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let node = node(|settings| {
        settings.backups = Some(backups);
        settings.tenant_idle = Duration::from_secs(60 * 60);
    });
    let held = four_checkpoints_uncounted(&node).await;
    let backup = node.back_up(&tenant("acme")).await.unwrap();
    held.compact(Duration::from_secs(60 * 60)).await.unwrap();
    assert_eq!(held.read(|state| state.segments().count()), 1);
    assert_eq!(node.unsettled(), 0);

    node.restore_backup(&tenant("acme"), backup.id, RequestId::generate())
        .await
        .unwrap();
    let restored = node.tenant(&tenant("acme")).await.unwrap();
    assert_eq!(restored.read(|state| state.segments().count()), 4);
    assert_eq!(node.unsettled(), 1, "read as settled with its merge due");
    node.shutdown().await;
}

/// Tenant "acme" of `node` with one segment of `NOTES` notes, most of them
/// deleted since: a rewrite is due by its deletes alone, which no change of
/// segments has told.
async fn most_deleted_since_its_flush(node: &Node) -> Arc<vellev_node::Tenant> {
    node.create_tenant(&tenant("acme")).await.unwrap();
    let held = node.tenant(&tenant("acme")).await.unwrap();
    held.write(vec![notes()]).await.unwrap();
    held.write((0..NOTES).map(note).collect::<Vec<_>>())
        .await
        .unwrap();
    held.writer().flush().await.unwrap();
    let deletes: Vec<Mutation> = (0..NOTES * 6 / 10)
        .map(|n| Mutation::Delete {
            collection: CollectionName::new("notes").unwrap(),
            id: ObjectId(uuid::Uuid::from_u128(n)),
            only_if_version: None,
        })
        .collect();
    held.write(deletes).await.unwrap();
    assert_eq!(held.read(|state| state.segments().count()), 1);
    held
}

/// DW-1042: a rewrite that deletes made due reads as unsettled once a round
/// looks for it, and still does if it is stopped before it is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_due_by_deletes_reads_as_unsettled_until_it_is_made() {
    let node = node(|settings| settings.tenant_idle = Duration::from_secs(60 * 60));
    let held = most_deleted_since_its_flush(&node).await;
    assert_eq!(node.unsettled(), 0, "deletes alone tell nothing");
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    let request = tokio::spawn({
        let held = held.clone();
        async move { held.compact(Duration::from_secs(60 * 60)).await }
    });
    until(30, "the rewrite never came to build", || builds.held() == 1).await;
    assert_eq!(node.unsettled(), 1, "read as settled as its rewrite builds");
    held.writer().stop_merges();
    builds.hold(None);
    let stopped = within(30, "the request never ended", request).await;
    assert!(matches!(stopped.unwrap(), Err(NodeError::MergeStopped(_))));
    assert_eq!(node.unsettled(), 1, "read as settled with its rewrite due");
    held.compact(Duration::from_secs(60 * 60)).await.unwrap();
    assert_eq!(node.unsettled(), 0);
    node.shutdown().await;
}

/// DW-1042: a merge under way reads as unsettled, though the figures do not
/// say it is due.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_under_way_that_the_figures_do_not_say_reads_as_unsettled() {
    let node = node(|settings| settings.tenant_idle = Duration::from_secs(60 * 60));
    let held = most_deleted_since_its_flush(&node).await;
    let builds = node.merge_builds().clone();
    builds.hold(Some(Holding::UntilLetGo));
    assert_eq!(
        node.unsettled(),
        0,
        "the figures already say a merge is due"
    );
    // Asked of the writer, which does not look again for the figures first.
    let writer = held.writer().clone();
    let merge = tokio::spawn(async move { writer.merge().await });
    until(30, "the rewrite never came to build", || builds.held() == 1).await;
    assert_eq!(
        node.unsettled(),
        1,
        "read as settled with a merge under way"
    );
    builds.hold(None);
    let made = within(30, "the merge never ended", merge).await;
    assert!(made.unwrap().unwrap().is_some());
    assert_eq!(node.unsettled(), 0);
    node.shutdown().await;
}

/// DW-1042: an explicit flush that leaves no merge due leaves its tenant
/// settled as it returns, not unsettled until the next look.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_explicit_flush_with_no_merge_due_leaves_its_tenant_settled() {
    let node = node(|settings| settings.tenant_idle = Duration::from_secs(60 * 60));
    node.create_tenant(&tenant("acme")).await.unwrap();
    let held = node.tenant(&tenant("acme")).await.unwrap();
    held.write(vec![notes(), note(1)]).await.unwrap();
    held.flush().await.unwrap();
    assert_eq!(node.unsettled(), 0, "read as unsettled with nothing due");
    // And one with nothing to flush leaves it as it was.
    held.flush().await.unwrap();
    assert_eq!(node.unsettled(), 0, "nothing was flushed");
    node.shutdown().await;
}
