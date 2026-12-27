//! What a clean-up of the shipped log could delete, worked out and reported,
//! and nothing deleted (DW-668, step 1). A real writer's history is shipped
//! by a real shipper; the plan is compared with what the links say.

mod common;

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use common::*;
use futures::stream::BoxStream;
use vellev_storage::backups::{Backup, Backups, Held, Owner, Taken};
use vellev_storage::coordinator::{Clock, ClusterId, Lineage, Restore, ShipBase};
use vellev_storage::link::{self, Head, Sum, Timeline};
use vellev_storage::restore_shipped::{assemble, Point as At};
use vellev_storage::retention::{
    plan, ship_prefix, without_needed, Ask, Candidate, Kept, Limits, Outcome, Plan, ReadOnly,
    Records, RecordsCache, Resume, Stopped,
};
use vellev_storage::shipper::{replay_start, Batch, Begin, Shipper};

const HOUR: Duration = Duration::from_secs(3600);

struct Always;

#[async_trait]
impl Held for Always {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    fn still(&self) -> bool {
        true
    }
}

fn lineage() -> Lineage {
    Lineage(uuid::Uuid::from_u128(1))
}

fn cluster_id() -> ClusterId {
    ClusterId(uuid::Uuid::from_u128(2))
}

fn a_backup() -> Arc<dyn Blobs> {
    Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))
}

/// A store that says what was asked of it, and can say it lists out of order.
#[derive(Debug)]
struct Watch {
    inner: Arc<dyn Blobs>,
    ordered: bool,
    written: Mutex<Vec<String>>,
    gets: Mutex<HashMap<String, usize>>,
    /// Keys listed and gone when read, as a link may be.
    vanish: Mutex<Vec<String>>,
    /// A listing that fails, as one of its pages may.
    list_fails: std::sync::atomic::AtomicBool,
}

impl Watch {
    fn over(inner: Arc<dyn Blobs>, ordered: bool) -> Arc<Self> {
        Arc::new(Self {
            inner,
            ordered,
            written: Mutex::default(),
            gets: Mutex::default(),
            vanish: Mutex::default(),
            list_fails: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn wrote(&self, how: &str, key: &str) {
        self.written.lock().unwrap().push(format!("{how} {key}"));
    }

    fn written(&self) -> Vec<String> {
        self.written.lock().unwrap().clone()
    }

    fn got(&self, key: &str) -> usize {
        self.gets.lock().unwrap().get(key).copied().unwrap_or(0)
    }
}

#[async_trait]
impl Blobs for Watch {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.wrote("put", key);
        self.inner.put(key, bytes).await
    }
    async fn put_new(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> vellev_storage::Result<vellev_storage::blobs::Created> {
        self.wrote("put_new", key);
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        *self
            .gets
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_default() += 1;
        if self.vanish.lock().unwrap().iter().any(|gone| gone == key) {
            return Err(StorageError::Missing {
                key: key.to_string(),
            });
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        if self.list_fails.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(StorageError::Blob {
                key: prefix.to_string(),
                source: "a page of the listing did not come".into(),
            });
        }
        self.inner.list(prefix).await
    }
    async fn list_from(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    fn lists_from_in_key_order(&self) -> bool {
        self.ordered
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.wrote("delete", key);
        self.inner.delete(key).await
    }
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, vellev_storage::Result<Bytes>> {
        self.inner.parts(key)
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.wrote("put_parts", key);
        self.inner.put_parts(key, parts).await
    }
    async fn fetch_local(&self, key: &str) -> vellev_storage::Result<Option<Local>> {
        self.wrote("fetch_local", key);
        self.inner.fetch_local(key).await
    }
    async fn forget_local(&self, prefix: &str) -> vellev_storage::Result<()> {
        self.wrote("forget_local", prefix);
        self.inner.forget_local(prefix).await
    }
    async fn forget_damaged(&self, key: &str) {
        self.wrote("forget_damaged", key);
        self.inner.forget_damaged(key).await
    }
}

struct Run {
    backup: Arc<dyn Blobs>,
    timeline: Timeline,
    newest: LogPosition,
    now: DateTime<Utc>,
}

/// A partition with notes written for `commits` hours, one an hour, with a
/// checkpoint every `every` of them; all of it shipped from its first
/// checkpoint, at 3.
async fn history(commits: u64, every: u64) -> Run {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    writer.flush().await.unwrap();
    for n in 0..commits {
        cluster.clock.advance(HOUR);
        let object = (n % 200) as u8 + 3;
        writer
            .commit(vec![upsert("notes", object, n as i64)])
            .await
            .unwrap();
        if (n + 1) % every == 0 {
            writer.flush().await.unwrap();
        }
    }
    let backup = a_backup();
    let now = cluster.committed().await.incarnation;
    let rows = cluster
        .coordinator
        .commits_after(&cluster.key, now, LogPosition(0), 100_000)
        .await
        .unwrap();
    let first = rows
        .iter()
        .find(|row| row.head.0.contains("/manifest/"))
        .expect("a checkpoint")
        .clone();
    let c = &cluster.coordinator;
    c.hold_for_shipping(&cluster.key, now, first.position)
        .await
        .unwrap();
    let base = ShipBase {
        position: first.position,
        checkpoint: first.head.clone(),
        checkpoint_at: first.position,
    };
    c.record_base(&cluster.key, now, &base).await.unwrap();
    let shipper = Shipper::new(
        cluster.blobs.clone(),
        backup.clone(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    let batch = shipper.ship_batch(now, 100_000).await.unwrap();
    assert!(
        matches!(batch, Batch::Shipped { stalled: None, .. }),
        "{batch:?}"
    );
    let newest = cluster.committed().await.log_position;
    Run {
        timeline: shipper.timeline(now),
        newest,
        now: cluster.clock.now() + chrono::Duration::hours(1),
        backup,
    }
}

async fn header(run: &Run, position: u64) -> Option<link::Header> {
    let key = run.timeline.link(LogPosition(position));
    let bytes = run.backup.get(&key).await.ok()?;
    Some(link::decode(&key, &bytes).unwrap().header)
}

async fn headers(run: &Run) -> Vec<link::Header> {
    let mut found = Vec::new();
    for position in 1..=run.newest.0 {
        found.extend(header(run, position).await);
    }
    found
}

fn cutoff_of(run: &Run, keep: Duration, newest: DateTime<Utc>) -> DateTime<Utc> {
    let keep = chrono::Duration::from_std(keep).unwrap();
    run.now.min(newest) - keep - keep / 10
}

/// The floor, the start and the candidates, worked out from the links alone.
async fn model(run: &Run, keep: Duration) -> (LogPosition, LogPosition, Vec<LogPosition>) {
    let all = headers(run).await;
    let newest = all.last().unwrap().committed_at;
    let cutoff = cutoff_of(run, keep, newest);
    let l = all
        .iter()
        .rfind(|h| h.committed_at <= cutoff)
        .unwrap()
        .position;
    let floor = all
        .iter()
        .rfind(|h| h.position <= l && h.head == Head::Manifest)
        .unwrap();
    let key = run.timeline.link(floor.position);
    let link = link::decode(&key, &run.backup.get(&key).await.unwrap()).unwrap();
    let Ok(format::Head::Manifest(manifest)) =
        format::decode_head(&floor.key, link.frame.as_deref().unwrap())
    else {
        panic!("a checkpoint is a manifest");
    };
    let start = replay_start(&manifest);
    let candidates = all
        .iter()
        .filter(|h| h.head == Head::Log && h.position < start)
        .map(|h| h.position)
        .collect();
    (floor.position, start, candidates)
}

fn ask<'a>(run: &'a Run, records: &'a Records, keep: Duration, limits: Limits) -> Ask<'a> {
    Ask {
        timeline: &run.timeline,
        shipped: Some(run.newest),
        now: run.now,
        keep,
        backups: records,
        limits,
    }
}

async fn outcome(run: &Run, keep: Duration) -> Outcome {
    let records = Records::default();
    let store = ReadOnly::new(run.backup.clone());
    plan(
        &store,
        &ask(run, &records, keep, Limits::default()),
        &mut Resume::default(),
    )
    .await
    .unwrap()
}

async fn planned(run: &Run, keep: Duration) -> Plan {
    match outcome(run, keep).await {
        Outcome::Plan(plan) => plan,
        Outcome::Stopped(why) => panic!("stopped: {why:?}"),
    }
}

fn positions(plan: &Plan) -> Vec<LogPosition> {
    plan.candidates.iter().map(|c| c.position).collect()
}

const DAY: Duration = Duration::from_secs(24 * 3600);

#[tokio::test]
async fn the_floor_the_start_and_the_candidates_are_what_the_links_say() {
    let run = history(60, 10).await;
    for keep in [HOUR * 3, DAY, HOUR * 40] {
        let (floor, start, candidates) = model(&run, keep).await;
        let plan = planned(&run, keep).await;
        assert_eq!(plan.floor, floor, "{keep:?}");
        assert_eq!(plan.start, start, "{keep:?}");
        assert_eq!(positions(&plan), candidates, "{keep:?}");
        assert!(plan.complete && plan.gap_checked, "{keep:?}");
        assert!(!plan.files_checked);
        assert_eq!(
            plan.bytes,
            plan.candidates.iter().map(|c| c.size).sum::<u64>()
        );
        assert!(!candidates.is_empty(), "{keep:?}: something to find");
    }
}

#[tokio::test]
async fn no_link_old_enough_is_no_floor() {
    let run = history(20, 5).await;
    let nothing = outcome(&run, HOUR * 24 * 30).await;
    assert_eq!(nothing, Outcome::Stopped(Stopped::NothingOldEnough));
}

#[tokio::test]
async fn nothing_shipped_is_nothing_to_plan() {
    let run = history(10, 5).await;
    let records = Records::default();
    let store = ReadOnly::new(run.backup.clone());
    let mut asked = ask(&run, &records, DAY, Limits::default());
    asked.shipped = None;
    let got = plan(&store, &asked, &mut Resume::default()).await.unwrap();
    assert_eq!(got, Outcome::Stopped(Stopped::NothingShipped));
}

/// The checkpoint at `position` made to list no files, which its manifest
/// does name: a history that is not whole, in a link that reads.
async fn unverifiable(run: &Run, position: LogPosition) {
    let key = run.timeline.link(position);
    let mut link = link::decode(&key, &run.backup.get(&key).await.unwrap()).unwrap();
    assert!(!link.header.files.is_empty(), "a checkpoint with files");
    link.header.files.clear();
    run.backup
        .put(
            &key,
            link::encode(&link.header, link.frame.as_deref()).unwrap(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_checkpoint_whose_history_is_not_whole_is_not_the_floor() {
    let run = history(60, 10).await;
    let first = planned(&run, DAY).await;
    unverifiable(&run, first.floor).await;
    let second = planned(&run, DAY).await;
    assert!(second.floor < first.floor, "an older checkpoint");
    let header = header(&run, second.floor.0).await.unwrap();
    assert_eq!(header.head, Head::Manifest);

    // Every checkpoint within reach so: no floor.
    let all = headers(&run).await;
    let reach = all
        .iter()
        .filter(|h| h.head == Head::Manifest && h.position <= second.floor)
        .map(|h| h.position)
        .collect::<Vec<_>>();
    for position in reach {
        unverifiable(&run, position).await;
    }
    let none = outcome(&run, DAY).await;
    assert_eq!(none, Outcome::Stopped(Stopped::NoVerifiedFloor));
}

#[tokio::test]
async fn a_floor_whose_link_is_damaged_stops_the_plan_there() {
    let run = history(60, 10).await;
    let first = planned(&run, DAY).await;
    run.backup
        .put(
            &run.timeline.link(first.floor),
            Bytes::from_static(b"damaged"),
        )
        .await
        .unwrap();
    assert_eq!(
        outcome(&run, DAY).await,
        Outcome::Stopped(Stopped::Unreadable {
            position: Some(first.floor)
        })
    );
}

/// The first candidate of a plan, and the plan.
async fn first_candidate(run: &Run) -> (LogPosition, Plan) {
    let plan = planned(run, DAY).await;
    (plan.candidates[0].position, plan)
}

#[tokio::test]
async fn a_candidate_that_is_not_a_log_stops_the_plan_at_its_position() {
    let run = history(60, 10).await;
    let (p, whole) = first_candidate(&run).await;
    let key = run.timeline.link(p);
    let original = run.backup.get(&key).await.unwrap();
    let stopped = Outcome::Stopped(Stopped::Unreadable { position: Some(p) });

    // Damaged.
    run.backup
        .put(&key, Bytes::from_static(b"damaged"))
        .await
        .unwrap();
    assert_eq!(outcome(&run, DAY).await, stopped, "damaged");

    // A link of another position under its key.
    let other = run.timeline.link(LogPosition(p.0 + 1));
    let next = run.backup.get(&other).await.unwrap();
    run.backup.put(&key, next).await.unwrap();
    assert_eq!(outcome(&run, DAY).await, stopped, "another position");

    // A link of another timeline under its key.
    let mut elsewhere = link::decode(&key, &original).unwrap();
    elsewhere.header.lineage = Lineage(uuid::Uuid::from_u128(77));
    let bytes = link::encode(&elsewhere.header, elsewhere.frame.as_deref()).unwrap();
    run.backup.put(&key, bytes).await.unwrap();
    assert_eq!(outcome(&run, DAY).await, stopped, "another timeline");

    // A log whose frame is a checkpoint's.
    let checkpoint = run.timeline.link(LogPosition(3));
    let manifest = link::decode(&checkpoint, &run.backup.get(&checkpoint).await.unwrap()).unwrap();
    let frame = manifest.frame.clone().unwrap();
    let mut header = link::decode(&key, &original).unwrap().header;
    header.size = frame.len() as u64;
    header.sum = Sum::of(&frame);
    run.backup
        .put(&key, link::encode(&header, Some(&frame)).unwrap())
        .await
        .unwrap();
    assert_eq!(outcome(&run, DAY).await, stopped, "a checkpoint's frame");

    // A key under links/ that no link is put under.
    run.backup.put(&key, original.clone()).await.unwrap();
    let junk = format!("{}links/!junk.link", run.timeline.prefix());
    run.backup
        .put(&junk, Bytes::from_static(b"x"))
        .await
        .unwrap();
    assert_eq!(
        outcome(&run, DAY).await,
        Outcome::Stopped(Stopped::Unreadable { position: None }),
        "a junk key"
    );
    run.backup.delete(&junk).await.unwrap();

    // Missing is the one thing skipped.
    run.backup.delete(&key).await.unwrap();
    let skipped = planned(&run, DAY).await;
    let expected: Vec<_> = positions(&whole).into_iter().filter(|q| *q != p).collect();
    assert_eq!(positions(&skipped), expected);
}

#[tokio::test]
async fn a_time_that_went_back_stops_the_plan() {
    let run = history(60, 10).await;
    let (p, _) = first_candidate(&run).await;
    let key = run.timeline.link(p);
    let mut link = link::decode(&key, &run.backup.get(&key).await.unwrap()).unwrap();
    link.header.committed_at = run.now;
    run.backup
        .put(
            &key,
            link::encode(&link.header, link.frame.as_deref()).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        outcome(&run, DAY).await,
        Outcome::Stopped(Stopped::TimeWentBack { position: p })
    );
}

#[tokio::test]
async fn a_budget_stops_a_plan_and_the_next_goes_on_from_it() {
    let run = history(60, 10).await;
    let whole = planned(&run, DAY).await;
    let watch = Watch::over(run.backup.clone(), true);
    let store = ReadOnly::new(watch.clone());
    let records = Records::default();
    let limits = Limits {
        requests: 30,
        ..Limits::default()
    };
    let mut resume = Resume::default();
    let mut rounds = 0;
    let last = loop {
        rounds += 1;
        assert!(rounds < 60, "it does not get on");
        let got = plan(&store, &ask(&run, &records, DAY, limits), &mut resume)
            .await
            .unwrap();
        let Outcome::Plan(got) = got else {
            panic!("{got:?}")
        };
        if got.complete {
            break got;
        }
        assert!(got.candidates.len() < whole.candidates.len());
    };
    assert!(rounds > 1, "the first plan was cut short");
    assert_eq!(positions(&last), positions(&whole));
    assert_eq!(last.bytes, whole.bytes);

    // A checkpoint below the floor is read once, however many plans.
    let all = headers(&run).await;
    let below: Vec<_> = all
        .iter()
        .filter(|h| h.head == Head::Manifest && h.position < whole.floor)
        // The lowest link is read by every plan for its time.
        .filter(|h| h.position > all[0].position)
        .collect();
    assert!(!below.is_empty());
    for checkpoint in below {
        let key = run.timeline.link(checkpoint.position);
        assert!(watch.got(&key) <= 1, "{key} read {}", watch.got(&key));
    }
}

#[tokio::test]
async fn a_floor_that_starts_lower_than_an_earlier_plan_did_is_stopped() {
    let run = history(60, 10).await;
    let records = Records::default();
    let store = ReadOnly::new(run.backup.clone());
    let mut resume = Resume::default();
    let kept = |keep| ask(&run, &records, keep, Limits::default());
    // First keeping little, then more: the start moves down.
    let first = plan(&store, &kept(HOUR * 3), &mut resume).await.unwrap();
    assert!(matches!(first, Outcome::Plan(_)), "{first:?}");
    let again = plan(&store, &kept(HOUR * 40), &mut resume).await.unwrap();
    assert_eq!(again, Outcome::Stopped(Stopped::LogKeptRaised));
    // Said once: the next plan begins again, and is not held there.
    let next = plan(&store, &kept(HOUR * 40), &mut resume).await.unwrap();
    assert!(matches!(next, Outcome::Plan(_)), "{next:?}");
    // Keeping less goes on.
    let mut resume = Resume::default();
    plan(&store, &kept(HOUR * 40), &mut resume).await.unwrap();
    let less = plan(&store, &kept(HOUR * 3), &mut resume).await.unwrap();
    assert!(matches!(less, Outcome::Plan(_)), "{less:?}");
}

/// Guards the comparison in `plan()` that stops with `LogKeptRaised`: the
/// start now found is held against the start an earlier plan found, and not
/// the floor against it.
///
/// `a_floor_that_starts_lower_than_an_earlier_plan_did_is_stopped` cannot
/// show that. The writer's histories here are serial writes and flushes, so
/// every checkpoint replays nothing, and its start is its own position: floor
/// and start are the same number, and comparing either gives the same answer.
/// They differ for a checkpoint that replays logs from below itself, which
/// production can make (a flush that races commits takes the logs written
/// since its snapshot) and no history built here does. So this one is made by
/// hand: after a first plan, the floor's own manifest and link are rewritten
/// to replay the three logs just before it. The floor is the same
/// checkpoint, and the start it gives is three lower than the first plan's.
/// Compared as floors, the second plan sees nothing moved and goes on to list
/// links below a start that is lower than the one it was told; compared as
/// starts, it stops.
///
/// The crafted checkpoint passes every check `plan()` makes before the
/// comparison (it is the checkpoint the first plan took, with the same link
/// key, header and time; its replay is three real logs, named by their keys,
/// directly before it, so `down` and `restorable` accept it), so what is
/// asserted is the stop itself and not an earlier one.
#[tokio::test]
async fn a_floor_that_replays_from_below_the_start_an_earlier_plan_found_is_stopped() {
    let run = history(60, 10).await;
    let records = Records::default();
    let store = ReadOnly::new(run.backup.clone());
    let keep = HOUR * 20;
    let (floor, start, _) = model(&run, keep).await;
    assert_eq!(start, floor, "a writer's checkpoint replays nothing");
    // Three logs lie just before it, so there is something to replay.
    const BELOW: u64 = 3;
    assert!(floor.0 > BELOW + 1, "the floor is {floor:?}");
    for position in floor.0 - BELOW..floor.0 {
        let found = header(&run, position).await.expect("a link");
        assert_eq!(found.head, Head::Log, "position {position}");
    }

    let mut resume = Resume::default();
    let asked = ask(&run, &records, keep, Limits::default());
    match plan(&store, &asked, &mut resume).await.unwrap() {
        Outcome::Plan(found) => {
            assert_eq!(found.floor, floor, "{found:?}");
            assert_eq!(found.start, floor, "{found:?}");
        }
        other => panic!("the first plan is not stopped: {other:?}"),
    }

    // The floor's manifest, made to replay the three logs before it, and its
    // link made to sum that frame.
    let key = run.timeline.link(floor);
    let mut link = link::decode(&key, &run.backup.get(&key).await.unwrap()).unwrap();
    let frame = link.frame.clone().expect("a checkpoint's frame is inline");
    let format::Head::Manifest(mut manifest) =
        format::decode_head(&link.header.key, &frame).unwrap()
    else {
        panic!("a checkpoint is a manifest");
    };
    let mut replay = Vec::new();
    for position in floor.0 - BELOW..floor.0 {
        replay.push(header(&run, position).await.unwrap().key);
    }
    manifest.replay = replay;
    manifest.replay_after = LogPosition(floor.0 - BELOW - 1);
    let crafted = format::encode(Kind::Manifest, &manifest).unwrap();
    link.header.sum = Sum::of(&crafted);
    link.header.size = crafted.len() as u64;
    run.backup
        .put(&key, link::encode(&link.header, Some(&crafted)).unwrap())
        .await
        .unwrap();
    assert_eq!(
        replay_start(&manifest),
        LogPosition(floor.0 - BELOW),
        "the crafted checkpoint starts below itself"
    );

    // The same floor, now starting lower than the first plan did.
    let asked = ask(&run, &records, keep, Limits::default());
    assert_eq!(
        plan(&store, &asked, &mut resume).await.unwrap(),
        Outcome::Stopped(Stopped::LogKeptRaised)
    );
}

#[tokio::test]
async fn candidates_are_counted_and_not_reads() {
    // A checkpoint every second commit: most links are checkpoints.
    let run = history(40, 2).await;
    let whole = planned(&run, DAY).await;
    let n = whole.candidates.len();
    assert!(n > 2);
    let records = Records::default();
    let store = ReadOnly::new(run.backup.clone());
    for (cap, complete) in [(n, true), (n - 1, false)] {
        let limits = Limits {
            candidates: cap,
            ..Limits::default()
        };
        let got = plan(
            &store,
            &ask(&run, &records, DAY, limits),
            &mut Resume::default(),
        )
        .await
        .unwrap();
        let Outcome::Plan(got) = got else {
            panic!("{got:?}")
        };
        assert_eq!(got.complete, complete, "cap {cap}");
        assert_eq!(got.candidates.len(), cap);
        assert_eq!(got.capped, !complete, "cap {cap}");
    }
}

fn kept(files: Vec<String>) -> Kept {
    Kept {
        id: uuid::Uuid::from_u128(5),
        position: LogPosition(3),
        files,
    }
}

#[tokio::test]
async fn a_kept_backup_is_reported_and_none_of_what_it_holds_is_a_candidate() {
    let run = history(60, 10).await;
    let without = planned(&run, DAY).await;
    let files: Vec<String> = (0..4)
        .map(|n| format!("tenant-a/0/segment/{n:020}.segment"))
        .collect();
    let records = Records {
        usable: vec![kept(files.clone())],
        unusable: vec![],
        reads: 0,
        incomplete: false,
    };
    let store = ReadOnly::new(run.backup.clone());
    let got = plan(
        &store,
        &ask(&run, &records, DAY, Limits::default()),
        &mut Resume::default(),
    )
    .await
    .unwrap();
    let Outcome::Plan(got) = got else {
        panic!("{got:?}")
    };
    assert_eq!(positions(&got), positions(&without));
    assert_eq!(got.kept.len(), 1);
    assert_eq!(got.kept[0].files, 4);
    assert_eq!(got.kept[0].shipped_keys, 0);
}

#[tokio::test]
async fn a_backup_that_lists_what_a_candidate_is_stops_the_plan_listing_nothing() {
    let run = history(60, 10).await;
    let (p, whole) = first_candidate(&run).await;
    let candidate: &Candidate = &whole.candidates[0];
    let tenant = &run.timeline.tenant;
    // What a clean-up would delete, which is in the backup store.
    let named = [
        run.timeline.link(p),
        run.timeline.frame(&candidate.key),
        format!("_backups/{tenant}/ship/anything"),
    ];
    for key in named {
        let records = Records {
            usable: vec![kept(vec![key.clone()])],
            unusable: vec![],
            reads: 0,
            incomplete: false,
        };
        let store = ReadOnly::new(run.backup.clone());
        let got = plan(
            &store,
            &ask(&run, &records, DAY, Limits::default()),
            &mut Resume::default(),
        )
        .await
        .unwrap();
        assert!(
            matches!(&got, Outcome::Stopped(Stopped::BackupNeeds { key: k, .. }) if *k == key),
            "{key}: {got:?}"
        );
    }
}

/// A real backup lists the logs after its checkpoint, and those the
/// checkpoint replays, by the keys they have in the tenant's store, and keeps
/// its own copy of them: they are the keys of the candidates' heads, and
/// listing them is no reason to keep a link in the shipped timeline.
#[tokio::test]
async fn a_backup_listing_the_logs_by_their_keys_in_the_tenants_store_does_not_stop_the_plan() {
    let run = history(60, 10).await;
    let without = planned(&run, DAY).await;
    let tenant = run.timeline.tenant.clone();
    let mut files = Vec::new();
    for candidate in &without.candidates {
        files.push(candidate.key.clone());
        files.push(format!("_backups/{tenant}/files/{}", candidate.key));
    }
    assert!(!files.is_empty());
    let records = Records {
        usable: vec![kept(files)],
        unusable: vec![],
        reads: 0,
        incomplete: false,
    };
    let store = ReadOnly::new(run.backup.clone());
    let got = plan(
        &store,
        &ask(&run, &records, DAY, Limits::default()),
        &mut Resume::default(),
    )
    .await
    .unwrap();
    let Outcome::Plan(got) = got else {
        panic!("{got:?}")
    };
    assert_eq!(positions(&got), positions(&without));
}

#[tokio::test]
async fn a_backup_record_that_cannot_be_read_stops_the_plan() {
    let run = history(20, 5).await;
    let records = Records {
        usable: vec![],
        unusable: vec!["_backups/tenant-a/records/x.backup.json".into()],
        reads: 0,
        incomplete: false,
    };
    let store = ReadOnly::new(run.backup.clone());
    let got = plan(
        &store,
        &ask(&run, &records, DAY, Limits::default()),
        &mut Resume::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        got,
        Outcome::Stopped(Stopped::BackupUnreadable { .. })
    ));
}

/// Candidates of generated positions, and backups that list names drawn from
/// the candidates' keys in every form, and from others.
#[test]
fn what_a_backup_lists_is_never_among_the_candidates_returned() {
    let timeline = Timeline {
        tenant: TenantId::new("tenant-a").unwrap(),
        lineage: lineage(),
        cluster: cluster_id(),
        incarnation: Incarnation(1),
        partition: PartitionNumber::DEFAULT,
    };
    let candidates: Vec<Candidate> = (1..=12)
        .map(|n| Candidate {
            position: LogPosition(n),
            key: format!("tenant-a/0/log/{n:020}.log"),
            spilled: n % 3 == 0,
            size: n,
        })
        .collect();
    let universe: Vec<String> = candidates
        .iter()
        .flat_map(|c| {
            [
                timeline.link(c.position),
                c.key.clone(),
                timeline.frame(&c.key),
            ]
        })
        .chain((0..8).map(|n| format!("tenant-a/0/segment/{n}.segment")))
        .collect();
    let (mut with_hit, mut without_hit) = (0, 0);
    for case in 0..400u64 {
        let files: Vec<String> = universe
            .iter()
            .enumerate()
            .filter(|(at, _)| {
                let mixed = case
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add((*at as u64 + 1).wrapping_mul(1442695040888963407));
                (mixed >> 33) % 40 == 0
            })
            .map(|(_, key)| key.clone())
            .collect();
        let backups = [kept(files.clone())];
        let (left, hit) = without_needed(&timeline, candidates.clone(), &backups);
        for c in &left {
            assert!(!files.contains(&timeline.link(c.position)), "{c:?}");
            assert!(
                !c.spilled || !files.contains(&timeline.frame(&c.key)),
                "{c:?}"
            );
        }
        match hit {
            Some(_) => with_hit += 1,
            None => without_hit += 1,
        }
        assert!(left.len() <= candidates.len());
    }
    assert!(
        with_hit > 20 && without_hit > 20,
        "{with_hit} {without_hit}"
    );
}

async fn everything(store: &Arc<dyn Blobs>) -> Vec<(String, Bytes)> {
    let mut all = Vec::new();
    for listed in store.list("").await.unwrap() {
        let bytes = store.get(&listed.key).await.unwrap();
        all.push((listed.key, bytes));
    }
    all.sort();
    all
}

#[tokio::test]
async fn a_plan_writes_and_deletes_nothing_and_cannot() {
    let run = history(60, 10).await;
    let before = everything(&run.backup).await;
    let watch = Watch::over(run.backup.clone(), true);
    let store = ReadOnly::new(watch.clone());
    let records = Records::default();
    let got = plan(
        &store,
        &ask(&run, &records, DAY, Limits::default()),
        &mut Resume::default(),
    )
    .await
    .unwrap();
    assert!(matches!(got, Outcome::Plan(_)), "{got:?}");
    assert_eq!(watch.written(), Vec::<String>::new());
    assert_eq!(everything(&run.backup).await, before);

    // Every way the view is asked to write or delete is refused, or
    // nothing, and none reaches the store.
    let view = store.blobs();
    let key = "_backups/tenant-a/ship/x";
    assert!(view.put(key, Bytes::from_static(b"x")).await.is_err());
    assert!(view.put_new(key, Bytes::from_static(b"x")).await.is_err());
    assert!(view.delete(&before[0].0).await.is_err());
    let none = futures::stream::once(async { Ok(Bytes::from_static(b"x")) });
    assert!(view.put_parts(key, Box::pin(none)).await.is_err());
    let _ = view.fetch_local(key).await;
    let _ = view.forget_local("_backups/").await;
    view.forget_damaged(key).await;
    assert_eq!(watch.written(), Vec::<String>::new(), "nothing got through");
    assert_eq!(everything(&run.backup).await, before);
}

#[tokio::test]
async fn a_store_that_does_not_list_in_key_order_is_not_planned() {
    let run = history(20, 5).await;
    let unordered = Watch::over(run.backup.clone(), false);
    let store = ReadOnly::new(unordered);
    let records = Records::default();
    let got = plan(
        &store,
        &ask(&run, &records, DAY, Limits::default()),
        &mut Resume::default(),
    )
    .await
    .unwrap();
    assert_eq!(got, Outcome::Stopped(Stopped::Unsupported));
}

#[test]
fn the_module_has_no_call_that_writes_or_deletes() {
    let source = include_str!("../src/retention.rs");
    for call in [
        ".delete(",
        ".put(",
        ".put_new(",
        ".put_parts(",
        ".create(",
        ".rename(",
    ] {
        assert!(!source.contains(call), "retention.rs calls {call}");
    }
}

/// Where the notes of a partition restored from `assembled` stand.
async fn restored_notes(
    assembled: &vellev_storage::restore_shipped::Assembled,
) -> Vec<Option<i64>> {
    let lost = Cluster {
        blobs: a_backup(),
        ..Cluster::new().await
    };
    let writer = lost.writer().await;
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = writer
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    ready.commit().await.unwrap();
    let committed = lost.committed().await;
    let follower = Follower::open(lost.key.clone(), lost.blobs.clone(), &committed)
        .await
        .unwrap();
    let objects: Vec<u8> = (1..=70).collect();
    follower.partition().read(|state| {
        objects
            .iter()
            .map(|object| n_of(state, "notes", *object))
            .collect()
    })
}

/// The test deletes what the plan lists, on a copy, and every point at or
/// above the floor restores as it did.
#[tokio::test]
async fn every_point_at_or_above_the_floor_restores_as_before_the_candidates_go() {
    let run = history(60, 10).await;
    let plan = planned(&run, DAY).await;
    let copy = a_backup();
    for (key, bytes) in everything(&run.backup).await {
        copy.put(&key, bytes).await.unwrap();
    }
    for c in &plan.candidates {
        copy.delete(&run.timeline.link(c.position)).await.unwrap();
        if c.spilled {
            copy.delete(&run.timeline.frame(&c.key)).await.unwrap();
        }
    }
    assert!(!plan.candidates.is_empty());
    let mut checked = 0;
    for position in plan.floor.0..=run.newest.0 {
        let point = At::Position(LogPosition(position));
        let (Ok(whole), Ok(left)) = (
            assemble(&run.backup, &run.timeline, point).await,
            assemble(&copy, &run.timeline, point).await,
        ) else {
            panic!("position {position} no longer restores");
        };
        assert_eq!(left.position, whole.position);
        assert_eq!(left.committed_at, whole.committed_at);
        assert_eq!(left.checkpoint, whole.checkpoint);
        if position % 7 == 0 || position == plan.floor.0 || position == run.newest.0 {
            assert_eq!(
                restored_notes(&left).await,
                restored_notes(&whole).await,
                "{position}"
            );
            checked += 1;
        }
    }
    assert!(checked > 3);
}

/// How many logs lie between the checkpoint at 3 and the gap: a walk long
/// enough that many request budgets cut it in different places.
///
/// Tied to this number: the objects 200, 201 and 250 must not be among the
/// loop's (so GAP_LOGS stays under about 190, and under 253 for the `u8`), and
/// the links 20, 28 and 32 that the floor search reads by halving 3..37, which
/// `links_listed_and_gone_are_held_to_the_budget` keeps readable, are to be
/// found again if it changes.
const GAP_LOGS: u64 = 30;

/// The one gap a restore leaves: after the last shipped log, at `last`, two
/// positions were committed and lost, and the restore's checkpoint, the
/// run's next link, says so. The link at `last`, which it says was the last
/// shipped before it, is not a candidate. Returns the run, the restore's
/// checkpoint and `last`.
async fn gap_run() -> (Run, LogPosition, LogPosition) {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    writer.flush().await.unwrap();
    for object in 3..=(2 + GAP_LOGS as u8) {
        cluster.clock.advance(Duration::from_secs(10));
        writer
            .commit(vec![upsert("notes", object, i64::from(object))])
            .await
            .unwrap();
    }
    let backup = a_backup();
    let now = cluster.committed().await.incarnation;
    let c = &cluster.coordinator;
    let rows = c
        .commits_after(&cluster.key, now, LogPosition(0), 1_000)
        .await
        .unwrap();
    let row = rows
        .into_iter()
        .rfind(|row| row.head.0.contains("/manifest/"))
        .unwrap();
    c.hold_for_shipping(&cluster.key, now, row.position)
        .await
        .unwrap();
    let base = ShipBase {
        position: row.position,
        checkpoint: row.head.clone(),
        checkpoint_at: row.position,
    };
    c.record_base(&cluster.key, now, &base).await.unwrap();
    let shipper = Shipper::new(
        cluster.blobs.clone(),
        backup.clone(),
        cluster.coordinator.clone(),
        cluster.key.clone(),
        lineage(),
        cluster_id(),
    );
    shipper.ship_batch(now, 100).await.unwrap();
    let timeline = shipper.timeline(now);
    // Two commits never shipped, and the store is lost.
    writer.commit(vec![upsert("notes", 200, 6)]).await.unwrap();
    writer.commit(vec![upsert("notes", 201, 7)]).await.unwrap();
    let lost = Cluster {
        key: cluster.key.clone(),
        blobs: a_backup(),
        clock: cluster.clock.clone(),
        coordinator: cluster.coordinator.clone(),
    };
    let (lease, at) = lost.lease().await;
    let reopened = Writer::open_lost(lost.blobs.clone(), lost.coordinator.clone(), lease, &at)
        .await
        .unwrap();
    let assembled = assemble(&backup, &timeline, At::Latest).await.unwrap();
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: assembled.position,
        from_at: assembled.committed_at,
    };
    let ready = reopened
        .restore_from(
            assembled.source.clone(),
            Some(&assembled.head),
            restore,
            None,
            &Always,
        )
        .await
        .unwrap();
    let restored = ready.commit().await.unwrap();
    let shipper = Shipper::new(
        lost.blobs.clone(),
        backup.clone(),
        lost.coordinator.clone(),
        lost.key.clone(),
        lineage(),
        cluster_id(),
    );
    assert!(matches!(
        shipper.rebase(now, restored).await.unwrap(),
        Begin::Based(_)
    ));
    cluster.clock.advance(HOUR);
    reopened
        .commit(vec![upsert("notes", 250, 8)])
        .await
        .unwrap();
    shipper.ship_batch(now, 100).await.unwrap();

    let newest = lost.committed().await.log_position;
    let run = Run {
        backup,
        timeline,
        newest,
        now: cluster.clock.now() + chrono::Duration::hours(1),
    };
    // The run's last link is a log of its own, written an hour after the
    // restore's checkpoint: a commit that changed nothing would leave the
    // checkpoint the newest and the cutoff in the middle of the logs.
    assert_eq!(run.newest.0, restored.0 + 1, "the last commit is a log");
    (run, restored, LogPosition(3 + GAP_LOGS))
}

#[tokio::test]
async fn the_link_a_gap_is_declared_after_is_not_a_candidate() {
    let (run, restored, last) = gap_run().await;
    let got = planned(&run, Duration::from_secs(60)).await;
    assert_eq!(got.floor, restored);
    assert_eq!(got.start, restored);
    // The logs from 4 to `last` are below it; `last` is where the gap says it
    // was declared after, and is kept.
    let logs: Vec<LogPosition> = (4..last.0).map(LogPosition).collect();
    assert_eq!(positions(&got), logs);
    assert!(got.complete && got.gap_checked);

    // A gap that says another position was the last shipped before it than
    // the links bear out: the plan stops, as a restore would fail there.
    let key = run.timeline.link(restored);
    let mut link = link::decode(&key, &run.backup.get(&key).await.unwrap()).unwrap();
    link.header.gap = Some(link::Gap {
        after: LogPosition(last.0 - 1),
    });
    run.backup
        .put(
            &key,
            link::encode(&link.header, link.frame.as_deref()).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        outcome(&run, Duration::from_secs(60)).await,
        Outcome::Stopped(Stopped::GapBroken)
    );
}

/// The plan holds the gap of the link at its start to the newest link listed
/// below it, wherever its walk is cut and taken up again: a cut in the middle
/// of the links below must not leave it with an older one, which would call a
/// sound gap broken (or, as it holds the other way, a broken one sound).
#[tokio::test]
async fn the_newest_link_below_the_start_is_found_however_the_walk_is_cut() {
    let (run, restored, last) = gap_run().await;
    let records = Records::default();
    let store = ReadOnly::new(run.backup.clone());
    let mut got_through = 0;
    for requests in 6..60 {
        let limits = Limits {
            requests,
            ..Limits::default()
        };
        let mut resume = Resume::default();
        let mut cut = false;
        for _ in 0..40 {
            let asked = ask(&run, &records, Duration::from_secs(60), limits);
            match plan(&store, &asked, &mut resume).await.unwrap() {
                Outcome::Plan(found) if found.complete => {
                    assert_eq!(found.start, restored, "{requests}");
                    assert_eq!(
                        positions(&found),
                        (4..last.0).map(LogPosition).collect::<Vec<_>>()
                    );
                    assert!(found.gap_checked, "{requests}");
                    got_through += usize::from(cut);
                    break;
                }
                Outcome::Plan(_) => cut = true,
                // Out of budget before a floor: nothing was claimed.
                Outcome::Stopped(Stopped::Budget) => break,
                other => panic!("{requests}: {other:?}"),
            }
        }
    }
    assert!(
        got_through > 10,
        "walks cut and taken up again: {got_through}"
    );
}

/// What a gap declares is held to the link just below the start, whichever
/// that is: a gap after any other position than the newest listed is broken.
#[tokio::test]
async fn a_gap_after_any_other_position_than_the_newest_below_is_broken() {
    let (run, restored, last) = gap_run().await;
    // Not `last + 2`, the position before the checkpoint: that is a gap over
    // no position, which is not a link.
    for after in [1, 2, 3, 4, last.0 - 1, last.0 + 1] {
        let key = run.timeline.link(restored);
        let mut link = link::decode(&key, &run.backup.get(&key).await.unwrap()).unwrap();
        link.header.gap = Some(link::Gap {
            after: LogPosition(after),
        });
        run.backup
            .put(
                &key,
                link::encode(&link.header, link.frame.as_deref()).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            outcome(&run, Duration::from_secs(60)).await,
            Outcome::Stopped(Stopped::GapBroken),
            "after {after}"
        );
    }
}

/// A link that is listed and gone when read, the newest below the start, is
/// not a position the gap may be held to: the plan is not complete, however
/// its walk is cut and taken up again.
#[tokio::test]
async fn a_link_that_vanishes_below_the_start_keeps_the_plan_from_claiming_the_gap() {
    let (run, restored, _) = gap_run().await;
    let records = Records::default();
    let watch = Watch::over(run.backup.clone(), true);
    // The first link read below the start: a walk cut after it, at any of the
    // links that follow, leaves the flag to a later plan, which does not see
    // the link that vanished.
    *watch.vanish.lock().unwrap() = vec![run.timeline.link(LogPosition(4))];
    let store = ReadOnly::new(watch);
    let mut cut_and_taken_up = 0;
    // Every budget in reach, so that one of them cuts the walk just after the
    // link that vanishes, whatever the floor search costs.
    for requests in (6..=60).chain([2_000]) {
        let limits = Limits {
            requests,
            ..Limits::default()
        };
        let mut resume = Resume::default();
        let mut looked_at = BTreeSet::new();
        for _ in 0..40 {
            let asked = ask(&run, &records, Duration::from_secs(60), limits);
            match plan(&store, &asked, &mut resume).await.unwrap() {
                Outcome::Plan(found) => {
                    assert!(
                        !found.complete && !found.gap_checked,
                        "{requests}: {found:?}"
                    );
                    assert_eq!(found.start, restored);
                    looked_at.insert(found.links_below_start);
                }
                Outcome::Stopped(Stopped::Budget) => break,
                other => panic!("{requests}: {other:?}"),
            }
        }
        // More than one count of links looked at: the walk was cut, and taken
        // up again by a plan that did not see the link that vanished.
        cut_and_taken_up += usize::from(looked_at.len() > 1);
    }
    assert!(cut_and_taken_up > 10, "{cut_and_taken_up}");
}

/// A long run of links listed and gone when read is held to the budget like
/// any other read: a request that finds nothing is still a request.
#[tokio::test]
async fn links_listed_and_gone_are_held_to_the_budget() {
    let (run, _, last) = gap_run().await;
    let records = Records::default();
    let watch = Watch::over(run.backup.clone(), true);
    // All the candidates but the three the search for the floor reads by
    // halving (20, 28 and 32): a link gone there stops the plan unreadable.
    let gone: Vec<String> = (4..last.0)
        .filter(|position| ![20, 28, 32].contains(position))
        .map(|position| run.timeline.link(LogPosition(position)))
        .collect();
    *watch.vanish.lock().unwrap() = gone;
    let store = ReadOnly::new(watch);
    // Room for the floor search and a few reads, far short of the run.
    for requests in 20..=30 {
        let limits = Limits {
            requests,
            ..Limits::default()
        };
        let mut resume = Resume::default();
        let asked = ask(&run, &records, Duration::from_secs(60), limits);
        match plan(&store, &asked, &mut resume).await.unwrap() {
            Outcome::Plan(found) => {
                assert!(
                    !found.complete && !found.gap_checked,
                    "{requests}: {found:?}"
                );
                // The one listing is not checked against the budget.
                assert!(found.reads <= requests + 1, "{requests}: {found:?}");
                // And it went on to the budget: links gone were not free.
                assert!(found.reads >= requests, "{requests}: {found:?}");
            }
            Outcome::Stopped(Stopped::Budget) => {}
            other => panic!("{requests}: {other:?}"),
        }
    }
    // Without the budget the same run reads every one of them.
    let asked = ask(&run, &records, Duration::from_secs(60), Limits::default());
    match plan(&store, &asked, &mut Resume::default()).await.unwrap() {
        Outcome::Plan(found) => assert!(found.reads > 31, "{found:?}"),
        other => panic!("{other:?}"),
    }
}

/// A plan that stopped on a broken gap leaves its resume where it was: the
/// next plan finds the start at once and must still hold the gap to the
/// newest link below it, which only the resume remembers.
#[tokio::test]
async fn a_second_plan_on_the_same_resume_still_holds_the_gap() {
    let (run, restored, last) = gap_run().await;
    let records = Records::default();
    let store = ReadOnly::new(run.backup.clone());
    let mut sound = Resume::default();
    for round in 0..3 {
        let asked = ask(&run, &records, Duration::from_secs(60), Limits::default());
        match plan(&store, &asked, &mut sound).await.unwrap() {
            Outcome::Plan(found) => assert!(found.complete && found.gap_checked, "{round}"),
            other => panic!("{round}: {other:?}"),
        }
    }
    let key = run.timeline.link(restored);
    let mut link = link::decode(&key, &run.backup.get(&key).await.unwrap()).unwrap();
    link.header.gap = Some(link::Gap {
        after: LogPosition(last.0 - 1),
    });
    run.backup
        .put(
            &key,
            link::encode(&link.header, link.frame.as_deref()).unwrap(),
        )
        .await
        .unwrap();
    let mut broken = Resume::default();
    for round in 0..3 {
        let asked = ask(&run, &records, Duration::from_secs(60), Limits::default());
        assert_eq!(
            plan(&store, &asked, &mut broken).await.unwrap(),
            Outcome::Stopped(Stopped::GapBroken),
            "round {round}"
        );
    }
}

/// The link at `position` of the gap run, its header changed by `change`.
async fn rewrite(run: &Run, position: u64, change: impl FnOnce(&mut link::Header)) {
    let key = run.timeline.link(LogPosition(position));
    let mut link = link::decode(&key, &run.backup.get(&key).await.unwrap()).unwrap();
    change(&mut link.header);
    run.backup
        .put(
            &key,
            link::encode(&link.header, link.frame.as_deref()).unwrap(),
        )
        .await
        .unwrap();
}

/// Every link below the start is held to the cutoff and to the floor's time,
/// not the logs only: a clock that stepped back across a restore leaves a
/// checkpoint or the link a gap is declared after newer than what is kept.
#[tokio::test]
async fn the_time_of_a_checkpoint_or_the_gap_guard_below_the_start_is_held_to_the_cutoff() {
    let (run, restored, last) = gap_run().await;
    let floor_at = header(&run, restored.0).await.unwrap().committed_at;
    let later = floor_at + chrono::Duration::seconds(1);
    // Untouched, the plan goes through.
    assert!(matches!(
        outcome(&run, Duration::from_secs(60)).await,
        Outcome::Plan(_)
    ));
    // The link the gap is declared after, a log, is newer than the floor.
    rewrite(&run, last.0, |header| header.committed_at = later).await;
    assert_eq!(
        outcome(&run, Duration::from_secs(60)).await,
        Outcome::Stopped(Stopped::TimeWentBack { position: last })
    );
    rewrite(&run, last.0, |header| header.committed_at = floor_at).await;
    // The checkpoint at 3 is.
    rewrite(&run, 3, |header| header.committed_at = later).await;
    assert_eq!(
        outcome(&run, Duration::from_secs(60)).await,
        Outcome::Stopped(Stopped::TimeWentBack {
            position: LogPosition(3)
        })
    );
}

/// A checkpoint a plan has read is held to the time again by the plans that
/// follow, from what the resume remembers of it, as the floor's moves.
#[tokio::test]
async fn a_checkpoint_known_from_an_earlier_plan_is_held_to_the_time_again() {
    let (run, restored, _) = gap_run().await;
    let records = Records::default();
    let store = ReadOnly::new(run.backup.clone());
    let mut resume = Resume::default();
    let asked = ask(&run, &records, Duration::from_secs(60), Limits::default());
    match plan(&store, &asked, &mut resume).await.unwrap() {
        Outcome::Plan(found) => assert!(found.complete, "{found:?}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(resume.known_checkpoints(), 1);
    // The floor's link is now older than the checkpoint below it. The logs
    // after the checkpoint at 3 are newer than it too, but the checkpoint is
    // the first link met, and the one the resume remembers.
    let checkpoint_at = header(&run, 3).await.unwrap().committed_at;
    rewrite(&run, restored.0, |header| {
        header.committed_at = checkpoint_at - chrono::Duration::seconds(1)
    })
    .await;
    assert_eq!(
        plan(&store, &asked, &mut resume).await.unwrap(),
        Outcome::Stopped(Stopped::TimeWentBack {
            position: LogPosition(3)
        })
    );
}

/// What an earlier plan read is read again once its walk has come to the
/// end: a link gone since makes the next plan stop, and not say complete.
#[tokio::test]
async fn a_plan_after_a_finished_one_on_the_same_resume_reads_the_links_again() {
    let (run, _, last) = gap_run().await;
    let records = Records::default();
    let store = ReadOnly::new(run.backup.clone());
    let mut resume = Resume::default();
    let asked = ask(&run, &records, Duration::from_secs(60), Limits::default());
    match plan(&store, &asked, &mut resume).await.unwrap() {
        Outcome::Plan(found) => assert!(found.complete && found.gap_checked, "{found:?}"),
        other => panic!("{other:?}"),
    }
    // The link the gap is declared after is removed behind its back.
    run.backup.delete(&run.timeline.link(last)).await.unwrap();
    assert_eq!(
        plan(&store, &asked, &mut resume).await.unwrap(),
        Outcome::Stopped(Stopped::GapBroken)
    );
}

/// A link gone while the floor is searched for stops the plan there.
#[tokio::test]
async fn a_link_that_vanishes_while_the_floor_is_searched_for_stops_the_plan_there() {
    let (run, _, _) = gap_run().await;
    let records = Records::default();
    let watch = Watch::over(run.backup.clone(), true);
    // Read by the halving between the lowest link and the newest: 20, then 28.
    *watch.vanish.lock().unwrap() = vec![run.timeline.link(LogPosition(28))];
    let store = ReadOnly::new(watch);
    let asked = ask(&run, &records, Duration::from_secs(60), Limits::default());
    assert_eq!(
        plan(&store, &asked, &mut Resume::default()).await.unwrap(),
        Outcome::Stopped(Stopped::Unreadable {
            position: Some(LogPosition(28))
        })
    );
}

/// What it took to read the backup records is not spent from the plan's
/// budget: they have their own.
#[tokio::test]
async fn the_requests_that_read_the_backup_records_are_not_part_of_the_plans() {
    let run = history(20, 5).await;
    let store = ReadOnly::new(run.backup.clone());
    let reads = |records: Records| {
        let (store, run) = (&store, &run);
        async move {
            match plan(
                store,
                &ask(run, &records, HOUR * 2, Limits::default()),
                &mut Resume::default(),
            )
            .await
            .unwrap()
            {
                Outcome::Plan(found) => found.reads,
                other => panic!("{other:?}"),
            }
        }
    };
    let none = reads(Records::default()).await;
    let some = reads(Records {
        reads: 7,
        ..Records::default()
    })
    .await;
    // They have a budget of their own (`Limits::records`).
    assert_eq!(some, none);
}

// ---- The backup records: their own budget, and kept between plans ----

fn the_tenant() -> TenantId {
    TenantId::new("tenant-a").unwrap()
}

fn owner() -> Owner {
    Owner {
        tenant: the_tenant(),
        lineage: lineage(),
        cluster: cluster_id(),
    }
}

/// The backup number `n`, as a record: taken `n` minutes after the history
/// began, listing `files`.
fn backup_of(n: u64, files: Vec<String>) -> Backup {
    Backup {
        version: vellev_storage::backups::RECORD_VERSION,
        id: uuid::Uuid::from_u128(1_000 + n as u128),
        tenant: the_tenant(),
        lineage: lineage(),
        cluster: cluster_id(),
        taken_at: "2026-10-05T09:00:00Z".parse::<DateTime<Utc>>().unwrap()
            + chrono::Duration::minutes(n as i64),
        partitions: vec![Taken {
            partition: PartitionNumber::DEFAULT,
            incarnation: Incarnation(1),
            position: LogPosition(n),
            head: None,
            files,
            left_out: vec![],
        }],
        left_out: vec![],
        partial: false,
        keys: vec![],
        restore_window: None,
    }
}

fn record_key(backup: &Backup) -> String {
    format!(
        "_backups/tenant-a/records/{}/{}/{:020}-{}.backup.json",
        lineage(),
        cluster_id(),
        backup.taken_at.timestamp_millis(),
        backup.id.simple()
    )
}

async fn put_backup(store: &Arc<dyn Blobs>, n: u64, files: Vec<String>) -> String {
    let backup = backup_of(n, files);
    let key = record_key(&backup);
    store
        .put(&key, Bytes::from(serde_json::to_vec(&backup).unwrap()))
        .await
        .unwrap();
    key
}

async fn put_backups(store: &Arc<dyn Blobs>, count: u64) {
    for n in 0..count {
        let files = vec![format!("tenant-a/0/segment/{n:020}.segment")];
        put_backup(store, n, files).await;
    }
}

const MANY: Limits = Limits {
    bytes: 256 * 1024 * 1024,
    requests: 2_000,
    candidates: 20_000,
    records: 4_000,
};

#[tokio::test]
async fn the_records_of_backups_every_fifteen_minutes_do_not_use_up_the_plans_requests() {
    // Thirty-five days of a backup every fifteen minutes.
    let run = history(60, 10).await;
    let records_store = a_backup();
    put_backups(&records_store, 3_360).await;
    let backups = Backups::new(records_store);
    let mut cache = RecordsCache::default();
    let records = backups
        .kept_cached(&owner(), &mut cache, MANY.records)
        .await
        .unwrap();
    assert!(!records.incomplete);
    assert_eq!(records.usable.len(), 3_360);
    let store = ReadOnly::new(run.backup.clone());
    let ask = Ask {
        timeline: &run.timeline,
        shipped: Some(run.newest),
        now: run.now,
        keep: Duration::from_secs(DAY_SECS),
        backups: &records,
        limits: MANY,
    };
    match plan(&store, &ask, &mut Resume::default()).await.unwrap() {
        Outcome::Plan(found) => assert!(found.reads < 100, "{}", found.reads),
        other => panic!("{other:?}"),
    }
}

const DAY_SECS: u64 = 24 * 3600;

#[tokio::test]
async fn a_refresh_reads_what_is_new_and_nothing_else() {
    let inner = a_backup();
    let watch = Watch::over(inner.clone(), true);
    let store: Arc<dyn Blobs> = watch.clone();
    put_backups(&inner, 5).await;
    let backups = Backups::new(store);
    let mut cache = RecordsCache::default();
    let gets = || {
        watch
            .gets
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.ends_with(".backup.json"))
            .map(|(_, n)| *n)
            .sum::<usize>()
    };
    let first = backups
        .kept_cached(&owner(), &mut cache, 4_000)
        .await
        .unwrap();
    assert_eq!((first.usable.len(), cache.len(), gets()), (5, 5, 5));
    assert_eq!(first.reads, 1 + 5);
    let again = backups
        .kept_cached(&owner(), &mut cache, 4_000)
        .await
        .unwrap();
    assert_eq!(
        (again.usable.len(), gets()),
        (5, 5),
        "nothing new, nothing read"
    );
    assert_eq!(again.reads, 1);
    put_backup(&inner, 5, vec![]).await;
    let added = backups
        .kept_cached(&owner(), &mut cache, 4_000)
        .await
        .unwrap();
    assert_eq!((added.usable.len(), cache.len(), gets()), (6, 6, 6));
    let gone = record_key(&backup_of(2, vec![]));
    inner.delete(&gone).await.unwrap();
    let removed = backups
        .kept_cached(&owner(), &mut cache, 4_000)
        .await
        .unwrap();
    assert_eq!((removed.usable.len(), cache.len(), gets()), (5, 5, 6));
    assert!(!removed.incomplete && !cache.filling());
}

#[tokio::test]
async fn a_rewritten_record_is_read_again() {
    let inner = a_backup();
    let backups = Backups::new(inner.clone());
    let mut cache = RecordsCache::default();
    let key = put_backup(&inner, 1, vec!["tenant-a/0/segment/old.segment".into()]).await;
    let first = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert!(
        first.usable[0].files.is_empty(),
        "no key under the shipped prefix"
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    let shipped = format!("{}links/{:020}.link", ship_prefix(&the_tenant()), 3);
    let backup = backup_of(1, vec![shipped.clone()]);
    inner
        .put(&key, Bytes::from(serde_json::to_vec(&backup).unwrap()))
        .await
        .unwrap();
    let again = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert!(
        again.usable[0].files.contains(&shipped),
        "{:?}",
        again.usable
    );
}

#[tokio::test]
async fn an_unusable_record_is_read_every_turn_and_stops_stopping_when_repaired() {
    let inner = a_backup();
    let watch = Watch::over(inner.clone(), true);
    let backups = Backups::new(watch.clone());
    let mut cache = RecordsCache::default();
    let good = backup_of(1, vec![]);
    let key = record_key(&good);
    inner
        .put(&key, Bytes::from_static(b"{ not a record"))
        .await
        .unwrap();
    let first = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert_eq!(first.unusable, vec![key.clone()]);
    let second = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert_eq!(second.unusable, vec![key.clone()]);
    assert_eq!(
        watch.got(&key),
        2,
        "an unusable record is read again each turn"
    );
    inner
        .put(&key, Bytes::from(serde_json::to_vec(&good).unwrap()))
        .await
        .unwrap();
    let repaired = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert!(repaired.unusable.is_empty());
    assert_eq!(repaired.usable.len(), 1);
}

#[tokio::test]
async fn more_records_than_the_budget_are_read_over_turns_and_the_plan_waits() {
    let inner = a_backup();
    let backups = Backups::new(inner.clone());
    put_backups(&inner, 10).await;
    let mut cache = RecordsCache::default();
    let mut seen = vec![];
    for _ in 0..3 {
        let records = backups.kept_cached(&owner(), &mut cache, 4).await.unwrap();
        assert_eq!(records.usable.len(), cache.len());
        seen.push((cache.len(), records.incomplete, cache.filling()));
    }
    assert_eq!(
        seen,
        vec![(4, true, true), (8, true, true), (10, false, false)]
    );

    let run = history(60, 10).await;
    let store = ReadOnly::new(run.backup.clone());
    let incomplete = Records {
        incomplete: true,
        ..Records::default()
    };
    let ask = Ask {
        timeline: &run.timeline,
        shipped: Some(run.newest),
        now: run.now,
        keep: Duration::from_secs(DAY_SECS),
        backups: &incomplete,
        limits: MANY,
    };
    let outcome = plan(&store, &ask, &mut Resume::default()).await.unwrap();
    assert_eq!(outcome, Outcome::Stopped(Stopped::BackupRecordsIncomplete));
    assert_eq!(
        Stopped::BackupRecordsIncomplete.name(),
        "backup_records_incomplete"
    );
    assert!(Stopped::NAMES.contains(&"backup_records_incomplete"));
}

#[tokio::test]
async fn a_listing_that_fails_part_way_drops_nothing_and_says_incomplete() {
    let inner = a_backup();
    let watch = Watch::over(inner.clone(), true);
    let backups = Backups::new(watch.clone());
    put_backups(&inner, 5).await;
    let mut cache = RecordsCache::default();
    backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    // One goes, and the listing that would say so fails on a later page.
    inner
        .delete(&record_key(&backup_of(3, vec![])))
        .await
        .unwrap();
    watch
        .list_fails
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let failed = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert!(failed.incomplete);
    assert_eq!(
        failed.usable.len(),
        5,
        "nothing is dropped from what is kept"
    );
    assert_eq!(cache.len(), 5);
    watch
        .list_fails
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let settled = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert!(!settled.incomplete);
    assert_eq!((settled.usable.len(), cache.len()), (4, 4));
}

#[tokio::test]
async fn a_record_listed_and_gone_when_read_is_not_unusable_and_the_next_listing_settles_it() {
    let inner = a_backup();
    let watch = Watch::over(inner.clone(), true);
    let backups = Backups::new(watch.clone());
    put_backups(&inner, 3).await;
    let gone = record_key(&backup_of(1, vec![]));
    watch.vanish.lock().unwrap().push(gone.clone());
    let mut cache = RecordsCache::default();
    let records = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert!(records.unusable.is_empty(), "{:?}", records.unusable);
    assert!(records.incomplete, "the plan waits for the next listing");
    assert_eq!(records.usable.len(), 2);
    // Pruned meanwhile: the next listing does not have it.
    inner.delete(&gone).await.unwrap();
    watch.vanish.lock().unwrap().clear();
    let settled = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert!(!settled.incomplete);
    assert_eq!(settled.usable.len(), 2);
}

#[tokio::test]
async fn a_record_listing_a_key_of_the_timeline_stops_the_plan_from_the_list_kept() {
    let run = history(60, 10).await;
    let candidate = run.timeline.link(LogPosition(5));
    let frame = run
        .timeline
        .frame("tenant-a/0/log/00000000000000000005.log");
    let inner = a_backup();
    put_backup(&inner, 1, vec![candidate.clone(), frame.clone()]).await;
    let backups = Backups::new(inner);
    let mut cache = RecordsCache::default();
    backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    // The second turn answers from the list kept, reading nothing.
    let records = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert_eq!(records.reads, 1);
    let store = ReadOnly::new(run.backup.clone());
    let ask = Ask {
        timeline: &run.timeline,
        shipped: Some(run.newest),
        now: run.now,
        keep: Duration::from_secs(DAY_SECS),
        backups: &records,
        limits: MANY,
    };
    match plan(&store, &ask, &mut Resume::default()).await.unwrap() {
        Outcome::Stopped(Stopped::BackupNeeds { key, .. }) => {
            assert!(key == candidate || key == frame, "{key}")
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn every_key_a_candidate_has_is_under_the_shipped_prefix() {
    let timeline = Timeline {
        tenant: the_tenant(),
        lineage: lineage(),
        cluster: cluster_id(),
        incarnation: Incarnation(7),
        partition: PartitionNumber::DEFAULT,
    };
    let prefix = ship_prefix(&the_tenant());
    // The only keys a candidate has: its link and its spilled frame (the
    // file of a checkpoint is copied under it too).
    for key in [
        timeline.link(LogPosition(3)),
        timeline.frame("tenant-a/0/log/x.log"),
        timeline.file("tenant-a/0/segment/x.segment"),
        timeline.prefix(),
    ] {
        assert!(key.starts_with(&prefix), "{key} is not under {prefix}");
    }
}

#[tokio::test]
async fn the_list_kept_for_thirty_three_sixty_records_is_within_a_stated_size() {
    // A backup every fifteen minutes for thirty-five days. Records, by
    // their keys and times, and the keys they list under the shipped prefix:
    // at most 1.3 MB, estimated as the keys, a time, an id and a position,
    // and a node of the tree each, with some slack.
    const LIMIT: usize = 1_300_000;
    let inner = a_backup();
    put_backups(&inner, 3_360).await;
    let backups = Backups::new(inner.clone());
    let mut cache = RecordsCache::default();
    backups
        .kept_cached(&owner(), &mut cache, 4_000)
        .await
        .unwrap();
    let keys: usize = (0..3_360)
        .map(|n| record_key(&backup_of(n, vec![])).len())
        .sum();
    let bytes = cache.bytes();
    assert!(
        bytes >= keys + 3_360 * 12,
        "{bytes} does not count keys and times"
    );
    assert!(bytes <= LIMIT, "{bytes} is over {LIMIT}");
    // The keys it lists under the shipped prefix are counted too.
    let long = format!("{}links/{:020}.link", ship_prefix(&the_tenant()), 9);
    put_backup(&inner, 4_000, vec![long.clone(); 50]).await;
    backups
        .kept_cached(&owner(), &mut cache, 4_000)
        .await
        .unwrap();
    assert!(
        cache.bytes() >= bytes + 50 * long.len(),
        "{}",
        cache.bytes()
    );
}

#[tokio::test]
async fn the_list_kept_holds_no_room_for_the_files_it_left_out() {
    // Records of a large tenant list a thousand files each, none under the
    // shipped prefix: the list kept holds none of them, nor the room they
    // would take.
    let inner = a_backup();
    for n in 0..100 {
        let files = (0..1_000)
            .map(|f| format!("tenant-a/0/segment/{n:010}-{f:010}.segment"))
            .collect();
        put_backup(&inner, n, files).await;
    }
    let backups = Backups::new(inner);
    let mut cache = RecordsCache::default();
    backups
        .kept_cached(&owner(), &mut cache, 4_000)
        .await
        .unwrap();
    assert_eq!(cache.len(), 100);
    assert!(cache.bytes() <= 100 * 400, "{}", cache.bytes());
}

#[tokio::test]
async fn a_rewritten_record_that_is_gone_when_read_is_not_kept() {
    let inner = a_backup();
    let watch = Watch::over(inner.clone(), true);
    let backups = Backups::new(watch.clone());
    let mut cache = RecordsCache::default();
    let key = put_backup(&inner, 1, vec![]).await;
    backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert_eq!(cache.len(), 1);
    tokio::time::sleep(Duration::from_millis(50)).await;
    put_backup(&inner, 1, vec!["x".into()]).await;
    watch.vanish.lock().unwrap().push(key);
    let records = backups.kept_cached(&owner(), &mut cache, 10).await.unwrap();
    assert!(records.incomplete);
    assert_eq!((records.usable.len(), cache.len()), (0, 0));
}
