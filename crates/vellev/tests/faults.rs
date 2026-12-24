//! Three nodes over Postgres and S3, written to while nodes are killed,
//! paused and cut off: no acknowledged write is lost, none is half made,
//! and writes go on once each fault is healed (DW-655).

mod cluster;

use std::path::Path;
use std::time::{Duration, Instant};

use cluster::link::State;
use cluster::workload::Workload;
use cluster::{Node, Shared, BUILT};
use vellev_client::Options;

/// Short, so that a lease passes and a stalled request is given up within
/// seconds.
const SETTINGS: [(&str, &str); 7] = [
    ("VELLEV_LEASE_SECS", "3"),
    ("VELLEV_DATABASE_TIMEOUT_SECS", "2"),
    ("VELLEV_STORE_TIMEOUT_SECS", "2"),
    ("VELLEV_UPLOAD_PART_MIB", "5"),
    ("VELLEV_STORE_MIN_BYTES_PER_SEC", "1000000000"),
    ("VELLEV_DRAIN_SECS", "5"),
    ("VELLEV_FLUSH_BACKOFF_MS", "100"),
];

/// How long after a fault is healed every tenant takes writes again.
const RECOVERS_WITHIN: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    Kill,
    Pause,
    StallDatabase,
    CutDatabase,
    CutStore,
    StallStore,
    /// The store cut for longer than any request of it lasts, and the node
    /// then killed: whatever it answered without storing is gone with it.
    KillWithStoreCut,
    /// The holder's database stalled with commits on the way, which arrive
    /// once another node has written and the writers are quiet: every node
    /// is then started again, to read what the database now says.
    LateCommit,
    CutInbound,
    KillAll,
    CutDatabaseForAll,
    Restart,
}

const FAULTS: [Fault; 12] = [
    Fault::Kill,
    Fault::Pause,
    Fault::StallDatabase,
    Fault::CutDatabase,
    Fault::CutStore,
    Fault::StallStore,
    Fault::KillWithStoreCut,
    Fault::LateCommit,
    Fault::CutInbound,
    Fault::KillAll,
    Fault::CutDatabaseForAll,
    Fault::Restart,
];

/// A small generator, so that a seed says the whole schedule.
struct Seeded(u64);

impl Seeded {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// Every fault once, in an order of the seed's.
fn schedule(seeded: &mut Seeded) -> Vec<Fault> {
    let mut faults = FAULTS.to_vec();
    for last in (1..faults.len()).rev() {
        faults.swap(last, seeded.below(last + 1));
    }
    faults
}

/// The node that holds `tenant`.
async fn holder(shared: &Shared, nodes: &[Node], tenant: &str) -> usize {
    let by = Instant::now() + RECOVERS_WITHIN;
    loop {
        let holders = shared.holders(tenant).await;
        let found = nodes
            .iter()
            .position(|node| holders.iter().any(|h| h.starts_with(&node.url)));
        if let Some(found) = found {
            return found;
        }
        assert!(
            Instant::now() < by,
            "{tenant} is held by no node: {holders:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Wait until another node holds `tenant` and has had writes of it
/// acknowledged: the node at fault is superseded, not merely late.
async fn taken_from(shared: &Shared, node: &Node, workload: &Workload, tenant: &str, fault: Fault) {
    let by = Instant::now() + RECOVERS_WITHIN;
    loop {
        let holders = shared.holders(tenant).await;
        if !holders.is_empty() && !holders.iter().any(|h| h.starts_with(&node.url)) {
            break;
        }
        assert!(
            Instant::now() < by,
            "{fault:?}: {tenant} never left {}",
            node.name
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let before: u64 = workload.acked(tenant).iter().sum();
    while workload.acked(tenant).iter().sum::<u64>() < before + 5 {
        assert!(
            Instant::now() < by,
            "{fault:?}: {tenant} is taken by nobody"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Longer than a node goes on trying a request of its store, as set by
/// [`SETTINGS`].
const STORE_GIVEN_UP: Duration = Duration::from_secs(15);

/// While its holder cannot store anything, nothing of `tenant` is
/// acknowledged: an answer given then would be of a write kept nowhere.
async fn nothing_acknowledged(workload: &Workload, tenant: &str, fault: Fault, for_: Duration) {
    // What was stored before the fault may still be on its way back.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = workload.acked(tenant);
    tokio::time::sleep(for_).await;
    assert_eq!(
        workload.acked(tenant),
        before,
        "{fault:?}: {tenant} was told of writes its holder could not store"
    );
}

/// As [`nothing_acknowledged`], for as long as `node` holds `tenant`. A
/// node that cannot list its store takes no tenant up again (DW-997), so
/// one it has let go of goes to a node that can store it, whose answers are
/// good.
async fn nothing_acknowledged_while_held(
    shared: &Shared,
    node: &Node,
    workload: &Workload,
    tenant: &str,
    fault: Fault,
    for_: Duration,
) {
    tokio::time::sleep(Duration::from_millis(500)).await;
    let until = Instant::now() + for_;
    let mut before: Option<[u64; 3]> = None;
    let mut compared = 0;
    while Instant::now() < until {
        // Read before the holder is, so that what is counted between two
        // looks that find the node holding was answered while it did.
        let acked = workload.acked(tenant);
        let holders = shared.holders(tenant).await;
        let held = holders.iter().any(|h| h.starts_with(&node.url));
        if let (true, Some(before)) = (held, &before) {
            assert_eq!(
                &acked, before,
                "{fault:?}: {tenant} was told of writes its holder could not store"
            );
            compared += 1;
        }
        before = held.then(|| workload.acked(tenant));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        compared > 0,
        "{fault:?}: {tenant} was never seen held by the node cut off"
    );
}

async fn restart(node: &mut Node) {
    node.start();
    node.ready().await;
}

/// Put `fault` on the node at `at`, which holds `tenant`, see that it has
/// bitten, and heal it.
async fn inflict(
    fault: Fault,
    shared: &Shared,
    nodes: &mut [Node],
    workload: &Workload,
    tenant: &str,
    at: usize,
) {
    match fault {
        Fault::Kill => {
            nodes[at].kill();
            taken_from(shared, &nodes[at], workload, tenant, fault).await;
            restart(&mut nodes[at]).await;
        }
        Fault::Pause => {
            nodes[at].pause();
            taken_from(shared, &nodes[at], workload, tenant, fault).await;
            nodes[at].resume();
        }
        Fault::StallDatabase | Fault::CutDatabase => {
            let state = match fault {
                Fault::CutDatabase => State::Cut,
                _ => State::Stalled,
            };
            let link = &nodes[at].links.postgres;
            let before = link.affected();
            link.set(state);
            taken_from(shared, &nodes[at], workload, tenant, fault).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            assert!(link.affected() > before, "{fault:?}");
            link.set(State::Open);
        }
        Fault::CutStore | Fault::StallStore => {
            let state = match fault {
                Fault::CutStore => State::Cut,
                _ => State::Stalled,
            };
            let before = nodes[at].links.store.affected();
            nodes[at].links.store.set(state);
            nothing_acknowledged(workload, tenant, fault, Duration::from_secs(1)).await;
            assert!(nodes[at].links.store.affected() > before, "{fault:?}");
            nodes[at].links.store.set(State::Open);
        }
        Fault::KillWithStoreCut => {
            let before = nodes[at].links.store.affected();
            nodes[at].links.store.set(State::Cut);
            let node = &nodes[at];
            nothing_acknowledged_while_held(shared, node, workload, tenant, fault, STORE_GIVEN_UP)
                .await;
            assert!(nodes[at].links.store.affected() > before, "{fault:?}");
            nodes[at].kill();
            nodes[at].links.store.set(State::Open);
            restart(&mut nodes[at]).await;
        }
        Fault::LateCommit => {
            // Only a commit names one of the tenant's head files.
            let link = &nodes[at].links.postgres;
            link.stall_at(&format!("{tenant}/0/"));
            tokio::time::timeout(RECOVERS_WITHIN, link.stalled())
                .await
                .expect("the holder commits");
            taken_from(shared, &nodes[at], workload, tenant, fault).await;
            let quiet = workload.quiesced().await;
            nodes[at].links.postgres.set(State::Open);
            tokio::time::sleep(Duration::from_secs(2)).await;
            nodes.iter_mut().for_each(Node::kill);
            for node in nodes.iter_mut() {
                restart(node).await;
            }
            workload.verdict(&nodes[at].url).await;
            drop(quiet);
        }
        Fault::CutInbound => {
            let link = &nodes[at].links.inbound;
            let before = link.affected();
            link.set(State::Cut);
            tokio::time::sleep(Duration::from_secs(3)).await;
            assert!(link.affected() > before, "{fault:?}");
            link.set(State::Open);
        }
        Fault::KillAll => {
            nodes.iter_mut().for_each(Node::kill);
            for node in nodes.iter_mut() {
                restart(node).await;
            }
        }
        Fault::CutDatabaseForAll => {
            let before: Vec<u64> = nodes.iter().map(|n| n.links.postgres.affected()).collect();
            nodes.iter().for_each(|n| n.links.postgres.set(State::Cut));
            tokio::time::sleep(Duration::from_secs(5)).await;
            for (node, before) in nodes.iter().zip(before) {
                assert!(node.links.postgres.affected() > before, "{fault:?}");
            }
            nodes.iter().for_each(|n| n.links.postgres.set(State::Open));
        }
        Fault::Restart => {
            let status = nodes[at].stop().await;
            assert!(status.success(), "{fault:?}: {status}");
            restart(&mut nodes[at]).await;
        }
    }
}

async fn started(shared: &Shared, names: [&str; 3]) -> Vec<Node> {
    let mut nodes = Vec::new();
    for name in names {
        let mut node = Node::new(shared, name, Path::new(BUILT), &SETTINGS).await;
        restart(&mut node).await;
        nodes.push(node);
    }
    nodes
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Postgres and S3: see tests/cluster"]
async fn no_acknowledged_write_is_lost_to_any_fault() {
    let seed: u64 = std::env::var("VELLEV_FAULT_SEED")
        .map(|seed| seed.parse().expect("a number"))
        .unwrap_or(1);
    let mut seeded = Seeded(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let schedule = schedule(&mut seeded);
    eprintln!("VELLEV_FAULT_SEED={seed}: {schedule:?}");
    let shared = Shared::new().await;
    let mut nodes = started(&shared, ["a", "b", "c"]).await;
    let urls: Vec<String> = nodes.iter().map(|n| n.url.clone()).collect();
    let options = Options::default().timeout(Duration::from_secs(5));
    let mut workload = Workload::start(&urls, 3, options).await;
    workload
        .progresses(20, RECOVERS_WITHIN, "before any fault")
        .await;
    for fault in schedule {
        let tenant = workload.tenants[seeded.below(workload.tenants.len())].clone();
        let at = holder(&shared, &nodes, &tenant).await;
        let began = Instant::now();
        inflict(fault, &shared, &mut nodes, &workload, &tenant, at).await;
        workload
            .progresses(10, RECOVERS_WITHIN, &format!("after {fault:?}"))
            .await;
        eprintln!(
            "{fault:?} on {} ({tenant}): healed and written after {:?}",
            nodes[at].name,
            began.elapsed()
        );
    }
    workload.stop().await;
    eprintln!("{} writes had no answer", workload.failures().len());
    for node in &urls {
        workload.verdict(node).await;
    }
    // And from what the store and Postgres hold alone.
    nodes.iter_mut().for_each(Node::kill);
    let fresh = started(&shared, ["d", "e", "f"]).await;
    workload.verdict(&fresh[0].url).await;
    shared.drop_database().await;
}
