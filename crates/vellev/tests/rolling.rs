//! A cluster of the build before upgraded to this one a node at a time,
//! rolled back, and upgraded again, under load through a load balancer: no
//! request fails, no acknowledged write is lost, and each build reads what
//! the other wrote (DW-631).
//!
//! `VELLEV_BASELINE_BIN` is the `vellev` of the build before.

mod cluster;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use cluster::balancer::Balancer;
use cluster::workload::Workload;
use cluster::{required, Node, Shared, BUILT};
use vellev_client::Options;

/// Longer than the balancer takes to see a node is not ready.
const SETTINGS: [(&str, &str); 1] = [("VELLEV_STOP_DELAY_SECS", "2")];
const WITHIN: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Build {
    Before,
    This,
}

struct Member {
    build: Build,
    node: Node,
}

struct Deployment {
    shared: Shared,
    balancer: Balancer,
    members: Vec<Member>,
    before: PathBuf,
    started: usize,
    /// The builds that held a tenant while both were running.
    held_while_mixed: BTreeSet<Build>,
}

impl Deployment {
    async fn join(&mut self, build: Build) -> Member {
        let binary = match build {
            Build::Before => self.before.clone(),
            Build::This => Path::new(BUILT).to_path_buf(),
        };
        self.started += 1;
        let name = format!("{build:?}-{}", self.started);
        let mut node = Node::new(&self.shared, &name, &binary, &SETTINGS).await;
        node.start();
        node.ready().await;
        self.balancer.add(&node.url);
        Member { build, node }
    }

    /// Replace the node at `at` by one of `build`, as a start-first update
    /// does: the new one ready, then the old one told to stop.
    async fn replace(&mut self, at: usize, build: Build) {
        let new = self.join(build).await;
        let mut old = std::mem::replace(&mut self.members[at], new);
        let began = Instant::now();
        let status = old.node.stop().await;
        assert!(status.success(), "{}: {status}", old.node.name);
        self.balancer.remove(&old.node.url);
        eprintln!(
            "{} stopped in {:?}, {} in its place",
            old.node.name,
            began.elapsed(),
            self.members[at].node.name
        );
    }

    /// While both builds run: each reads, strongly and directly, all that
    /// has been acknowledged, whichever wrote it.
    async fn each_reads_the_others(&mut self, workload: &Workload) {
        let quiet = workload.quiesced().await;
        for tenant in &workload.tenants {
            let holders = self.shared.holders(tenant).await;
            for member in &self.members {
                if holders.iter().any(|h| h.starts_with(&member.node.url)) {
                    self.held_while_mixed.insert(member.build);
                }
            }
        }
        for build in [Build::Before, Build::This] {
            let member = self.members.iter().find(|m| m.build == build);
            workload.verdict(&member.expect("both run").node.url).await;
        }
        drop(quiet);
    }

    async fn roll(&mut self, to: Build, workload: &Workload) {
        for at in 0..self.members.len() {
            self.replace(at, to).await;
            let step = format!("{} of {to:?} in", at + 1);
            workload.progresses(10, WITHIN, &step).await;
            if at + 1 < self.members.len() {
                self.each_reads_the_others(workload).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Postgres, S3 and the build before: see tests/cluster"]
async fn upgrading_and_rolling_back_fails_no_request_and_loses_no_write() {
    let before = PathBuf::from(required("VELLEV_BASELINE_BIN"));
    assert!(before.is_file(), "{} is not there", before.display());
    let mut deployment = Deployment {
        shared: Shared::new().await,
        balancer: Balancer::new().await,
        members: Vec::new(),
        before,
        started: 0,
        held_while_mixed: BTreeSet::new(),
    };
    for _ in 0..3 {
        let member = deployment.join(Build::Before).await;
        deployment.members.push(member);
    }
    let balanced = [deployment.balancer.url.clone()];
    let mut workload = Workload::start(&balanced, 6, Options::default()).await;
    workload.progresses(20, WITHIN, "before the upgrade").await;

    deployment.roll(Build::This, &workload).await;
    deployment.roll(Build::Before, &workload).await;
    deployment.roll(Build::This, &workload).await;

    workload.stop().await;
    let failures = workload.failures();
    assert!(
        failures.is_empty(),
        "{} requests failed, first: {:#?}",
        failures.len(),
        &failures[..failures.len().min(5)]
    );
    workload.verdict(&balanced[0]).await;
    assert_eq!(
        deployment.held_while_mixed,
        BTreeSet::from([Build::Before, Build::This]),
        "each build wrote tenants while both ran"
    );
    deployment.shared.drop_database().await;
}
