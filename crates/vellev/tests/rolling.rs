//! A cluster of the build before upgraded to this one a node at a time,
//! rolled back, and upgraded again, under load through a load balancer: no
//! request fails once the client has made its usual tries, no acknowledged
//! write is lost, and each build reads what the other wrote. How many tries
//! were refused in each phase is printed (DW-631).
//!
//! `VELLEV_BASELINE_BIN` is the `vellev` of the build before.

mod cluster;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use cluster::balancer::Balancer;
use cluster::workload::Workload;
use cluster::{required, Node, Shared, BUILT, KEY};
use serde_json::{json, Value};
use uuid::Uuid;
use vellev_api::REQUEST;
use vellev_client::Options;

/// Longer than the balancer takes to see a node is not ready.
const SETTINGS: [(&str, &str); 1] = [("VELLEV_STOP_DELAY_SECS", "2")];
const WITHIN: Duration = Duration::from_secs(60);
const REPLAYED: &str = "/v1/tenants/replayed/collections/notes";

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
    balancer: Balancer,
    members: Vec<Member>,
    /// Holds the directory the nodes' logs are in, so it is after
    /// `members`: a node dropped as the test fails still reads its log.
    shared: Shared,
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
        // A write answered before the node that made it is gone, made again
        // after: it is answered as it was, not made twice.
        let request = Uuid::new_v4().to_string();
        let answered = self.write_named(&request).await;
        let new = self.join(build).await;
        let mut old = std::mem::replace(&mut self.members[at], new);
        let began = Instant::now();
        let status = old.node.stop().await;
        let took = began.elapsed();
        assert!(status.success(), "{}: {status}", old.node.name);
        self.balancer.remove(&old.node.url);
        eprintln!(
            "{} stopped in {took:?}, {} in its place",
            old.node.name, self.members[at].node.name
        );
        // All it logged, the stop included: it is gone once this returns.
        eprintln!(
            "--- {name} stopped, its log ---\n{}\n--- end of the log of {name} ---",
            old.node.logged(),
            name = old.node.name
        );
        assert_eq!(self.write_named(&request).await, answered, "made again");
    }

    /// Put the object of [`REPLAYED`] as the request `request`, and answer
    /// with what the cluster said.
    async fn write_named(&self, request: &str) -> Value {
        let path = format!("{REPLAYED}/objects/{}", Uuid::nil());
        let content = json!({ "properties": { "title": request } });
        self.asked(&path, Some(&content), &[(REQUEST, request)])
            .await
    }

    /// A `PUT` through the balancer, tried as often as a client tries one.
    async fn asked(&self, path: &str, body: Option<&Value>, headers: &[(&str, &str)]) -> Value {
        let attempts = Options::default().attempts;
        for attempt in 1.. {
            let mut request = reqwest::Client::new()
                .put(format!("{}{path}", self.balancer.url))
                .bearer_auth(KEY)
                .timeout(Duration::from_secs(30));
            for (name, value) in headers {
                request = request.header(*name, *value);
            }
            if let Some(body) = body {
                request = request.json(body);
            }
            let answered = request.send().await;
            match answered {
                Ok(answer) if answer.status().is_success() => {
                    let text = answer.text().await.unwrap();
                    return serde_json::from_str(&text).unwrap_or(Value::Null);
                }
                Ok(answer) if answer.status().is_server_error() && attempt < attempts => {}
                Err(_) if attempt < attempts => {}
                other => panic!("{path} failed on try {attempt}: {other:?}"),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        unreachable!("the tries run out")
    }

    /// The tenant and collection [`Self::write_named`] writes to.
    async fn make_replayed(&self) {
        self.asked("/v1/tenants/replayed", None, &[]).await;
        let schema = json!({
            "name": "notes",
            "properties": [{ "name": "title", "data_type": "text" }],
            "embedding": { "provider": "none", "model": "client", "dimensions": 2 },
            "distance": "cosine",
        });
        self.asked(REPLAYED, Some(&schema), &[]).await;
    }

    /// While both builds run: each reads, strongly and directly, all that
    /// has been acknowledged, whichever wrote it.
    async fn each_reads_the_others(&mut self, workload: &Workload) {
        let began = Instant::now();
        let quiet = workload.quiesced().await;
        eprintln!("quiesced in {:?}", began.elapsed());
        for tenant in &workload.tenants {
            let holders = self.shared.holders(tenant).await;
            for member in &self.members {
                if holders.iter().any(|h| h.starts_with(&member.node.url)) {
                    self.held_while_mixed.insert(member.build);
                }
            }
        }
        // A tenant is made while both run.
        let made = format!("mixed-{}", Uuid::new_v4().simple());
        self.asked(&format!("/v1/tenants/{made}"), None, &[]).await;
        for build in [Build::Before, Build::This] {
            let member = self.members.iter().find(|m| m.build == build);
            workload.verdict(&member.expect("both run").node.url).await;
        }
        drop(quiet);
        eprintln!("each read the others in {:?}", began.elapsed());
    }

    async fn roll(&mut self, to: Build, workload: &Workload) {
        for at in 0..self.members.len() {
            self.replace(at, to).await;
            let step = format!("{} of {to:?} in", at + 1);
            let began = Instant::now();
            workload.progresses(10, WITHIN, &step).await;
            eprintln!("{step}: progressed in {:?}", began.elapsed());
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
    deployment.make_replayed().await;
    let balanced = [deployment.balancer.url.clone()];
    let mut workload = Workload::start(&balanced, 6, Options::default()).await;
    workload.progresses(20, WITHIN, "before the upgrade").await;

    deployment.balancer.taken();
    for (phase, to) in [
        ("upgrade", Build::This),
        ("rollback", Build::Before),
        ("upgrade again", Build::This),
    ] {
        deployment.roll(to, &workload).await;
        // "No request fails" is after the client's own retries: these are
        // the tries that needed one.
        let tries = deployment.balancer.taken();
        eprintln!(
            "{phase}: {} answers, {} refused and to be tried again, {} dropped unanswered: {:?}",
            tries.answered,
            tries.refused.values().sum::<u64>(),
            tries.dropped,
            tries.refused
        );
    }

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
