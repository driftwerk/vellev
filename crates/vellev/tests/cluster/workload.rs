//! Writers that keep writing while a cluster is disturbed, a ledger of what
//! each was told, and the verdict on what the cluster then holds.
//!
//! - Owned objects: each writer writes and deletes ids of its own. After a
//!   write whose answer was not had, the writer never touches the id again,
//!   as the request may yet be made however much later: the id then holds
//!   what was last acknowledged or that one write.
//! - Pairs: two objects written in one batch hold the same, or neither does.
//! - A counter two writers increment, each only on the version it read it at:
//!   no two are told they made the same value, and it is never below what
//!   was acknowledged nor above what was tried.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};
use vellev_api::{Change, Changes, Code, Content, CONSISTENCY};
use vellev_client::{Client, Error, Options, Records};
use vellev_core::{CollectionName, ObjectId, TenantId};

use super::KEY;

const COLLECTION: &str = "notes";

/// The kinds of writer, each of which must go on being acknowledged.
const KINDS: usize = 3;
const OWNED: usize = 0;
const PAIRS: usize = 1;
const COUNTER: usize = 2;
type Tally = [AtomicU64; KINDS];

/// What an id may hold: the number written, or nothing.
type Held = Option<i64>;

#[derive(Debug, Clone, Default)]
struct Entry {
    acked: Held,
    unknown: Option<Held>,
    /// The other object of the batch this one was written in.
    pair: Option<String>,
}

#[derive(Default)]
struct Ledger {
    /// By tenant, then id.
    entries: BTreeMap<String, BTreeMap<String, Entry>>,
    counters: BTreeMap<String, Counter>,
    failures: Vec<String>,
    wrong: Vec<String>,
}

#[derive(Default)]
struct Counter {
    /// The values writers were told they made.
    made: BTreeSet<i64>,
    /// The highest value any write has tried to make.
    tried: i64,
}

impl Counter {
    /// The least the counter may hold.
    fn least(&self) -> i64 {
        self.made.last().copied().unwrap_or(0)
    }
}

pub struct Workload {
    pub tenants: Vec<String>,
    ledger: Arc<Mutex<Ledger>>,
    acked: Arc<BTreeMap<String, Tally>>,
    stop: Arc<AtomicBool>,
    /// Held shared by a writer for each write, and alone to have none.
    gate: Arc<RwLock<()>>,
    writers: Vec<tokio::task::JoinHandle<()>>,
}

/// The time now, written as a node's log writes it, so that a failure can
/// be placed among what the nodes logged.
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

fn collection() -> CollectionName {
    CollectionName::new(COLLECTION).unwrap()
}

fn id(n: u128) -> ObjectId {
    let id = uuid::Uuid::from_u128(n).to_string();
    serde_json::from_value(Value::String(id)).unwrap()
}

fn counter_id() -> ObjectId {
    id(1)
}

fn changes(n: i64) -> Changes {
    let properties = json!({ "title": format!("note {n}"), "n": n });
    serde_json::from_value(json!({ "properties": properties })).unwrap()
}

fn content(n: i64) -> Content {
    serde_json::from_value(json!({
        "properties": { "title": format!("note {n}"), "n": n },
        "vector": [1.0, 0.0],
    }))
    .unwrap()
}

impl Workload {
    /// Make `tenants` with their collection and counter through `nodes`, and
    /// set a writer of each kind going on each.
    pub async fn start(nodes: &[String], tenants: usize, options: Options) -> Self {
        let addresses: Vec<&str> = nodes.iter().map(String::as_str).collect();
        let client = Client::connect(&addresses, KEY, options).unwrap();
        let run = uuid::Uuid::new_v4().simple().to_string();
        let tenants: Vec<String> = (0..tenants)
            .map(|n| format!("t{n}-{}", &run[..8]))
            .collect();
        let ledger = Arc::new(Mutex::new(Ledger::default()));
        let acked: Arc<BTreeMap<String, Tally>> = Arc::new(
            tenants
                .iter()
                .map(|tenant| (tenant.clone(), Tally::default()))
                .collect(),
        );
        let stop = Arc::new(AtomicBool::new(false));
        let gate = Arc::new(RwLock::new(()));
        let mut writers = Vec::new();
        for (n, name) in tenants.iter().enumerate() {
            let tenant = client.tenant(&TenantId::new(name.as_str()).unwrap());
            tenant.create().await.unwrap();
            let schema = serde_json::from_value(json!({
                "name": COLLECTION,
                "properties": [
                    { "name": "title", "data_type": "text", "searchable": true },
                    { "name": "n", "data_type": "int" },
                ],
                "embedding": { "provider": "none", "model": "client", "dimensions": 2 },
                "distance": "cosine",
            }))
            .unwrap();
            let records = tenant.collection(&collection());
            records.create(&schema).await.unwrap();
            records.put(counter_id(), &content(0)).await.unwrap();
            let writer = Writer {
                client: client.clone(),
                tenant: name.clone(),
                ledger: ledger.clone(),
                acked: acked.clone(),
                stop: stop.clone(),
                gate: gate.clone(),
            };
            let base = (n as u128 + 1) << 64;
            writers.push(tokio::spawn(writer.clone().owned(base)));
            writers.push(tokio::spawn(writer.clone().pairs(base + (1 << 40))));
            writers.push(tokio::spawn(writer.clone().counter()));
            writers.push(tokio::spawn(writer.counter()));
        }
        Self {
            tenants,
            ledger,
            acked,
            stop,
            gate,
            writers,
        }
    }

    /// Have no write under way, until what is answered is dropped.
    pub async fn quiesced(&self) -> OwnedRwLockWriteGuard<()> {
        self.gate.clone().write_owned().await
    }

    /// Writes acknowledged so far for `tenant`, by each kind of writer.
    pub fn acked(&self, tenant: &str) -> [u64; KINDS] {
        std::array::from_fn(|kind| self.acked[tenant][kind].load(Ordering::SeqCst))
    }

    /// Wait until every writer of every tenant has had `more` writes
    /// acknowledged.
    pub async fn progresses(&self, more: u64, within: Duration, after: &str) {
        let wanted: Vec<[u64; KINDS]> = self
            .tenants
            .iter()
            .map(|t| self.acked(t).map(|acked| acked + more))
            .collect();
        let by = Instant::now() + within;
        for (tenant, wanted) in self.tenants.iter().zip(wanted) {
            while self.acked(tenant).iter().zip(wanted).any(|(a, w)| *a < w) {
                assert!(
                    Instant::now() < by,
                    "{after}: {tenant} takes no writes; last failures: {:#?}",
                    self.last_failures()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    /// Every write that failed, as the client told it.
    pub fn failures(&self) -> Vec<String> {
        self.ledger.lock().unwrap().failures.clone()
    }

    fn last_failures(&self) -> Vec<String> {
        let failures = self.failures();
        failures[failures.len().saturating_sub(5)..].to_vec()
    }

    pub async fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for writer in self.writers.drain(..) {
            writer.await.unwrap();
        }
    }

    /// Hold what `node` answers, read strongly, to what the writers were
    /// told. Call once the writers have stopped.
    pub async fn verdict(&self, node: &str) {
        let http = reqwest::Client::new();
        let mut wrong = self.ledger.lock().unwrap().wrong.clone();
        let mut acknowledged = 0;
        for tenant in &self.tenants {
            let held = list(&http, node, tenant).await;
            {
                let ledger = self.ledger.lock().unwrap();
                let empty = BTreeMap::new();
                let entries = ledger.entries.get(tenant).unwrap_or(&empty);
                for (id, entry) in entries {
                    let found = held.get(id).copied();
                    if found != entry.acked && Some(found) != entry.unknown {
                        wrong.push(format!("{tenant}/{id} holds {found:?}, told {entry:?}"));
                    }
                    if let Some(pair) = &entry.pair {
                        let other = held.get(pair).copied();
                        if other != found {
                            wrong.push(format!("{tenant}: half a batch: {found:?} and {other:?}"));
                        }
                    }
                    acknowledged += usize::from(entry.acked.is_some());
                }
                let counter = counter_id().to_string();
                for id in held.keys() {
                    if *id != counter && !entries.contains_key(id) {
                        wrong.push(format!("{tenant}/{id} is held and was never written"));
                    }
                }
                let value = held.get(&counter).copied().unwrap_or(-1);
                let none = Counter::default();
                let counter = ledger.counters.get(tenant).unwrap_or(&none);
                let (least, most) = (counter.least(), counter.tried);
                if value < least || value > most {
                    wrong.push(format!(
                        "{tenant}: counter {value}, not within {least} to {most}"
                    ));
                }
            }
            wrong.extend(searched(&http, node, tenant, &held).await);
        }
        assert!(acknowledged > 0, "nothing was acknowledged to hold");
        assert!(
            wrong.is_empty(),
            "{node}: {} wrong of {acknowledged} acknowledged, first: {:#?}",
            wrong.len(),
            &wrong[..wrong.len().min(10)]
        );
        eprintln!("{node}: all {acknowledged} acknowledged objects are as told");
    }
}

/// What is wrong with what `node` finds by searching `tenant`, against what
/// it lists: a search reads the indexes, which another build may have made.
async fn searched(
    http: &reqwest::Client,
    node: &str,
    tenant: &str,
    held: &BTreeMap<String, i64>,
) -> Vec<String> {
    const LIMIT: usize = 100;
    let collection = format!("{node}/v1/tenants/{tenant}/collections/{COLLECTION}");
    let mut wrong = Vec::new();
    for (kind, asked) in [
        ("nearest", json!({ "vector": [1.0, 0.0], "limit": LIMIT })),
        ("keyword", json!({ "text": "note", "limit": LIMIT })),
    ] {
        let answer = strongly(http, &format!("{collection}/{kind}"), &asked).await;
        let results = answer["results"].as_array().unwrap();
        if results.len() != held.len().min(LIMIT) {
            wrong.push(format!(
                "{tenant}: {kind} finds {} of {}",
                results.len(),
                held.len()
            ));
        }
        for found in results {
            let id = found["id"].as_str().unwrap();
            if held.get(id).copied() != found["properties"]["n"].as_i64() {
                wrong.push(format!("{tenant}: {kind} finds {found}, not as listed"));
            }
        }
    }
    wrong
}

/// What a query is answered when read strongly, asked until it is.
async fn strongly(http: &reqwest::Client, url: &str, asked: &Value) -> Value {
    let by = Instant::now() + Duration::from_secs(60);
    loop {
        let answered = http
            .post(url)
            .bearer_auth(KEY)
            .header(CONSISTENCY, "strong")
            .timeout(Duration::from_secs(10))
            .json(asked)
            .send()
            .await;
        match answered {
            Ok(answer) if answer.status().is_success() => return answer.json().await.unwrap(),
            other => {
                assert!(Instant::now() < by, "{url} is never answered: {other:?}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Every object of `tenant` as `node` holds it now, by id.
async fn list(http: &reqwest::Client, node: &str, tenant: &str) -> BTreeMap<String, i64> {
    let url = format!("{node}/v1/tenants/{tenant}/collections/{COLLECTION}/list");
    let mut held = BTreeMap::new();
    let mut after: Option<Value> = None;
    loop {
        let mut page = json!({ "limit": 500 });
        if let Some(after) = &after {
            page["after"] = after.clone();
        }
        let answer = strongly(http, &url, &page).await;
        for object in answer["objects"].as_array().unwrap() {
            held.insert(
                object["id"].as_str().unwrap().to_string(),
                object["properties"]["n"].as_i64().unwrap(),
            );
        }
        match answer.get("next") {
            Some(next) if !next.is_null() => after = Some(next.clone()),
            _ => return held,
        }
    }
}

#[derive(Clone)]
struct Writer {
    client: Client,
    tenant: String,
    ledger: Arc<Mutex<Ledger>>,
    acked: Arc<BTreeMap<String, Tally>>,
    stop: Arc<AtomicBool>,
    gate: Arc<RwLock<()>>,
}

impl Writer {
    fn records(&self) -> Records {
        let tenant = TenantId::new(self.tenant.as_str()).unwrap();
        self.client.tenant(&tenant).collection(&collection())
    }

    fn going(&self) -> bool {
        !self.stop.load(Ordering::SeqCst)
    }

    async fn pause() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    fn acknowledged(&self, kind: usize) {
        self.acked[&self.tenant][kind].fetch_add(1, Ordering::SeqCst);
    }

    /// A request that failed, which a rolling upgrade is to have none of.
    fn failed(&self, what: &str, error: &Error) {
        let failure = format!("{} {} {what}: {error:?}", now(), self.tenant);
        self.ledger.lock().unwrap().failures.push(failure);
    }

    fn record(&self, ids: &[ObjectId], wrote: Held, outcome: Result<(), &Error>) {
        let mut ledger = self.ledger.lock().unwrap();
        if let Err(error) = outcome {
            let failure = format!("{} {} write: {error:?}", now(), self.tenant);
            ledger.failures.push(failure);
        }
        let entries = ledger.entries.entry(self.tenant.clone()).or_default();
        for (n, id) in ids.iter().enumerate() {
            let entry = entries.entry(id.to_string()).or_default();
            entry.pair = (ids.len() == 2).then(|| ids[1 - n].to_string());
            match outcome {
                Ok(()) => entry.acked = wrote,
                Err(_) => entry.unknown = Some(wrote),
            }
        }
    }

    /// Write, overwrite, read back and delete ids of this writer's own.
    async fn owned(self, base: u128) {
        let records = self.records();
        let mut next = base;
        let mut current = id(next);
        for n in 1.. {
            if !self.going() {
                return;
            }
            let writing = self.gate.read().await;
            // Each id is written a few times, the last of them now and then
            // a delete.
            // The second write to an id is a patch.
            let (wrote, outcome) = match (n % 12, n % 4) {
                (0, _) => (None, records.delete(current).await),
                (_, 2) => (Some(n), records.patch(current, &changes(n)).await),
                _ => (Some(n), records.put(current, &content(n)).await),
            };
            self.record(&[current], wrote, outcome.as_ref().map(drop));
            if outcome.is_ok() {
                self.acknowledged(OWNED);
                self.reads_back(&records, current, wrote).await;
            }
            if n % 5 == 0 {
                self.searches(&records).await;
            }
            if outcome.is_err() || n % 4 == 0 {
                next += 1;
                current = id(next);
            }
            drop(writing);
            Self::pause().await;
        }
    }

    /// A read that is answered sees the write acknowledged just before it.
    async fn reads_back(&self, records: &Records, id: ObjectId, wrote: Held) {
        let found = match records.get(id).await {
            Ok(found) => found,
            Err(error) => return self.failed("read", &error),
        };
        let found = found.and_then(|found| found.properties["n"].as_i64());
        if found != wrote {
            self.ledger.lock().unwrap().wrong.push(format!(
                "{}/{id}: read {found:?} after {wrote:?} was acknowledged",
                self.tenant
            ));
        }
    }

    async fn searches(&self, records: &Records) {
        let nearest = serde_json::from_value(json!({ "vector": [1.0, 0.0], "limit": 5 }));
        if let Err(error) = records.nearest(&nearest.unwrap()).await {
            self.failed("nearest", &error);
        }
        let keyword = serde_json::from_value(json!({ "text": "note", "limit": 5 }));
        if let Err(error) = records.keyword(&keyword.unwrap()).await {
            self.failed("keyword", &error);
        }
    }

    async fn pairs(self, base: u128) {
        let tenant = TenantId::new(self.tenant.as_str()).unwrap();
        let tenant = self.client.tenant(&tenant);
        for n in 0.. {
            if !self.going() {
                return;
            }
            let writing = self.gate.read().await;
            let first = base + 2 * n as u128;
            let ids = [id(first), id(first + 1)];
            let changes = ids
                .iter()
                .map(|id| Change::upsert(collection(), *id, content(n)))
                .collect();
            let outcome = tenant.apply(changes).await;
            self.record(&ids, Some(n), outcome.as_ref().map(drop));
            if outcome.is_ok() {
                self.acknowledged(PAIRS);
            }
            drop(writing);
            Self::pause().await;
        }
    }

    /// Increment on the version read, holding every read to what had been
    /// acknowledged before it was asked and what has been tried since.
    async fn counter(self) {
        let records = self.records();
        while self.going() {
            Self::pause().await;
            let _writing = self.gate.read().await;
            let least = self.counted(|counter| counter.least());
            let found = match records.get(counter_id()).await {
                Ok(found) => found,
                Err(error) => {
                    self.failed("counter read", &error);
                    continue;
                }
            };
            let value = found
                .as_ref()
                .and_then(|found| found.properties["n"].as_i64());
            let Some((found, value)) = found.zip(value) else {
                self.ledger_wrong("the counter is gone".into());
                continue;
            };
            let most = self.counted(|counter| counter.tried);
            if value < least || value > most {
                self.ledger_wrong(format!("counter {value}, not within {least} to {most}"));
            }
            let next = value + 1;
            self.counted(|counter| counter.tried = counter.tried.max(next));
            let mut content = content(next);
            content.only_if_version = found.version;
            match records.put(counter_id(), &content).await {
                Ok(_) => {
                    if !self.counted(|counter| counter.made.insert(next)) {
                        self.ledger_wrong(format!("two writers were told they made {next}"));
                    }
                    self.acknowledged(COUNTER);
                }
                // Refused for the version it was read at: not made.
                Err(error) if error.code() == Some(Code::Conflict) => {}
                Err(error) => self.failed("counter write", &error),
            }
        }
    }

    fn counted<T>(&self, ask: impl FnOnce(&mut Counter) -> T) -> T {
        let mut ledger = self.ledger.lock().unwrap();
        ask(ledger.counters.entry(self.tenant.clone()).or_default())
    }

    fn ledger_wrong(&self, what: String) {
        let wrong = format!("{}: {what}", self.tenant);
        self.ledger.lock().unwrap().wrong.push(wrong);
    }
}
