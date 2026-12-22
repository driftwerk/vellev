//! Writers that keep writing while a cluster is disturbed, a ledger of what
//! each was told, and the verdict on what the cluster then holds.
//!
//! - Owned objects: each writer writes and deletes ids of its own. After a
//!   write whose answer was not had, the writer never touches the id again,
//!   as the request may yet be made however much later: the id then holds
//!   what was last acknowledged or that one write.
//! - Pairs: two objects written in one batch hold the same, or neither does.
//! - A counter incremented only on the version it was read at: at least the
//!   acknowledged increments, and no more than those and the unknown ones.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};
use vellev_api::{Change, Code, Content, CONSISTENCY};
use vellev_client::{Client, Error, Options, Records};
use vellev_core::{CollectionName, ObjectId, TenantId};

use super::KEY;

const COLLECTION: &str = "notes";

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
    counter_acked: BTreeMap<String, i64>,
    counter_unknown: BTreeMap<String, i64>,
    failures: Vec<String>,
    wrong: Vec<String>,
}

pub struct Workload {
    pub tenants: Vec<String>,
    ledger: Arc<Mutex<Ledger>>,
    acked: Arc<BTreeMap<String, AtomicU64>>,
    stop: Arc<AtomicBool>,
    /// Held shared by a writer for each write, and alone to have none.
    gate: Arc<RwLock<()>>,
    writers: Vec<tokio::task::JoinHandle<()>>,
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
        let acked: Arc<BTreeMap<String, AtomicU64>> = Arc::new(
            tenants
                .iter()
                .map(|tenant| (tenant.clone(), AtomicU64::new(0)))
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

    /// Writes acknowledged so far for `tenant`.
    pub fn acked(&self, tenant: &str) -> u64 {
        self.acked[tenant].load(Ordering::SeqCst)
    }

    /// Wait until every tenant has had `more` writes acknowledged.
    pub async fn progresses(&self, more: u64, within: Duration, after: &str) {
        let wanted: Vec<u64> = self.tenants.iter().map(|t| self.acked(t) + more).collect();
        let by = Instant::now() + within;
        for (tenant, wanted) in self.tenants.iter().zip(wanted) {
            while self.acked(tenant) < wanted {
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
            let acked = ledger.counter_acked.get(tenant).copied().unwrap_or(0);
            let unknown = ledger.counter_unknown.get(tenant).copied().unwrap_or(0);
            if value < acked || value > acked + unknown {
                wrong.push(format!(
                    "{tenant}: counter {value}, {acked} acknowledged and {unknown} unknown"
                ));
            }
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

/// Every object of `tenant` as `node` holds it now, by id.
async fn list(http: &reqwest::Client, node: &str, tenant: &str) -> BTreeMap<String, i64> {
    let url = format!("{node}/v1/tenants/{tenant}/collections/{COLLECTION}/list");
    let mut held = BTreeMap::new();
    let mut after: Option<Value> = None;
    let by = Instant::now() + Duration::from_secs(60);
    loop {
        let mut page = json!({ "limit": 500 });
        if let Some(after) = &after {
            page["after"] = after.clone();
        }
        let asked = http
            .post(&url)
            .bearer_auth(KEY)
            .header(CONSISTENCY, "strong")
            .timeout(Duration::from_secs(10))
            .json(&page)
            .send()
            .await;
        let answer: Value = match asked {
            Ok(answer) if answer.status().is_success() => answer.json().await.unwrap(),
            other => {
                assert!(Instant::now() < by, "{url} is never answered: {other:?}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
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
    acked: Arc<BTreeMap<String, AtomicU64>>,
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

    fn acknowledged(&self) {
        self.acked[&self.tenant].fetch_add(1, Ordering::SeqCst);
    }

    fn record(&self, ids: &[ObjectId], wrote: Held, outcome: Result<(), &Error>) {
        let mut ledger = self.ledger.lock().unwrap();
        if let Err(error) = outcome {
            ledger.failures.push(format!("{}: {error:?}", self.tenant));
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
            let (wrote, outcome) = match n % 12 == 0 {
                true => (None, records.delete(current).await),
                false => (Some(n), records.put(current, &content(n)).await),
            };
            self.record(&[current], wrote, outcome.as_ref().map(drop));
            if outcome.is_ok() {
                self.acknowledged();
                self.reads_back(&records, current, wrote).await;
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
        let Ok(found) = records.get(id).await else {
            return;
        };
        let found = found.and_then(|found| found.properties["n"].as_i64());
        if found != wrote {
            self.ledger.lock().unwrap().wrong.push(format!(
                "{}/{id}: read {found:?} after {wrote:?} was acknowledged",
                self.tenant
            ));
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
                self.acknowledged();
            }
            drop(writing);
            Self::pause().await;
        }
    }

    async fn counter(self) {
        let records = self.records();
        while self.going() {
            Self::pause().await;
            let _writing = self.gate.read().await;
            let Ok(Some(found)) = records.get(counter_id()).await else {
                continue;
            };
            let value = found.properties["n"].as_i64().unwrap();
            let mut content = content(value + 1);
            content.only_if_version = found.version;
            let outcome = records.put(counter_id(), &content).await;
            let mut ledger = self.ledger.lock().unwrap();
            match outcome {
                Ok(_) => {
                    let acked = ledger.counter_acked.entry(self.tenant.clone());
                    *acked.or_default() += 1;
                    drop(ledger);
                    self.acknowledged();
                }
                // Refused for the version it was read at: not made.
                Err(Error::Api {
                    code: Code::Conflict,
                    ..
                }) => {}
                Err(error) => {
                    let unknown = ledger.counter_unknown.entry(self.tenant.clone());
                    *unknown.or_default() += 1;
                    ledger.failures.push(format!("{}: {error:?}", self.tenant));
                }
            }
        }
    }
}
