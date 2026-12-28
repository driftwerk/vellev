//! The two engines as the harness drives them: over HTTP, each with a
//! minimal client of its own (design r2, §6). Both are asked for the same
//! thing and give back the same thing: every answer carries the object's
//! properties, as vellev's always do.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use eyre::{bail, ensure, eyre, Result, WrapErr};
use serde_json::{json, Value};

use crate::fixture::{id_of, uuid_of, Filter, Row, DIMENSIONS};

pub const COLLECTION: &str = "Passages";
/// A collection left empty, searched to measure what a query costs that
/// finds nothing to score: the client's and the engine's fixed cost.
pub const FLOOR: &str = "Floor";
/// The collection whose vectors the node makes itself, for F5's recheck.
pub const MEMORIES: &str = "Memories";

/// A point on an engine's knob.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Knob {
    /// vellev with no `oversample` asked: what a caller gets by default.
    VellevDefault,
    /// vellev's `oversample`.
    Oversample(u32),
    /// Weaviate's dynamic `ef`, its default (`ef` = -1).
    WeaviateDynamic,
    /// Weaviate's `ef`, raised to the limit as Weaviate needs.
    Ef(u32),
}

impl Knob {
    pub fn label(&self) -> String {
        match self {
            Knob::VellevDefault => "default".into(),
            Knob::Oversample(n) => format!("oversample={n}"),
            Knob::WeaviateDynamic => "ef=dynamic (default)".into(),
            Knob::Ef(n) => format!("ef={n}"),
        }
    }
}

/// vellev's grid (§5), and its default.
pub const OVERSAMPLES: [u32; 11] = [1, 2, 3, 4, 6, 8, 12, 16, 32, 64, 128];
/// Weaviate's grid (§5), each raised to at least `limit`.
pub const EFS: [u32; 9] = [16, 32, 48, 64, 96, 128, 192, 256, 512];

#[async_trait]
pub trait Engine: Send + Sync {
    fn name(&self) -> &'static str;
    /// Make the collection the passages go into, and the empty one the
    /// fixed cost of a query is measured on, for vectors of `dimensions`.
    async fn create(&self, dimensions: usize) -> Result<()>;
    async fn load(&self, rows: &[Row]) -> Result<()>;
    /// Whether the engine says the writes are all in place: nothing queued
    /// to index, flush or merge.
    async fn settled(&self) -> Result<bool>;
    /// The knob points measured at `limit`, the engine's default first.
    fn points(&self, limit: usize) -> Vec<Knob>;
    /// Put the engine at `knob` for the searches that follow.
    async fn set(&self, knob: Knob) -> Result<()>;
    /// The ids of the nearest `limit` rows to `vector` that pass `filter`.
    async fn nearest(
        &self,
        vector: &[f32],
        filter: Filter,
        limit: usize,
        knob: Knob,
    ) -> Result<Vec<u64>>;
    /// The ids of the best `limit` rows for `text` and `vector` together,
    /// fused at the engine's defaults (alpha 0.75, relative scores), that
    /// pass `filter`.
    async fn hybrid(
        &self,
        text: &str,
        vector: &[f32],
        filter: Filter,
        limit: usize,
        knob: Knob,
    ) -> Result<Vec<u64>>;
    /// The best `limit` rows for the words of `text` alone that pass
    /// `filter`, with their keyword scores.
    async fn keyword(&self, text: &str, filter: Filter, limit: usize) -> Result<Vec<(u64, f32)>>;
    /// A search of the empty collection, as the measured searches are
    /// asked but with nothing to score.
    async fn floor(&self, vector: &[f32]) -> Result<()>;
    /// The engine's settings in effect, read back from it.
    async fn settings(&self) -> Result<Value>;
    /// How the engine holds the rows, where it reports that: read once the
    /// writes settle, and in the settings after measuring.
    async fn layout(&self) -> Result<Value> {
        Ok(Value::Null)
    }
}

/// The ids of the objects a GraphQL search found.
fn ids(found: &[Value]) -> Result<Vec<u64>> {
    found
        .iter()
        .map(|object| id_of(object["_additional"]["id"].as_str().unwrap_or_default()))
        .collect()
}

/// At most `n` bytes of `text`, cut at a character.
fn cut(text: &str, n: usize) -> &str {
    let mut end = n.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(600))
        .pool_max_idle_per_host(256)
        .build()?)
}

/// A request the engine turned away as too busy (429 or 503), rather than
/// failed: counted in a burst, not taken as the run failing.
#[derive(Debug, thiserror::Error)]
#[error("{what}: refused as busy, {status}")]
pub struct Refused {
    pub what: String,
    pub status: reqwest::StatusCode,
}

/// A GraphQL answer's errors: one that says 429 is the engine turning the
/// query away as busy, which Weaviate reports inside a 200.
pub fn graphql_answered(answer: &Value) -> Result<()> {
    let Some(errors) = answer.get("errors") else {
        return Ok(());
    };
    let busy = errors
        .as_array()
        .into_iter()
        .flatten()
        .any(|error| error["message"].as_str().is_some_and(|m| m.contains("429")));
    if busy {
        return Err(Refused {
            what: format!("GraphQL: {errors}"),
            status: reqwest::StatusCode::TOO_MANY_REQUESTS,
        }
        .into());
    }
    eyre::bail!("GraphQL: {errors}")
}

/// Whether `error` is an engine turning a request away as busy.
pub fn is_refused(error: &eyre::Report) -> bool {
    error.downcast_ref::<Refused>().is_some()
}

/// How long rows may go on being refused with none accepted before the load
/// is given up. Longer than the minute `write_memories` allows on purpose: a
/// node whose flushes keep failing waits up to 64 s (at its default backoff)
/// before the next, and refuses writes meanwhile once its backlog is full.
pub(crate) const STALLED_AFTER: Duration = Duration::from_secs(300);

/// How long a write turned away as busy (429 or 503) asks to be waited
/// before it is sent again; `None` if it was not turned away.
fn retry_after(response: &reqwest::Response) -> Option<Duration> {
    let status = response.status();
    if status != reqwest::StatusCode::TOO_MANY_REQUESTS
        && status != reqwest::StatusCode::SERVICE_UNAVAILABLE
    {
        return None;
    }
    let seconds = response
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .unwrap_or(1);
    Some(Duration::from_secs(seconds.clamp(1, 30)))
}

async fn answered(response: reqwest::Response, what: &str) -> Result<Value> {
    let status = response.status();
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status == reqwest::StatusCode::SERVICE_UNAVAILABLE
    {
        return Err(Refused {
            what: what.into(),
            status,
        }
        .into());
    }
    let text = response.text().await?;
    ensure!(
        status.is_success(),
        "{what}: {status}: {}",
        cut(&text, 2000)
    );
    if text.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_str(&text).wrap_err_with(|| format!("{what}: {}", cut(&text, 500)))
}

pub struct Vellev {
    url: String,
    metrics: String,
    key: String,
    tenant: String,
    http: reqwest::Client,
    /// Row batches the node has accepted: what says a load still moves.
    accepted: AtomicU64,
    stalled_after: Duration,
    /// The node's last answer turning rows away and when it came, for an
    /// error reported by something that gave up on a load before the load
    /// did.
    refusal: Mutex<Option<(Instant, String)>>,
}

impl Vellev {
    pub fn new(url: &str, metrics: &str, key: &str, tenant: &str) -> Result<Vellev> {
        Ok(Vellev {
            url: url.trim_end_matches('/').into(),
            metrics: metrics.trim_end_matches('/').into(),
            key: key.into(),
            tenant: tenant.into(),
            http: client()?,
            accepted: AtomicU64::new(0),
            stalled_after: STALLED_AFTER,
            refusal: Mutex::new(None),
        })
    }

    /// The node's last refusal of rows and how long ago it was, as the end
    /// of an error's message; empty if it has refused none. It may be older
    /// than what is wrong now, hence the age.
    pub(crate) fn last_refusal(&self) -> String {
        let refusal = self.refusal.lock().unwrap_or_else(PoisonError::into_inner);
        refusal.as_ref().map_or_else(String::new, |(at, refusal)| {
            let age = at.elapsed().as_secs();
            format!("; the node's last refusal of rows ({age} s ago): {refusal}")
        })
    }

    /// A key that reaches this tenant alone, issued by the admin key this
    /// was made with. Its secret is the only place it is shown.
    pub async fn issue_key(&self) -> Result<String> {
        let path = format!("/v1/tenants/{}/keys", self.tenant);
        let issued = self.call(reqwest::Method::POST, &path, None).await?;
        let key = issued["key"]
            .as_str()
            .ok_or_else(|| eyre!("no key in the answer to {path}"))?;
        Ok(key.to_string())
    }

    /// The same node and tenant, reached with `key`.
    pub fn with_key(&self, key: &str) -> Result<Vellev> {
        Vellev::new(&self.url, &self.metrics, key, &self.tenant)
    }

    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value> {
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.url))
            .bearer_auth(&self.key);
        if let Some(body) = body {
            request = request.json(body);
        }
        answered(request.send().await?, path).await
    }

    fn filter(filter: Filter) -> Value {
        let mut all = vec![json!({"eq": {"property": "deleted", "value": false}})];
        if let Some(below) = filter.bucket_below {
            all.push(json!({"lt": {"property": "bucket", "value": below}}));
        }
        if let Some(owner) = filter.owner {
            all.push(json!({"eq": {"property": "owner", "value": owner}}));
        }
        json!({ "and": all })
    }

    async fn create_named(&self, name: &str, dimensions: usize) -> Result<()> {
        let schema = json!({
            "name": name,
            "properties": [
                {"name": "text", "data_type": "text", "searchable": true, "filterable": false},
                {"name": "bucket", "data_type": "int"},
                {"name": "owner", "data_type": "int"},
                {"name": "deleted", "data_type": "bool"},
            ],
            "embedding": {"provider": "none", "model": "client", "dimensions": dimensions},
            "distance": "cosine",
        });
        let path = format!("/v1/tenants/{}/collections/{name}", self.tenant);
        self.call(reqwest::Method::PUT, &path, Some(&schema))
            .await?;
        Ok(())
    }

    /// The collection the node embeds itself, with its own local model
    /// (the node's default), for F5's recheck: what is put in it costs the
    /// node's cores what an embedding does.
    pub async fn create_memories(&self) -> Result<()> {
        let schema = json!({
            "name": MEMORIES,
            "properties": [
                {"name": "text", "data_type": "text", "searchable": true, "filterable": false},
            ],
            "embedding": {
                "provider": "local",
                "model": "BAAI/bge-base-en-v1.5",
                "dimensions": DIMENSIONS,
                "properties": ["text"],
            },
            "distance": "cosine",
        });
        let path = format!("/v1/tenants/{}/collections/{MEMORIES}", self.tenant);
        self.call(reqwest::Method::PUT, &path, Some(&schema))
            .await?;
        Ok(())
    }

    /// Put objects with text and no vector in the collection the node
    /// embeds: the answer comes when they are written, embedded.
    pub async fn write_memories(&self, texts: &[(u64, String)]) -> Result<()> {
        let changes: Vec<Value> = texts
            .iter()
            .map(|(id, text)| {
                json!({
                    "op": "upsert",
                    "collection": MEMORIES,
                    "id": uuid_of(*id),
                    "properties": {"text": text},
                })
            })
            .collect();
        let path = format!("/v1/tenants/{}/changes", self.tenant);
        // Shed writes are tried again, for a minute at most: a node that
        // keeps shedding is a finding, not something to wait out.
        let mut waited = Duration::ZERO;
        loop {
            let response = self
                .http
                .post(format!("{}{path}", self.url))
                .bearer_auth(&self.key)
                .json(&json!({ "changes": changes }))
                .send()
                .await?;
            if let Some(wait) = retry_after(&response) {
                waited += wait;
                ensure!(
                    waited <= Duration::from_secs(60),
                    "the node kept turning the writes of the collection it embeds away for over a minute"
                );
                tokio::time::sleep(wait).await;
                continue;
            }
            let written = answered(response, &path).await?;
            let refused = written["outcomes"]
                .as_array()
                .ok_or_else(|| eyre!("no outcomes: {written}"))?
                .iter()
                .filter(|outcome| outcome["outcome"] != "applied")
                .count();
            ensure!(refused == 0, "{refused} objects not applied: {written}");
            return Ok(());
        }
    }

    async fn nearest_in(
        &self,
        name: &str,
        vector: &[f32],
        filter: Filter,
        limit: usize,
        knob: Knob,
    ) -> Result<Vec<u64>> {
        let mut body = json!({
            "vector": vector,
            "limit": limit,
            "filter": Vellev::filter(filter),
        });
        match knob {
            Knob::VellevDefault => {}
            Knob::Oversample(n) => body["oversample"] = json!(n),
            other => bail!("vellev has no knob {other:?}"),
        }
        let path = format!("/v1/tenants/{}/collections/{name}/nearest", self.tenant);
        let answer = self.call(reqwest::Method::POST, &path, Some(&body)).await?;
        ensure!(
            answer.get("degraded").is_none(),
            "a degraded answer: {answer}"
        );
        answer["results"]
            .as_array()
            .ok_or_else(|| eyre!("no results: {answer}"))?
            .iter()
            .map(|result| id_of(result["id"].as_str().unwrap_or_default()))
            .collect()
    }

    /// The node's metrics, as Prometheus text.
    pub async fn metrics(&self) -> Result<String> {
        let response = self
            .http
            .get(format!("{}/metrics", self.metrics))
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "metrics: {}",
            response.status()
        );
        Ok(response.text().await?)
    }

    /// Fail unless the node runs its Tokio workers and its Rayon pool on
    /// `cpus` threads each, as the run set them (§2).
    pub fn threads_as_set(metrics: &str, cpus: u32) -> Result<()> {
        for pool in ["tokio_workers", "rayon"] {
            let threads = Vellev::sample(metrics, &format!("vellev_threads{{pool=\"{pool}\"}}"));
            ensure!(
                threads == Some(f64::from(cpus)),
                "vellev's {pool} threads are {threads:?}, not the {cpus} set"
            );
        }
        Ok(())
    }

    /// The segments the node's tenants hold, as /metrics reports them: how
    /// many, and their rows, with a clustered index and without.
    pub fn segments(metrics: &str) -> Value {
        let read = |name: &str, index: &str| {
            Vellev::sample(metrics, &format!("{name}{{index=\"{index}\"}}"))
        };
        json!({
            "clustered": read("vellev_segments", "clustered"),
            "clustered_rows": read("vellev_segment_rows", "clustered"),
            "plain": read("vellev_segments", "plain"),
            "plain_rows": read("vellev_segment_rows", "plain"),
        })
    }

    /// Fail unless the segments read after measuring are those read once
    /// the writes settled: a flush or merge in between would have the
    /// answers come from more than one layout, and the layout reported
    /// would not be the one measured. Counts the node did not report fail
    /// too: missing both times is not unchanged.
    pub fn same_segments(settled: &Value, measured: &Value) -> Result<()> {
        for count in ["clustered", "clustered_rows", "plain", "plain_rows"] {
            ensure!(
                settled[count].is_number() && measured[count].is_number(),
                "vellev did not report its segments' {count} (settled {settled}, measured {measured})"
            );
        }
        ensure!(
            settled == measured,
            "vellev's segments changed while it was measured: {settled} once settled, {measured} after"
        );
        Ok(())
    }

    /// A sample of the metrics, as `name{labels} value`.
    pub fn sample(text: &str, name: &str) -> Option<f64> {
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
            .and_then(|value| value.trim().parse().ok())
    }
}

#[async_trait]
impl Engine for Vellev {
    fn name(&self) -> &'static str {
        "vellev"
    }

    async fn create(&self, dimensions: usize) -> Result<()> {
        let tenant = format!("/v1/tenants/{}", self.tenant);
        self.call(reqwest::Method::PUT, &tenant, None).await?;
        for name in [COLLECTION, FLOOR] {
            self.create_named(name, dimensions).await?;
        }
        Ok(())
    }

    async fn load(&self, rows: &[Row]) -> Result<()> {
        let changes: Vec<Value> = rows
            .iter()
            .map(|row| {
                json!({
                    "op": "upsert",
                    "collection": COLLECTION,
                    "id": uuid_of(row.id),
                    "properties": {"text": row.text, "bucket": row.bucket, "owner": row.owner, "deleted": row.deleted},
                    "vector": row.vector,
                })
            })
            .collect();
        let path = format!("/v1/tenants/{}/changes", self.tenant);
        // A write refused while flushes catch up says when to try again. A
        // slow load is waited out, but not one that has stopped: the time
        // counted runs from this batch's first refusal since any batch was
        // last accepted, itself or another in flight beside it.
        let mut stalled_since = None;
        let mut accepted = self.accepted.load(Ordering::Relaxed);
        loop {
            let response = self
                .http
                .post(format!("{}{path}", self.url))
                .bearer_auth(&self.key)
                .json(&json!({ "changes": changes }))
                .send()
                .await?;
            if let Some(wait) = retry_after(&response) {
                // The node's own words say why it refuses.
                let status = response.status();
                let why = response.text().await.unwrap_or_default();
                let refusal = format!("{status}: {}", cut(&why, 2000));
                *self.refusal.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some((Instant::now(), refusal.clone()));
                let now = self.accepted.load(Ordering::Relaxed);
                if now != accepted {
                    (accepted, stalled_since) = (now, None);
                }
                if stalled_since.get_or_insert_with(Instant::now).elapsed() > self.stalled_after {
                    bail!(
                        "the node accepted no rows while this batch was turned away for over {:?}; its last answer: {refusal}",
                        self.stalled_after
                    );
                }
                tokio::time::sleep(wait).await;
                continue;
            }
            let written = answered(response, &path).await?;
            let refused = written["outcomes"]
                .as_array()
                .ok_or_else(|| eyre!("no outcomes: {written}"))?
                .iter()
                .filter(|outcome| outcome["outcome"] != "applied")
                .count();
            ensure!(refused == 0, "{refused} rows not applied: {written}");
            self.accepted.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
    }

    async fn settled(&self) -> Result<bool> {
        let text = self.metrics().await?;
        let unsettled = Vellev::sample(&text, "vellev_tenants_unsettled")
            .ok_or_else(|| eyre!("the node reports no vellev_tenants_unsettled"))?;
        Ok(unsettled == 0.0)
    }

    fn points(&self, _limit: usize) -> Vec<Knob> {
        std::iter::once(Knob::VellevDefault)
            .chain(OVERSAMPLES.iter().map(|&n| Knob::Oversample(n)))
            .collect()
    }

    async fn set(&self, _knob: Knob) -> Result<()> {
        Ok(())
    }

    async fn nearest(
        &self,
        vector: &[f32],
        filter: Filter,
        limit: usize,
        knob: Knob,
    ) -> Result<Vec<u64>> {
        self.nearest_in(COLLECTION, vector, filter, limit, knob)
            .await
    }

    async fn hybrid(
        &self,
        text: &str,
        vector: &[f32],
        filter: Filter,
        limit: usize,
        knob: Knob,
    ) -> Result<Vec<u64>> {
        let mut body = json!({
            "text": text,
            "vector": vector,
            "limit": limit,
            "filter": Vellev::filter(filter),
        });
        match knob {
            Knob::VellevDefault => {}
            Knob::Oversample(n) => body["oversample"] = json!(n),
            other => bail!("vellev has no knob {other:?}"),
        }
        let path = format!(
            "/v1/tenants/{}/collections/{COLLECTION}/hybrid",
            self.tenant
        );
        let answer = self.call(reqwest::Method::POST, &path, Some(&body)).await?;
        ensure!(
            answer.get("degraded").is_none(),
            "a degraded answer: {answer}"
        );
        answer["results"]
            .as_array()
            .ok_or_else(|| eyre!("no results: {answer}"))?
            .iter()
            .map(|result| id_of(result["id"].as_str().unwrap_or_default()))
            .collect()
    }

    async fn keyword(&self, text: &str, filter: Filter, limit: usize) -> Result<Vec<(u64, f32)>> {
        let body = json!({ "text": text, "limit": limit, "filter": Vellev::filter(filter) });
        let path = format!(
            "/v1/tenants/{}/collections/{COLLECTION}/keyword",
            self.tenant
        );
        let answer = self.call(reqwest::Method::POST, &path, Some(&body)).await?;
        answer["results"]
            .as_array()
            .ok_or_else(|| eyre!("no results: {answer}"))?
            .iter()
            .map(|result| {
                let score = result["keyword"]
                    .as_f64()
                    .ok_or_else(|| eyre!("a keyword result with no score: {result}"))?;
                Ok((
                    id_of(result["id"].as_str().unwrap_or_default())?,
                    score as f32,
                ))
            })
            .collect()
    }

    async fn floor(&self, vector: &[f32]) -> Result<()> {
        let broad = Filter::of(crate::fixture::Case::Broad, 0);
        let found = self
            .nearest_in(FLOOR, vector, broad, 10, Knob::VellevDefault)
            .await?;
        ensure!(found.is_empty(), "the empty collection answered {found:?}");
        Ok(())
    }

    async fn layout(&self) -> Result<Value> {
        Ok(Vellev::segments(&self.metrics().await?))
    }

    async fn settings(&self) -> Result<Value> {
        let path = format!("/v1/tenants/{}/collections/{COLLECTION}", self.tenant);
        let schema = self.call(reqwest::Method::GET, &path, None).await?;
        let limits = self.call(reqwest::Method::GET, "/v1/limits", None).await?;
        let metrics = self.metrics().await?;
        let threads =
            |pool: &str| Vellev::sample(&metrics, &format!("vellev_threads{{pool=\"{pool}\"}}"));
        Ok(json!({
            "schema": schema,
            "limits": limits,
            "threads": {
                "tokio_workers": threads("tokio_workers"),
                "rayon": threads("rayon"),
                "reads_at_once": Vellev::sample(&metrics, "vellev_reads_at_once"),
            },
            "default_oversample": "the node's own, no oversample asked",
            "segments": Vellev::segments(&metrics),
        }))
    }
}

pub struct Weaviate {
    url: String,
    http: reqwest::Client,
    /// The class's vector index settings, as made.
    index: Value,
}

impl Weaviate {
    /// `index` is the class's `vectorIndexConfig` as made: `{}` for
    /// Weaviate's defaults, or the tuned build's.
    pub fn new(url: &str, index: Value) -> Result<Weaviate> {
        Ok(Weaviate {
            url: url.trim_end_matches('/').into(),
            http: client()?,
            index,
        })
    }

    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value> {
        let mut request = self.http.request(method, format!("{}{path}", self.url));
        if let Some(body) = body {
            request = request.json(body);
        }
        answered(request.send().await?, path).await
    }

    fn filter(filter: Filter) -> String {
        let mut all =
            vec![r#"{path: ["deleted"], operator: Equal, valueBoolean: false}"#.to_string()];
        if let Some(below) = filter.bucket_below {
            all.push(format!(
                r#"{{path: ["bucket"], operator: LessThan, valueInt: {below}}}"#
            ));
        }
        if let Some(owner) = filter.owner {
            all.push(format!(
                r#"{{path: ["owner"], operator: Equal, valueInt: {owner}}}"#
            ));
        }
        format!("{{operator: And, operands: [{}]}}", all.join(", "))
    }

    /// Whether every shard of the passages has nothing queued to index,
    /// as `/v1/nodes?output=verbose` says. A shard that does not say is an
    /// error, not settled: a renamed field must not pass as an empty queue.
    pub fn shards_settled(nodes: &Value) -> Result<bool> {
        let shards: Vec<&Value> = nodes["nodes"]
            .as_array()
            .ok_or_else(|| eyre!("nodes: {nodes}"))?
            .iter()
            .flat_map(|node| node["shards"].as_array().into_iter().flatten())
            .filter(|shard| shard["class"] == COLLECTION)
            .collect();
        ensure!(!shards.is_empty(), "no shard of {COLLECTION}: {nodes}");
        let mut settled = true;
        for shard in shards {
            let queued = shard["vectorQueueLength"]
                .as_u64()
                .ok_or_else(|| eyre!("a shard with no vectorQueueLength: {shard}"))?;
            let status = shard["vectorIndexingStatus"]
                .as_str()
                .ok_or_else(|| eyre!("a shard with no vectorIndexingStatus: {shard}"))?;
            settled &= queued == 0 && status == "READY";
        }
        Ok(settled)
    }

    async fn create_named(&self, name: &str) -> Result<()> {
        let mut index = self.index.clone();
        index["distance"] = json!("cosine");
        let class = json!({
            "class": name,
            "vectorizer": "none",
            "vectorIndexType": "hnsw",
            "vectorIndexConfig": index,
            "properties": [
                {"name": "text", "dataType": ["text"], "tokenization": "word", "indexSearchable": true, "indexFilterable": false},
                {"name": "bucket", "dataType": ["int"], "indexFilterable": true},
                {"name": "owner", "dataType": ["int"], "indexFilterable": true},
                {"name": "deleted", "dataType": ["boolean"], "indexFilterable": true},
            ],
        });
        self.call(reqwest::Method::POST, "/v1/schema", Some(&class))
            .await?;
        Ok(())
    }

    /// The objects of `name` that the GraphQL `query` found.
    async fn get(&self, name: &str, query: &str) -> Result<Vec<Value>> {
        let mut answer = self
            .call(
                reqwest::Method::POST,
                "/v1/graphql",
                Some(&json!({ "query": query })),
            )
            .await?;
        graphql_answered(&answer)?;
        match answer.pointer_mut(&format!("/data/Get/{name}")) {
            Some(Value::Array(found)) => Ok(std::mem::take(found)),
            _ => bail!("no results: {answer}"),
        }
    }

    async fn nearest_in(
        &self,
        name: &str,
        vector: &[f32],
        filter: Filter,
        limit: usize,
    ) -> Result<Vec<u64>> {
        let vector: Vec<String> = vector.iter().map(f32::to_string).collect();
        let query = format!(
            "{{ Get {{ {name}(nearVector: {{vector: [{}]}}, limit: {limit}, where: {}) {{ text bucket owner deleted _additional {{ id }} }} }} }}",
            vector.join(","),
            Weaviate::filter(filter),
        );
        ids(&self.get(name, &query).await?)
    }
}

#[async_trait]
impl Engine for Weaviate {
    fn name(&self) -> &'static str {
        "weaviate"
    }

    /// Weaviate takes a class's dimensions from its first vector.
    async fn create(&self, _dimensions: usize) -> Result<()> {
        for name in [COLLECTION, FLOOR] {
            self.create_named(name).await?;
        }
        Ok(())
    }

    async fn load(&self, rows: &[Row]) -> Result<()> {
        let objects: Vec<Value> = rows
            .iter()
            .map(|row| {
                json!({
                    "class": COLLECTION,
                    "id": uuid_of(row.id),
                    "properties": {"text": row.text, "bucket": row.bucket, "owner": row.owner, "deleted": row.deleted},
                    "vector": row.vector,
                })
            })
            .collect();
        let answer = self
            .call(
                reqwest::Method::POST,
                "/v1/batch/objects",
                Some(&json!({ "objects": objects })),
            )
            .await?;
        let failed: Vec<&Value> = answer
            .as_array()
            .ok_or_else(|| eyre!("batch: {answer}"))?
            .iter()
            .filter(|object| !object["result"]["errors"].is_null())
            .collect();
        ensure!(
            failed.is_empty(),
            "{} objects refused: {}",
            failed.len(),
            failed[0]
        );
        Ok(())
    }

    async fn settled(&self) -> Result<bool> {
        let nodes = self
            .call(reqwest::Method::GET, "/v1/nodes?output=verbose", None)
            .await?;
        Weaviate::shards_settled(&nodes)
    }

    fn points(&self, limit: usize) -> Vec<Knob> {
        let mut points = vec![Knob::WeaviateDynamic];
        for ef in EFS {
            let raised = Knob::Ef(ef.max(limit as u32));
            if !points.contains(&raised) {
                points.push(raised);
            }
        }
        points
    }

    async fn set(&self, knob: Knob) -> Result<()> {
        let ef: i64 = match knob {
            Knob::WeaviateDynamic => -1,
            Knob::Ef(n) => i64::from(n),
            other => bail!("Weaviate has no knob {other:?}"),
        };
        let path = format!("/v1/schema/{COLLECTION}");
        let mut class = self.call(reqwest::Method::GET, &path, None).await?;
        class["vectorIndexConfig"]["ef"] = json!(ef);
        self.call(reqwest::Method::PUT, &path, Some(&class)).await?;
        let read = self.call(reqwest::Method::GET, &path, None).await?;
        ensure!(
            read["vectorIndexConfig"]["ef"] == json!(ef),
            "ef did not take: {read}"
        );
        Ok(())
    }

    async fn nearest(
        &self,
        vector: &[f32],
        filter: Filter,
        limit: usize,
        _knob: Knob,
    ) -> Result<Vec<u64>> {
        self.nearest_in(COLLECTION, vector, filter, limit).await
    }

    async fn hybrid(
        &self,
        text: &str,
        vector: &[f32],
        filter: Filter,
        limit: usize,
        _knob: Knob,
    ) -> Result<Vec<u64>> {
        let vector: Vec<String> = vector.iter().map(f32::to_string).collect();
        let query = format!(
            "{{ Get {{ {COLLECTION}(hybrid: {{query: {}, vector: [{}], alpha: 0.75, fusionType: relativeScoreFusion}}, limit: {limit}, where: {}) {{ text bucket owner deleted _additional {{ id }} }} }} }}",
            serde_json::to_string(text)?,
            vector.join(","),
            Weaviate::filter(filter),
        );
        ids(&self.get(COLLECTION, &query).await?)
    }

    async fn keyword(&self, text: &str, filter: Filter, limit: usize) -> Result<Vec<(u64, f32)>> {
        let query = format!(
            "{{ Get {{ {COLLECTION}(bm25: {{query: {}, properties: [\"text\"]}}, limit: {limit}, where: {}) {{ text bucket owner deleted _additional {{ id score }} }} }} }}",
            serde_json::to_string(text)?,
            Weaviate::filter(filter),
        );
        self.get(COLLECTION, &query)
            .await?
            .iter()
            .map(|result| {
                let score = result["_additional"]["score"]
                    .as_str()
                    .and_then(|score| score.parse::<f32>().ok())
                    .ok_or_else(|| eyre!("a keyword result with no score: {result}"))?;
                Ok((
                    id_of(result["_additional"]["id"].as_str().unwrap_or_default())?,
                    score,
                ))
            })
            .collect()
    }

    async fn floor(&self, vector: &[f32]) -> Result<()> {
        let broad = Filter::of(crate::fixture::Case::Broad, 0);
        let found = self.nearest_in(FLOOR, vector, broad, 10).await?;
        ensure!(found.is_empty(), "the empty class answered {found:?}");
        Ok(())
    }

    async fn settings(&self) -> Result<Value> {
        let class = self
            .call(
                reqwest::Method::GET,
                &format!("/v1/schema/{COLLECTION}"),
                None,
            )
            .await?;
        let meta = self.call(reqwest::Method::GET, "/v1/meta", None).await?;
        Ok(json!({ "class": class, "meta": meta }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weaviate_ef_is_raised_to_the_limit_and_each_point_measured_once() {
        let weaviate = Weaviate::new("http://x", json!({})).unwrap();
        let at_100 = weaviate.points(100);
        assert_eq!(at_100[0], Knob::WeaviateDynamic);
        assert_eq!(
            at_100[1..],
            [
                Knob::Ef(100),
                Knob::Ef(128),
                Knob::Ef(192),
                Knob::Ef(256),
                Knob::Ef(512)
            ]
        );
        assert_eq!(weaviate.points(10).len(), 1 + EFS.len());
    }

    #[test]
    fn both_engines_filter_deleted_rows_in_every_case() {
        let filter = Filter {
            bucket_below: Some(10),
            owner: Some(3),
        };
        let vellev = Vellev::filter(filter).to_string();
        assert!(
            vellev.contains(r#"{"eq":{"property":"deleted","value":false}}"#),
            "{vellev}"
        );
        assert!(
            vellev.contains(r#"{"lt":{"property":"bucket","value":10}}"#),
            "{vellev}"
        );
        assert!(
            vellev.contains(r#"{"eq":{"property":"owner","value":3}}"#),
            "{vellev}"
        );
        let weaviate = Weaviate::filter(filter);
        assert!(weaviate.contains(r#"{path: ["deleted"], operator: Equal, valueBoolean: false}"#));
        assert!(weaviate.contains(r#"{path: ["bucket"], operator: LessThan, valueInt: 10}"#));
        assert!(weaviate.contains(r#"{path: ["owner"], operator: Equal, valueInt: 3}"#));
    }

    #[test]
    fn a_weaviate_shard_that_does_not_say_its_queue_is_an_error_not_settled() {
        let nodes = |shard: Value| json!({"nodes": [{"shards": [shard]}]});
        let ready =
            json!({"class": COLLECTION, "vectorQueueLength": 0, "vectorIndexingStatus": "READY"});
        assert!(Weaviate::shards_settled(&nodes(ready)).unwrap());
        let queued = json!({"class": COLLECTION, "vectorQueueLength": 3, "vectorIndexingStatus": "INDEXING"});
        assert!(!Weaviate::shards_settled(&nodes(queued)).unwrap());
        let silent = json!({"class": COLLECTION, "vectorIndexingStatus": "READY"});
        assert!(Weaviate::shards_settled(&nodes(silent)).is_err());
        let no_status = json!({"class": COLLECTION, "vectorQueueLength": 0});
        assert!(Weaviate::shards_settled(&nodes(no_status)).is_err());
        let other =
            json!({"class": FLOOR, "vectorQueueLength": 0, "vectorIndexingStatus": "READY"});
        assert!(
            Weaviate::shards_settled(&nodes(other)).is_err(),
            "no shard of the passages"
        );
    }

    #[test]
    fn vellevs_threads_must_be_as_set() {
        let text = "vellev_threads{pool=\"tokio_workers\"} 3\nvellev_threads{pool=\"rayon\"} 3\n";
        assert!(Vellev::threads_as_set(text, 3).is_ok());
        assert!(Vellev::threads_as_set(text, 4).is_err());
        let rayon_off =
            "vellev_threads{pool=\"tokio_workers\"} 3\nvellev_threads{pool=\"rayon\"} 4\n";
        assert!(Vellev::threads_as_set(rayon_off, 3).is_err());
        assert!(
            Vellev::threads_as_set("", 3).is_err(),
            "unreported is not as set"
        );
    }

    #[test]
    fn a_graphql_429_is_a_refusal_and_any_other_error_a_failure() {
        let busy = json!({"errors": [{"message": "429 Too many requests", "path": ["Get"]}]});
        assert!(is_refused(&graphql_answered(&busy).unwrap_err()));
        let broken = json!({"errors": [{"message": "no such class"}]});
        let error = graphql_answered(&broken).unwrap_err();
        assert!(!is_refused(&error));
        assert!(graphql_answered(&json!({"data": {}})).is_ok());
    }

    #[test]
    fn an_error_body_is_cut_at_a_character() {
        assert_eq!(cut("aé", 2), "a");
        assert_eq!(cut("abc", 10), "abc");
    }

    #[test]
    fn segments_are_read_by_their_index() {
        let text = "vellev_segments{index=\"clustered\"} 1\nvellev_segments{index=\"plain\"} 2\nvellev_segment_rows{index=\"clustered\"} 760000\nvellev_segment_rows{index=\"plain\"} 240000\n";
        assert_eq!(
            Vellev::segments(text),
            json!({"clustered": 1.0, "clustered_rows": 760000.0, "plain": 2.0, "plain_rows": 240000.0})
        );
        assert_eq!(
            Vellev::segments("")["clustered"],
            Value::Null,
            "unreported is not none"
        );
    }

    #[test]
    fn the_segments_measured_are_the_segments_settled() {
        let settled = json!({"clustered": 2.0, "clustered_rows": 912500.0, "plain": 1.0, "plain_rows": 87500.0});
        assert!(Vellev::same_segments(&settled, &settled.clone()).is_ok());
        for changed in [
            json!({"clustered": 2.0, "clustered_rows": 912500.0, "plain": 2.0, "plain_rows": 87500.0}),
            json!({"clustered": 2.0, "clustered_rows": 943000.0, "plain": 1.0, "plain_rows": 87500.0}),
            json!({"clustered": 3.0, "clustered_rows": 912500.0, "plain": 1.0, "plain_rows": 87500.0}),
        ] {
            assert!(
                Vellev::same_segments(&settled, &changed).is_err(),
                "{changed} is not the layout settled"
            );
        }
        // A count the node did not report is not taken as unchanged, even
        // when it is missing both times.
        let unreported =
            json!({"clustered": null, "clustered_rows": null, "plain": null, "plain_rows": null});
        assert!(Vellev::same_segments(&unreported, &unreported.clone()).is_err());
        assert!(Vellev::same_segments(&settled, &unreported).is_err());
    }

    #[test]
    fn a_metric_is_read_by_its_whole_name() {
        let text = "vellev_tenants_unsettled_x 4\nvellev_tenants_unsettled 0\nvellev_threads{pool=\"rayon\"} 3\n";
        assert_eq!(Vellev::sample(text, "vellev_tenants_unsettled"), Some(0.0));
        assert_eq!(
            Vellev::sample(text, "vellev_threads{pool=\"rayon\"}"),
            Some(3.0)
        );
    }

    /// A node that answers each row write as `refuses` says of its body:
    /// `busy`, to be tried again in a second, or all applied.
    async fn node(
        busy: axum::http::StatusCode,
        refuses: impl Fn(&str) -> bool + Clone + Send + Sync + 'static,
    ) -> Vellev {
        node_asking(busy, "1", refuses).await
    }

    /// `node`, asking for `retry_after` seconds before the next try.
    async fn node_asking(
        busy: axum::http::StatusCode,
        retry_after: &'static str,
        refuses: impl Fn(&str) -> bool + Clone + Send + Sync + 'static,
    ) -> Vellev {
        let app = axum::Router::new().fallback(move |body: String| async move {
            if refuses(&body) {
                (
                    busy,
                    [("retry-after", retry_after)],
                    r#"{"detail":"short of memory"}"#,
                )
            } else {
                (
                    axum::http::StatusCode::OK,
                    [("retry-after", "0")],
                    r#"{"outcomes":[{"outcome":"applied"}]}"#,
                )
            }
        });
        let url = serving(app).await;
        let mut vellev = Vellev::new(&url, &url, "key", "tenant").unwrap();
        vellev.stalled_after = Duration::from_secs(2);
        vellev
    }

    /// The address `app` is served at.
    async fn serving(app: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    /// A server that answers `answer` to a POST to `path` of exactly `asked`,
    /// and fails any other request.
    async fn answering(path: &str, asked: Value, answer: String) -> String {
        let route = axum::routing::post(move |body: String| {
            let (asked, answer) = (asked.clone(), answer.clone());
            async move {
                match serde_json::from_str::<Value>(&body).ok() == Some(asked) {
                    true => (axum::http::StatusCode::OK, answer),
                    false => (axum::http::StatusCode::BAD_REQUEST, body),
                }
            }
        });
        serving(axum::Router::new().route(path, route)).await
    }

    #[tokio::test]
    async fn each_engine_is_asked_for_words_alone_and_its_scores_are_read() {
        let owned = Filter::of(crate::fixture::Case::Owner, 4);
        let (first, second) = (uuid_of(7), uuid_of(3));
        let url = answering(
            "/v1/tenants/tenant/collections/Passages/keyword",
            json!({"text": "a fox", "limit": 10, "filter": Vellev::filter(owned)}),
            format!(
                r#"{{"results":[{{"id":"{first}","keyword":2.5}},{{"id":"{second}","keyword":1.5}}]}}"#
            ),
        )
        .await;
        let vellev = Vellev::new(&url, &url, "key", "tenant").unwrap();
        let found = vellev.keyword("a fox", owned, 10).await.unwrap();
        assert_eq!(found, [(7, 2.5), (3, 1.5)]);
        let query = format!(
            "{{ Get {{ Passages(bm25: {{query: \"a fox\", properties: [\"text\"]}}, limit: 10, where: {}) {{ text bucket owner deleted _additional {{ id score }} }} }} }}",
            Weaviate::filter(owned)
        );
        let url = answering(
            "/v1/graphql",
            json!({ "query": query }),
            format!(
                r#"{{"data":{{"Get":{{"Passages":[{{"_additional":{{"id":"{first}","score":"2.5"}}}},{{"_additional":{{"id":"{second}","score":"1.5"}}}}]}}}}}}"#
            ),
        )
        .await;
        let weaviate = Weaviate::new(&url, json!({})).unwrap();
        let found = weaviate.keyword("a fox", owned, 10).await.unwrap();
        assert_eq!(found, [(7, 2.5), (3, 1.5)]);
    }

    fn row(text: &str) -> Row {
        Row {
            id: 1,
            text: text.into(),
            bucket: 0,
            owner: 0,
            deleted: false,
            vector: vec![0.0],
        }
    }

    /// Refuses the first `times` writes of the row "waits".
    fn refuses_first(times: u64) -> impl Fn(&str) -> bool + Clone + Send + Sync + 'static {
        let asked = std::sync::Arc::new(AtomicU64::new(0));
        move |body: &str| body.contains("waits") && asked.fetch_add(1, Ordering::SeqCst) < times
    }

    #[tokio::test]
    async fn a_load_the_node_always_refuses_ends_naming_the_cause() {
        use axum::http::StatusCode;
        for busy in [
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::SERVICE_UNAVAILABLE,
        ] {
            let vellev = node(busy, |_| true).await;
            let rows = [row("waits")];
            let load = tokio::time::timeout(Duration::from_secs(20), vellev.load(&rows));
            let error = load.await.expect("the load did not end").unwrap_err();
            let said = error.to_string();
            assert!(said.contains(busy.as_str()), "{said}");
            assert!(said.contains("short of memory"), "{said}");
            let kept = vellev.last_refusal();
            assert!(kept.contains("short of memory"), "{kept}");
            assert!(kept.contains(" s ago)"), "{kept}");
        }
    }

    #[tokio::test]
    async fn a_load_refused_for_a_while_and_then_accepted_finishes() {
        let mut vellev = node(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            refuses_first(2),
        )
        .await;
        // Well past the two waits, so that a slow machine does not reach it.
        vellev.stalled_after = Duration::from_secs(10);
        vellev.load(&[row("waits")]).await.unwrap();
    }

    /// The limit is on the time refused, not on the waits asked for: one
    /// wait longer than it is sat out, and the write then goes in.
    #[tokio::test]
    async fn a_load_asked_to_wait_longer_than_the_limit_is_not_given_up_at_once() {
        let busy = axum::http::StatusCode::TOO_MANY_REQUESTS;
        let vellev = node_asking(busy, "3", refuses_first(1)).await;
        vellev.load(&[row("waits")]).await.unwrap();
        // The refusal kept is as old as the wait that followed it, at least.
        let kept = vellev.last_refusal();
        let age = kept
            .split_once('(')
            .and_then(|(_, rest)| rest.split_once(" s ago)"))
            .and_then(|(age, _)| age.parse::<u64>().ok());
        assert!(age.is_some_and(|age| age >= 3), "{kept}");
    }

    /// One batch is refused for longer than the limit while others go in.
    #[tokio::test]
    async fn a_load_that_still_moves_is_not_given_up() {
        let mut vellev = node(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            refuses_first(8),
        )
        .await;
        // Eight waits of a second run past it; one gap between two batches
        // accepted does not come near it.
        vellev.stalled_after = Duration::from_secs(5);
        let (waits, goes) = ([row("waits")], [row("goes")]);
        let done = std::sync::atomic::AtomicBool::new(false);
        let waiting = async {
            let loaded = vellev.load(&waits).await;
            done.store(true, Ordering::SeqCst);
            loaded
        };
        let others = async {
            while !done.load(Ordering::SeqCst) {
                vellev.load(&goes).await?;
                tokio::time::sleep(Duration::from_millis(400)).await;
            }
            eyre::Ok(())
        };
        tokio::try_join!(waiting, others).unwrap();
    }
}
