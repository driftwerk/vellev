#![allow(dead_code)]

pub mod signer;

use std::sync::Arc;
use std::time::Duration;

use object_store::memory::InMemory;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Notify};
use vellev::identity::IdentityKeys;
pub use vellev::memory::MemoryFiles;
use vellev::server::{App, Limits, Stopping};
use vellev_core::{NodeId, TenantId};
use vellev_embed::Embedders;
use vellev_node::{Node, OpeningHeld, Served as Tenants, Settings};
use vellev_storage::blobs::{Blobs, ObjectBlobs};
use vellev_storage::coordinator::{Clock, Coordinator, MemoryCoordinator};

pub const KEY: &str = "test-key";
pub const MAX_LIMIT: usize = 50;
pub const MAX_BODY: usize = 64 * 1024;
/// How many reads a node under test answers at once.
pub const READS: usize = 4;
/// How long a node stopped in a test waits at each wait of handing over:
/// longer than any test holds a request.
pub const STOP_WITHIN: Duration = Duration::from_secs(60);

/// How long a node holds a claim on a tenant's backups unless told
/// otherwise.
pub fn backup_claim() -> Duration {
    Settings::new(NodeId::generate("node")).backup_claim
}

pub fn memory() -> Arc<dyn Blobs> {
    Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))
}

/// The time of day, and however much further a test has moved it on.
#[derive(Debug, Default)]
struct Passing(std::sync::Mutex<Duration>);

impl Clock for Passing {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now() + *self.0.lock().unwrap()
    }
}

/// What the nodes of one cluster share.
#[derive(Clone)]
pub struct Cluster {
    clock: Arc<Passing>,
    coordinator: Arc<dyn Coordinator>,
    blobs: Arc<dyn Blobs>,
    /// The largest request body its nodes take.
    body: usize,
}

impl Cluster {
    pub fn new() -> Self {
        let clock = Arc::new(Passing::default());
        Self {
            body: MAX_BODY,
            coordinator: Arc::new(MemoryCoordinator::new(clock.clone())),
            clock,
            blobs: memory(),
        }
    }

    /// Nodes that take a request body of up to `body` bytes.
    pub fn taking(mut self, body: usize) -> Self {
        self.body = body;
        self
    }

    /// The same cluster as a node reaches it through another store.
    pub fn through(&self, blobs: Arc<dyn Blobs>) -> Self {
        Self {
            blobs,
            ..self.clone()
        }
    }

    /// The same cluster as a node reaches it through another coordinator.
    pub fn coordinated_through(&self, coordinator: Arc<dyn Coordinator>) -> Self {
        Self {
            coordinator,
            ..self.clone()
        }
    }

    /// The cluster's coordinator.
    pub fn coordinator(&self) -> Arc<dyn Coordinator> {
        self.coordinator.clone()
    }

    /// Have `passed` go by for the cluster's coordinator.
    pub fn pass(&self, passed: Duration) {
        *self.clock.0.lock().unwrap() += passed;
    }

    /// The store the cluster's tenants are kept in.
    pub fn blobs(&self) -> Arc<dyn Blobs> {
        self.blobs.clone()
    }

    /// Start a node and answer with a caller that holds its key.
    pub async fn serve(&self) -> Served {
        self.serve_embedding_through(&[]).await
    }

    /// As [`Self::serve`], with collections allowed to name these
    /// embedding endpoints.
    pub async fn serve_embedding_through(&self, urls: &[String]) -> Served {
        let served = self.unstarted(urls, None).await;
        served.app.start(served.node.clone());
        served
    }

    /// As [`Self::serve_embedding_through`], with its settings as `adjusted`
    /// makes them.
    pub async fn serve_embedding_adjusted(
        &self,
        urls: &[String],
        adjusted: impl FnOnce(Settings) -> Settings,
    ) -> Served {
        let served = self.unstarted_with(urls, None, &[], adjusted).await;
        served.app.start(served.node.clone());
        served
    }

    /// As [`Self::serve_embedding_through`], with the bearer token this
    /// node sends the endpoint at `url`.
    pub async fn serve_embedding_keyed(&self, url: &str, key: &str) -> Served {
        let embedding = vellev_embed::Settings {
            keys: [(url.to_string(), key.to_string())].into(),
            ..Default::default()
        };
        self.serve_embedding_with(url, embedding).await
    }

    /// A node that may embed through the endpoint at `url`, embedding as
    /// `embedding` says.
    pub async fn serve_embedding_with(
        &self,
        url: &str,
        embedding: vellev_embed::Settings,
    ) -> Served {
        self.serve_embedding_made(url, embedding, |app| app).await
    }

    /// As [`Self::serve_embedding_with`], its app as `made` makes it.
    pub async fn serve_embedding_made(
        &self,
        url: &str,
        embedding: vellev_embed::Settings,
        made: impl FnOnce(App) -> App,
    ) -> Served {
        let served = self
            .unstarted_as(
                &[url.to_string()],
                None,
                &[],
                embedding,
                |settings| settings,
                made,
            )
            .await;
        served.app.start(served.node.clone());
        served
    }

    /// A node that tells other nodes it can be reached at `address`
    /// rather than where it listens.
    pub async fn serve_advertising(&self, address: &str) -> Served {
        let served = self.unstarted(&[], Some(address)).await;
        served.app.start(served.node.clone());
        served
    }

    /// As [`Self::serve_advertising`], with collections allowed to name
    /// these embedding endpoints.
    pub async fn serve_advertising_embedding_through(
        &self,
        address: &str,
        urls: &[String],
    ) -> Served {
        let served = self.unstarted(urls, Some(address)).await;
        served.app.start(served.node.clone());
        served
    }

    /// A node that backs tenants up to `store` when it is asked to, and
    /// at no moment of its own choosing: so that a test has the backups
    /// it took and no other.
    pub async fn serve_backing_up_to(&self, store: Arc<dyn Blobs>) -> Served {
        let served = self
            .unstarted_with(&[], None, &[], |settings| Settings {
                backups: Some(store),
                backups_scheduled: false,
                ..settings
            })
            .await;
        assert!(served.app.serve_from(served.node.clone()));
        served
    }

    /// As [`Self::serve_backing_up_to`], started, and let raise the
    /// cluster's file format to `format`.
    pub async fn serve_backing_up_in_format(&self, store: Arc<dyn Blobs>, format: u16) -> Served {
        let served = self
            .unstarted_with(&[], None, &[], |settings| Settings {
                backups: Some(store),
                backups_scheduled: false,
                max_format: format,
                ..settings
            })
            .await;
        served.app.start(served.node.clone());
        served
    }

    /// A node started as one is run, that backs tenants up to `store` and
    /// purges those removed of its own accord, looking for either every
    /// few milliseconds.
    pub async fn serve_started_backing_up_to(&self, store: Arc<dyn Blobs>) -> Served {
        let often = Duration::from_millis(20);
        let served = self
            .unstarted_with(&[], None, &[], |settings| Settings {
                backups: Some(store),
                backups_looked_for_every: often,
                purges_looked_for_every: often,
                ..settings
            })
            .await;
        served.app.start(served.node.clone());
        served
    }

    /// As [`Self::serve_started_backing_up_to`], and shipping each commit to
    /// the same store as it is made.
    pub async fn serve_started_shipping_to(&self, store: Arc<dyn Blobs>) -> Served {
        let often = Duration::from_millis(20);
        let served = self
            .unstarted_with(&[], None, &[], |settings| Settings {
                backups: Some(store),
                backups_scheduled: false,
                shipping: true,
                ship_every: often,
                ship_begin_every: often,
                ..settings
            })
            .await;
        served.app.start(served.node.clone());
        served
    }

    /// A node limited to `queries` a second for each tenant.
    pub async fn serve_limited(&self, queries: f64) -> Served {
        self.serve_limited_embedding_through(queries, &[]).await
    }

    /// As [`Self::serve_limited`], with collections allowed to name these
    /// embedding endpoints.
    pub async fn serve_limited_embedding_through(&self, queries: f64, urls: &[String]) -> Served {
        let served = self
            .unstarted_with(urls, None, &[], |settings| Settings {
                queries_per_second: Some(queries),
                ..settings
            })
            .await;
        served.app.start(served.node.clone());
        served
    }

    /// A node whose tenants may hold about `bytes` in memory together.
    pub async fn serve_within_memory(&self, bytes: usize) -> Served {
        let served = self
            .unstarted_with(&[], None, &[], |settings| Settings {
                memory: Some(bytes),
                ..settings
            })
            .await;
        served.app.start(served.node.clone());
        served
    }

    /// A node that serves these tenants and no other, backing them up to
    /// `backups` if anywhere when it is asked to.
    pub async fn serve_serving(&self, tenants: &[&str], backups: Option<Arc<dyn Blobs>>) -> Served {
        let listed = tenants
            .iter()
            .map(|name| TenantId::new(*name).unwrap())
            .collect();
        let served = self
            .unstarted_with(&[], None, &[], |settings| Settings {
                served: Tenants::Only(listed),
                backups,
                backups_scheduled: false,
                ..settings
            })
            .await;
        served.app.start(served.node.clone());
        served
    }

    /// A node that trusts identity tokens signed by these keys, given as
    /// `KID=X`.
    pub async fn serve_trusting(&self, keys: &[String]) -> Served {
        let served = self
            .unstarted_with(&[], None, keys, |settings| settings)
            .await;
        served.app.start(served.node.clone());
        served
    }

    /// As [`Self::unstarted`], keeping marks of its database in the
    /// cluster's store.
    pub async fn unstarted_marking(&self) -> Served {
        let marks = Some(self.blobs.clone());
        self.unstarted_with(&[], None, &[], |settings| Settings { marks, ..settings })
            .await
    }

    /// A node that is listening but has not yet reached what it serves
    /// from.
    pub async fn unstarted(&self, urls: &[String], advertised: Option<&str>) -> Served {
        self.unstarted_with(urls, advertised, &[], |settings| settings)
            .await
    }

    /// As [`Self::unstarted`], of settings `adjusted`.
    pub async fn unstarted_with(
        &self,
        urls: &[String],
        advertised: Option<&str>,
        trusted: &[String],
        adjusted: impl FnOnce(Settings) -> Settings,
    ) -> Served {
        self.unstarted_as(
            urls,
            advertised,
            trusted,
            Default::default(),
            adjusted,
            |app| app,
        )
        .await
    }

    /// A node that reads the process's and its cgroup's memory from
    /// `files`, standing for Linux's.
    pub async fn serve_reading_memory_from(&self, files: MemoryFiles) -> Served {
        self.serve_made(|settings| settings, |app| app.reading_memory_from(files))
            .await
    }

    /// A node of settings `adjusted`, its app as `made` makes it, started
    /// as one is run: sweeping, warming and the rest.
    pub async fn serve_made(
        &self,
        adjusted: impl FnOnce(Settings) -> Settings,
        made: impl FnOnce(App) -> App,
    ) -> Served {
        let served = self
            .unstarted_as(&[], None, &[], Default::default(), adjusted, made)
            .await;
        served.app.start(served.node.clone());
        served
    }

    /// A node of settings `adjusted` that does nothing of its own accord:
    /// no sweeping, no warming, no backups. A test sweeps it when it will.
    pub async fn serve_unstarted_with(
        &self,
        adjusted: impl FnOnce(Settings) -> Settings,
    ) -> Served {
        let served = self.unstarted_with(&[], None, &[], adjusted).await;
        assert!(served.app.serve_from(served.node.clone()));
        served
    }

    async fn unstarted_as(
        &self,
        urls: &[String],
        advertised: Option<&str>,
        trusted: &[String],
        embedding: vellev_embed::Settings,
        adjusted: impl FnOnce(Settings) -> Settings,
        made: impl FnOnce(App) -> App,
    ) -> Served {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let node = Arc::new(Node::new(
            self.coordinator.clone(),
            self.blobs.clone(),
            Arc::new(Embedders::new(embedding)),
            adjusted(Settings {
                purge_after: Duration::ZERO,
                ..Settings::new(NodeId::reachable_at(advertised.unwrap_or(&url), "node"))
            }),
        ));
        let limits = Limits {
            results: MAX_LIMIT,
            body: self.body,
            embedding_urls: urls.into(),
            reads: READS,
            reads_wait: Duration::from_millis(50),
        };
        let app = made(
            App::new([KEY.to_string(), "second-key".to_string()].into(), limits)
                .trusting(IdentityKeys::parse(trusted).unwrap()),
        );
        let (stop, stopped) = oneshot::channel::<Stopping>();
        let hurry = Arc::new(Notify::new());
        let hurried = hurry.clone();
        let served = tokio::spawn(vellev::server::serve(
            listener,
            app.clone(),
            async { stopped.await.unwrap_or(Stopping::at_once(STOP_WITHIN)) },
            async move { hurried.notified().await },
            async {},
        ));
        Served {
            url,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap(),
            node,
            app,
            stop: Some(stop),
            hurry,
            served: Some(served),
        }
    }
}

pub struct Served {
    pub url: String,
    pub http: reqwest::Client,
    pub node: Arc<Node>,
    pub app: App,
    stop: Option<oneshot::Sender<Stopping>>,
    hurry: Arc<Notify>,
    served: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl Served {
    pub async fn new() -> Self {
        Cluster::new().serve().await
    }

    /// Send a request with the key, and answer with its status and body.
    pub async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        self.call_as(Some(KEY), method, path, body).await
    }

    pub async fn call_as(
        &self,
        key: Option<&str>,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        self.call_headed(key, method, path, body, &[]).await
    }

    /// As [`Self::call_as`], with these headers too.
    pub async fn call_headed(
        &self,
        key: Option<&str>,
        method: Method,
        path: &str,
        body: Option<Value>,
        headers: &[(&str, &str)],
    ) -> (StatusCode, Value) {
        let request = self.http.request(method, format!("{}{path}", self.url));
        let request = headers.iter().fold(request, |request, (name, value)| {
            request.header(*name, *value)
        });
        let request = key
            .into_iter()
            .fold(request, |request, key| request.bearer_auth(key));
        let request = body
            .into_iter()
            .fold(request, |request, body| request.json(&body));
        let response = request.send().await.unwrap();
        let status = response.status();
        let text = response.text().await.unwrap();
        let body = match text.is_empty() {
            true => Value::Null,
            false => serde_json::from_str(&text).unwrap_or_else(|_| panic!("not JSON: {text}")),
        };
        (status, body)
    }

    pub async fn get(&self, path: &str) -> (StatusCode, Value) {
        self.call(Method::GET, path, None).await
    }

    pub async fn put(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.call(Method::PUT, path, Some(body)).await
    }

    pub async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.call(Method::POST, path, Some(body)).await
    }

    pub async fn patch(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.call(Method::PATCH, path, Some(body)).await
    }

    pub async fn delete(&self, path: &str) -> (StatusCode, Value) {
        self.call(Method::DELETE, path, None).await
    }

    /// A request that must succeed, answering with its body.
    pub async fn ok(&self, method: Method, path: &str, body: Option<Value>) -> Value {
        let (status, answer) = self.call(method.clone(), path, body).await;
        assert!(status.is_success(), "{method} {path}: {status} {answer}");
        answer
    }

    /// Create tenant `acme` with a `notes` collection of two dimensions.
    pub async fn with_notes(&self, embedding: Value) {
        self.ok(Method::PUT, "/v1/tenants/acme", None).await;
        self.ok(Method::PUT, NOTES, Some(notes(embedding))).await;
    }

    pub async fn stop(self) {
        self.stop_within(STOP_WITHIN).await;
    }

    /// Stop the node as a node is stopped, waiting at each of the waits of
    /// handing over for at most `drain`.
    pub async fn stop_within(mut self, drain: Duration) {
        let _ = self.stop.take().unwrap().send(Stopping::at_once(drain));
        self.served.take().unwrap().await.unwrap().unwrap();
    }

    /// Stop the node, and once it refuses new work, ask it again, as a
    /// second signal does.
    pub async fn stop_twice(mut self) {
        let _ = self
            .stop
            .take()
            .unwrap()
            .send(Stopping::at_once(STOP_WITHIN));
        let refusing = async {
            while self.get("/v1/limits").await.0 != StatusCode::SERVICE_UNAVAILABLE {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), refusing)
            .await
            .expect("the node begins to refuse");
        self.hurry.notify_one();
        self.served.take().unwrap().await.unwrap().unwrap();
    }
}

/// An embedding endpoint that speaks as OpenAI does and serves only a
/// caller with `key`: any other is told, in OpenAI's code for it, that its
/// key is not one. A text's vector is its length and its number of words.
pub async fn keyed_embedding_server(key: &'static str) -> String {
    let embed = move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| async move {
        let presented = headers
            .get("authorization")
            .and_then(|key| key.to_str().ok());
        if presented != Some(format!("Bearer {key}").as_str()) {
            let refusal =
                json!({ "error": { "message": "no such key", "code": "invalid_api_key" } });
            return Err((axum::http::StatusCode::UNAUTHORIZED, axum::Json(refusal)));
        }
        let data: Vec<Value> = body["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(|text| text.as_str().unwrap())
            .enumerate()
            .map(|(index, text)| json!({ "index": index, "embedding": [text.len(), text.split_whitespace().count()] }))
            .collect();
        Ok(axum::Json(json!({ "data": data })))
    };
    let router = axum::Router::new().route("/v1/embeddings", axum::routing::post(embed));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}

pub const NOTES: &str = "/v1/tenants/acme/collections/notes";

/// The value of the sample `name{labels}`, the labels given in the order
/// the node writes them; `None` if it has no such sample.
pub fn sample(text: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    let labels: Vec<String> = labels
        .iter()
        .map(|(label, value)| format!("{label}=\"{value}\""))
        .collect();
    let wanted = match labels.is_empty() {
        true => format!("{name} "),
        false => format!("{name}{{{}}} ", labels.join(",")),
    };
    text.lines()
        .find_map(|line| line.strip_prefix(&wanted))
        .map(|value| value.trim().parse().unwrap())
}

/// The collection's schema, embedding as given.
pub fn notes(embedding: Value) -> Value {
    json!({
        "name": "notes",
        "properties": [
            { "name": "title", "data_type": "text", "searchable": true },
            { "name": "n", "data_type": "int" },
            { "name": "tags", "data_type": "text[]" },
        ],
        "embedding": embedding,
        "distance": "cosine",
        "bm25": { "k1": 1.2, "b": 0.75 },
        "access_rule": null,
    })
}

/// Vectors supplied by the client.
pub fn supplied() -> Value {
    json!({ "provider": "none", "model": "client", "dimensions": 2 })
}

pub fn id(n: u64) -> String {
    format!("00000000-0000-0000-0000-{n:012}")
}

pub fn object(n: u64) -> String {
    format!("{NOTES}/objects/{}", id(n))
}

/// What a failure's body must be for `code`.
pub fn code(body: &Value) -> &str {
    body["error"]["code"]
        .as_str()
        .unwrap_or_else(|| panic!("not a failure: {body}"))
}

/// What is logged at error while it is listened for.
#[derive(Clone, Default)]
pub struct Logged(pub Arc<std::sync::Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Logged {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!(" {}={value:?}", field.name()));
            }
        }
        if *event.metadata().level() == tracing::Level::ERROR {
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }
}

/// Stop the test's clock until what is returned is dropped, or for a minute
/// of real time, so that nothing waits on a stopped clock for good.
pub fn clock_stopped() -> std::sync::mpsc::Sender<()> {
    tokio::time::pause();
    let (stopped, released) = std::sync::mpsc::channel::<()>();
    // The clock does not move on by itself while a blocking task runs.
    tokio::task::spawn_blocking(move || released.recv_timeout(Duration::from_secs(60)));
    stopped
}

/// Open `tenant` on `node`, for the opening's task to end by panic.
pub async fn open_panics(node: &Arc<Node>, tenant: &str) {
    node.hold_openings(OpeningHeld::Dies);
    let (opener, name) = (node.clone(), TenantId::new(tenant).unwrap());
    let opening = tokio::spawn(async move { opener.tenant(&name).await.map(drop) });
    let ended = tokio::time::timeout(Duration::from_secs(10), opening)
        .await
        .expect("the opening ended");
    node.hold_openings(OpeningHeld::Not);
    assert!(
        ended.is_err_and(|ended| ended.is_panic()),
        "no opening was begun to panic"
    );
}
