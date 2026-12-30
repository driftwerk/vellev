use std::future::{Future, IntoFuture};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::{
    DefaultBodyLimit, FromRequestParts, MatchedPath, RawPathParams, Request, State as Shared,
};
use axum::http::header::{self, HeaderMap, HeaderName, AUTHORIZATION};
use axum::http::request::Parts;
use axum::http::{HeaderValue, Method, StatusCode};
use axum::middleware::{from_fn_with_state, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures::FutureExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::watch;
use utoipa::openapi::security::{Http, HttpAuthScheme, SecurityScheme};
use utoipa::openapi::OpenApi;
use utoipa::{Modify, OpenApi as _};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;
use vellev_api::{Bounded, Code, Missing};
use vellev_core::{Collection, EmbeddingProvider, NodeId, TenantId};
use vellev_node::{End, Marked, Node, NodeError, MARKED_EVERY};
use vellev_storage::coordinator::MAX_RESTORE_WINDOW;
use vellev_storage::{DEFAULT_CANDIDATES, DEFAULT_OVERSAMPLE, DELETED_AT_MOST};

use crate::admission::{Admission, Asked};
use crate::allocator::Allocator;
use crate::api;
use crate::audit::{self, Actor, ActorSlot, AdminLabel};
use crate::handovers::{self, HandOvers, STOPPING};
use crate::identity::{Caller, IdentityKeys};
use crate::memory::MemoryFiles;
use crate::metrics::{self, Metrics, Sources, Stage};
use crate::problem::ApiError;
use crate::turns::{Turn, Turns};
use crate::weighed::{weighed, Waited};

/// The most candidates per result a search may ask to have scored exactly.
const MAX_OVERSAMPLE: u32 = 1_024;

/// What a caller may ask of the node.
#[derive(Debug, Clone)]
pub struct Limits {
    /// The most results a search or a page may ask for.
    pub results: usize,
    /// The most bytes a request's body may have.
    pub body: usize,
    /// The embedding endpoints a collection may name.
    pub embedding_urls: Arc<[String]>,
    /// The most reads answered at once, half of them at most for any one
    /// tenant while another's waits.
    pub reads: usize,
    /// How long a read waits for its turn before it is turned away.
    pub reads_wait: Duration,
}

/// How long a read turned away is told to wait before it asks again.
const READ_AGAIN_AFTER: Duration = Duration::from_secs(1);

/// A read's turn, one of the node's. See [`App::reading`].
#[doc(hidden)]
#[derive(Debug)]
pub struct Reading {
    _turn: Turn,
}

impl Reading {
    /// How many parts this read may split its search into: see
    /// [`crate::turns::split_for`].
    #[doc(hidden)]
    pub fn split(&self) -> usize {
        self._turn.split()
    }

    /// Run `work`, the read itself, off the async threads. The turn goes
    /// with it, to be kept until its thread is done with the read,
    /// whoever stops waiting for the answer first.
    #[doc(hidden)]
    pub async fn run<T: Send + 'static>(
        self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, ApiError> {
        let queued = std::time::Instant::now();
        let read = tokio::task::spawn_blocking(move || {
            let _turn = self;
            let began = std::time::Instant::now();
            let done = work();
            (
                done,
                began.saturating_duration_since(queued),
                began.elapsed(),
            )
        });
        let (done, waited, ran) = read.await.map_err(|error| {
            tracing::error!(%error, "a read did not finish");
            ApiError::new(Code::Internal, "the node failed to serve the request")
        })?;
        metrics::record(Stage::Queue, waited);
        metrics::record(Stage::Read, ran);
        Ok(done)
    }
}

/// What every request is served with. The node may not be there yet: a
/// process that is up answers that it is live, and that it is not ready,
/// while what it depends on is still being reached.
#[derive(Clone)]
pub struct App {
    node: Arc<OnceLock<Arc<Node>>>,
    /// The node made and not yet served from: see [`Self::waiting`].
    waiting: Arc<OnceLock<Arc<Node>>>,
    /// Told once the node is served from.
    serving: Arc<watch::Sender<bool>>,
    /// Set once the node has been told to stop: it reports not ready, and
    /// asks callers to close each connection after its answer, for as long
    /// as it serves before it closes its port.
    stopping: Arc<AtomicBool>,
    /// Which requests are taken on once the node has begun to hand over.
    admission: Arc<Admission>,
    /// The keys a caller may present; with none, nobody may call.
    keys: Arc<[String]>,
    /// What each of `keys` is called in the audit log.
    labels: Arc<[AdminLabel]>,
    /// The keys whose identity tokens are trusted.
    pub(crate) identity_keys: Arc<IdentityKeys>,
    limits: Limits,
    /// A turn for each read being answered: see [`Self::reading`].
    reading: Arc<Turns>,
    /// What the node measures of the requests it answers.
    metrics: Arc<Metrics>,
    /// Where it reads what memory it really holds.
    memory: Sources,
    /// For sending a request on to the node that holds its tenant.
    http: reqwest::Client,
}

/// Marks a request one node sent on to another, which goes no further, and
/// carries the protocol the sender speaks.
pub(crate) const FORWARDED: &str = "x-vellev-forwarded";
/// How long a node waits for the node it sent a request on to, and for a
/// connection to it. Shorter than a client's usual patience, so that the
/// client hears `unavailable` and asks again rather than giving up.
const FORWARD_TIMEOUT: Duration = Duration::from_secs(25);
/// How long a node waits for the node it sent a restore on to, which
/// loads and writes a whole tenant.
const RESTORE_TIMEOUT: Duration = Duration::from_secs(60 * 60);
const FORWARD_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

impl App {
    /// A turn to answer a read of `tenant`, kept until the read is done.
    ///
    /// A read runs on one of the runtime's threads for work off the async
    /// ones, where commits do part of theirs: were reads to take every
    /// one of them, as they would with each stuck on a disk that stopped
    /// answering, no commit could be made. So a node answers so many reads
    /// at once. A tenant may have them all while no other asks; while
    /// another tenant's read waits for a turn, none is given more than
    /// half (see [`crate::turns`] for the rule exactly). A
    /// read that finds no turn waits a moment for one, and is then turned
    /// away to be asked again shortly.
    ///
    /// The turn is for the thread and nothing else. It is taken last,
    /// when the read has all it needs and only the reading is left: what
    /// a read waits for before that, a text to be embedded, its tenant to
    /// be opened, the coordinator to say what is committed, uses no
    /// thread, has its own bound, and would otherwise keep turns from
    /// reads that need nothing of the kind.
    #[doc(hidden)]
    pub async fn reading(&self, tenant: &TenantId) -> Result<Reading, ApiError> {
        let turn = self.reading.take(tenant);
        let waited = tokio::time::timeout(self.limits.reads_wait, turn);
        match metrics::timed(Stage::Turn, waited).await {
            Ok(turn) => Ok(Reading { _turn: turn }),
            Err(_) => {
                let busy = "the node is answering as many reads as it does at once; ask again";
                Err(ApiError::unavailable(busy).after(READ_AGAIN_AFTER))
            }
        }
    }

    /// The most bytes a request's body may be.
    pub(crate) fn body_limit(&self) -> usize {
        self.limits.body
    }

    pub fn new(keys: Arc<[String]>, limits: Limits) -> Self {
        let node = Arc::<OnceLock<Arc<Node>>>::default();
        let reading = Turns::new(limits.reads);
        let memory = Sources::default();
        Self {
            waiting: memory.waiting.clone(),
            serving: Arc::default(),
            metrics: Arc::new(Metrics::new(node.clone(), reading.clone(), memory.clone())),
            memory,
            node,
            stopping: Arc::default(),
            admission: Arc::default(),
            labels: (1..=keys.len()).map(AdminLabel::unnamed).collect(),
            keys,
            identity_keys: Arc::default(),
            reading,
            limits,
            http: reqwest::Client::builder()
                .connect_timeout(FORWARD_CONNECT_TIMEOUT)
                .timeout(FORWARD_TIMEOUT)
                .build()
                .expect("an HTTP client with default settings"),
        }
    }

    /// Call the admin keys by `labels` in the audit log, one for each, in
    /// the order of the keys.
    ///
    /// # Panics
    /// If they are not as many as the keys, which the configuration checks.
    pub fn naming(self, labels: Vec<AdminLabel>) -> Self {
        assert_eq!(labels.len(), self.keys.len(), "a label for each admin key");
        Self {
            labels: labels.into(),
            ..self
        }
    }

    /// Write of requests that no one is accountable for (no key, a key that
    /// is nobody's) at most once in `every`.
    pub fn reporting_unaccounted_every(self, every: Duration) -> Self {
        let memory = Sources {
            audit_limiter: Arc::new(audit::Limiter::new(every)),
            ..self.memory.clone()
        };
        Self { memory, ..self }
    }

    /// Trust identity tokens signed by `keys`.
    pub fn trusting(self, keys: IdentityKeys) -> Self {
        Self {
            identity_keys: Arc::new(keys),
            ..self
        }
    }

    /// Report what `allocator` holds, which must be the process's global
    /// allocator, as it is the `vellev` binary's: in a process on another,
    /// jemalloc's counts say nothing of it. So it is taken only if it is
    /// seen to be ([`Allocator::is_global`]); otherwise none of its counts
    /// are reported, and that is said in the log.
    pub fn running_on(self, allocator: &'static Allocator) -> Self {
        match allocator.is_global() {
            Some(true) => {}
            Some(false) => {
                tracing::warn!(
                    "jemalloc is not this process's global allocator: its counts are not reported"
                );
                return self;
            }
            None => {
                tracing::warn!("jemalloc's statistics cannot be read: its counts are not reported");
                return self;
            }
        }
        let memory = Sources {
            allocator: Some(allocator),
            ..self.memory.clone()
        };
        self.measuring(memory)
    }

    /// Report the size of the cache directory `dir` and the room its disk
    /// has left. Walks it now, and every minute after.
    pub fn watching_cache(self, dir: impl Into<std::path::PathBuf>) -> Self {
        let memory = Sources {
            cache: Some(crate::cache_watch::CacheWatch::new(dir)),
            ..self.memory.clone()
        };
        self.measuring(memory)
    }

    /// Wait for a node that stops to let a tenant go until `within` a
    /// request's coming, and with no more than `room` bytes of requests
    /// at once, in place of as long and as many as a node does. Finding who
    /// has the tenant then may take as long after that as it always may.
    #[doc(hidden)]
    pub fn waiting_out_stops(self, within: Duration, room: usize) -> Self {
        let memory = Sources {
            handovers: Arc::new(HandOvers::new(within, room)),
            ..self.memory.clone()
        };
        self.measuring(memory)
    }

    /// Report what the cache's size limit has done, as `stats` says: none
    /// where it says none. The node passes [`crate::metrics::node_cache_stats`],
    /// which says zeros until its cache is made.
    pub fn counting_cache(
        self,
        stats: impl Fn() -> Option<vellev_storage::budget::CacheStats> + Send + Sync + 'static,
    ) -> Self {
        let memory = Sources {
            cache_stats: Some(crate::metrics::CacheStatsSource::new(stats)),
            ..self.memory.clone()
        };
        self.measuring(memory)
    }

    /// Sample a share of the vector searches for their recall: see
    /// [`crate::sampler`].
    pub fn sampling(self, sampler: crate::sampler::Sampler) -> Self {
        let memory = Sources {
            recall: Some(sampler),
            ..self.memory.clone()
        };
        self.measuring(memory)
    }

    /// The sampler of recall, if the node samples any.
    pub(crate) fn sampler(&self) -> Option<&crate::sampler::Sampler> {
        self.memory.recall.as_ref()
    }

    /// Read the process's and its cgroup's memory from `files`, in place
    /// of this process's own.
    pub fn reading_memory_from(self, files: MemoryFiles) -> Self {
        let memory = Sources {
            files,
            ..self.memory.clone()
        };
        self.measuring(memory)
    }

    /// As this, its measures reading memory from `memory`: made afresh, as
    /// a node is set up, before anything is measured.
    fn measuring(self, memory: Sources) -> Self {
        Self {
            metrics: Arc::new(Metrics::new(
                self.node.clone(),
                self.reading.clone(),
                memory.clone(),
            )),
            memory,
            ..self
        }
    }

    /// Serve from `node` from now on, and have it do what a node does of
    /// its own accord: say that it runs, let idle tenants go, back tenants
    /// up and purge those removed. Only the first node given is kept.
    pub fn start(&self, node: Arc<Node>) {
        if self.serve_from(node.clone()) {
            // Before it opens any tenant, as warming would.
            self.metrics.started();
            node.announcing();
            node.warming();
            node.sweeping();
            node.backing_up();
            node.shipping_up();
            node.log_plan_up();
            node.purging();
            node.marking();
        }
    }

    /// Note the node that is to be served from once its database is found
    /// sound, so that what it measures and why it waits can be said.
    pub fn waiting(&self, node: Arc<Node>) {
        let _ = self.waiting.set(node);
    }

    /// Serve from `node` from now on, leaving what a node does of its own
    /// accord to whoever asks it to. Returns whether it is the node served
    /// from: only the first given is kept.
    pub fn serve_from(&self, node: Arc<Node>) -> bool {
        let _ = self.waiting.set(node.clone());
        let first = self.node.set(node).is_ok();
        if first {
            self.serving.send_replace(true);
        }
        first
    }

    /// Resolves once the node served from says the process must end.
    async fn must_end(&self) -> (Arc<Node>, End) {
        let mut serving = self.serving.subscribe();
        let _ = serving.wait_for(|serving| *serving).await;
        match self.started() {
            Some(node) => (node.clone(), node.ended().await),
            None => std::future::pending().await,
        }
    }

    /// Report not ready from now on: the node is about to stop.
    pub fn stopping(&self) {
        self.stopping.store(true, Ordering::Relaxed);
        self.memory.handovers.stop();
    }

    /// What the node measures of the requests it answers.
    pub fn metrics(&self) -> &Arc<Metrics> {
        &self.metrics
    }

    /// The node being served from, once there is one.
    pub fn started(&self) -> Option<&Arc<Node>> {
        self.node.get()
    }

    pub(crate) fn node(&self) -> Result<&Arc<Node>, ApiError> {
        self.started().ok_or_else(|| {
            let behind = self
                .waiting
                .get()
                .is_some_and(|node| node.database_behind());
            match behind {
                true => ApiError::from(NodeError::DatabaseBehind),
                false => ApiError::unavailable("the node is still starting"),
            }
        })
    }

    /// The most a caller may ask of the node, as it is published and as
    /// its refusals say.
    pub(crate) fn allowed(&self) -> vellev_api::Limits {
        let mut allowed = vellev_api::Limits::default();
        allowed.results = self.limits.results as u64;
        allowed.candidates = self.limits.results.max(DEFAULT_CANDIDATES) as u64;
        allowed.oversample = MAX_OVERSAMPLE.into();
        allowed.body_bytes = self.limits.body as u64;
        allowed.restore_window_secs = MAX_RESTORE_WINDOW.as_secs();
        allowed.deleted = DELETED_AT_MOST as u64;
        allowed.reads_at_once = self.reading.most() as u64;
        allowed.vector_base64 = true;
        allowed
    }

    /// `asked` of `name`, sent as `field`, if it is from 1 to `most`. Only
    /// a request for more is told the most: one for none is not helped by
    /// it.
    fn within(name: Bounded, field: &str, asked: u32, most: u64) -> Result<usize, ApiError> {
        let message = || format!("{field} must be from 1 to {most}, not {asked}");
        match u64::from(asked) {
            0 => Err(ApiError::invalid(message())),
            more if more > most => Err(ApiError::beyond(name, most, message())),
            _ => Ok(asked as usize),
        }
    }

    /// `asked` if it is a number of results the node will return.
    pub(crate) fn limit(&self, asked: u32) -> Result<usize, ApiError> {
        Self::within(Bounded::Results, "limit", asked, self.allowed().results)
    }

    /// How many results each side of a hybrid search offers.
    pub(crate) fn candidates(&self, asked: Option<u32>) -> Result<usize, ApiError> {
        asked.map_or(Ok(DEFAULT_CANDIDATES), |asked| {
            let most = self.allowed().candidates;
            Self::within(Bounded::Candidates, "candidates", asked, most)
        })
    }

    /// The oversample of a hybrid search for `limit` results: as asked,
    /// within the most allowed; or, unasked,
    /// [`vellev_storage::default_oversample`], which keeps `limit` times it
    /// to [`vellev_storage::HYBRID_DEFAULT_RESCORE`] per shortlisting
    /// segment. A caller who asks scores as many as it asks for.
    pub(crate) fn hybrid_oversample(
        &self,
        asked: Option<u32>,
        limit: usize,
    ) -> Result<usize, ApiError> {
        match asked {
            Some(_) => self.oversample(asked),
            None => Ok(vellev_storage::default_oversample(limit)),
        }
    }

    pub(crate) fn oversample(&self, asked: Option<u32>) -> Result<usize, ApiError> {
        asked.map_or(Ok(DEFAULT_OVERSAMPLE), |asked| {
            let most = self.allowed().oversample;
            Self::within(Bounded::Oversample, "oversample", asked, most)
        })
    }

    /// Refuse a collection that would have the node call an embedding
    /// endpoint its operator has not named.
    pub(crate) fn embeds_through(&self, schema: &Collection) -> Result<(), ApiError> {
        match &schema.embedding.provider {
            EmbeddingProvider::Http { url, .. }
                if !self
                    .limits
                    .embedding_urls
                    .iter()
                    .any(|allowed| allowed == url.trim_end_matches('/')) =>
            {
                Err(ApiError::invalid(format!(
                    "{url} is not an embedding endpoint this node may call"
                )))
            }
            _ => Ok(()),
        }
    }
}

#[derive(Serialize)]
struct Health {
    status: &'static str,
    version: &'static str,
}

const OK: Health = Health {
    status: "ok",
    version: env!("CARGO_PKG_VERSION"),
};

/// Liveness must never depend on Postgres, object storage or other nodes: a
/// platform that restarts on failed liveness would otherwise take every node
/// down with an outage it cannot fix.
async fn live() -> Json<Health> {
    Json(OK)
}

async fn ready(Shared(app): Shared<App>) -> Result<Json<Health>, ApiError> {
    if app.stopping.load(Ordering::Relaxed) {
        return Err(ApiError::unavailable(STOPPING));
    }
    app.node()?.ready().await?;
    Ok(Json(OK))
}

/// Once the node is stopping, ask callers not to send anything more on the
/// connection an answer goes back on: one closed under a request sent on
/// it as it closes leaves the caller not knowing whether it arrived.
async fn closing(Shared(app): Shared<App>, request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    if app.stopping.load(Ordering::Relaxed) {
        response.headers_mut().insert(
            header::CONNECTION,
            header::HeaderValue::from_static("close"),
        );
    }
    response
}

/// What a caller is told to wait, once the node refuses new work as it
/// hands its tenants over: the shortest `Retry-After` there is.
const HANDING_OVER_RETRY: Duration = Duration::from_secs(1);

/// Once the node has begun to hand over, refuse each new request to the
/// API, saying when to ask again; and cut any that is still open when the
/// node has waited as long as it means to, as one that may or may not have
/// been done.
async fn admitting(Shared(app): Shared<App>, request: Request, next: Next) -> Response {
    // A request turned away or cut off here has not had its key read: it is
    // nobody's, for the audit, and not a request that came with none.
    let slot = request.extensions().get::<ActorSlot>().cloned();
    let unplaced = || {
        slot.iter()
            .for_each(|slot| slot.set_if_empty(Actor::Undetermined))
    };
    let asked = Asked {
        method: request.method().clone(),
        route: request.extensions().get::<MatchedPath>().cloned(),
        uri: request.uri().clone(),
        sent_on: request.headers().contains_key(FORWARDED),
        at: Instant::now(),
    };
    let sent_on = asked.sent_on;
    let admitted = app.admission.admit();
    let Some(_admitted) = admitted.map(|admitted| admitted.asking(asked)) else {
        app.admission.refuse(sent_on);
        unplaced();
        return ApiError::unavailable(STOPPING)
            .after(HANDING_OVER_RETRY)
            .into_response();
    };
    tokio::select! {
        biased;
        response = next.run(request) => response,
        () = app.admission.cut_made() => {
            unplaced();
            ApiError::new(Code::Uncertain, "the node stopped before this was answered")
                .into_response()
        }
    }
}

/// Whether two keys are the same, in time that depends on neither where
/// they differ nor how long they are.
fn same(a: &str, b: &str) -> bool {
    let (a, b) = (Sha256::digest(a.as_bytes()), Sha256::digest(b.as_bytes()));
    a.iter()
        .zip(b.iter())
        .fold(0, |differ, (x, y)| differ | (x ^ y))
        == 0
}

/// The routes only an admin key reaches: the tenants themselves, their
/// keys, backing them up and putting them back as they were. Every other
/// route that needs a key is one tenant's, or one of [`EVERY_KEY`].
pub const ADMIN_ONLY: [&str; 10] = [
    "/v1/tenants",
    "/v1/tenants/{tenant}",
    "/v1/tenants/{tenant}/keys",
    "/v1/tenants/{tenant}/keys/{id}",
    "/v1/tenants/{tenant}/restore-points",
    "/v1/tenants/{tenant}/restore-window",
    "/v1/tenants/{tenant}/restore",
    "/v1/tenants/{tenant}/backups",
    "/v1/tenants/{tenant}/backups/status",
    "/v1/tenants/{tenant}/backups/shipping-restart",
];

/// The routes that commit a restore, and take as long as one.
const RESTORING: [&str; 2] = [
    "/v1/tenants/{tenant}/restore",
    "/v1/tenants/{tenant}/backups/shipping-restart",
];

/// The routes every key reaches, which say nothing of any tenant: what the
/// node allows every caller.
pub const EVERY_KEY: [&str; 1] = ["/v1/limits"];

/// The admin routes done where the request arrives, which need no writer:
/// a backup is read from the store. A restore is sent on to the node that
/// writes the tenant, as its writes are.
const COORDINATED: [&str; 8] = [
    "/v1/tenants",
    "/v1/tenants/{tenant}",
    "/v1/tenants/{tenant}/keys",
    "/v1/tenants/{tenant}/keys/{id}",
    "/v1/tenants/{tenant}/restore-points",
    "/v1/tenants/{tenant}/restore-window",
    "/v1/tenants/{tenant}/backups",
    "/v1/tenants/{tenant}/backups/status",
];

/// Let a request through if its key reaches what it asks for. An admin key,
/// from the node's configuration, reaches everything; a tenant's key, from
/// the coordinator, reaches that tenant's data alone, and another tenant is
/// to it as one that does not exist.
async fn authorized(
    Shared(app): Shared<App>,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let unauthorized = || ApiError::new(Code::Unauthorized, "a valid API key is required");
    let forbidden = || ApiError::new(Code::Forbidden, "only an admin key may do this");
    let presented = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, key)| key)
        .ok_or_else(unauthorized)?;
    // Every key is compared, whichever matches, so the time taken says
    // nothing of where in the list a key is.
    let admin = app
        .keys
        .iter()
        .zip(app.labels.iter())
        .fold(None, |known, (key, label)| {
            let matches = same(key, presented);
            known.or(matches.then(|| label.clone()))
        });
    let slot = request.extensions().get::<ActorSlot>().cloned();
    let tell = |actor: Actor| slot.iter().for_each(|slot| slot.set(actor.clone()));
    if let Some(label) = admin {
        tell(Actor::Admin(label.clone()));
        request.extensions_mut().insert(Caller::Admin(label));
        return Ok(next.run(request).await);
    }
    // If the node cannot say whose key it is, it is not known to be anyone's.
    tell(Actor::Undetermined);
    let Some(reaches) = metrics::timed(Stage::Auth, app.node()?.key_tenant(presented)).await?
    else {
        tell(Actor::Unknown);
        return Err(unauthorized());
    };
    tell(Actor::Tenant(reaches.clone()));
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    let for_every_key = route.is_some_and(|route| EVERY_KEY.contains(&route));
    if route.is_none_or(|route| ADMIN_ONLY.contains(&route)) {
        return Err(forbidden());
    }
    if for_every_key {
        request.extensions_mut().insert(Caller::Tenant(reaches));
        return Ok(next.run(request).await);
    }
    // The tenant as the router read it, which is what the handler is given.
    let (mut parts, body) = request.into_parts();
    let named = RawPathParams::from_request_parts(&mut parts, &app)
        .await
        .ok()
        .and_then(|params| {
            params
                .iter()
                .find(|(name, _)| *name == "tenant")
                .map(|(_, tenant)| tenant.to_string())
        });
    match named {
        Some(tenant) if tenant == reaches.as_str() => {
            parts.extensions.insert(Caller::Tenant(reaches));
            Ok(next.run(Request::from_parts(parts, body)).await)
        }
        Some(tenant) => Err(ApiError::not_found(
            Missing::Tenant,
            format!("tenant {tenant} does not exist"),
        )),
        None => Err(forbidden()),
    }
}

/// The header the node that first receives a request puts a request id of
/// its own in, if the client sent none, so that the node it is sent on to
/// writes the same one.
const AUDIT_ID: &str = "x-vellev-audit-id";
/// The header a client may name a request by.
const REQUEST: &str = "x-vellev-request";

/// What the layer that audits knows of a request, until it ends: written
/// down when it is answered or, if the answer is never made (the client
/// went, the node cut the request off, a handler panicked), as it is
/// dropped, so that an operation that may have been done is not left out.
struct Audit {
    app: App,
    slot: ActorSlot,
    route: Option<String>,
    method: Method,
    tenant: String,
    request_id: Uuid,
    done: bool,
}

/// What a request's end comes to, for the audit.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// Nothing is written or counted.
    Nothing,
    /// A request with no key, to be counted.
    Unauthenticated,
    /// A request with a key that is nobody's, to be counted.
    UnknownKey,
    /// An admin operation, to be written: its actor, its outcome and the
    /// status behind it.
    Event {
        actor: Actor,
        outcome: &'static str,
        status: u16,
    },
}

impl Audit {
    /// What `status` of the answer, or none if it was never made, comes to.
    fn verdict(&self, status: Option<u16>) -> Verdict {
        let accountable = self
            .route
            .as_deref()
            .is_some_and(|route| ADMIN_ONLY.contains(&route));
        match (self.slot.get(), status) {
            (None, Some(_)) => Verdict::Unauthenticated,
            (Some(Actor::Unknown), Some(_)) => Verdict::UnknownKey,
            (Some(Actor::Undetermined) | None, _) | (Some(Actor::Unknown), None) => {
                Verdict::Nothing
            }
            (Some(actor), status) if accountable => Verdict::Event {
                actor,
                outcome: status.map_or("cancelled", audit::outcome),
                status: status.unwrap_or(0),
            },
            (Some(_), _) => Verdict::Nothing,
        }
    }

    /// Note how the request ended: `status` of its answer, or none if it
    /// was never answered.
    fn settle(&mut self, status: Option<u16>) {
        self.done = true;
        let counted = |counter: &AtomicU64, kind: &str| {
            counter.fetch_add(1, Ordering::Relaxed);
            if let Some(skipped) = self.app.memory.audit_limiter.allow(Instant::now()) {
                tracing::warn!(target: "probe", kind, skipped, "a request with no usable key");
            }
        };
        match self.verdict(status) {
            Verdict::Nothing => {}
            Verdict::Unauthenticated => counted(&self.app.memory.audit.unauthenticated, "no key"),
            Verdict::UnknownKey => counted(&self.app.memory.audit.unknown_key, "unknown key"),
            Verdict::Event {
                actor,
                outcome,
                status,
            } => tracing::info!(
                target: "audit",
                %actor,
                action = self.route.as_deref().unwrap_or(""),
                method = %self.method,
                tenant = %self.tenant,
                outcome,
                status,
                request_id = %self.request_id,
                "admin operation"
            ),
        }
    }
}

impl Drop for Audit {
    fn drop(&mut self) {
        if !self.done {
            self.settle(None);
        }
    }
}

/// Write down what an admin operation was, who asked and how it ended, once
/// each, at the node that received it: read from the answer, so that no
/// route can leave it out and a refusal is written as well as a success.
/// A request with no key, or a key that is nobody's, is no one's act: it
/// is counted and written of at most once a second.
async fn audited(Shared(app): Shared<App>, request: Request, next: Next) -> Response {
    let slot = ActorSlot::default();
    let (mut parts, body) = request.into_parts();
    parts.extensions.insert(slot.clone());
    let route = parts
        .extensions
        .get::<MatchedPath>()
        .map(|route| route.as_str().to_string());
    // The tenant as the router read it, which is what the route acts on,
    // and only if it is one that can exist: what is written is bounded.
    let tenant = RawPathParams::from_request_parts(&mut parts, &app)
        .await
        .ok()
        .and_then(|params| {
            params
                .iter()
                .find(|(name, _)| *name == "tenant")
                .map(|(_, tenant)| tenant.to_string())
        })
        .map_or(String::new(), |tenant| match TenantId::new(&tenant) {
            Ok(tenant) => tenant.to_string(),
            Err(_) => "invalid".to_string(),
        });
    let named = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| Uuid::try_parse(value).ok())
    };
    let request_id = named(REQUEST)
        .or_else(|| named(AUDIT_ID))
        .unwrap_or_else(Uuid::new_v4);
    if let Ok(value) = HeaderValue::from_str(&request_id.to_string()) {
        parts.headers.insert(AUDIT_ID, value);
    }
    let mut audit = Audit {
        app,
        slot,
        route,
        method: parts.method.clone(),
        tenant,
        request_id,
        done: false,
    };
    let response = next.run(Request::from_parts(parts, body)).await;
    audit.settle(Some(response.status().as_u16()));
    response
}

/// The tenant whose data a request's path names: one with something after
/// the tenant. Creating and dropping a tenant are the coordinator's and
/// are done where the request arrives.
fn tenant_of(path: &str) -> Option<TenantId> {
    let (tenant, rest) = path.strip_prefix("/v1/tenants/")?.split_once('/')?;
    (!rest.is_empty())
        .then(|| TenantId::new(tenant).ok())
        .flatten()
}

/// The routes that POST a query rather than a change.
const QUERIES: [&str; 5] = [
    "/v1/tenants/{tenant}/collections/{collection}/nearest",
    "/v1/tenants/{tenant}/collections/{collection}/keyword",
    "/v1/tenants/{tenant}/collections/{collection}/hybrid",
    "/v1/tenants/{tenant}/collections/{collection}/list",
    "/v1/tenants/{tenant}/collections/{collection}/count",
];

/// The queries whose text the node asked may have to embed.
const EMBEDDED: [&str; 2] = [
    "/v1/tenants/{tenant}/collections/{collection}/nearest",
    "/v1/tenants/{tenant}/collections/{collection}/hybrid",
];

/// How long the holder is given to better an answer by words alone, which
/// is in hand: short of how long a caller waits.
const BETTER_WITHIN: Duration = Duration::from_secs(5);

/// Marks an answer by words alone that a node able to use the collection's
/// model would have given in full.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WordsAlone;

/// Whether a path holds a segment that a URL would read as a step.
fn dotted(path: &str) -> bool {
    path.to_ascii_lowercase().contains("%2e")
        || path
            .split('/')
            .any(|segment| segment == "." || segment == "..")
}

/// Whether a request to the route `matched` only reads, and so is answered
/// by whichever node it reaches: every GET and HEAD, and the queries.
pub(crate) fn reads(method: &Method, matched: Option<&str>) -> bool {
    matches!(*method, Method::GET | Method::HEAD)
        || (*method == Method::POST && matched.is_some_and(|route| QUERIES.contains(&route)))
}

/// Whether a header is about one connection rather than the request, and
/// so is not passed on.
fn hop_by_hop(name: &HeaderName) -> bool {
    [
        header::CONNECTION,
        header::CONTENT_LENGTH,
        header::HOST,
        header::TE,
        header::TRAILER,
        header::TRANSFER_ENCODING,
        header::UPGRADE,
    ]
    .contains(name)
        || name.as_str() == "keep-alive"
        || name.as_str() == "proxy-connection"
}

/// The tenant a request's path names, as the router read it.
pub(crate) async fn tenant_named(parts: &mut Parts, app: &App) -> Option<TenantId> {
    let named = RawPathParams::from_request_parts(parts, app).await.ok()?;
    let (_, tenant) = named.iter().find(|(name, _)| *name == "tenant")?;
    TenantId::new(tenant).ok()
}

/// Refuse a request for a tenant this node does not serve, whatever the
/// route: a read or a write of its data, its keys, backups and restores,
/// making it and dropping it. The node checks again wherever a tenant is
/// opened, read or backed up; this answers for the routes that only reach
/// the coordinator or the backup store, and comes before any request is
/// sent on, so that none for the tenant is. A caller's key is checked
/// first: one without a valid key learns nothing of where tenants are
/// served.
async fn served(
    Shared(app): Shared<App>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let Ok(node) = app.node() else {
        return Ok(next.run(request).await);
    };
    // The tenant as the router read it, which is what the handler is given.
    let (mut parts, body) = request.into_parts();
    match tenant_named(&mut parts, &app).await {
        Some(tenant) if !node.serves(&tenant) => Err(NodeError::NotServedHere { tenant }.into()),
        _ => Ok(next.run(Request::from_parts(parts, body)).await),
    }
}

/// Send a request for a tenant that another node holds on to that node,
/// and answer with its answer. A request that has been sent on once goes
/// no further: the node it reached answers for itself. One that node
/// refuses because it stops waits for the tenant to be let go (see
/// [`crate::handovers`]), but for a restore.
async fn forwarded(
    Shared(app): Shared<App>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    // What it waited for its permit is gone from the time it has.
    let waited = request
        .extensions()
        .get::<Waited>()
        .map_or(Duration::ZERO, |waited| waited.0);
    let came = tokio::time::Instant::now() - waited;
    let matched = request.extensions().get::<MatchedPath>();
    let embedded = matched.is_some_and(|route| EMBEDDED.contains(&route.as_str()));
    if embedded && !request.headers().contains_key(FORWARDED) {
        return answered_or_sent_on(app, request, next).await;
    }
    // A tenant's keys are the coordinator's, and are changed where the
    // request arrives, so that node forgets the old ones at once.
    if reads(request.method(), matched.map(MatchedPath::as_str))
        || matched.is_some_and(|route| COORDINATED.contains(&route.as_str()))
    {
        return Ok(next.run(request).await);
    }
    if dotted(request.uri().path()) {
        return Err(ApiError::invalid("a path may not hold dot segments"));
    }
    let tenant = tenant_of(request.uri().path());
    let sent_on = request.headers().contains_key(FORWARDED);
    let (Some(tenant), false, Ok(node)) = (tenant, sent_on, app.node()) else {
        return Ok(next.run(request).await);
    };
    // A node that cannot run some model takes no tenant here, before it
    // is known what the write needs: it only looks for who holds it, and
    // leaves the rest to the handler (DW-669).
    let holder = if node.unusable_models() > 0 && !node.writes_for(&tenant) {
        match node.holder(&tenant).await {
            Ok(Some(holder)) => holder,
            _ => return Ok(next.run(request).await),
        }
    } else {
        match node.tenant(&tenant).await {
            Err(NodeError::Elsewhere { holder, .. }) => holder,
            // Waited for long enough: not waited for again by the handler.
            // A second wait for a held copy would outlast a client's try
            // (DW-1214).
            Err(error @ (NodeError::Opening { .. } | NodeError::CopyHeld { .. })) => {
                return Err(error.into())
            }
            _ => return Ok(next.run(request).await),
        }
    };
    if holder.address().is_none() {
        return Ok(next.run(request).await);
    }
    // A restore sent on is made by the holder, which may be a node of the
    // release before that would not count it: no restore is asked of it
    // while one runs (DW-672). Starting shipping again commits one.
    let restoring = matched.is_some_and(|route| RESTORING.contains(&route.as_str()));
    if restoring {
        node.no_older_node_runs().await?;
    }
    let timeout = match restoring {
        true => RESTORE_TIMEOUT,
        false => FORWARD_TIMEOUT,
    };
    let (parts, body) = request.into_parts();
    let body = buffered(&app, body).await?;
    let (mut holder, mut within) = (holder, timeout.saturating_sub(waited));
    loop {
        // Sent again only when the holder answered, in full, that it had
        // refused it: every other end may follow a write that was made, and
        // is an error here.
        let (asked, sent) = (parts.clone(), body.clone());
        let answer = send_on(&app, &tenant, &holder, asked, sent, within).await?;
        if timeout != FORWARD_TIMEOUT || !answer.refused_by_stopping() {
            return Ok(answer.into_response());
        }
        let (stops, bytes) = (&app.memory.handovers, body.len());
        let Some(let_go) = stops.let_go(node, &tenant, &holder, bytes, came).await else {
            return Ok(answer.into_response());
        };
        let by = stops.found_by(came);
        let found =
            tokio::time::timeout_at(by, handovers::holder_now(node, &tenant, let_go.next)).await;
        drop(let_go.room);
        holder = match found {
            Ok(Ok(Some(holder))) => holder,
            Ok(Ok(None)) => {
                let request = Request::from_parts(parts, Body::from(body));
                return Ok(next.run(request).await);
            }
            // A refusal that says how long to wait keeps its own (DW-1214).
            Ok(Err(error)) => return Err(error.or_after(HANDING_OVER_RETRY)),
            // Too late to be sent on with time to be done.
            Err(_) => return Ok(answer.into_response()),
        };
        let left = FORWARD_TIMEOUT.saturating_sub(came.elapsed());
        within = left.max(handovers::SENT_ON_WITH);
    }
}

/// A query answered here, or by the node that holds its tenant if this one
/// cannot use the collection's model: one hop, under [`FORWARDED`]. With no
/// holder to ask, or none that does better, this node's answer stands.
async fn answered_or_sent_on(app: App, request: Request, next: Next) -> Result<Response, ApiError> {
    let tenant = tenant_of(request.uri().path()).filter(|_| !dotted(request.uri().path()));
    let (Some(tenant), Ok(node)) = (tenant, app.node()) else {
        return Ok(next.run(request).await);
    };
    let (parts, body) = request.into_parts();
    let body = buffered(&app, body).await?;
    let here = next
        .run(Request::from_parts(parts.clone(), Body::from(body.clone())))
        .await;
    // Only a fault of the model's that stands is answered so.
    let lacking = here.status() == StatusCode::NOT_IMPLEMENTED
        || here.extensions().get::<WordsAlone>().is_some();
    if !lacking {
        return Ok(here);
    }
    let holder = match node.holder(&tenant).await {
        Ok(Some(holder)) if holder.address().is_some() => holder,
        Ok(_) => return Ok(here),
        Err(error) => {
            tracing::warn!(%tenant, %error, "the node holding the tenant could not be looked up");
            return Ok(here);
        }
    };
    let within = match here.status().is_success() {
        true => BETTER_WITHIN,
        false => FORWARD_TIMEOUT,
    };
    metrics::sent_on();
    match send_on(&app, &tenant, &holder, parts, body, within).await {
        Ok(there) if there.in_full() => Ok(there.into_response()),
        _ => Ok(here),
    }
}

/// A request's body, whole, to send on.
async fn buffered(app: &App, body: Body) -> Result<Bytes, ApiError> {
    axum::body::to_bytes(body, app.limits.body)
        .await
        .map_err(|error| {
            let message = error.to_string();
            match error.into_inner().is::<http_body_util::LengthLimitError>() {
                true => ApiError::too_large(app.allowed().body_bytes, message),
                false => {
                    ApiError::invalid(format!("the request's body could not be read: {message}"))
                }
            }
        })
}

/// What the node a request was sent on to answered.
struct SentOn {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl SentOn {
    /// Whether the node refused it because it stops.
    fn refused_by_stopping(&self) -> bool {
        handovers::refused_by_stopping(self.status, &self.headers, &self.body)
    }

    /// Whether it answered the query, and not by words alone.
    fn in_full(&self) -> bool {
        #[derive(serde::Deserialize)]
        struct Answered {
            #[serde(default)]
            degraded: bool,
        }
        self.status.is_success()
            && serde_json::from_slice::<Answered>(&self.body)
                .is_ok_and(|answered| !answered.degraded)
    }
}

impl IntoResponse for SentOn {
    fn into_response(self) -> Response {
        let mut response = (self.status, self.body).into_response();
        for (name, value) in self.headers.iter().filter(|(name, _)| !hop_by_hop(name)) {
            response.headers_mut().append(name, value.clone());
        }
        response
    }
}

/// Send a request for `tenant` to `holder`, whose address is known, and
/// read its answer.
async fn send_on(
    app: &App,
    tenant: &TenantId,
    holder: &NodeId,
    parts: Parts,
    body: Bytes,
    timeout: Duration,
) -> Result<SentOn, ApiError> {
    let address = holder.address().unwrap_or_default();
    // Only a request that never reached the holder certainly had no effect.
    let unreachable = |error: &reqwest::Error| {
        tracing::warn!(%tenant, %holder, %error, "the node holding the tenant could not be reached");
        let message = format!("the node holding tenant {tenant} could not be reached");
        match error.is_connect() {
            true => ApiError::unavailable(message),
            false => ApiError::new(Code::Uncertain, message),
        }
    };
    let url = format!(
        "{address}{}",
        parts.uri.path_and_query().map_or("", |pq| pq.as_str())
    );
    let passed_on = parts
        .headers
        .iter()
        .filter(|(name, _)| !hop_by_hop(name))
        .fold(HeaderMap::new(), |mut headers, (name, value)| {
            headers.append(name, value.clone());
            headers
        });
    let answer = app
        .http
        .request(parts.method, url)
        .timeout(timeout)
        .headers(passed_on)
        .header(FORWARDED, vellev_node::PROTOCOL.to_string())
        .body(body)
        .send()
        .await
        .map_err(|error| unreachable(&error))?;
    let status = answer.status();
    let headers = answer.headers().clone();
    let body = answer.bytes().await.map_err(|error| unreachable(&error))?;
    Ok(SentOn {
        status,
        headers,
        body,
    })
}

#[derive(utoipa::OpenApi)]
#[openapi(
    info(title = "Vellev", description = "The vellev vector database's HTTP API."),
    components(schemas(vellev_api::Consistency)),
    modifiers(&Keyed),
    security(("key" = []))
)]
struct Described;

struct Keyed;

impl Modify for Keyed {
    fn modify(&self, openapi: &mut OpenApi) {
        let bearer = SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer));
        openapi
            .components
            .get_or_insert_with(Default::default)
            .add_security_scheme("key", bearer);
    }
}

/// The routes that need a key, with the description generated from them.
fn described() -> (Router<App>, OpenApi) {
    OpenApiRouter::with_openapi(Described::openapi())
        .routes(routes!(api::limits))
        .routes(routes!(api::tenants))
        .routes(routes!(api::create_tenant, api::drop_tenant))
        .routes(routes!(api::issue_key, api::tenant_keys))
        .routes(routes!(api::restore_points))
        .routes(routes!(api::restore))
        .routes(routes!(api::set_restore_window))
        .routes(routes!(api::back_up, api::backups))
        .routes(routes!(api::backup_status))
        .routes(routes!(api::restart_shipping))
        .routes(routes!(api::revoke_key))
        .routes(routes!(api::changes))
        .routes(routes!(api::collections))
        .routes(routes!(
            api::collection,
            api::create_collection,
            api::drop_collection
        ))
        .routes(routes!(api::add_property))
        .routes(routes!(
            api::object,
            api::put_object,
            api::patch_object,
            api::delete_object
        ))
        .routes(routes!(api::nearest))
        .routes(routes!(api::keyword))
        .routes(routes!(api::hybrid))
        .routes(routes!(api::list))
        .routes(routes!(api::count))
        .split_for_parts()
}

/// The API as an OpenAPI document.
pub fn openapi() -> OpenApi {
    described().1
}

pub fn router(app: App) -> Router {
    let (keyed, description) = described();
    let description = Arc::new(description);
    let body = DefaultBodyLimit::max(app.limits.body);
    Router::new()
        .merge(
            keyed
                .route_layer(from_fn_with_state(app.clone(), forwarded))
                .route_layer(from_fn_with_state(app.clone(), weighed))
                .route_layer(from_fn_with_state(app.clone(), served))
                .route_layer(from_fn_with_state(app.clone(), authorized))
                .route_layer(from_fn_with_state(app.clone(), admitting))
                .route_layer(from_fn_with_state(app.clone(), audited))
                .route_layer(from_fn_with_state(app.clone(), metrics::timing)),
        )
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .route(
            "/openapi.json",
            get(move || async move { Json(description.as_ref().clone()) }),
        )
        .fallback(|| async { ApiError::not_found(Missing::Route, "no such route") })
        .method_not_allowed_fallback(|| async {
            ApiError::refused(
                StatusCode::METHOD_NOT_ALLOWED,
                "the route has no such method",
            )
        })
        .layer(body)
        .layer(from_fn_with_state(app.clone(), closing))
        .with_state(app)
}

/// How a stop goes: how long the node serves on, not ready, before it
/// begins to hand over, and how long it waits at each of the waits of the
/// hand over (see [`serve`]).
#[derive(Debug, Clone, Copy)]
pub struct Stopping {
    pub delay: Duration,
    pub drain: Duration,
}

impl Stopping {
    pub const fn at_once(drain: Duration) -> Self {
        Self {
            delay: Duration::ZERO,
            drain,
        }
    }
}

/// Serve `app` from `node` once a round finds its database sound, asking
/// again every [`MARKED_EVERY`] until one does (DW-997).
pub async fn start_once_sound(app: &App, node: Arc<Node>) {
    app.waiting(node.clone());
    loop {
        match node.mark_round().await {
            Marked::Sound => break,
            found => tracing::warn!(?found, "not ready yet: the coordinator's database"),
        }
        tokio::time::sleep(MARKED_EVERY).await;
    }
    app.start(node);
}

/// Serve until `stop` resolves with how to stop, then hand over:
/// 1. report not ready, and serve on for [`Stopping::delay`];
/// 2. refuse every new request to the API, have `settled` end and the
///    node stop warming, and wait for the requests admitted to end, for at
///    most [`Stopping::drain`], past which they are cut and waited for as
///    long again;
/// 3. have the node give up its tenants, so that another may take them up
///    while this still answers;
/// 4. close the port, and wait for the connections to end for at most
///    [`Stopping::drain`], past which they are left.
///
/// A round of the database's mark is begun as the node is told to stop, and
/// another run once it has given up its tenants.
///
/// How long each step took is logged as it ends.
///
/// A node that must end (see [`Node::ended`]) is left where it is, with no
/// drain and no handover, but for releasing its leases if its database was
/// renewed: whoever serves it then exits.
///
/// Once `hurry` resolves, what is open is cut and waited for, for at most
/// [`Stopping::drain`], and every other wait is skipped; giving up the
/// tenants is not cut short.
pub async fn serve(
    listener: TcpListener,
    app: App,
    stop: impl Future<Output = Stopping> + Send + 'static,
    hurry: impl Future<Output = ()> + Send + 'static,
    settled: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let settled = settled.shared();
    let hurried = async move {
        hurry.await;
        tracing::warn!("asked again to stop: cutting what is open and handing over");
    }
    .shared();
    let (close, closed) = tokio::sync::oneshot::channel::<()>();
    let drained = {
        let (app, settled, hurried) = (app.clone(), settled.clone(), hurried.clone());
        async move {
            let stopping = stop.await;
            tracing::info!(delay = ?stopping.delay, "stopping: not ready, still serving");
            app.stopping();
            let began = Instant::now();
            // On a task of its own, so that a round under way is not given
            // up with a put unanswered.
            let round = app
                .started()
                .cloned()
                .map(|node| Aborting(tokio::spawn(async move { node.mark_round().await })));
            unless(hurried.clone(), tokio::time::sleep(stopping.delay)).await;
            let delayed = began.elapsed();
            if let Some(round) = round {
                unless(hurried.clone(), round).await;
            }
            let mark_round = began.elapsed().saturating_sub(delayed);
            if app.started().is_some_and(|node| node.ending().is_some()) {
                // Taken up by what waits on the node to end.
                std::future::pending::<()>().await;
            }
            app.admission.drain();
            let refusing = Instant::now();
            tracing::info!(
                ?delayed,
                // Waited for past the delay.
                ?mark_round,
                open = app.admission.open(),
                "stopping: refusing new requests"
            );
            settled.await;
            let settling = refusing.elapsed();
            if let Some(node) = app.started() {
                node.stop_warming().await;
            }
            let warming = refusing.elapsed().saturating_sub(settling);
            let emptied = app.admission.emptied(stopping.drain);
            if unless(hurried, emptied).await.is_none() {
                app.admission.cut_within(stopping.drain).await;
            }
            let last = app.admission.take_last();
            let asked = last.as_ref().map(|last| &last.asked);
            let tenant = asked.and_then(|asked| tenant_of(asked.uri.path()));
            tracing::info!(
                took = ?refusing.elapsed(),
                // Of that: the start given up, then warming stopped.
                ?settling,
                ?warming,
                left = app.admission.open(),
                last_method = asked.map(|asked| asked.method.as_str()),
                last_route = asked.and_then(|asked| asked.route.as_ref()).map(MatchedPath::as_str),
                last_tenant = tenant.as_ref().map(TenantId::as_str),
                last_sent_on = asked.map(|asked| asked.sent_on),
                last_open_for = last.as_ref().map(|last| tracing::field::debug(last.open_for)),
                "stopping: waited for the requests admitted to end"
            );
            stopping.drain
        }
    };
    let mut server = Aborting(tokio::spawn(
        axum::serve(listener, router(app.clone()))
            .with_graceful_shutdown(async move {
                let _ = closed.await;
            })
            .into_future(),
    ));
    tokio::pin!(drained);
    let ended = tokio::select! {
        biased;
        (node, end) = app.must_end() => {
            tracing::error!(?end, "the process must end: no drain, no handover");
            node.release_to_end(end).await;
            return Ok(());
        }
        served = &mut server => Err(served),
        drain = &mut drained => Ok(drain),
    };
    settled.await;
    if let Some(node) = app.started() {
        node.shutdown().await;
        // Each try counts. Tries still sent on after this say that a lease
        // was left behind.
        let [direct, sent_on] = app.admission.refused();
        tracing::info!(
            direct,
            sent_on,
            "stopping: tries refused until the tenants went"
        );
        let marking = Instant::now();
        // What was committed since the last round, so that a restore to any
        // earlier point is noticed. A failure only warns.
        let (found, steps) = node.mark_round_timed().await;
        if let Marked::Unread(why) = found {
            tracing::warn!(why, "the database was not marked as the node stopped");
        }
        tracing::info!(
            took = ?marking.elapsed(),
            turn = %steps.turn,
            list = %steps.list,
            raise = %steps.raise,
            behind = %steps.behind,
            put = %steps.put,
            deletes = %steps.deletes,
            "stopping: the last round of the mark has ended"
        );
    }
    match ended {
        Err(served) => served_by(served),
        Ok(drain) => {
            let _ = close.send(());
            let began = Instant::now();
            let closing = tokio::time::timeout(drain, &mut server);
            let served = unless(hurried, closing).await.and_then(Result::ok);
            let [refused_direct, refused_sent_on] = app.admission.refused();
            tracing::info!(
                took = ?began.elapsed(),
                in_time = served.is_some(),
                // Since refusals began, those already logged included.
                refused_direct,
                refused_sent_on,
                "stopping: waited for the connections to close"
            );
            served.map_or(Ok(()), served_by)
        }
    }
}

/// A task, aborted as this is dropped: so that one that is given up, as
/// `serve` is if it is dropped unfinished, does not live on without it.
struct Aborting<T>(tokio::task::JoinHandle<T>);

impl<T> Future for Aborting<T> {
    type Output = <tokio::task::JoinHandle<T> as Future>::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.0).poll(cx)
    }
}

impl<T> Drop for Aborting<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// What the server's task came to: its own result, or its panic carried on.
fn served_by(task: Result<std::io::Result<()>, tokio::task::JoinError>) -> std::io::Result<()> {
    task.unwrap_or_else(|failed| match failed.try_into_panic() {
        Ok(panic) => std::panic::resume_unwind(panic),
        Err(failed) => Err(std::io::Error::other(failed)),
    })
}

/// What `wait` ends with, unless `hurried` resolves first.
async fn unless<T>(hurried: impl Future<Output = ()>, wait: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        () = hurried => None,
        done = wait => Some(done),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn audit_of(app: App, actor: Option<Actor>, route: &str) -> Audit {
        let slot = ActorSlot::default();
        actor.into_iter().for_each(|actor| slot.set(actor));
        Audit {
            app,
            slot,
            route: Some(route.to_string()),
            method: Method::POST,
            tenant: "acme".into(),
            request_id: Uuid::nil(),
            done: false,
        }
    }

    #[tokio::test]
    async fn a_request_turned_away_while_the_node_stops_is_counted_as_neither_missing_nor_nobodys()
    {
        let app = app();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/tenants", listener.local_addr().unwrap());
        let router = router(app.clone());
        tokio::spawn(async move { axum::serve(listener, router).await });
        app.admission.drain();
        let answer = reqwest::Client::new()
            .get(&url)
            .bearer_auth("a-key")
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(app.memory.audit.unauthenticated.load(Ordering::Relaxed), 0);
        assert_eq!(app.memory.audit.unknown_key.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_key_the_node_cannot_place_for_want_of_a_node_is_counted_as_neither_missing_nor_nobodys(
    ) {
        let app = app();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/tenants", listener.local_addr().unwrap());
        let router = router(app.clone());
        tokio::spawn(async move { axum::serve(listener, router).await });
        let answer = reqwest::Client::new()
            .get(&url)
            .bearer_auth("some-tenant-key")
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        let counted = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        assert_eq!(counted(&app.memory.audit.unauthenticated), 0);
        assert_eq!(counted(&app.memory.audit.unknown_key), 0);
        // And one with no key at all is counted, as the control.
        reqwest::Client::new().get(&url).send().await.unwrap();
        assert_eq!(counted(&app.memory.audit.unauthenticated), 1);
    }

    #[test]
    fn what_a_request_comes_to_is_read_from_its_actor_its_route_and_whether_it_was_answered() {
        let admin = Actor::Admin(AdminLabel::unnamed(1));
        let event = |outcome, status| Verdict::Event {
            actor: admin.clone(),
            outcome,
            status,
        };
        let on = |actor: Option<Actor>, route: &str| audit_of(app(), actor, route);
        let restore = ADMIN_ONLY[6];
        assert_eq!(
            on(Some(admin.clone()), restore).verdict(Some(204)),
            event("ok", 204)
        );
        assert_eq!(
            on(Some(admin.clone()), restore).verdict(Some(404)),
            event("not_found", 404)
        );
        // Never answered: it may have been done, so it is written.
        assert_eq!(
            on(Some(admin.clone()), restore).verdict(None),
            event("cancelled", 0)
        );
        // Not an admin route, or no actor, or not known whose: nothing.
        assert_eq!(
            on(Some(admin.clone()), "/v1/limits").verdict(Some(200)),
            Verdict::Nothing
        );
        assert_eq!(on(None, restore).verdict(None), Verdict::Nothing);
        assert_eq!(
            on(Some(Actor::Undetermined), restore).verdict(Some(503)),
            Verdict::Nothing
        );
        assert_eq!(
            on(Some(Actor::Unknown), restore).verdict(None),
            Verdict::Nothing
        );
        // Requests no one is accountable for are counted, once answered.
        assert_eq!(
            on(None, restore).verdict(Some(401)),
            Verdict::Unauthenticated
        );
        assert_eq!(
            on(Some(Actor::Unknown), restore).verdict(Some(401)),
            Verdict::UnknownKey
        );
        // A tenant's key refused on an admin route is an event.
        let tenant = Actor::Tenant(TenantId::new("acme").unwrap());
        assert_eq!(
            on(Some(tenant.clone()), restore).verdict(Some(403)),
            Verdict::Event {
                actor: tenant,
                outcome: "forbidden",
                status: 403
            }
        );
    }

    fn app() -> App {
        let limits = Limits {
            results: 10,
            body: 1024,
            embedding_urls: Arc::new([]),
            reads: 1,
            reads_wait: Duration::from_millis(10),
        };
        App::new(Arc::new([]), limits)
    }

    /// `route` served through `admitting` alone, and the app it asks.
    async fn admitting_only(route: Router<App>) -> (App, String) {
        let app = app();
        let router = route
            .layer(from_fn_with_state(app.clone(), admitting))
            .with_state(app.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/held", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await });
        (app, url)
    }

    async fn open(app: &App, requests: usize) {
        let arrived = async {
            while app.admission.open() != requests {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), arrived)
            .await
            .expect("the requests are admitted");
    }

    #[tokio::test]
    async fn a_serve_that_is_dropped_takes_its_server_with_it() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let serving = tokio::spawn(serve(
            listener,
            app(),
            std::future::pending(),
            std::future::pending(),
            async {},
        ));
        tokio::net::TcpStream::connect(address)
            .await
            .expect("the server answers while it serves");
        serving.abort();
        let _ = serving.await;
        let closed = async {
            while tokio::net::TcpStream::connect(address).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), closed)
            .await
            .expect("the port closes with the serve that held it");
    }

    #[tokio::test]
    async fn a_request_that_only_the_cut_can_end_is_answered_uncertain_when_it_is_made() {
        let (app, url) =
            admitting_only(Router::new().route("/held", get(std::future::pending::<&str>))).await;
        let asking = tokio::spawn(reqwest::get(url));
        open(&app, 1).await;
        app.admission.drain();
        app.admission.emptied(Duration::ZERO).await;
        let answer = tokio::time::timeout(Duration::from_secs(10), asking)
            .await
            .expect("it is answered")
            .unwrap()
            .unwrap();
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body: serde_json::Value = answer.json().await.unwrap();
        assert_eq!(body["error"]["code"], "uncertain");
        assert_eq!(
            app.admission.open(),
            0,
            "the request is dropped with its guard"
        );
    }

    /// Many at once, so that a race between the handler and the cut that is
    /// not decided for the handler would be lost by some.
    #[tokio::test]
    async fn requests_that_finish_as_the_cut_is_made_are_answered_as_they_finished() {
        const MANY: usize = 40;
        let finish = Arc::new(tokio::sync::Semaphore::new(0));
        let route = Router::new().route(
            "/held",
            get({
                let finish = finish.clone();
                move || async move {
                    let _ = finish.acquire().await;
                    "done"
                }
            }),
        );
        let (app, url) = admitting_only(route).await;
        let asking: Vec<_> = (0..MANY)
            .map(|_| tokio::spawn(reqwest::get(url.clone())))
            .collect();
        open(&app, MANY).await;
        app.admission.drain();
        finish.add_permits(MANY);
        app.admission.cut();
        for asked in asking {
            assert_eq!(asked.await.unwrap().unwrap().status(), StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn once_draining_a_request_is_refused_with_a_wait_and_never_reaches_its_handler() {
        let (app, url) =
            admitting_only(Router::new().route("/held", get(|| async { "done" }))).await;
        app.admission.drain();
        let answer = reqwest::get(url).await.unwrap();
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(answer.headers()[header::RETRY_AFTER], "1");
        assert_eq!(app.admission.open(), 0);
    }

    #[test]
    fn the_queries_are_routes_that_post_and_nothing_else_that_posts_reads() {
        let described = openapi();
        let posting: Vec<&str> = described
            .paths
            .paths
            .iter()
            .filter(|(_, item)| item.post.is_some())
            .map(|(path, _)| path.as_str())
            .collect();
        assert!(QUERIES.iter().all(|query| posting.contains(query)));
        for path in posting {
            let query = QUERIES.contains(&path);
            assert_eq!(reads(&Method::POST, Some(path)), query, "{path}");
        }
        let named_count = "/v1/tenants/{tenant}/collections/{collection}";
        assert!(!reads(&Method::PUT, Some(named_count)));
        assert!(!reads(&Method::DELETE, Some(named_count)));
        assert!(reads(&Method::HEAD, Some(named_count)));
        assert!(!reads(&Method::POST, None));
    }
}
