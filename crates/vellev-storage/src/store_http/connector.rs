//! The `object_store` connector over the capped pools. A request for the
//! store's own host takes a permit of its side's share and goes through that
//! side's pool: GET and HEAD are reads, everything else, LIST too, is other.
//! A request for any other host goes to the library's plain client.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt as _};
use http::Method;
use http_body::{Body, Frame};
use hyper::body::Incoming;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
    HttpResponseBody, HttpService, ReqwestConnector,
};
use object_store::ClientOptions;
use tokio::sync::{mpsc, oneshot};
use vellev_core::TenantId;

use super::pool::{failed, Pool};
use super::share::{Permit, Share};
use crate::backups::Held;
use crate::StorageError;

/// What goes with the deletes of one batch, set over them by [`under_right`]
/// and read here in the same task.
#[derive(Clone, Debug)]
struct BulkCall {
    /// The batch's tenant, which a `?delete`, naming no key, is ranked by.
    tenant: String,
    /// The status of the last reply to a `?delete`; 0 before any.
    status: Arc<AtomicU16>,
    /// Where the caller's right to delete is asked again, once a connection
    /// is in hand.
    asking: mpsc::UnboundedSender<oneshot::Sender<bool>>,
}

tokio::task_local! {
    static BULK: BulkCall;
}

/// Run `deletes`, of `tenant` under `held`, and say beside them whether each
/// request of theirs may still be sent. Every request, and every try of one,
/// asks once it has its permit and its connection: [`Held::still`], after
/// [`Held::held`] where the right is [`Held::asked_at_send`]. A no gives the
/// request up unsent and fails the call as `Unheld`. A store that is not
/// built on [`StoreConnector`] asks nothing here, and its caller's own check
/// before each delete stands.
///
/// What no check covers is a request already sent: a right lost after it
/// covers every key in it, [`crate::backups::DELETED_AT_ONCE`] (16) for a
/// bulk delete. A claim is taken for held for two thirds of its hold, and
/// nothing is sent after that; the last third is at least the longest one
/// request may take, so it ends before another can claim. The clean-up of a
/// removed tenant has no claim and no deadline, so that does not bound how
/// old its yes may be: only the request's own bound does. And the last ask is
/// made as the request is handed to its connection, not at the socket's write.
///
/// `status` is left with that of the last reply to a bulk delete.
pub(crate) async fn under_right<T>(
    tenant: &TenantId,
    held: &dyn Held,
    status: Arc<AtomicU16>,
    deletes: impl Future<Output = crate::Result<T>>,
) -> crate::Result<T> {
    let (asking, mut asked) = mpsc::unbounded_channel::<oneshot::Sender<bool>>();
    let call = BulkCall {
        tenant: tenant.to_string(),
        status,
        asking,
    };
    let deletes = BULK.scope(call, deletes);
    tokio::pin!(deletes);
    // Answered beside the requests, each of which waits for its answer
    // inside its own bound.
    let mut answering = FuturesUnordered::new();
    let mut refused = false;
    let done = loop {
        tokio::select! {
            biased;
            done = &mut deletes => break done,
            Some(told) = answering.next() => {
                let (answer, yes): (oneshot::Sender<bool>, bool) = told;
                refused |= !yes;
                // Gone if its request was given up meanwhile.
                let _ = answer.send(yes);
            }
            Some(answer) = asked.recv() => {
                answering.push(async move {
                    let renewed =
                        !held.asked_at_send() || held.held().await.unwrap_or(false);
                    (answer, renewed && held.still())
                });
            }
        }
    };
    match done {
        Err(_) if refused => Err(StorageError::Unheld(tenant.clone())),
        done => done,
    }
}

/// Whether the caller still says yes. No answer is a no.
async fn allowed(asking: Option<mpsc::UnboundedSender<oneshot::Sender<bool>>>) -> bool {
    let Some(asking) = asking else {
        return true;
    };
    let (answer, answered) = oneshot::channel();
    asking.send(answer).is_ok() && answered.await.unwrap_or(false)
}

/// One side of a store's requests: its permits and its connections.
#[derive(Clone, Debug)]
pub struct Side {
    pub share: Arc<Share>,
    pub pool: Arc<Pool>,
}

#[derive(Clone, Debug)]
pub struct StoreConnector {
    /// The store endpoint's authority, as its requests name it: with the
    /// bucket in it where the store is addressed that way.
    pub host: String,
    /// What a path holds before the key: `/bucket/` in path style, `/` where
    /// the bucket is in the host.
    pub before_key: String,
    /// What every key begins with that is not its tenant: `_backups/` in the
    /// backup store, nothing in the tenants'.
    pub before_tenant: &'static str,
    /// Every request through this client is the shipper's.
    pub shipper: bool,
    pub reads: Side,
    pub other: Side,
    /// The longest one request may take, its reply's body too.
    pub within: Duration,
}

impl StoreConnector {
    /// The tenant a request is of: by its key in the path; a LIST names it in
    /// its `prefix`, and a bulk delete's is what its caller said.
    fn tenant(&self, request: &HttpRequest, list: bool, bulk: bool) -> String {
        if bulk {
            if let Ok(tenant) = BULK.try_with(|call| call.tenant.clone()) {
                return tenant;
            }
        }
        let uri = request.uri();
        let key = match list {
            true => uri
                .query()
                .unwrap_or_default()
                .split('&')
                .find_map(|pair| pair.strip_prefix("prefix="))
                .unwrap_or_default(),
            false => uri
                .path()
                .strip_prefix(self.before_key.as_str())
                .unwrap_or_default(),
        };
        let key = percent_encoding::percent_decode_str(key).decode_utf8_lossy();
        let key = key.strip_prefix(self.before_tenant).unwrap_or(&key);
        key.split('/').next().unwrap_or_default().to_string()
    }
}

/// A reply's body, given up once the request's time has run out, holding the
/// request's permit until it ends.
struct Timed {
    body: Incoming,
    ends: Pin<Box<tokio::time::Sleep>>,
    /// Never read: dropping it is what gives the permit back.
    _permit: Option<Permit>,
}

impl Body for Timed {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        if std::future::Future::poll(self.ends.as_mut(), cx).is_ready() {
            let late = io::Error::from(io::ErrorKind::TimedOut);
            self._permit = None;
            return Poll::Ready(Some(Err(failed(HttpErrorKind::Timeout, late))));
        }
        let next = Pin::new(&mut self.body).poll_frame(cx);
        let ended = matches!(next, Poll::Ready(None | Some(Err(_))));
        if ended || self.body.is_end_stream() {
            self._permit = None;
        }
        next.map(|frame| {
            frame.map(|frame| frame.map_err(|error| failed(HttpErrorKind::Interrupted, error)))
        })
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

/// The connector's client for one set of the library's options.
#[derive(Debug)]
struct Routed {
    store: StoreConnector,
    plain: HttpClient,
}

#[async_trait]
impl HttpService for Routed {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let authority = request.uri().authority().map(|a| a.as_str());
        if authority != Some(self.store.host.as_str()) {
            return self.plain.execute(request).await;
        }
        let query = request.uri().query().unwrap_or_default();
        let list = query.split('&').any(|pair| pair.starts_with("list-type="));
        let bulk = *request.method() == Method::POST && query == "delete";
        let read = matches!(*request.method(), Method::GET | Method::HEAD) && !list;
        let delete = bulk || *request.method() == Method::DELETE;
        let side = if read {
            &self.store.reads
        } else {
            &self.store.other
        };
        let tenant = self.store.tenant(&request, list, bulk);
        let shipper = self.store.shipper;
        // A read's time starts once it may be sent, and its wait fails only
        // when the share has stopped granting; anything else waits inside its
        // bound, so that nothing is written later after its right was checked
        // than the bound allows.
        let (permit, ends) = match read {
            true => {
                let asked = tokio::time::Instant::now();
                let within = self.store.within;
                let named = tenant.clone();
                let permit = side
                    .share
                    .take_while_granting(tenant, shipper, within)
                    .await;
                // Of a kind the library does not retry.
                let permit = permit.ok_or_else(|| {
                    let stuck = io::Error::other(format!(
                        "no read permit of {} was granted for {within:?}: tenant {named} waited \
                         {:?}, with {} requests under way",
                        side.share.size(),
                        asked.elapsed(),
                        side.share.held(),
                    ));
                    failed(HttpErrorKind::Unknown, stuck)
                })?;
                (permit, tokio::time::Instant::now() + within)
            }
            false => {
                let ends = tokio::time::Instant::now() + self.store.within;
                let permit = tokio::time::timeout_at(ends, side.share.take(tenant, shipper))
                    .await
                    .map_err(|error| failed(HttpErrorKind::Timeout, error))?;
                (permit, ends)
            }
        };
        let call = BULK.try_with(Clone::clone).ok();
        let asking = match delete {
            true => call.as_ref().map(|call| call.asking.clone()),
            false => None,
        };
        let sending = side.pool.send(request, allowed(asking));
        let response = tokio::time::timeout_at(ends, sending)
            .await
            .map_err(|error| failed(HttpErrorKind::Timeout, error))??;
        if let (true, Some(call)) = (bulk, &call) {
            call.status
                .store(response.status().as_u16(), Ordering::SeqCst);
        }
        Ok(response.map(|body| {
            // Given back here where there is no body to come.
            let permit = (!body.is_end_stream()).then_some(permit);
            let ends = Box::pin(tokio::time::sleep_until(ends));
            HttpResponseBody::new(Timed {
                body,
                ends,
                _permit: permit,
            })
        }))
    }
}

impl HttpConnector for StoreConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Routed {
            store: self.clone(),
            plain: ReqwestConnector::default().connect(options)?,
        }))
    }
}
