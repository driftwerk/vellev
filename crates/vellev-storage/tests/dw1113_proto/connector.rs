//! PROTOTYPE (DW-1113). The object_store connector over [`Pool`]: GET and
//! HEAD go to `reads`, all else, LIST too, to `other`.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http::Method;
use http_body::{Body, Frame};
use hyper::body::Incoming;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
    HttpResponseBody, HttpService,
};
use object_store::ClientOptions;

use crate::batch::{self, BULK};
use crate::pool::{failed, Pool, SHIPPER};
use crate::share::{Grant, Share};

/// A body given up once the whole request's time has run out.
struct Timed {
    body: Incoming,
    ends: Pin<Box<tokio::time::Sleep>>,
    /// The request's permit, given back once the body has ended.
    grant: Option<Grant>,
}

impl Body for Timed {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        if self.ends.as_mut().poll(cx).is_ready() {
            let late = io::Error::from(io::ErrorKind::TimedOut);
            return Poll::Ready(Some(Err(failed(HttpErrorKind::Timeout, late))));
        }
        let next = Pin::new(&mut self.body).poll_frame(cx);
        let ended = matches!(next, Poll::Ready(None | Some(Err(_))));
        if ended || self.body.is_end_stream() {
            self.grant = None;
        }
        next.map(|frame| {
            frame.map(|frame| frame.map_err(|e| failed(HttpErrorKind::Interrupted, e)))
        })
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

#[derive(Clone)]
pub struct Routed {
    pub reads: Arc<Pool>,
    pub other: Arc<Pool>,
    pub within: Duration,
    /// The read permits, where reads have shares.
    pub share: Option<Arc<Share>>,
    /// The permits of all else, where it has shares.
    pub other_share: Option<Arc<Share>>,
    /// A fault planted: every tenant taken from the path.
    pub tenant_from_path: bool,
}

impl Routed {
    /// The tenant a request is of: by its key in the path; a LIST names it in
    /// its `prefix`, and a bulk delete's is what the caller said.
    fn tenant(&self, request: &HttpRequest, list: bool) -> String {
        let uri = request.uri();
        // Path style: `/bucket/key`.
        let path = uri.path().trim_start_matches('/');
        let key = path.split_once('/').map(|(_, key)| key).unwrap_or_default();
        let of_path = batch::tenant(key);
        if self.tenant_from_path {
            return of_path;
        }
        let query = uri.query().unwrap_or_default();
        if list {
            let prefix = query.split('&').find_map(|p| p.strip_prefix("prefix="));
            let prefix = prefix.unwrap_or_default();
            return batch::tenant(
                &percent_encoding::percent_decode_str(prefix).decode_utf8_lossy(),
            );
        }
        match *request.method() == Method::POST && query == "delete" {
            true => BULK.try_with(Clone::clone).unwrap_or(of_path),
            false => of_path,
        }
    }
}

impl std::fmt::Debug for Routed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Routed")
    }
}

#[async_trait]
impl HttpService for Routed {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let list = request
            .uri()
            .query()
            .is_some_and(|q| q.contains("list-type"));
        let read = matches!(*request.method(), Method::GET | Method::HEAD) && !list;
        let pool = if read { &self.reads } else { &self.other };
        // Taken before the request's time starts.
        let asked = tokio::time::Instant::now();
        let share = if read { &self.share } else { &self.other_share };
        let grant = match share {
            Some(share) => {
                let shipper = SHIPPER.try_with(|_| ()).is_ok();
                Some(share.take(self.tenant(&request, list), shipper).await)
            }
            None => None,
        };
        let before = asked.elapsed();
        let ends = tokio::time::Instant::now() + self.within;
        let response = tokio::time::timeout_at(ends, pool.send(request, before))
            .await
            .map_err(|e| failed(HttpErrorKind::Timeout, e))??;
        Ok(response.map(|body| {
            let ends = Box::pin(tokio::time::sleep_until(ends));
            let grant = grant.filter(|_| !body.is_end_stream());
            HttpResponseBody::new(Timed { body, ends, grant })
        }))
    }
}

impl HttpConnector for Routed {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        // One endpoint and static keys here: routing by host is the
        // product's, not this prototype's.
        Ok(HttpClient::new(self.clone()))
    }
}
