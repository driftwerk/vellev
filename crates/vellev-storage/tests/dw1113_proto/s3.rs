//! PROTOTYPE (DW-1113). As much of S3 as the prototype asks, in memory.
//!
//! Keys under `stream/<bytes>` are sent in chunks, `stall/<bytes>` half sent
//! and then nothing, `late/...` answered after 300 ms, `hold/...` PUTs never
//! read.

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{self, StreamExt};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::{Method, Request, Response};

use crate::rate::{paced, Rate, MIB};
use crate::reply::*;

pub struct Store {
    pub files: Mutex<BTreeMap<String, Bytes>>,
    uploads: Mutex<HashMap<String, BTreeMap<u32, Bytes>>>,
    next: AtomicUsize,
    /// The client ends' states at the most connections seen.
    pub most_open: Mutex<Vec<String>>,
    pub latency: Duration,
    up: Arc<Rate>,
    down: Arc<Rate>,
    /// MiB a second that one request gets at most.
    own: usize,
    /// Single `DELETE`s, bulk requests, and the most keys in one of those.
    pub deletes: Mutex<(usize, usize, usize)>,
}

impl Store {
    /// An empty store that answers `latency` late, over a link of `link`
    /// MiB a second each way, `own` to a request; 0 for no limit.
    pub fn over(latency: Duration, link: usize, own: usize) -> Self {
        Self {
            files: Mutex::default(),
            uploads: Mutex::default(),
            next: AtomicUsize::new(0),
            most_open: Mutex::default(),
            latency,
            up: Arc::new(Rate::mib(link)),
            down: Arc::new(Rate::mib(link)),
            own,
            deletes: Mutex::default(),
        }
    }

    /// `bytes` as a body, at the link's pace.
    fn sent(&self, bytes: Bytes) -> Out {
        let (link, own) = (self.down.clone(), Arc::new(Rate::mib(self.own)));
        let pieces = (0..bytes.len()).step_by(MIB / 4);
        let pieces = pieces.map(move |at| bytes.slice(at..bytes.len().min(at + MIB / 4)));
        let frames = stream::iter(pieces.collect::<Vec<_>>()).then(move |piece| {
            let (link, own) = (link.clone(), own.clone());
            async move {
                paced(&link, &own, piece.len()).await;
                Ok::<_, Infallible>(Frame::data(piece))
            }
        });
        BodyExt::boxed(StreamBody::new(frames))
    }

    /// A request's body, read at the link's pace.
    async fn received(&self, mut body: Incoming) -> Option<Bytes> {
        let own = Rate::mib(self.own);
        let mut all = Vec::new();
        while let Some(frame) = body.frame().await {
            if let Ok(data) = frame.ok()?.into_data() {
                paced(&self.up, &own, data.len()).await;
                all.extend_from_slice(&data);
            }
        }
        Some(all.into())
    }

    fn listed(&self, query: &HashMap<String, String>) -> Response<Out> {
        let prefix = query.get("prefix").cloned().unwrap_or_default();
        let after = query.get("start-after").cloned().unwrap_or_default();
        let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
        for (key, bytes) in self.files.lock().unwrap().iter() {
            if key.starts_with(&prefix) && key.as_str() > after.as_str() {
                let (key, size) = (escaped(key), bytes.len());
                xml.push_str(&format!(
                    "<Contents><Key>{key}</Key><Size>{size}</Size>\
                     <LastModified>2026-10-05T09:00:00.000Z</LastModified>\
                     <ETag>\"f\"</ETag></Contents>"
                ));
            }
        }
        xml.push_str("</ListBucketResult>");
        reply(200, full(xml))
    }

    /// `DeleteObjects`: every key the body names is deleted, one that says
    /// `refused` aside, and each is answered.
    fn bulk_delete(&self, keys: &[String]) -> Response<Out> {
        let mut files = self.files.lock().unwrap();
        let mut xml = String::from("<DeleteResult>");
        for key in keys {
            let name = escaped(key);
            if key.contains("refused") {
                xml.push_str(&format!(
                    "<Error><Key>{name}</Key><Code>AccessDenied</Code>\
                     <Message>refused</Message></Error>"
                ));
            } else {
                files.remove(key);
                xml.push_str(&format!("<Deleted><Key>{name}</Key></Deleted>"));
            }
        }
        xml.push_str("</DeleteResult>");
        reply(200, full(xml))
    }

    /// The file put under `key`, unless only a new one may be and one is.
    fn keep(&self, key: String, bytes: Bytes, only_new: bool) -> bool {
        let mut files = self.files.lock().unwrap();
        if only_new && files.contains_key(&key) {
            return false;
        }
        files.insert(key, bytes);
        true
    }

    fn read(&self, key: &str, range: Option<&str>, head: bool) -> Response<Out> {
        let Some(bytes) = self.files.lock().unwrap().get(key).cloned() else {
            return reply(404, full("<Error><Code>NoSuchKey</Code></Error>"));
        };
        let whole = bytes.len();
        let asked = range
            .and_then(|r| r.strip_prefix("bytes="))
            .and_then(|r| r.split_once('-'));
        let (from, to) = match asked {
            Some((from, to)) => (
                from.parse().unwrap_or(0usize).min(whole),
                to.parse::<usize>()
                    .map(|to| to + 1)
                    .unwrap_or(whole)
                    .min(whole),
            ),
            None => (0, whole),
        };
        let mut response = Response::builder()
            .status(if asked.is_some() { 206 } else { 200 })
            .header("etag", "\"f\"")
            .header("last-modified", STAMP)
            .header("content-length", to - from);
        if asked.is_some() {
            let last = to.saturating_sub(1);
            response = response.header("content-range", format!("bytes {from}-{last}/{whole}"));
        }
        let body = match head {
            true => full(""),
            false => self.sent(bytes.slice(from..to)),
        };
        response.body(body).unwrap()
    }

    fn multipart(
        &self,
        method: &Method,
        key: String,
        query: &HashMap<String, String>,
        body: Bytes,
        only_new: bool,
    ) -> Response<Out> {
        let name = escaped(&key);
        let Some(upload) = query.get("uploadId").cloned() else {
            let id = self.next.fetch_add(1, Ordering::SeqCst);
            return reply(
                200,
                full(format!(
                    "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>{name}</Key>\
                     <UploadId>u{id}</UploadId></InitiateMultipartUploadResult>"
                )),
            );
        };
        if method == Method::PUT {
            let part: u32 = query
                .get("partNumber")
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            let mut uploads = self.uploads.lock().unwrap();
            uploads.entry(upload).or_default().insert(part, body);
            return tagged(200, &format!("p{part}"), full(""));
        }
        let parts = self
            .uploads
            .lock()
            .unwrap()
            .remove(&upload)
            .unwrap_or_default();
        if method == Method::DELETE {
            return reply(204, full(""));
        }
        let whole: Vec<u8> = parts.into_values().flat_map(|part| part.to_vec()).collect();
        if !self.keep(key, whole.into(), only_new) {
            return reply(412, full(""));
        }
        tagged(
            200,
            "f",
            full(format!(
                "<CompleteMultipartUploadResult><Location>l</Location><Bucket>b</Bucket>\
                 <Key>{name}</Key><ETag>\"f\"</ETag></CompleteMultipartUploadResult>"
            )),
        )
    }
}

pub async fn answer(
    store: Arc<Store>,
    request: Request<Incoming>,
) -> Result<Response<Out>, Infallible> {
    let path = decoded(request.uri().path());
    // Path style: `/bucket/key`.
    let key = path.trim_start_matches('/').split_once('/');
    let key = key.map(|(_, key)| key).unwrap_or("").to_string();
    let query = query(&request);
    let method = request.method().clone();
    tokio::time::sleep(store.latency).await;
    if key.starts_with("late/") {
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    if key.contains("slow-reply/") {
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    for (prefix, stall) in [("stream/", false), ("stall/", true)] {
        if let (Some(rest), &Method::GET) = (key.strip_prefix(prefix), &method) {
            let bytes: usize = rest
                .split('/')
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            let response = Response::builder()
                .header("etag", "\"s\"")
                .header("last-modified", STAMP)
                .header("content-length", bytes)
                .body(streamed(bytes, stall))
                .unwrap();
            return Ok(response);
        }
    }
    if key.contains("hold/") && method == Method::PUT {
        let _unread = request;
        return std::future::pending().await;
    }
    if method == Method::GET && query.contains_key("list-type") {
        return Ok(store.listed(&query));
    }
    let range = request.headers().get("range").and_then(|v| v.to_str().ok());
    let range = range.map(str::to_string);
    let only_new = request.headers().contains_key("if-none-match");
    let Some(body) = store.received(request.into_body()).await else {
        return Ok(reply(400, full("")));
    };
    if method == Method::POST && query.contains_key("delete") {
        let body = String::from_utf8_lossy(&body);
        let keys: Vec<String> = body
            .split("<Key>")
            .skip(1)
            .filter_map(|rest| rest.split_once("</Key>"))
            .map(|(key, _)| unescaped(key))
            .collect();
        {
            let mut deletes = store.deletes.lock().unwrap();
            deletes.1 += 1;
            deletes.2 = deletes.2.max(keys.len());
        }
        // A key that says `hold/`: never answered.
        if keys.iter().any(|key| key.contains("hold/")) {
            return std::future::pending().await;
        }
        return Ok(store.bulk_delete(&keys));
    }
    let parted = query.contains_key("uploads") || query.contains_key("uploadId");
    Ok(match method {
        _ if parted => store.multipart(&method, key, &query, body, only_new),
        Method::PUT => match store.keep(key, body, only_new) {
            true => tagged(200, "f", full("")),
            false => reply(412, full("")),
        },
        Method::DELETE => {
            store.deletes.lock().unwrap().0 += 1;
            store.files.lock().unwrap().remove(&key);
            reply(204, full(""))
        }
        Method::GET => store.read(&key, range.as_deref(), false),
        Method::HEAD => store.read(&key, range.as_deref(), true),
        _ => reply(400, full("")),
    })
}
