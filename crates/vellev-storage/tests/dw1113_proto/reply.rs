//! PROTOTYPE (DW-1113). The stand-in's response bodies and headers.

use std::collections::HashMap;
use std::convert::Infallible;

use bytes::Bytes;
use futures::stream::{self, StreamExt};
use http_body_util::{combinators::BoxBody, BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::{Request, Response};

pub const CHUNK: usize = 64 * 1024;
pub const STAMP: &str = "Mon, 05 Oct 2026 09:00:00 GMT";

pub type Out = BoxBody<Bytes, Infallible>;

pub fn full(bytes: impl Into<Bytes>) -> Out {
    Full::new(bytes.into()).boxed()
}

pub fn reply(status: u16, body: Out) -> Response<Out> {
    Response::builder().status(status).body(body).unwrap()
}

pub fn tagged(status: u16, tag: &str, body: Out) -> Response<Out> {
    Response::builder()
        .status(status)
        .header("etag", format!("\"{tag}\""))
        .header("last-modified", STAMP)
        .body(body)
        .unwrap()
}

pub fn decoded(text: &str) -> String {
    percent_encoding::percent_decode_str(text)
        .decode_utf8_lossy()
        .into_owned()
}

pub fn escaped(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub fn unescaped(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

pub fn query(request: &Request<Incoming>) -> HashMap<String, String> {
    request
        .uri()
        .query()
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (decoded(key), decoded(value))
        })
        .collect()
}

/// `bytes` sent in chunks; half of them and then nothing, if `stall`.
pub fn streamed(bytes: usize, stall: bool) -> Out {
    let send = if stall { bytes / 2 } else { bytes };
    let block = Bytes::from(vec![7u8; CHUNK]);
    let chunks = stream::iter((0..send).step_by(CHUNK).map(move |at| {
        let chunk = block.slice(0..CHUNK.min(send - at));
        Ok::<_, Infallible>(Frame::data(chunk))
    }));
    match stall {
        true => BodyExt::boxed(StreamBody::new(chunks.chain(stream::pending()))),
        false => BodyExt::boxed(StreamBody::new(chunks)),
    }
}
