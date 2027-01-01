//! What reading a changes request holds in memory at its highest, for each
//! byte of its body (DW-1052): a node that holds many times what it is sent
//! is killed by the request, whatever it then answers. The test's own client
//! sends a body made before the measuring begins.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{Cluster, KEY};

struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

fn took(size: usize) {
    let held = HELD.fetch_add(size, Ordering::SeqCst) + size;
    MOST.fetch_max(held, Ordering::SeqCst);
}

// SAFETY: every call is the system allocator's, with what it was given.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        took(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        took(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::SeqCst);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // Both may stand at once while one is copied to the other.
        took(size);
        HELD.fetch_sub(layout.size(), Ordering::SeqCst);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const ABOUT: usize = 4 << 20;

fn id(n: usize) -> String {
    format!("00000000-0000-4000-8000-{n:012x}")
}

/// A batch of `ABOUT` bytes of the changes `change` makes.
fn batch(change: impl Fn(usize) -> String) -> Vec<u8> {
    let mut body = String::from("{\"changes\":[");
    for n in 0.. {
        if n > 0 {
            body.push(',');
        }
        body.push_str(&change(n));
        if body.len() >= ABOUT {
            break;
        }
    }
    body.push_str("]}");
    body.into_bytes()
}

fn upsert(n: usize, rest: &str) -> String {
    format!(
        "{{\"op\":\"upsert\",\"collection\":\"docs\",\"id\":\"{}\",{rest}}}",
        id(n)
    )
}

#[tokio::test]
async fn reading_a_request_holds_a_few_bytes_for_each_of_its_body() {
    let served = Cluster::new().taking(2 * ABOUT).serve().await;
    served.put("/v1/tenants/t", serde_json::json!({})).await;
    // One with the collection, so that a write is made there.
    served.put("/v1/tenants/w", serde_json::json!({})).await;
    let schema = serde_json::json!({
        "name": "docs",
        "properties": [{"name": "tags", "data_type": "text[]"}],
        "embedding": {"provider": "none", "model": "client", "dimensions": 2},
    });
    served.put("/v1/tenants/w/collections/docs", schema).await;

    let text = "word ".repeat(140);
    // 768 numbers of four bytes, as base64.
    let vector = "AACAPwAA".repeat(512);
    let long = "word ".repeat(200_000);
    let many = |n: usize| (0..n).map(|_| "\"ab\"").collect::<Vec<_>>().join(",");
    let shapes: [(&str, Vec<u8>, u16, Option<f64>); 7] = [
        (
            "deletes",
            batch(|n| {
                format!(
                    "{{\"op\":\"delete\",\"collection\":\"docs\",\"id\":\"{}\"}}",
                    id(n)
                )
            }),
            404,
            Some(9.0),
        ),
        (
            "vectors supplied",
            batch(|n| {
                upsert(
                    n,
                    &format!("\"properties\":{{\"body\":\"{text}\"}},\"vector\":\"{vector}\""),
                )
            }),
            404,
            Some(4.0),
        ),
        (
            "vectors to be made",
            batch(|n| upsert(n, &format!("\"properties\":{{\"body\":\"{text}{text}\"}}"))),
            404,
            Some(5.0),
        ),
        (
            "long text",
            batch(|n| upsert(n, &format!("\"properties\":{{\"body\":\"{long}\"}}"))),
            404,
            Some(4.5),
        ),
        // One change that is the whole body: its properties are read once.
        (
            "one large change",
            batch(|_| {
                upsert(
                    0,
                    &format!("\"properties\":{{\"tags\":[{}]}}", many(ABOUT / 5)),
                )
            }),
            404,
            Some(18.0),
        ),
        // The dearest of them: two bytes sent for each value held.
        (
            "one large change of numbers",
            batch(|_| {
                let ones = vec!["1"; ABOUT / 2].join(",");
                upsert(0, &format!("\"properties\":{{\"tags\":[{ones}]}}"))
            }),
            404,
            Some(30.0),
        ),
        // Refused at the first: nothing is to be reserved for the rest.
        (
            "numbers for changes",
            batch(|_| "1".into()),
            400,
            Some(30.0),
        ),
    ];

    let large = batch(|_| {
        upsert(
            0,
            &format!("\"properties\":{{\"tags\":[{}]}}", many(ABOUT / 5)),
        )
    });
    let shapes = shapes
        .into_iter()
        .map(|(shape, body, expected, bound)| ("t", shape, body, expected, bound))
        // Last, as what it writes stays held.
        .chain([("w", "one large change, written", large, 200, Some(20.0))]);

    let mut over = Vec::new();
    for (tenant, shape, body, expected, bound) in shapes {
        let body = bytes::Bytes::from(body);
        let size = body.len();
        // Where there is no such collection: read and checked, then refused.
        let request = served
            .http
            .post(format!("{}/v1/tenants/{tenant}/changes", served.url))
            .bearer_auth(KEY)
            .header("content-type", "application/json")
            .body(body.clone());
        let before = HELD.load(Ordering::SeqCst);
        MOST.store(before, Ordering::SeqCst);
        let response = request.send().await.unwrap();
        let status = response.status();
        let said = response.text().await.unwrap();
        let cost = (MOST.load(Ordering::SeqCst) - before) as f64 / size as f64;
        // To the stream itself, which the test harness does not hold back: the
        // figures are read from runs that pass too.
        writeln!(
            std::io::stderr(),
            "COST {shape}: {cost:.1} bytes held for each of {size}"
        )
        .unwrap();
        assert_eq!(status.as_u16(), expected, "{shape}: {said}");
        if let Some(bound) = bound.filter(|bound| cost > *bound) {
            over.push(format!("{shape}: {cost:.1}, over {bound}"));
        }
    }
    assert!(over.is_empty(), "{over:?}");
}
