//! What a node measures of the requests it answers, and where it serves
//! the measures: on a listener of their own, never on the API's.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::http::{Method, StatusCode};
use common::*;
use object_store::memory::InMemory;
use serde_json::{json, Value};
use vellev::metrics::{self, Stage};
use vellev_core::TenantId;
use vellev_node::{Settings, LET_GO_FLUSH_WITHIN};
use vellev_storage::blobs::{Blobs, CachedBlobs, ObjectBlobs};

const HYBRID: &str = "/v1/tenants/{tenant}/collections/{collection}/hybrid";
const LIST: &str = "/v1/tenants/{tenant}/collections/{collection}/list";

fn stage_count(text: &str, route: &str, stage: Stage) -> f64 {
    sample(
        text,
        "vellev_stage_seconds_count",
        &[("route", route), ("stage", stage.name())],
    )
    .unwrap_or(0.0)
}

fn work_sum(text: &str, route: &str, kind: &str) -> Option<f64> {
    sample(
        text,
        "vellev_search_work_sum",
        &[("route", route), ("kind", kind)],
    )
}

/// A node with `acme`'s notes embedded through a stand-in endpoint, three
/// of them, and a key for `acme`.
async fn embedded() -> (Served, String) {
    let url = keyed_embedding_server("sk-0123456789abcdef").await;
    let served = Cluster::new()
        .serve_embedding_keyed(&url, "sk-0123456789abcdef")
        .await;
    served
        .with_notes(json!({
            "provider": "http",
            "api": "openai",
            "url": url,
            "model": "stand-in",
            "dimensions": 2,
            "properties": ["title"],
        }))
        .await;
    for (n, title, kept) in [(1, "a red fox", 1), (2, "a fox den", 1), (3, "hens", 0)] {
        let note = json!({ "properties": { "title": title, "n": kept } });
        served.ok(Method::PUT, &object(n), Some(note)).await;
    }
    let issued = served.ok(Method::POST, "/v1/tenants/acme/keys", None).await;
    (served, issued["key"].as_str().unwrap().to_string())
}

async fn hybrid(served: &Served, key: &str, body: Value) -> Value {
    let path = format!("{NOTES}/hybrid");
    let (status, answer) = served
        .call_as(Some(key), Method::POST, &path, Some(body))
        .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    answer
}

#[tokio::test]
async fn a_search_by_text_is_timed_whole_and_in_every_stage() {
    let (served, key) = embedded().await;
    let filter = json!({ "eq": { "property": "n", "value": 1 } });
    let body = json!({ "text": "fox", "limit": 10, "filter": filter });
    hybrid(&served, &key, body).await;
    let text = served.app.metrics().encoded();
    let built = [("commit", vellev::COMMIT)];
    assert_eq!(sample(&text, "vellev_build_info", &built), Some(1.0));
    assert!(text.contains("# TYPE vellev_build_info gauge\n"), "{text}");
    for stage in Stage::ALL {
        assert_eq!(stage_count(&text, HYBRID, stage), 1.0, "{stage:?}\n{text}");
    }
    let whole = [("route", HYBRID), ("method", "POST"), ("status", "2xx")];
    assert_eq!(
        sample(&text, "vellev_request_seconds_count", &whole),
        Some(1.0)
    );
    served.stop().await;
}

#[tokio::test]
async fn the_seconds_histograms_have_the_old_edges_and_one_at_each_stage_target() {
    let (served, key) = embedded().await;
    let body = json!({ "text": "fox", "limit": 10 });
    hybrid(&served, &key, body).await;
    let text = served.app.metrics().encoded();
    let edges = |family: &str| -> Vec<String> {
        let own = format!("{family}_bucket{{le=\"");
        let mut seen: Vec<String> = Vec::new();
        for line in text.lines().filter(|l| l.contains(HYBRID)) {
            if let Some(rest) = line.strip_prefix(&own) {
                let le = rest.split('"').next().unwrap().to_string();
                if !seen.contains(&le) && le != "+Inf" {
                    seen.push(le);
                }
            }
        }
        seen
    };
    for family in ["vellev_request_seconds", "vellev_stage_seconds"] {
        let seen = edges(family);
        // 16 doubling edges, as they have always been written, and six more.
        for old in ["0.0001", "0.0002", "0.0128", "0.0256", "3.2768"] {
            assert!(seen.iter().any(|e| e == old), "{family}: {old} in {seen:?}");
        }
        for target in ["0.0005", "0.001", "0.002", "0.005", "0.01", "0.025"] {
            assert!(
                seen.iter().any(|e| e == target),
                "{family}: {target} in {seen:?}"
            );
        }
        assert_eq!(seen.len(), 22, "{family}: {seen:?}");
    }
    served.stop().await;
}

#[tokio::test]
async fn a_read_is_counted_once_as_it_is_given_its_turn_alone() {
    let (served, key) = embedded().await;
    let body = json!({ "text": "fox", "limit": 10 });
    hybrid(&served, &key, body).await;
    let text = served.app.metrics().encoded();
    // One read, alone: one observation of 1.
    assert_eq!(
        sample(&text, "vellev_reads_in_flight_at_start_count", &[]),
        Some(1.0),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_reads_in_flight_at_start_sum", &[]),
        Some(1.0)
    );
    served.stop().await;
}

#[tokio::test]
async fn a_search_reports_the_work_it_did_and_its_filters_selectivity() {
    let (served, key) = embedded().await;
    let filter = json!({ "eq": { "property": "n", "value": 1 } });
    let body = json!({ "text": "fox", "limit": 10, "filter": filter });
    hybrid(&served, &key, body).await;
    let text = served.app.metrics().encoded();
    assert_eq!(
        work_sum(&text, HYBRID, "exact_memtable"),
        Some(2.0),
        "the two notes the filter allows, each scored once\n{text}"
    );
    assert_eq!(work_sum(&text, HYBRID, "exact_segments"), Some(0.0));
    assert_eq!(
        work_sum(&text, HYBRID, "keyword_rows"),
        Some(2.0),
        "both allowed notes hold fox"
    );
    assert!(work_sum(&text, HYBRID, "postings").unwrap() >= 2.0);
    let share = sample(&text, "vellev_filter_selectivity_sum", &[("route", HYBRID)]);
    assert_eq!(share, Some(2.0 / 3.0), "two of three notes");
    served.stop().await;
}

#[tokio::test]
async fn a_read_that_is_no_search_does_no_search_work() {
    let (served, key) = embedded().await;
    let path = format!("{NOTES}/list");
    let (status, _) = served
        .call_as(
            Some(&key),
            Method::POST,
            &path,
            Some(json!({ "limit": 10 })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let text = served.app.metrics().encoded();
    assert_eq!(stage_count(&text, LIST, Stage::Read), 1.0);
    assert_eq!(stage_count(&text, LIST, Stage::Embed), 0.0);
    assert_eq!(work_sum(&text, LIST, "exact_memtable"), Some(0.0));
    assert_eq!(work_sum(&text, LIST, "postings"), Some(0.0));
    served.stop().await;
}

#[tokio::test]
async fn a_key_is_counted_as_looked_up_once_and_then_remembered() {
    let (served, key) = embedded().await;
    let lookups = |text: &str, outcome: &str| {
        sample(text, "vellev_key_lookups_total", &[("outcome", outcome)])
    };
    let before = served.app.metrics().encoded();
    assert_eq!(lookups(&before, "looked_up"), Some(0.0));
    for _ in 0..3 {
        hybrid(&served, &key, json!({ "text": "fox", "limit": 1 })).await;
    }
    let text = served.app.metrics().encoded();
    assert_eq!(lookups(&text, "looked_up"), Some(1.0), "{text}");
    assert_eq!(lookups(&text, "remembered"), Some(2.0));
    assert_eq!(lookups(&text, "busy"), Some(0.0));
    assert_eq!(
        stage_count(&text, HYBRID, Stage::Auth),
        3.0,
        "each request's key is found, however"
    );
    served.stop().await;
}

#[tokio::test]
async fn an_admin_key_is_no_lookup() {
    let (served, _) = embedded().await;
    served
        .ok(
            Method::POST,
            &format!("{NOTES}/hybrid"),
            Some(json!({ "text": "fox", "limit": 1 })),
        )
        .await;
    let text = served.app.metrics().encoded();
    assert_eq!(stage_count(&text, HYBRID, Stage::Auth), 0.0);
    assert_eq!(stage_count(&text, HYBRID, Stage::Read), 1.0);
    served.stop().await;
}

#[tokio::test]
async fn the_tenants_a_node_opens_and_its_reads_in_flight_are_counted() {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    let opens = |kind: &str| sample(&text, "vellev_tenant_opens_total", &[("kind", kind)]);
    assert_eq!(opens("writer"), Some(1.0), "{text}");
    assert_eq!(opens("copy"), Some(0.0));
    assert_eq!(sample(&text, "vellev_reads_in_flight", &[]), Some(0.0));
    assert_eq!(sample(&text, "vellev_reads_waiting", &[]), Some(0.0));
    served.stop().await;
}

#[tokio::test]
async fn metrics_are_served_on_their_own_listener_and_never_on_the_apis() {
    let (served, _) = embedded().await;
    for key in [Some(KEY), None] {
        let (status, _) = served.call_as(key, Method::GET, "/metrics", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "the API serves no metrics");
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/metrics", listener.local_addr().unwrap());
    let router = metrics::router(served.app.clone());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let response = reqwest::get(&url).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let kind = response.headers()["content-type"]
        .to_str()
        .unwrap()
        .to_string();
    assert!(kind.starts_with("text/plain; version=0.0.4"), "{kind}");
    let text = response.text().await.unwrap();
    assert!(text.contains("vellev_tenant_opens_total"), "{text}");
    assert!(text.ends_with("# EOF\n"), "{text}");
    served.stop().await;
}

#[tokio::test]
async fn a_refused_request_is_counted_by_its_status_class() {
    let (served, key) = embedded().await;
    let path = format!("{NOTES}/hybrid");
    let body = json!({ "text": "fox", "limit": 1, "alpha": 5.0 });
    let (status, answer) = served
        .call_as(Some(&key), Method::POST, &path, Some(body))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
    let text = served.app.metrics().encoded();
    let class = |status: &str| {
        let labels = [("route", HYBRID), ("method", "POST"), ("status", status)];
        sample(&text, "vellev_request_seconds_count", &labels)
    };
    assert_eq!(class("4xx"), Some(1.0), "{text}");
    assert_eq!(class("2xx"), None);
    served.stop().await;
}

/// Send `body` to `path` with `key`, with the length it has, if it has one.
async fn brought(served: &Served, key: &str, path: &str, body: reqwest::Body) -> StatusCode {
    // A connection each: one refused with its body unread is closed.
    reqwest::Client::new()
        .post(format!("{}{path}", served.url))
        .bearer_auth(key)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap()
        .status()
}

/// `bytes` of a body that declares no length.
fn unsized_body(bytes: Vec<u8>) -> reqwest::Body {
    reqwest::Body::wrap_stream(futures::stream::iter([std::io::Result::Ok(bytes)]))
}

/// A list of `bytes` in all, padded with the space JSON allows.
fn listing(bytes: usize) -> Vec<u8> {
    let mut listing = br#"{"limit":1}"#.to_vec();
    listing.resize(bytes, b' ');
    listing
}

/// The status line of the answer to a request to `path` with a key of no
/// one's, declaring a body of `length` bytes that never comes.
async fn declared(served: &Served, path: &str, length: u64) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let address = served.url.trim_start_matches("http://");
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let request = format!(
        "POST {path} HTTP/1.1\r\nhost: {address}\r\nauthorization: Bearer no-such-key\r\n\
         content-type: application/json\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = [0; 12];
    tokio::time::timeout(Duration::from_secs(30), stream.read_exact(&mut answer))
        .await
        .expect("an answer")
        .unwrap();
    String::from_utf8_lossy(&answer).into_owned()
}

#[tokio::test]
async fn a_requests_body_is_counted_by_its_size_and_outcome_refused_or_not() {
    let (served, key) = embedded().await;
    let path = format!("{NOTES}/list");
    let counted = |outcome: &str| {
        let text = served.app.metrics().encoded();
        let labels = [("route", LIST), ("outcome", outcome)];
        let of = |name: &str| sample(&text, name, &labels).unwrap_or(0.0);
        let within = |le: &str| {
            let labels = [("le", le), ("route", LIST), ("outcome", outcome)];
            sample(&text, "vellev_request_body_bytes_bucket", &labels).unwrap_or(0.0)
        };
        (
            of("vellev_request_body_bytes_count"),
            of("vellev_request_body_bytes_sum"),
            within("1024.0"),
            within("16384.0"),
        )
    };
    // A declared length: answered, refused unread for its key, and refused
    // for its size.
    let status = brought(&served, &key, &path, listing(2_000).into()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(counted("ok"), (1.0, 2_000.0, 0.0, 1.0));
    let status = brought(&served, "no-such-key", &path, listing(500).into()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(counted("error"), (1.0, 500.0, 1.0, 1.0));
    let over = MAX_BODY + 1_000;
    let status = brought(&served, &key, &path, listing(over).into()).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let capped = (MAX_BODY + 1) as f64;
    assert_eq!(counted("too_large"), (1.0, capped, 0.0, 0.0));
    // A caller's word for a length is taken no further than past the limit.
    assert_eq!(declared(&served, &path, 1 << 60).await, "HTTP/1.1 401");
    assert_eq!(counted("error"), (2.0, 500.0 + capped, 1.0, 1.0));
    // None declared: counted as read, none of it read where it is refused
    // first.
    let status = brought(&served, &key, &path, unsized_body(listing(3_000))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(counted("ok"), (2.0, 5_000.0, 0.0, 2.0));
    let status = brought(&served, "no-such-key", &path, unsized_body(listing(3_000))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(counted("error"), (3.0, 500.0 + capped, 2.0, 2.0));
    let status = brought(&served, &key, &path, unsized_body(listing(over))).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let (count, sum, ..) = counted("too_large");
    assert_eq!(count, 2.0);
    assert!(sum > capped + MAX_BODY as f64, "{sum}");
    // A request with no body is left out.
    served.ok(Method::GET, NOTES, None).await;
    let text = served.app.metrics().encoded();
    let of_a_get = [
        ("route", "/v1/tenants/{tenant}/collections/{collection}"),
        ("outcome", "ok"),
    ];
    let requests = sample(&text, "vellev_request_body_bytes_count", &of_a_get);
    assert_eq!(requests, Some(1.0), "the collection's making alone\n{text}");
    served.stop().await;
}

#[tokio::test]
async fn the_stages_of_a_request_do_not_overlap() {
    let (served, key) = embedded().await;
    hybrid(&served, &key, json!({ "text": "fox", "limit": 10 })).await;
    let text = served.app.metrics().encoded();
    let stages: f64 = Stage::ALL
        .iter()
        .map(|stage| {
            sample(
                &text,
                "vellev_stage_seconds_sum",
                &[("route", HYBRID), ("stage", stage.name())],
            )
            .unwrap_or(0.0)
        })
        .sum();
    let whole = [("route", HYBRID), ("method", "POST"), ("status", "2xx")];
    let whole = sample(&text, "vellev_request_seconds_sum", &whole).unwrap();
    assert!(
        stages <= whole,
        "the stages, {stages}s, are parts of the request, {whole}s\n{text}"
    );
    served.stop().await;
}

/// Track 2, V1: what waits in memory for a flush, and flushes that failed,
/// are on /metrics, so that rows piling up behind failing flushes are seen
/// before writes are refused for them.
#[tokio::test]
async fn what_waits_for_a_flush_and_flushes_that_failed_are_reported() {
    let (served, _key) = embedded().await;
    // What waits for a flush is as the last sweep found it.
    served.node.sweep_now().await;
    let text = served.app.metrics().encoded();
    let value = |name: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{name} ")))
            .and_then(|value| value.parse::<f64>().ok())
    };
    assert_eq!(value("vellev_flush_failures_total"), Some(0.0), "{text}");
    assert_eq!(value("vellev_writes_backlogged_total"), Some(0.0), "{text}");
    assert_eq!(
        value("vellev_writes_over_capacity_total"),
        Some(0.0),
        "{text}"
    );
    assert_eq!(
        value("vellev_writes_held_for_own_writes_total"),
        Some(0.0),
        "{text}"
    );
    assert_eq!(
        value("vellev_writes_held_for_dead_rows_total"),
        Some(0.0),
        "{text}"
    );
    // What shows a node refusing at capacity (DW-1052): there before the
    // first refusal, so that an alert on its rise has where to rise from.
    assert_eq!(
        value("vellev_writes_held_for_memory_total"),
        Some(0.0),
        "{text}"
    );
    assert!(
        text.contains("Writes refused as the node had no memory for them"),
        "{text}"
    );
    assert_eq!(
        value("vellev_writes_held_at_memory_line_total"),
        Some(0.0),
        "{text}"
    );
    for name in [
        "vellev_writes_held_for_vectors_total",
        "vellev_writes_held_for_unflushable_total",
    ] {
        assert_eq!(value(name), Some(0.0), "{text}");
    }
    assert_eq!(
        value("vellev_writes_never_fitting_total"),
        Some(0.0),
        "{text}"
    );
    assert_eq!(
        value("vellev_merge_turns_let_go_total"),
        Some(0.0),
        "{text}"
    );
    assert_eq!(value("vellev_merge_draining_bytes"), Some(0.0), "{text}");
    assert_eq!(value("vellev_flush_build_bytes"), Some(0.0), "{text}");
    assert_eq!(value("vellev_tenants_spared_bytes"), Some(0.0), "{text}");
    for how in ["merge_ended", "used", "bound", "line"] {
        let spared = sample(&text, "vellev_let_go_spares_total", &[("how", how)]);
        assert_eq!(spared, Some(0.0), "{how}: {text}");
    }
    assert_eq!(
        value("vellev_merge_commits_waiting_bytes"),
        Some(0.0),
        "{text}"
    );
    assert_eq!(value("vellev_merge_abandoned_bytes"), Some(0.0), "{text}");
    for outcome in ["opened", "failed"] {
        let waited = sample(
            &text,
            "vellev_reads_waited_for_writer_total",
            &[("outcome", outcome)],
        );
        assert_eq!(waited, Some(0.0), "{outcome}: {text}");
    }
    let given_up = value("vellev_opens_given_up_for_a_copy_total");
    assert_eq!(given_up, Some(0.0), "{text}");
    assert_eq!(
        value("vellev_read_copy_reopened_total"),
        Some(0.0),
        "{text}"
    );
    assert_eq!(value("vellev_tenants_freeing_bytes"), Some(0.0), "{text}");
    assert!(
        value("vellev_unflushed_rows").is_some_and(|rows| rows >= 1.0),
        "{text}"
    );
    assert!(
        value("vellev_unflushed_bytes").is_some_and(|bytes| bytes > 0.0),
        "{text}"
    );
    served.stop().await;
}

/// DW-642: how long calls to an embedding model take, by who runs the
/// model and what it is for, a series for each from the start.
#[tokio::test]
async fn the_time_calls_to_an_embedding_model_take_is_reported_by_provider_and_path() {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    let count = |text: &str, provider: &str, path: &str| {
        sample(
            text,
            "vellev_embed_seconds_count",
            &[("provider", provider), ("path", path)],
        )
    };
    for provider in ["local", "http", "bedrock"] {
        for path in ["search", "write"] {
            assert!(
                count(&text, provider, path).is_some(),
                "{provider} {path}: {text}"
            );
        }
    }
    // The node's own setup embedded three notes through the stand-in
    // endpoint, and nothing searched.
    assert!(
        count(&text, "http", "write").is_some_and(|calls| calls >= 1.0),
        "{text}"
    );
    assert_eq!(count(&text, "http", "search"), Some(0.0), "{text}");
    assert_eq!(count(&text, "local", "write"), Some(0.0), "{text}");
    served.stop().await;
}

/// The embed crate keeps its own bounds, as it does not know the storage
/// crate; they are held to be the node's one set.
#[test]
fn the_embed_timings_have_the_buckets_of_the_nodes_other_timings() {
    assert_eq!(vellev_embed::EMBED_BOUNDS, vellev_storage::timings::BOUNDS);
}

/// DW-642: the leases a node has taken, lost and given back, a series for
/// each from the start, and counted as the node holds tenants.
#[tokio::test]
async fn the_leases_taken_lost_and_given_back_are_reported() {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    let change = |text: &str, change: &str| {
        sample(text, "vellev_lease_changes_total", &[("change", change)])
    };
    for name in ["acquired", "lost", "released"] {
        assert!(change(&text, name).is_some(), "{name}: {text}");
    }
    assert_eq!(change(&text, "acquired"), Some(1.0), "acme: {text}");
    assert_eq!(change(&text, "lost"), Some(0.0), "{text}");
    assert_eq!(change(&text, "released"), Some(0.0), "{text}");
    served.stop().await;
}

/// DW-642: how long each kind of commit took the coordinator, as a
/// histogram by kind, with a series for each from the start.
#[tokio::test]
async fn the_time_each_kind_of_commit_takes_is_reported_by_kind() {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    let count =
        |text: &str, kind: &str| sample(text, "vellev_commit_seconds_count", &[("kind", kind)]);
    for kind in ["write", "flush", "curves", "merge", "restore"] {
        assert!(count(&text, kind).is_some(), "{kind}: {text}");
    }
    assert!(
        count(&text, "write").is_some_and(|writes| writes >= 1.0),
        "the node's own setup wrote: {text}"
    );
    assert_eq!(count(&text, "flush"), Some(0.0), "{text}");
    let acme = vellev_core::TenantId::new("acme").unwrap();
    served
        .node
        .tenant(&acme)
        .await
        .unwrap()
        .flush()
        .await
        .unwrap();
    let text = served.app.metrics().encoded();
    assert_eq!(count(&text, "flush"), Some(1.0), "{text}");
    assert!(
        sample(&text, "vellev_commit_seconds_sum", &[("kind", "flush")]).is_some_and(|s| s >= 0.0),
        "{text}"
    );
    served.stop().await;
}

/// A merge's spills are reported whether or not a node has any to report:
/// what they hold, those skipped for want of room, and those a disk failed.
#[tokio::test]
async fn what_merges_spill_is_reported() {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    assert_eq!(sample(&text, "vellev_merge_spill_bytes", &[]), Some(0.0));
    assert_eq!(sample(&text, "vellev_merge_cap_short", &[]), Some(0.0));
    let full = sample(&text, "vellev_segments_full_unclustered", &[]);
    assert_eq!(full, Some(0.0));
    let skipped = sample(&text, "vellev_merge_spills_skipped_total", &[]);
    assert_eq!(skipped, Some(0.0));
    let failed = sample(&text, "vellev_merge_spill_failures_total", &[]);
    assert_eq!(failed, Some(0.0));
}

/// Bench signals: the thread pools a node runs on, and how many reads may
/// run at once, are reported as they are, so that a run that sets them
/// can check they took.
#[tokio::test]
async fn the_thread_pools_and_reads_at_once_are_reported_as_they_are() {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    let threads = |pool: &str| sample(&text, "vellev_threads", &[("pool", pool)]);
    let workers = tokio::runtime::Handle::current().metrics().num_workers();
    assert_eq!(threads("tokio_workers"), Some(workers as f64), "{text}");
    assert_eq!(threads("rayon"), Some(rayon::current_num_threads() as f64));
    let limits = served.ok(Method::GET, "/v1/limits", None).await;
    assert_eq!(
        sample(&text, "vellev_reads_at_once", &[]),
        limits["reads_at_once"].as_f64(),
        "{limits}"
    );
    served.stop().await;
}

/// Bench signals: tenants with a flush or merge due or under way are
/// counted; three notes are fewer than a flush.
#[tokio::test]
async fn tenants_with_a_flush_or_merge_due_are_counted() {
    let (served, _) = embedded().await;
    served.node.sweep_now().await;
    let text = served.app.metrics().encoded();
    assert_eq!(
        sample(&text, "vellev_tenants_unsettled", &[]),
        Some(0.0),
        "{text}"
    );
    served.stop().await;
}

/// PR 12: what merges wrote and lost, in rows, is on /metrics; none yet on
/// a node that has merged nothing.
#[tokio::test]
async fn the_rows_merges_wrote_and_lost_are_reported() {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    for family in [
        "vellev_merge_rows_written_total",
        "vellev_merge_rows_lost_total",
    ] {
        assert_eq!(sample(&text, family, &[]), Some(0.0), "{text}");
    }
    served.stop().await;
}

/// The segments a node's tenants hold are reported by whether they are
/// clustered, with their rows; three notes are in no segment yet.
#[tokio::test]
async fn segments_are_reported_by_whether_they_are_clustered() {
    let (served, _) = embedded().await;
    served.node.sweep_now().await;
    let text = served.app.metrics().encoded();
    for index in ["clustered", "plain"] {
        assert_eq!(
            sample(&text, "vellev_segments", &[("index", index)]),
            Some(0.0),
            "{text}"
        );
        assert_eq!(
            sample(&text, "vellev_segment_rows", &[("index", index)]),
            Some(0.0)
        );
    }
    // And the clustered indexes by where their probes come from.
    for source in ["rows", "queries", "unknown", "unfit", "index"] {
        assert_eq!(
            sample(&text, "vellev_segment_probes", &[("source", source)]),
            Some(0.0),
            "{text}"
        );
    }
    served.stop().await;
}

/// VEL-84: a segment held without the index file it is due is counted on
/// /metrics, and no longer once it has been given one.
#[tokio::test]
async fn a_segment_missing_its_index_file_is_counted() {
    let cluster = Cluster::new();
    // One index for a few thousand rows, and nothing sweeps.
    let settings = |settings| Settings {
        memory: None,
        clustered_above: 4_000,
        ..settings
    };
    let acme = TenantId::new("acme").unwrap();
    let served = cluster.serve_unstarted_with(settings).await;
    note_in(&served, "acme", 1).await;
    let tenant = served.node.tenant(&acme).await.unwrap();
    let rows: Vec<u64> = (2..=4_100).collect();
    for batch in rows.chunks(500) {
        let row = |&n: &u64| vellev_storage::Mutation::Upsert {
            collection: vellev_core::CollectionName::new("notes").unwrap(),
            id: vellev_core::ObjectId(uuid::Uuid::from_u128(u128::from(n))),
            properties: json!({ "title": "fox", "n": n })
                .as_object()
                .unwrap()
                .clone(),
            vector: Some(vec![(n as f32).cos(), (n as f32).sin()]),
            only_if_version: None,
        };
        tenant
            .write(batch.iter().map(row).collect::<Vec<_>>())
            .await
            .unwrap();
    }
    tenant.flush().await.unwrap();
    drop(tenant);
    served.stop().await;

    let blobs = cluster.blobs();
    let files = blobs.list("").await.unwrap();
    let indexes: Vec<_> = files
        .iter()
        .filter(|file| file.key.ends_with(".index"))
        .collect();
    assert!(!indexes.is_empty(), "no clustered index was made");
    for index in indexes {
        // The last byte, so that the checksum no longer holds.
        let mut bytes = blobs.get(&index.key).await.unwrap().to_vec();
        *bytes.last_mut().unwrap() ^= 0xff;
        blobs.put(&index.key, bytes.into()).await.unwrap();
    }

    let served = cluster.serve_unstarted_with(settings).await;
    let tenant = served.node.tenant(&acme).await.unwrap();
    let missing = |served: &Served| {
        let text = served.app.metrics().encoded();
        sample(&text, "vellev_segments_index_missing", &[])
    };
    assert_eq!(missing(&served), Some(1.0));
    let repaired = tenant.writer().indexes_pass(&|| false).await.unwrap();
    assert!(repaired.is_some(), "the segment was given no index file");
    assert_eq!(missing(&served), Some(0.0));
    drop(tenant);
    served.stop().await;
}

/// Write `acme` three notes and `beta` one, with vectors supplied.
async fn two_tenants(served: &Served) {
    served.with_notes(supplied()).await;
    for n in 1..=3 {
        let note = json!({ "properties": { "title": format!("note {n}"), "n": n }, "vector": [1.0, n as f64] });
        served.ok(Method::PUT, &object(n), Some(note)).await;
    }
    note_in(served, "beta", 1).await;
}

/// Write `tenant` one note, numbered `n`, creating it and its notes
/// first if it has none.
async fn note_in(served: &Served, tenant: &str, n: u64) {
    let notes = format!("/v1/tenants/{tenant}/collections/notes");
    if n == 1 {
        served
            .ok(Method::PUT, &format!("/v1/tenants/{tenant}"), None)
            .await;
        served
            .ok(Method::PUT, &notes, Some(common::notes(supplied())))
            .await;
    }
    let note = json!({ "properties": { "title": format!("note {n}"), "n": n }, "vector": [1.0, n as f64] });
    let path = format!("{notes}/objects/{}", id(n));
    served.ok(Method::PUT, &path, Some(note)).await;
}

/// A node with a memory budget of `budget` bytes, if any, and two
/// tenants: `acme` with three notes and `beta` with one.
async fn holding(budget: Option<usize>) -> Served {
    let cluster = Cluster::new();
    let served = match budget {
        Some(bytes) => cluster.serve_within_memory(bytes).await,
        None => cluster.serve().await,
    };
    two_tenants(&served).await;
    served
}

/// Resident accounting PR 1: what the node reckons its tenants hold, the
/// figure its memory budget is held to, is on /metrics with that budget,
/// with how many tenants it holds open and the most any one holds, so
/// that they can be seen beside what the process really holds.
#[tokio::test]
async fn what_the_tenants_hold_and_the_memory_budget_are_reported() {
    const BUDGET: usize = 64 * 1024 * 1024;
    let served = holding(Some(BUDGET)).await;
    served.node.sweep_now().await;
    let text = served.app.metrics().encoded();
    let resident = served.node.resident();
    assert!(resident > 0, "two tenants with notes hold something");
    assert_eq!(
        sample(&text, "vellev_tenants_resident_bytes", &[("by", "rows")]),
        Some(resident as f64),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_memory_budget_bytes", &[]),
        Some(BUDGET as f64),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_tenants_open", &[("kind", "writer")]),
        Some(2.0),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_tenants_open", &[("kind", "copy")]),
        Some(0.0),
        "{text}"
    );
    // `acme` holds three notes to `beta`'s one: the most one holds is
    // more than half of what both hold, and less than all of it.
    let largest = sample(
        &text,
        "vellev_tenant_resident_largest_bytes",
        &[("by", "rows")],
    )
    .unwrap_or_else(|| panic!("no largest: {text}"));
    assert!(
        largest > resident as f64 / 2.0 && largest < resident as f64,
        "the most one of two tenants holds is {largest} of {resident}: {text}"
    );
    served.stop().await;
}

/// What the tenants hold and how many are open are reported as the last
/// sweep found them: the figures the memory budget was last held to, read
/// without holding any tenant. Tenants opened and rows written since show
/// there once the node next sweeps; what waits for a flush shows at once.
#[tokio::test]
async fn what_the_tenants_hold_is_reported_as_the_last_sweep_found_it() {
    // No budget, so that opening a tenant does not sweep at once: only the
    // test sweeps.
    let served = Cluster::new()
        .serve_unstarted_with(|settings| Settings {
            memory: None,
            ..settings
        })
        .await;
    note_in(&served, "acme", 1).await;
    served.node.sweep_now().await;
    let swept = served.app.metrics().encoded();
    let resident = |text: &str| sample(text, "vellev_tenants_resident_bytes", &[("by", "rows")]);
    let unflushed = |text: &str| sample(text, "vellev_unflushed_rows", &[]);
    assert_eq!(unflushed(&swept), Some(1.0), "{swept}");
    let first = resident(&swept).unwrap_or_else(|| panic!("{swept}"));
    note_in(&served, "acme", 2).await;
    note_in(&served, "beta", 1).await;
    let unswept = served.app.metrics().encoded();
    assert_eq!(resident(&unswept), Some(first), "as last swept: {unswept}");
    assert_eq!(unflushed(&unswept), Some(3.0), "as it is: {unswept}");
    assert_eq!(
        sample(&unswept, "vellev_tenants_open", &[("kind", "writer")]),
        Some(1.0),
        "as last swept: {unswept}"
    );
    served.node.sweep_now().await;
    let again = served.app.metrics().encoded();
    assert!(
        resident(&again).is_some_and(|bytes| bytes > first),
        "{again}"
    );
    assert_eq!(unflushed(&again), Some(3.0), "{again}");
    assert_eq!(
        sample(&again, "vellev_tenants_open", &[("kind", "writer")]),
        Some(2.0),
        "{again}"
    );
    served.stop().await;
}

/// CI on #165 (the 100k gate): the segments, what is unsettled and what
/// waits for a flush are as they are when scraped, never as some sweep
/// found them, for whatever reads them to tell the node has settled. With
/// no sweep at all, a tenant flushed and merged by its own maintenance
/// shows each step at the next scrape.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_segments_and_what_waits_are_as_they_are_when_scraped() {
    // Nothing sweeps; three rows are a flush.
    let served = Cluster::new()
        .serve_unstarted_with(|settings| Settings {
            memory: None,
            flush_rows: 3,
            ..settings
        })
        .await;
    let gauges = |served: &Served| {
        let text = served.app.metrics().encoded();
        let value = |name: &str, labels: &[(&str, &str)]| sample(&text, name, labels);
        let plain = value("vellev_segments", &[("index", "plain")]).unwrap_or(-1.0);
        let rows = value("vellev_segment_rows", &[("index", "plain")]).unwrap_or(-1.0);
        let unflushed = value("vellev_unflushed_rows", &[]).unwrap_or(-1.0);
        let unsettled = value("vellev_tenants_unsettled", &[]).unwrap_or(-1.0);
        (plain, rows, unflushed, unsettled)
    };
    let until = |what: &str, served: &Served, wanted: &dyn Fn((f64, f64, f64, f64)) -> bool| {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let seen = gauges(served);
            if wanted(seen) {
                return seen;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{what}: (segments, rows, unflushed, unsettled) stayed {seen:?}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    for n in 1..=2 {
        note_in(&served, "acme", n).await;
    }
    until("two rows wait", &served, &|(_, _, unflushed, _)| {
        unflushed == 2.0
    });
    note_in(&served, "acme", 3).await;
    until("one flush", &served, &|(
        plain,
        rows,
        unflushed,
        unsettled,
    )| {
        plain == 1.0 && rows == 3.0 && unflushed == 0.0 && unsettled == 0.0
    });
    // Nine rows more, flushed as they come, a flush taking whatever has
    // come by then, and merged as the node looks after the tenant: settled
    // at last with all twelve in segments but fewer than a flush.
    for n in 4..=12 {
        note_in(&served, "acme", n).await;
    }
    let (plain, rows, unflushed, _) = until("twelve rows settled", &served, &|(
        _,
        rows,
        unflushed,
        unsettled,
    )| {
        rows + unflushed == 12.0 && unflushed < 3.0 && unsettled == 0.0
    });
    // Just as the tenant holds them.
    let acme = served
        .node
        .tenant(&TenantId::new("acme").unwrap())
        .await
        .unwrap();
    let (held_rows, held_unflushed, held_segments) = acme.read(|state| {
        let metas: Vec<_> = state.segments().collect();
        let rows: u64 = metas.iter().map(|meta| meta.rows).sum();
        (rows as f64, state.unflushed() as f64, metas.len() as f64)
    });
    assert_eq!(
        (plain, rows, unflushed),
        (held_segments, held_rows, held_unflushed)
    );
    served.stop().await;
}

/// Review of #165, M1: reading the metrics never changes what the node
/// does. A sweep lets a tenant go only if nothing but the node holds it; a
/// scrape that held the tenants as it read them would keep them. So would
/// asking what the node holds, as warming does.
/// Scraped and asked without let-up from four threads while 32 idle
/// tenants put the node over its budget, three times over, every one is
/// let go each time: no sweep finds one held, and no merge is stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scraping_never_keeps_a_tenant_from_being_let_go() {
    let served = Cluster::new()
        .serve_made(
            |settings| Settings {
                memory: Some(1),
                // Swept every second.
                tenant_idle: Duration::from_secs(4),
                ..settings
            },
            |app| app,
        )
        .await;
    let tenants: Vec<String> = (0..32).map(|n| format!("t{n}")).collect();
    let scraping = Arc::new(AtomicBool::new(true));
    let scrapers: Vec<_> = (0..4)
        .map(|_| {
            let (app, scraping) = (served.app.clone(), scraping.clone());
            let node = served.node.clone();
            std::thread::spawn(move || {
                let mut scrapes = 0u64;
                while scraping.load(Ordering::Relaxed) {
                    std::hint::black_box(app.metrics().encoded());
                    // What warming asks before each copy it opens.
                    std::hint::black_box(node.resident());
                    scrapes += 1;
                }
                scrapes
            })
        })
        .collect();
    for round in 1..=3u64 {
        // Each tenant written to, which opens it, and then left idle.
        for tenant in &tenants {
            note_in(&served, tenant, round).await;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        // Let go, and a sweep since that found none.
        while served.node.census().holding.writers > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "round {round}: tenants still held: {:?}",
                served.node.census().holding
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    scraping.store(false, Ordering::Relaxed);
    let scrapes: u64 = scrapers.into_iter().map(|s| s.join().unwrap()).sum();
    assert!(scrapes > 100, "scraped only {scrapes} times");
    assert_eq!(
        served.node.tenants_kept_by_sweeps(),
        0,
        "a sweep found tenants held that nothing but the scrapes held"
    );
    let text = served.app.metrics().encoded();
    for reason in ["held", "building"] {
        let kept = sample(
            &text,
            "vellev_sweep_tenants_kept_total",
            &[("reason", reason)],
        );
        assert_eq!(kept, Some(0.0), "{reason}: {text}");
    }
    assert_eq!(
        sample(&text, "vellev_merges_stopped_for_budget_total", &[]),
        Some(0.0),
        "{text}"
    );
    served.stop().await;
}

/// M7-R4: merges stopped are on /metrics by why, each reason there from the
/// start, so that a rate over one reads from nothing: a tenant dropped
/// mid-merge shows as that, and a node shut down mid-merge as that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merges_stopped_are_reported_by_why() {
    let stopped = |served: &Served, reason: &str| {
        let text = served.app.metrics().encoded();
        let labels = [("reason", reason)];
        sample(&text, "vellev_merges_stopped_total", &labels)
            .unwrap_or_else(|| panic!("no count for {reason}\n{text}"))
    };
    let served = holding(None).await;
    for reason in ["let_go", "lease", "drop", "shutdown"] {
        assert_eq!(stopped(&served, reason), 0.0, "{reason}");
    }
    let builds = served.node.merge_builds().clone();
    builds.hold(Some(vellev_storage::Holding::UntilLetGo));
    for (name, drops) in [("acme", true), ("beta", false)] {
        let id = TenantId::new(name).unwrap();
        let tenant = served.node.tenant(&id).await.unwrap();
        tenant.flush().await.unwrap();
        for n in 10..13 {
            note_in(&served, name, n).await;
            tenant.flush().await.unwrap();
        }
        let merge = tokio::spawn(async move {
            let _ = tenant.compact(Duration::from_secs(60 * 60)).await;
        });
        tokio::time::timeout(Duration::from_secs(30), async {
            while builds.held() != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a merge came to build");
        match drops {
            true => assert!(served.node.drop_tenant(&id).await.unwrap()),
            false => served.node.shutdown().await,
        }
        builds.hold(None);
        merge.await.unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while builds.under_way() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the merge stopped ended");
        builds.hold(Some(vellev_storage::Holding::UntilLetGo));
    }
    builds.hold(None);
    assert_eq!(stopped(&served, "drop"), 1.0);
    assert_eq!(stopped(&served, "shutdown"), 1.0);
    assert_eq!(stopped(&served, "lease"), 0.0);
    assert_eq!(stopped(&served, "let_go"), 0.0);
    served.stop().await;
}

/// A store whose puts, once armed, wait until they are let go.
#[derive(Debug)]
struct HeldPuts {
    inner: Arc<dyn vellev_storage::blobs::Blobs>,
    armed: AtomicBool,
    held: AtomicBool,
    let_go: tokio::sync::Semaphore,
}

#[async_trait::async_trait]
impl vellev_storage::blobs::Blobs for HeldPuts {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        if self.armed.load(Ordering::SeqCst) {
            self.held.store(true, Ordering::SeqCst);
            let _let_go = self.let_go.acquire().await;
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.inner.get(key).await
    }
    async fn list(
        &self,
        prefix: &str,
    ) -> vellev_storage::Result<Vec<vellev_storage::blobs::Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// Write note `n` of `tenant`, and wait for the node to flush it.
async fn note_flushed(served: &Served, tenant: &str, n: u64) {
    note_in(served, tenant, n).await;
    let id = TenantId::new(tenant).unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let held = served.node.tenant(&id).await.unwrap();
            if held.read(vellev_storage::State::unflushed) == 0 {
                return;
            }
            drop(held);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the node never flushed the tenant");
}

/// M7-R4, `let_go`, the one way this is reached: a sweep takes a tenant
/// whose merge is queued for a turn, none free, and stops it there. It shows
/// as `let_go`, once, and not as a lease lost or a drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_stopped_as_its_tenant_is_let_go_is_reported_as_that() {
    let cluster = Cluster::new();
    let served = cluster
        .serve_unstarted_with(|settings| Settings {
            flush_rows: 1,
            tenant_idle: Duration::from_secs(1),
            ..settings
        })
        .await;
    let builds = served.node.merge_builds().clone();
    builds.hold(Some(vellev_storage::Holding::UntilLetGo));
    // Every turn taken, each by a tenant whose merge has planned.
    for turn in 0..vellev_storage::MERGE_BUILDS {
        let name = format!("held{turn}");
        for n in 1..=4 {
            note_flushed(&served, &name, n).await;
        }
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        while builds.held() != vellev_storage::MERGE_BUILDS {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the builds never held every turn");
    for n in 1..=4 {
        note_flushed(&served, "acme", n).await;
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        while builds.asking() != 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("acme's merge never queued for a turn");
    // Unused for longer than any tenant is kept regardless.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    served.node.sweep_now().await;
    builds.hold(None);
    let text = served.app.metrics().encoded();
    for (reason, count) in [("let_go", 1.0), ("lease", 0.0), ("drop", 0.0)] {
        let labels = [("reason", reason)];
        assert_eq!(
            sample(&text, "vellev_merges_stopped_total", &labels),
            Some(count),
            "{reason}\n{text}"
        );
    }
    served.stop().await;
}

/// A flush a store holds past what a sweep gives it is cut, and reported as
/// a flush skipped: the next opener replays those rows.
#[tokio::test]
async fn a_flush_skipped_as_its_tenant_is_let_go_is_reported_as_that() {
    let store = Arc::new(HeldPuts {
        inner: memory(),
        armed: AtomicBool::new(false),
        held: AtomicBool::new(false),
        let_go: tokio::sync::Semaphore::new(0),
    });
    let cluster = Cluster::new().through(store.clone());
    let served = cluster
        .serve_unstarted_with(|settings| Settings {
            memory: Some(1),
            flush_rows: 1_000_000,
            tenant_idle: Duration::from_secs(60 * 60),
            ..settings
        })
        .await;
    note_in(&served, "acme", 1).await;
    tokio::time::pause();
    // Unused for longer than any tenant is kept regardless.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    store.armed.store(true, Ordering::SeqCst);
    let bound = LET_GO_FLUSH_WITHIN + Duration::from_secs(1);
    tokio::time::timeout(bound, served.node.sweep_now())
        .await
        .expect("the sweep was held past its bound by a flush that hangs");
    tokio::time::resume();
    store.armed.store(false, Ordering::SeqCst);
    store
        .let_go
        .add_permits(tokio::sync::Semaphore::MAX_PERMITS / 2);
    let text = served.app.metrics().encoded();
    assert_eq!(
        sample(&text, "vellev_let_go_flushes_skipped_total", &[]),
        Some(1.0),
        "{text}"
    );
    served.stop().await;
}

/// Re-review of #165, L3: how long ago the census was taken is reported,
/// from the node's start until its first sweep, so that a sweep that has
/// stopped, and with it the budget, shows.
#[tokio::test]
async fn how_old_the_census_is_is_reported() {
    let served = Cluster::new()
        .serve_unstarted_with(|settings| settings)
        .await;
    let age = |served: &Served| {
        let text = served.app.metrics().encoded();
        sample(&text, "vellev_census_age_seconds", &[]).unwrap_or_else(|| panic!("{text}"))
    };
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert!(age(&served) >= 1.0, "never swept, as old as the node");
    served.node.sweep_now().await;
    assert!(age(&served) < 0.5, "just swept");
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert!(age(&served) >= 1.0, "a second since the sweep");
    served.stop().await;
}

/// A node with no memory budget says so by having no budget to report,
/// not a budget of nothing; what its tenants hold is reported all the
/// same.
#[tokio::test]
async fn a_node_without_a_memory_budget_reports_none() {
    let served = holding(None).await;
    served.node.sweep_now().await;
    let text = served.app.metrics().encoded();
    assert!(
        !text.contains("vellev_memory_budget_bytes"),
        "no budget, so none reported: {text}"
    );
    assert!(
        sample(&text, "vellev_tenants_resident_bytes", &[("by", "rows")])
            .is_some_and(|bytes| bytes > 0.0),
        "{text}"
    );
    served.stop().await;
}

const ALLOCATOR_COUNTS: [&str; 2] = [
    "vellev_allocator_allocated_bytes",
    "vellev_allocator_resident_bytes",
];

/// The allocator's own counts are reported only by a node told which
/// allocator it runs on: this test binary runs on the system's, where
/// jemalloc's counts would say nothing of the process.
#[tokio::test]
async fn a_node_not_told_its_allocator_reports_no_allocator_counts() {
    let served = holding(None).await;
    let text = served.app.metrics().encoded();
    for name in ALLOCATOR_COUNTS {
        assert!(!text.contains(name), "{name} reported: {text}");
    }
    served.stop().await;
}

/// jemalloc, linked but not the allocator this test binary runs on.
static NOT_GLOBAL: vellev::allocator::Allocator = vellev::allocator::Allocator::new();

/// Review of #165, M5: a node told it runs on jemalloc when it does not
/// finds jemalloc has allocated nothing, and reports none of its counts
/// rather than counts that say nothing of the process.
#[tokio::test]
async fn a_node_told_an_allocator_it_does_not_run_on_reports_no_allocator_counts() {
    let served = Cluster::new()
        .serve_made(|settings| settings, |app| app.running_on(&NOT_GLOBAL))
        .await;
    let text = served.app.metrics().encoded();
    for name in ALLOCATOR_COUNTS {
        assert!(!text.contains(name), "{name} reported: {text}");
    }
    served.stop().await;
}

/// The local embedding models loaded are counted, so that the step in the
/// process's memory as one loads, outside jemalloc, can be told from what
/// tenants hold. This node has none.
#[tokio::test]
async fn the_local_models_loaded_are_counted() {
    let served = holding(None).await;
    let text = served.app.metrics().encoded();
    assert_eq!(
        sample(&text, "vellev_local_models_loaded", &[]),
        Some(0.0),
        "{text}"
    );
    served.stop().await;
}

/// Linux's memory files as a container has them: the process's status,
/// and its cgroup's (v2) memory, its limit and its high mark (`max` for
/// none), its peak, its events and its kinds of memory, with `current` as
/// the cgroup's memory now.
fn linux_files(current: u64, max: &str, high: &str) -> (tempfile::TempDir, MemoryFiles) {
    let dir = tempfile::tempdir().unwrap();
    let status = dir.path().join("status");
    std::fs::write(
        &status,
        "Name:\tvellev\nVmRSS:\t    3000 kB\nRssAnon:\t    2000 kB\nRssFile:\t     900 kB\nRssShmem:\t     100 kB\n",
    )
    .unwrap();
    let cgroup = dir.path().join("cgroup");
    std::fs::create_dir(&cgroup).unwrap();
    let write = |name: &str, text: &str| std::fs::write(cgroup.join(name), text).unwrap();
    write("memory.current", &format!("{current}\n"));
    write("memory.max", &format!("{max}\n"));
    write("memory.high", &format!("{high}\n"));
    write("memory.peak", "6000000\n");
    write("memory.events", "low 0\nhigh 3\nmax 4\noom 1\noom_kill 2\n");
    write(
        "memory.stat",
        "anon 1048576\nfile 2097152\nfile_dirty 12288\nkernel 4096\nshmem 0\nfile_mapped 8192\n",
    );
    let files = MemoryFiles::at(status, Some(cgroup));
    (dir, files)
}

/// Resident accounting PR 1: the process's resident memory, anonymous and
/// file-backed apart, and its cgroup's memory, peak, limit, high mark,
/// events and kinds of memory are on /metrics as Linux's files say: what
/// the node is really held to, beside what it reckons its tenants hold.
#[tokio::test]
async fn the_process_and_its_cgroups_memory_are_reported_as_linux_says() {
    let (_dir, files) = linux_files(5_000_000, "2147483648", "1500000000");
    let served = Cluster::new().serve_reading_memory_from(files).await;
    let text = served.app.metrics().encoded();
    let value = |name: &str, labels: &[(&str, &str)]| sample(&text, name, labels);
    let resident = "vellev_process_resident_bytes";
    assert_eq!(
        value(resident, &[("kind", "anon")]),
        Some(2_048_000.0),
        "{text}"
    );
    assert_eq!(
        value(resident, &[("kind", "file")]),
        Some(921_600.0),
        "{text}"
    );
    assert_eq!(
        value("vellev_cgroup_memory_bytes", &[]),
        Some(5_000_000.0),
        "{text}"
    );
    assert_eq!(
        value("vellev_cgroup_memory_peak_bytes", &[]),
        Some(6_000_000.0),
        "{text}"
    );
    assert_eq!(
        value("vellev_cgroup_memory_max_bytes", &[]),
        Some(2_147_483_648.0),
        "{text}"
    );
    assert_eq!(
        value("vellev_cgroup_memory_high_bytes", &[]),
        Some(1_500_000_000.0),
        "{text}"
    );
    let events = "vellev_cgroup_memory_events_total";
    assert_eq!(value(events, &[("event", "high")]), Some(3.0), "{text}");
    assert_eq!(value(events, &[("event", "max")]), Some(4.0), "{text}");
    assert_eq!(value(events, &[("event", "oom")]), Some(1.0), "{text}");
    assert_eq!(value(events, &[("event", "oom_kill")]), Some(2.0), "{text}");
    let stat = "vellev_cgroup_memory_stat_bytes";
    assert_eq!(
        value(stat, &[("kind", "anon")]),
        Some(1_048_576.0),
        "{text}"
    );
    assert_eq!(
        value(stat, &[("kind", "file")]),
        Some(2_097_152.0),
        "{text}"
    );
    assert_eq!(
        value(stat, &[("kind", "file_dirty")]),
        Some(12_288.0),
        "{text}"
    );
    served.stop().await;
}

/// Where there are no such files, as on macOS, or no cgroup v2, nothing
/// of them is reported: no figure at all, never a figure of nothing. A
/// cgroup with no limit or high mark reports neither; one too old to keep
/// its peak reports none; and a figure too large to be one is left out.
#[tokio::test]
async fn memory_linux_does_not_say_is_not_reported() {
    let dir = tempfile::tempdir().unwrap();
    let nowhere = MemoryFiles::at(dir.path().join("status"), Some(dir.path().join("cgroup")));
    let served = Cluster::new().serve_reading_memory_from(nowhere).await;
    let text = served.app.metrics().encoded();
    for name in [
        "vellev_process_resident_bytes",
        "vellev_cgroup_memory",
        "vellev_memory_baseline_bytes",
    ] {
        assert!(!text.contains(name), "{name} reported: {text}");
    }
    served.stop().await;
    let none = MemoryFiles::at(dir.path().join("status"), None);
    let served = Cluster::new().serve_reading_memory_from(none).await;
    let text = served.app.metrics().encoded();
    assert!(!text.contains("vellev_cgroup_memory"), "{text}");
    served.stop().await;
    let (unlimited_dir, unlimited) = linux_files(5_000_000, "max", "max");
    std::fs::remove_file(unlimited_dir.path().join("cgroup/memory.peak")).unwrap();
    std::fs::write(
        unlimited_dir.path().join("status"),
        format!("RssAnon:\t{} kB\nRssFile:\t900 kB\n", u64::MAX / 1000),
    )
    .unwrap();
    let served = Cluster::new().serve_reading_memory_from(unlimited).await;
    let text = served.app.metrics().encoded();
    assert_eq!(
        sample(&text, "vellev_cgroup_memory_bytes", &[]),
        Some(5_000_000.0),
        "{text}"
    );
    for name in [
        "vellev_cgroup_memory_max_bytes",
        "vellev_cgroup_memory_high_bytes",
        "vellev_cgroup_memory_peak_bytes",
    ] {
        assert!(!text.contains(name), "{name} reported: {text}");
    }
    let resident = "vellev_process_resident_bytes";
    assert_eq!(sample(&text, resident, &[("kind", "anon")]), None, "{text}");
    assert_eq!(
        sample(&text, resident, &[("kind", "file")]),
        Some(921_600.0),
        "{text}"
    );
    served.stop().await;
}

/// What the process and its cgroup held as the node started, before any
/// tenant was opened, is kept as it was then: the node's own baseline,
/// which what its tenants hold comes on top of.
#[tokio::test]
async fn the_memory_held_as_the_node_started_is_kept_as_its_baseline() {
    let (dir, files) = linux_files(5_000_000, "max", "max");
    let served = Cluster::new().serve_reading_memory_from(files).await;
    std::fs::write(dir.path().join("cgroup/memory.current"), "7000000\n").unwrap();
    std::fs::write(
        dir.path().join("status"),
        "RssAnon:\t    9000 kB\nRssFile:\t     900 kB\n",
    )
    .unwrap();
    let text = served.app.metrics().encoded();
    let value = |name: &str, labels: &[(&str, &str)]| sample(&text, name, labels);
    assert_eq!(
        value("vellev_cgroup_memory_bytes", &[]),
        Some(7_000_000.0),
        "{text}"
    );
    let baseline = "vellev_memory_baseline_bytes";
    assert_eq!(
        value(baseline, &[("kind", "cgroup")]),
        Some(5_000_000.0),
        "{text}"
    );
    assert_eq!(
        value(baseline, &[("kind", "process_anon")]),
        Some(2_048_000.0),
        "{text}"
    );
    assert_eq!(
        value("vellev_process_resident_bytes", &[("kind", "anon")]),
        Some(9_216_000.0),
        "{text}"
    );
    served.stop().await;
}

/// Merge note, §9.4: the node's background work is served as it is timed.
/// A flush shows as the building lock's holder, its rows as awaiting a
/// merge; and every measure is there before anything has happened, the
/// histograms with every bucket and one past them all that holds the
/// whole count.
/// M2-R5 and R4: each of the two counts is served as its own.
#[tokio::test]
async fn skipped_rewrites_and_over_plan_merges_are_served_apart() {
    let (served, _key) = embedded().await;
    served.node.merge_builds().count_over(2, 3);
    let text = served.app.metrics().encoded();
    let skipped = sample(
        &text,
        "vellev_merges_skipped_total",
        &[("reason", "over_cap")],
    );
    let over_plan = sample(&text, "vellev_merge_reckoning_over_plan_total", &[]);
    assert_eq!((skipped, over_plan), (Some(2.0), Some(3.0)), "{text}");
}

#[tokio::test]
async fn the_nodes_background_work_is_served_as_it_is_timed() {
    let (served, _key) = embedded().await;
    let acme = served.node.tenant(&TenantId::new("acme").unwrap()).await;
    acme.unwrap().flush().await.unwrap();
    served.node.sweep_now().await;
    let text = served.app.metrics().encoded();
    let held = |holder: &str| {
        let count = sample(
            &text,
            "vellev_building_held_seconds_count",
            &[("holder", holder)],
        );
        let past_all = sample(
            &text,
            "vellev_building_held_seconds_bucket",
            &[("le", "+Inf"), ("holder", holder)],
        );
        assert_eq!(count, past_all, "{holder}: {text}");
        count
    };
    assert_eq!(held("flush"), Some(1.0), "{text}");
    for holder in ["merge_commit", "curves", "clean", "restore"] {
        assert!(held(holder).is_some(), "{holder}: {text}");
        let waited = sample(
            &text,
            "vellev_building_wait_seconds_count",
            &[("holder", holder)],
        );
        assert!(waited.is_some(), "{holder}: {text}");
    }
    for phase in [
        "turn",
        "turn_idle",
        "working",
        "gather",
        "build",
        "encode",
        "upload",
        "load",
    ] {
        let count = sample(
            &text,
            "vellev_merge_phase_seconds_count",
            &[("phase", phase)],
        );
        assert!(count.is_some(), "{phase}: {text}");
        let given_up = sample(
            &text,
            "vellev_merge_given_up_seconds_count",
            &[("phase", phase)],
        );
        let timed_given_up = !phase.starts_with("turn");
        assert_eq!(given_up.is_some(), timed_given_up, "{phase}: {text}");
    }
    for outcome in [
        "committed",
        "nothing",
        "stale",
        "changed",
        "uncovered",
        "stopped",
        "failed",
    ] {
        let ended = sample(&text, "vellev_merges_ended_total", &[("outcome", outcome)]);
        assert!(ended.is_some(), "{outcome}: {text}");
    }
    for part in ["wait", "queued", "not_reached", "held"] {
        let count = sample(
            &text,
            "vellev_flush_to_let_go_seconds_count",
            &[("part", part)],
        );
        assert_eq!(count, Some(0.0), "{part}: {text}");
    }
    for reason in ["held", "building"] {
        let count = sample(
            &text,
            "vellev_sweep_kept_seconds_count",
            &[("reason", reason)],
        );
        assert_eq!(count, Some(0.0), "{reason}: {text}");
    }
    assert_eq!(
        sample(&text, "vellev_let_go_flushes_skipped_total", &[]),
        Some(0.0),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_hard_line_stops_total", &[]),
        Some(0.0),
        "{text}"
    );
    let over_cap = [("reason", "over_cap")];
    assert_eq!(
        sample(&text, "vellev_merges_skipped_total", &over_cap),
        Some(0.0),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_merge_reckoning_over_plan_total", &[]),
        Some(0.0),
        "{text}"
    );
    for reason in ["idle", "budget", "hard_line"] {
        let let_go = sample(&text, "vellev_tenants_let_go_total", &[("reason", reason)]);
        assert_eq!(let_go, Some(0.0), "{reason}: {text}");
    }
    for name in [
        "vellev_flush_due_seconds_count",
        "vellev_backlog_seconds_count",
    ] {
        assert!(sample(&text, name, &[]).is_some(), "{name}: {text}");
    }
    assert_eq!(
        sample(&text, "vellev_merge_build_largest_bytes", &[]),
        Some(0.0)
    );
    assert_eq!(
        sample(&text, "vellev_segments_unmerged", &[]),
        Some(1.0),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_segment_rows_unmerged", &[]),
        Some(3.0),
        "{text}"
    );
    served.stop().await;
}

#[tokio::test]
async fn a_node_with_a_cache_reports_its_size_and_the_room_on_its_disk_and_one_without_reports_none(
) {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    assert!(
        !text.contains("vellev_cache_"),
        "no cache, none reported: {text}"
    );
    served.stop().await;

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a"), vec![1u8; 300]).unwrap();
    std::fs::write(dir.path().join("b"), vec![1u8; 200]).unwrap();
    let limits = vellev::server::Limits {
        results: MAX_LIMIT,
        body: MAX_BODY,
        embedding_urls: Arc::from(Vec::new()),
        reads: READS,
        reads_wait: Duration::from_millis(50),
    };
    let app = vellev::server::App::new([KEY.to_string()].into(), limits).watching_cache(dir.path());
    // The first walk is done on a thread of its own: nothing is reported
    // before it is, and then what it found.
    let until = std::time::Instant::now() + Duration::from_secs(20);
    let text = loop {
        let text = app.metrics().encoded();
        if text.contains("vellev_cache_bytes") || std::time::Instant::now() > until {
            break text;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(
        sample(&text, "vellev_cache_bytes", &[]),
        Some(500.0),
        "{text}"
    );
    assert_eq!(sample(&text, "vellev_cache_entries", &[]), Some(2.0));
    // The room and the size are those the disk itself gives, the room as
    // of the scrape give or take what others write meanwhile.
    let (room, size) = vellev_storage::blobs::disk_room(dir.path()).unwrap();
    let slack = 256.0 * 1024.0 * 1024.0;
    let reported = |name: &str| sample(&text, name, &[]).unwrap();
    assert!(
        (reported("vellev_cache_disk_free_bytes") - room as f64).abs() < slack,
        "{text}"
    );
    assert_eq!(reported("vellev_cache_disk_bytes"), size as f64, "{text}");
    assert!(
        room < size,
        "the plant check needs a disk with something on it"
    );
    assert!(sample(&text, "vellev_cache_walk_age_seconds", &[]).unwrap() < 60.0);
    // Nothing says what a limit has done where none is set: no series.
    assert!(
        !text.contains("cache_evictions") && !text.contains("cache_budget_bytes"),
        "{text}"
    );
}

/// While the node is still starting (its coordinator unreachable) the cache
/// has no budget yet, and the counters read 0 from the first scrape, so that
/// a rate over them misses nothing and an alert on their absence does not
/// fire; the budget is not known, and is not reported as 0.
#[tokio::test]
async fn the_cache_counters_read_zero_before_its_budget_is_known() {
    let dir = tempfile::tempdir().unwrap();
    let limits = vellev::server::Limits {
        results: MAX_LIMIT,
        body: MAX_BODY,
        embedding_urls: Arc::from(Vec::new()),
        reads: READS,
        reads_wait: Duration::from_millis(50),
    };
    let app = vellev::server::App::new([KEY.to_string()].into(), limits)
        .watching_cache(dir.path())
        .counting_cache(|| Some(Default::default()));
    let text = app.metrics().encoded();
    for name in [
        "vellev_cache_evictions_total",
        "vellev_cache_evicted_bytes_total",
        "vellev_cache_writes_skipped_total",
        "vellev_cache_held_unnamed_bytes",
    ] {
        assert_eq!(sample(&text, name, &[]), Some(0.0), "{name}: {text}");
    }
    assert!(!text.contains("vellev_cache_budget_bytes"), "{text}");
    // What the node passes is that: no cache has been made in this process,
    // and it says all zeros, not nothing.
    assert_eq!(
        vellev::metrics::node_cache_stats(),
        Some(vellev_storage::budget::CacheStats::default())
    );
    // And a source that says there is no cache says nothing.
    let none = vellev::server::App::new(
        [KEY.to_string()].into(),
        vellev::server::Limits {
            results: MAX_LIMIT,
            body: MAX_BODY,
            embedding_urls: Arc::from(Vec::new()),
            reads: READS,
            reads_wait: Duration::from_millis(50),
        },
    )
    .counting_cache(|| None);
    let text = none.metrics().encoded();
    assert!(!text.contains("vellev_cache_evictions"));
    for name in [
        "vellev_cache_copy_failures",
        "vellev_cache_vectors_held",
        "vellev_cache_loading_wait_seconds",
    ] {
        assert!(!text.contains(name), "no cache, yet {name}: {text}");
    }
}

/// What the cache's size limit has done is reported (DW-986): the budget as
/// a gauge, what was taken away and what was not copied as counters.
#[tokio::test]
async fn what_the_cache_limit_has_done_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let limits = vellev::server::Limits {
        results: MAX_LIMIT,
        body: MAX_BODY,
        embedding_urls: Arc::from(Vec::new()),
        reads: READS,
        reads_wait: Duration::from_millis(50),
    };
    let stats = Arc::new(std::sync::Mutex::new(vellev_storage::budget::CacheStats {
        budget_bytes: 4_000_000,
        evictions: 3,
        evicted_bytes: 123_456,
        writes_skipped: 7,
        held_unnamed_bytes: 999,
    }));
    let read = stats.clone();
    let app = vellev::server::App::new([KEY.to_string()].into(), limits)
        .watching_cache(dir.path())
        .counting_cache(move || Some(*read.lock().unwrap()));
    let text = app.metrics().encoded();
    let reported = |name: &str| sample(&text, name, &[]);
    assert_eq!(
        reported("vellev_cache_budget_bytes"),
        Some(4_000_000.0),
        "{text}"
    );
    assert_eq!(
        reported("vellev_cache_evictions_total"),
        Some(3.0),
        "{text}"
    );
    assert_eq!(
        reported("vellev_cache_evicted_bytes_total"),
        Some(123_456.0)
    );
    assert_eq!(reported("vellev_cache_writes_skipped_total"), Some(7.0));
    assert_eq!(reported("vellev_cache_held_unnamed_bytes"), Some(999.0));
    stats.lock().unwrap().evictions = 4;
    let text = app.metrics().encoded();
    assert_eq!(
        sample(&text, "vellev_cache_evictions_total", &[]),
        Some(4.0)
    );
}

#[tokio::test]
async fn a_cache_directory_that_cannot_be_read_is_not_reported_as_an_empty_one() {
    let dir = tempfile::tempdir().unwrap();
    let limits = vellev::server::Limits {
        results: MAX_LIMIT,
        body: MAX_BODY,
        embedding_urls: Arc::from(Vec::new()),
        reads: READS,
        reads_wait: Duration::from_millis(50),
    };
    let app = vellev::server::App::new([KEY.to_string()].into(), limits)
        .watching_cache(dir.path().join("not-there"));
    // The walk is done once its age is reported.
    let until = std::time::Instant::now() + Duration::from_secs(20);
    let text = loop {
        let text = app.metrics().encoded();
        if text.contains("vellev_cache_walk_age_seconds") || std::time::Instant::now() > until {
            break text;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(text.contains("vellev_cache_walk_age_seconds"), "{text}");
    assert!(!text.contains("vellev_cache_bytes"), "{text}");
    assert!(!text.contains("vellev_cache_entries"), "{text}");
}

#[tokio::test]
async fn every_way_the_store_and_the_coordinator_can_fail_has_a_series_from_the_start() {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    let series = |family: &str| {
        text.lines()
            .filter(|line| line.starts_with(&format!("{family}{{")))
            .count()
    };
    // Six operations, three and two ways of failing: no more, whatever the
    // node has done, so that the family's size does not grow with its use.
    assert_eq!(series("vellev_store_errors_total"), 6 * 3, "{text}");
    assert_eq!(series("vellev_coordinator_errors_total"), 6 * 2, "{text}");
    for (operation, kind) in [("get", "timeout"), ("put", "missing"), ("delete", "other")] {
        assert!(
            sample(
                &text,
                "vellev_store_errors_total",
                &[("operation", operation), ("kind", kind)]
            )
            .is_some(),
            "{text}"
        );
    }
    assert!(
        sample(
            &text,
            "vellev_coordinator_errors_total",
            &[("operation", "commit"), ("kind", "timeout")]
        )
        .is_some(),
        "{text}"
    );
    served.stop().await;
}

/// DW-1174: what the disk cache has had go wrong or kept it waiting is
/// there to alert on before any of it has happened, and counts it.
#[tokio::test]
async fn what_the_disk_cache_hides_has_a_series_from_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let limits = vellev::server::Limits {
        results: MAX_LIMIT,
        body: MAX_BODY,
        embedding_urls: Arc::from(Vec::new()),
        reads: READS,
        reads_wait: Duration::from_millis(50),
    };
    let app = vellev::server::App::new([KEY.to_string()].into(), limits).watching_cache(dir.path());
    // There before anything of this test's has happened.
    let before = app.metrics().encoded();
    for name in [
        "vellev_cache_copy_failures_total",
        "vellev_cache_vectors_held_total",
        "vellev_cache_loading_wait_seconds_count",
        "vellev_cache_loading_wait_seconds_sum",
    ] {
        assert!(sample(&before, name, &[]).is_some(), "{name}: {before}");
    }
    // A file fetched, which waits for a turn; and two copies a cache does
    // not take, a file standing where its directory would be.
    let store: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let key = "t/0/vectors/a.vectors";
    let file = bytes::Bytes::from_static(b"a file");
    store.put(key, file.clone()).await.unwrap();
    let cached = CachedBlobs::new(store.clone(), dir.path().join("cache"));
    assert!(cached.fetch_local(key).await.unwrap().is_some());
    let blocked = dir.path().join("blocked");
    std::fs::write(&blocked, b"in the way").unwrap();
    let cached = CachedBlobs::new(store, blocked);
    cached.put(key, file.clone()).await.unwrap();
    cached.put(key, file).await.unwrap();
    let text = app.metrics().encoded();
    // Each series its own count: no other test here fails a copy or has
    // one taken away.
    let value = |name: &str| sample(&text, name, &[]).unwrap();
    assert!(value("vellev_cache_copy_failures_total") >= 2.0, "{text}");
    assert_eq!(value("vellev_cache_vectors_held_total"), 0.0, "{text}");
    assert!(value("vellev_cache_loading_wait_seconds_count") >= 1.0);
}

/// DW-692: a run of continuous backup that stalls is counted, by why, so
/// that a corrupt checkpoint file is seen without reading logs.
#[tokio::test]
async fn the_stalls_of_continuous_backup_are_reported_by_reason() {
    let (served, _) = embedded().await;
    let text = served.app.metrics().encoded();
    for reason in vellev_storage::shipper::STALL_REASONS {
        assert!(
            sample(&text, "vellev_shipping_stalls_total", &[("reason", reason)]).is_some(),
            "{reason}: {text}"
        );
    }
}

/// DW-667: how long tenants have gone without a backup, how long the last
/// pass took, and how backups fail, are reported, with the tenants named
/// only as the worst are, and the overdue counted of all.
#[tokio::test]
async fn how_long_tenants_have_gone_without_a_backup_and_how_backups_fail_are_reported() {
    let store: Arc<dyn vellev_storage::blobs::Blobs> = Arc::new(
        vellev_storage::blobs::ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new())),
    );
    let served = Cluster::new().serve_backing_up_to(store).await;
    let before = served.app.metrics().encoded();
    for name in [
        "vellev_backups_overdue",
        "vellev_backup_tenants",
        "vellev_backup_oldest_age_seconds",
    ] {
        assert!(
            sample(&before, name, &[]).is_none(),
            "{name} before it is read: {before}"
        );
    }
    for stage in ["claim", "backup", "prune", "ages"] {
        assert_eq!(
            sample(&before, "vellev_backup_failures_total", &[("stage", stage)]),
            Some(0.0),
            "{stage}: {before}"
        );
    }

    note_in(&served, "acme", 1).await;
    note_in(&served, "beta", 1).await;
    served.node.back_up_due().await.unwrap();
    served.node.read_backup_ages().await.unwrap();
    let text = served.app.metrics().encoded();
    // DW-1005: a store in memory gives no MD5 ETags, so each tenant's one
    // record was read and not remembered.
    for (name, value) in [
        ("vellev_backup_records_unproven_total", 2.0),
        ("vellev_backup_summaries_unfit_total", 0.0),
        ("vellev_backup_summary_bytes", 0.0),
    ] {
        assert_eq!(sample(&text, name, &[]), Some(value), "{name}: {text}");
    }
    for why in ["gone", "differed", "listing"] {
        let held = sample(
            &text,
            "vellev_backup_prune_held_back_total",
            &[("why", why)],
        );
        assert_eq!(held, Some(0.0), "{why}: {text}");
    }
    assert_eq!(
        sample(&text, "vellev_backup_tenants", &[]),
        Some(2.0),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_backups_overdue", &[]),
        Some(0.0),
        "{text}"
    );
    assert!(
        sample(&text, "vellev_backup_oldest_age_seconds", &[]).is_some(),
        "{text}"
    );
    assert!(
        sample(&text, "vellev_backup_pass_seconds", &[]).is_some(),
        "{text}"
    );
    assert!(
        sample(&text, "vellev_backup_longest_seconds", &[]).is_some(),
        "{text}"
    );
    // DW-1085: the longest of the passes lately, which a pass that finds
    // nothing due does not take the time of.
    let longest = sample(&text, "vellev_backup_pass_longest_recent_seconds", &[])
        .unwrap_or_else(|| panic!("{text}"));
    assert!(
        longest >= sample(&text, "vellev_backup_pass_seconds", &[]).unwrap(),
        "{text}"
    );
    for tenant in ["acme", "beta"] {
        assert!(
            sample(&text, "vellev_backup_age_seconds", &[("tenant", tenant)]).is_some(),
            "{tenant}: {text}"
        );
    }

    // A tenant removed has left the worst, and its series with it.
    served.ok(Method::DELETE, "/v1/tenants/beta", None).await;
    served.node.read_backup_ages().await.unwrap();
    let after = served.app.metrics().encoded();
    assert_eq!(
        sample(&after, "vellev_backup_tenants", &[]),
        Some(1.0),
        "{after}"
    );
    assert!(
        sample(&after, "vellev_backup_age_seconds", &[("tenant", "beta")]).is_none(),
        "{after}"
    );
    assert!(
        sample(&after, "vellev_backup_age_seconds", &[("tenant", "acme")]).is_some(),
        "{after}"
    );
    served.stop().await;
}

/// A node that runs as it is deployed reads the ages itself, once a pass
/// has looked for tenants to back up.
#[tokio::test]
async fn a_node_that_backs_up_of_its_own_accord_reads_the_ages_itself() {
    let store: Arc<dyn vellev_storage::blobs::Blobs> = Arc::new(
        vellev_storage::blobs::ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new())),
    );
    let served = Cluster::new().serve_started_backing_up_to(store).await;
    note_in(&served, "acme", 1).await;
    let mut text = String::new();
    for _ in 0..200 {
        text = served.app.metrics().encoded();
        if sample(&text, "vellev_backup_age_seconds", &[("tenant", "acme")]).is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        sample(&text, "vellev_backup_tenants", &[]),
        Some(1.0),
        "{text}"
    );
    assert!(
        sample(&text, "vellev_backup_age_seconds", &[("tenant", "acme")]).is_some(),
        "{text}"
    );
    served.stop().await;
}

/// A node that ships says how far behind it is, and shows nothing at all
/// where it does not ship.
#[tokio::test]
async fn a_node_that_ships_says_how_far_behind_it_is() {
    let store: Arc<dyn vellev_storage::blobs::Blobs> = Arc::new(
        vellev_storage::blobs::ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new())),
    );
    let not = Cluster::new()
        .serve_started_backing_up_to(store.clone())
        .await;
    let text = not.app.metrics().encoded();
    assert!(!text.contains("vellev_shipping_lag_seconds"), "{text}");
    not.stop().await;

    let served = Cluster::new().serve_started_shipping_to(store).await;
    note_in(&served, "acme", 1).await;
    let mut text = String::new();
    for _ in 0..200 {
        text = served.app.metrics().encoded();
        if sample(&text, "vellev_shipping_lag_seconds", &[]).is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        sample(&text, "vellev_shipping_lag_seconds", &[]).is_some(),
        "{text}"
    );
    for name in [
        "vellev_shipping_partitions_behind",
        "vellev_shipping_partitions_waiting_for_flush",
        "vellev_shipping_partitions_stalled",
        "vellev_shipping_partitions_stopped",
        "vellev_shipping_failures_total",
    ] {
        assert!(sample(&text, name, &[]).is_some(), "{name}: {text}");
    }
    served.stop().await;
}

/// What the memory is said to be.
#[derive(Debug, Default)]
struct Measure(std::sync::atomic::AtomicU64);

impl vellev_node::AnonBytes for Measure {
    fn anon(&self) -> Option<u64> {
        Some(self.0.load(std::sync::atomic::Ordering::SeqCst))
    }
}

/// The value of the metric `name` as `served` tells it now.
fn told(served: &Served, name: &str) -> Option<f64> {
    let text = served.app.metrics().encoded();
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .and_then(|value| value.parse().ok())
}

/// DW-1052: a write refused at the node's memory line, one refused for good as
/// over its tenant's share, and one for good for dead rows, are each counted
/// on /metrics.
#[tokio::test]
async fn writes_refused_at_the_line_and_for_good_are_counted() {
    let measure = Arc::new(Measure::default());
    let anon = measure.clone();
    let served = Cluster::new()
        .serve_unstarted_with(move |settings| Settings {
            hard_line: Some(vellev_node::HardLine {
                at: 2_000_000,
                writes_at: 1_000_000,
                merges_under: u64::MAX,
                rise: 500,
                every: Duration::from_secs(1),
                settle: Duration::from_secs(1),
                anon,
            }),
            ..settings
        })
        .await;
    served.with_notes(supplied()).await;
    measure
        .0
        .store(3_000_000, std::sync::atomic::Ordering::SeqCst);
    // The memory is looked at so often, not at every write.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let note = json!({ "properties": { "title": "a fox" }, "vector": [1.0, 0.0] });
    let (status, body) = served.put(&object(1), note.clone()).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    let at_line = told(&served, "vellev_writes_held_at_memory_line_total");
    assert_eq!(at_line, Some(1.0));
    served.stop().await;

    // No merge of this node's can build anything, so dead rows stay.
    let served = Cluster::new()
        .serve_unstarted_with(|settings| Settings {
            tenant_capacity: Some(60 * 1024),
            merge_build_bytes: Some(1),
            ..settings
        })
        .await;
    served.with_notes(supplied()).await;
    // More than the share by itself, text being held at twice its length, and
    // in a body no larger than the server takes.
    let huge = json!({ "properties": { "title": "x".repeat(40 * 1024) }, "vector": [1.0, 0.0] });
    let (status, body) = served.put(&object(5000), huge).await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{body}");
    let over = told(&served, "vellev_writes_over_capacity_total");
    assert_eq!(over, Some(1.0));
    let long = json!({ "properties": { "title": "x".repeat(2000) }, "vector": [1.0, 0.0] });
    let mut rows = 0;
    while served.put(&object(rows), long.clone()).await.0.is_success() {
        rows += 1;
        assert!(rows < 1000, "never full");
    }
    let acme = vellev_core::TenantId::new("acme").unwrap();
    let acme = served.node.tenant(&acme).await.unwrap();
    acme.flush().await.unwrap();
    for n in 0..rows - 1 {
        served.ok(Method::DELETE, &object(n), None).await;
    }
    acme.flush().await.unwrap();
    for n in rows..rows + 1000 {
        match served.put(&object(n), long.clone()).await.0 {
            StatusCode::INSUFFICIENT_STORAGE => break,
            StatusCode::TOO_MANY_REQUESTS => tokio::time::sleep(Duration::from_millis(10)).await,
            status => assert!(status.is_success(), "{status}"),
        }
    }
    assert_eq!(
        told(&served, "vellev_writes_never_fitting_total"),
        Some(1.0)
    );
    served.stop().await;
}

/// DW-1052: a write refused while as many wait for their vectors as may is
/// counted on /metrics as that, not as one held for failing flushes.
#[tokio::test]
async fn a_write_refused_while_others_wait_for_vectors_is_counted_apart() {
    // An endpoint that takes connections and answers none.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(tokio::sync::Notify::new());
    let taken = asked.clone();
    tokio::spawn(async move {
        let mut kept = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            kept.push(socket);
            taken.notify_one();
        }
    });
    let served = Cluster::new()
        .serve_embedding_adjusted(std::slice::from_ref(&url), |settings| Settings {
            unflushed_bytes: Some(200 * 1024),
            ..settings
        })
        .await;
    served
        .with_notes(json!({
            "provider": "http",
            "api": "tei",
            "url": url,
            "model": "stand-in",
            "dimensions": 2,
            "properties": ["title"],
        }))
        .await;
    // Over a quarter of the bound, which is all one tenant may have waiting.
    let large = json!({ "properties": { "title": "x".repeat(40 * 1024) } });
    let path = object(1);
    let refused = async {
        asked.notified().await;
        let note = json!({ "properties": { "title": "a fox" } });
        let (status, body) = served.put(&object(2), note).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
        let vectors = told(&served, "vellev_writes_held_for_vectors_total");
        assert_eq!(vectors, Some(1.0));
        let unflushable = told(&served, "vellev_writes_held_for_unflushable_total");
        assert_eq!(unflushable, Some(0.0));
    };
    tokio::select! {
        answered = served.put(&path, large) => panic!("not waiting: {answered:?}"),
        () = refused => {}
    }
    served.stop().await;
}

/// What the stand-in model does with what it is asked.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Model {
    Hold,
    Answer,
    Refuse,
}

/// An embedding endpoint that speaks as OpenAI does, and answers, or does
/// not, as it is told.
async fn held_model(told: tokio::sync::watch::Receiver<Model>) -> String {
    let embed = move |axum::Json(body): axum::Json<Value>| {
        let mut told = told.clone();
        async move {
            let now = *told.wait_for(|now| *now != Model::Hold).await.unwrap();
            if now == Model::Refuse {
                let refusal = json!({ "error": { "message": "refused" } });
                return Err((StatusCode::BAD_REQUEST, axum::Json(refusal)));
            }
            let data: Vec<Value> = (0..body["input"].as_array().unwrap().len())
                .map(|index| json!({ "index": index, "embedding": [1.0, 0.0] }))
                .collect();
            Ok(axum::Json(json!({ "data": data })))
        }
    };
    let router = axum::Router::new().route("/v1/embeddings", axum::routing::post(embed));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}

/// How many writes wait for their vectors, and for how long the oldest has,
/// as /metrics says.
fn waits(served: &Served) -> (f64, f64) {
    let writes = told(served, "vellev_writes_waiting_for_vectors");
    let oldest = told(served, "vellev_oldest_write_waiting_for_vectors_seconds");
    (writes.unwrap(), oldest.unwrap())
}

/// Wait until /metrics says `writes` writes wait for their vectors.
async fn until_waiting(served: &Served, writes: f64) {
    let reached = async {
        while waits(served).0 != writes {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), reached)
        .await
        .unwrap_or_else(|_| panic!("never {writes} waiting: {:?}", waits(served)));
}

/// VEL-322: the writes waiting for their vectors, and the age of the oldest,
/// show on /metrics while they wait, and no longer once each is answered,
/// fails, loses its client or has its task dropped.
#[tokio::test]
async fn writes_waiting_for_their_vectors_are_shown_while_they_wait() {
    let (model, told_to) = tokio::sync::watch::channel(Model::Hold);
    let url = held_model(told_to).await;
    let served = Cluster::new()
        .serve_embedding_keyed(&url, "sk-0123456789abcdef")
        .await;
    served
        .with_notes(json!({
            "provider": "http",
            "api": "openai",
            "url": url,
            "model": "stand-in",
            "dimensions": 2,
            "properties": ["title"],
        }))
        .await;
    let note = |title: &str| json!({ "properties": { "title": title } });
    assert_eq!(waits(&served), (0.0, 0.0));

    // Two that finish. The age is the first one's, not the later one's.
    let first = object(1);
    let second = object(2);
    let later = async {
        until_waiting(&served, 1.0).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        served.put(&second, note("a hen")).await
    };
    let read = async {
        until_waiting(&served, 2.0).await;
        let (_, oldest) = waits(&served);
        assert!(oldest >= 0.5, "{oldest}");
        model.send(Model::Answer).unwrap();
    };
    let (first, second, ()) = tokio::join!(served.put(&first, note("a fox")), later, read);
    assert!(first.0.is_success(), "{first:?}");
    assert!(second.0.is_success(), "{second:?}");
    assert_eq!(waits(&served), (0.0, 0.0));

    // One whose client goes away: its request is dropped, which closes the
    // connection.
    model.send(Model::Hold).unwrap();
    let path = object(3);
    tokio::select! {
        answered = served.put(&path, note("an owl")) => panic!("not waiting: {answered:?}"),
        () = until_waiting(&served, 1.0) => {}
    }
    until_waiting(&served, 0.0).await;
    assert_eq!(waits(&served), (0.0, 0.0));

    // One whose task is dropped.
    let acme = TenantId::new("acme").unwrap();
    let tenant = served.node.tenant(&acme).await.unwrap();
    let row = vellev_storage::Mutation::Upsert {
        collection: vellev_core::CollectionName::new("notes").unwrap(),
        id: vellev_core::ObjectId(uuid::Uuid::from_u128(4)),
        properties: json!({ "title": "a crow" }).as_object().unwrap().clone(),
        vector: None,
        only_if_version: None,
    };
    let task = tokio::spawn(async move { tenant.write(vec![row]).await });
    until_waiting(&served, 1.0).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(waits(&served), (0.0, 0.0));

    // One the model refuses.
    let path = object(5);
    let refuse = async {
        until_waiting(&served, 1.0).await;
        model.send(Model::Refuse).unwrap();
    };
    let (answered, ()) = tokio::join!(served.put(&path, note("a wren")), refuse);
    assert!(!answered.0.is_success(), "{answered:?}");
    assert_eq!(waits(&served), (0.0, 0.0));
    served.stop().await;
}
