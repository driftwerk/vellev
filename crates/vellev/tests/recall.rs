//! Recall sampling over the API: searches drawn for it are run again
//! exactly in the background, and what the search found is compared with
//! what is true. A search that a write, a flush or a merge came between,
//! and one that scored every row, say nothing of the index and are
//! counted as what they are.

mod common;

use std::time::{Duration, Instant};

use axum::http::{Method, StatusCode};
use common::*;
use serde_json::{json, Value};
use vellev::sampler::{Outcome, Sampler};
use vellev_core::{CollectionName, TenantId};

const NEAREST: &str = "/v1/tenants/acme/collections/notes/nearest";
const ROWS: u64 = 6_000;

fn changes(from: u64, to: u64) -> Value {
    let changes: Vec<Value> = (from..to)
        .map(|n| {
            let angle = n as f64 * 0.001;
            json!({
                "op": "upsert",
                "collection": "notes",
                "id": id(n + 1),
                "properties": { "title": "fox", "n": n % 10 },
                "vector": [angle.cos(), angle.sin()],
            })
        })
        .collect();
    json!({ "changes": changes })
}

async fn written(served: &Served, from: u64, to: u64) {
    for start in (from..to).step_by(200) {
        let end = (start + 200).min(to);
        served
            .ok(
                Method::POST,
                "/v1/tenants/acme/changes",
                Some(changes(start, end)),
            )
            .await;
    }
}

async fn flush(served: &Served) {
    let acme = TenantId::new("acme").unwrap();
    served
        .node
        .tenant(&acme)
        .await
        .unwrap()
        .flush()
        .await
        .unwrap();
}

/// A node that samples every search, with `ROWS` notes flushed to a
/// segment, which shortlists. The sampler holds the scan thread's work.
async fn sampling(share: f64) -> (Served, Sampler) {
    sampling_with(Sampler::new(share, 1 << 30)).await
}

async fn sampling_with(sampler: Sampler) -> (Served, Sampler) {
    let kept = sampler.clone();
    let served = Cluster::new()
        .serve_made(|settings| settings, move |app| app.sampling(kept))
        .await;
    served.with_notes(supplied()).await;
    written(&served, 0, ROWS).await;
    flush(&served).await;
    (served, sampler)
}

async fn nearest(served: &Served, body: Value) {
    let (status, answer) = served.post(NEAREST.trim_start_matches(""), body).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
}

fn asked(angle: f64) -> Value {
    json!({ "vector": [angle.cos(), angle.sin()], "limit": 10 })
}

/// Wait until `sampler` has had `outcomes` samples with `outcome`.
async fn until(sampler: &Sampler, outcome: Outcome, count: u64) {
    let by = Instant::now() + Duration::from_secs(30);
    while sampler.count(outcome) < count {
        assert!(
            Instant::now() < by,
            "{} of {count} {outcome:?}; {:?}",
            sampler.count(outcome),
            Outcome::ALL.map(|o| (o, sampler.count(o)))
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn series(served: &Served, name: &str) -> Option<f64> {
    let text = served.app.metrics().encoded();
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .map(|value| value.trim().parse().unwrap())
}

#[tokio::test]
async fn a_node_that_samples_nothing_reports_nothing_and_a_share_of_0_queues_nothing() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    written(&served, 0, 50).await;
    nearest(&served, asked(0.3)).await;
    let text = served.app.metrics().encoded();
    assert!(!text.contains("vellev_recall"), "{text}");
    served.stop().await;

    let off = Sampler::new(0.0, 1 << 30);
    let kept = off.clone();
    let served = Cluster::new()
        .serve_made(|settings| settings, move |app| app.sampling(kept))
        .await;
    served.with_notes(supplied()).await;
    written(&served, 0, 50).await;
    for _ in 0..20 {
        nearest(&served, asked(0.3)).await;
    }
    assert_eq!(Outcome::ALL.map(|o| off.count(o)), [0; 10]);
    assert_eq!(off.queued(), 0);
    served.stop().await;
}

#[tokio::test]
async fn sampled_searches_are_scanned_exactly_and_their_recall_is_reported() {
    let (served, sampler) = sampling(1.0).await;
    for n in 0..30 {
        nearest(&served, asked(0.1 + n as f64 * 0.17)).await;
        // One at a time: a tenant keeps at most four samples queued.
        until(&sampler, Outcome::Compared, n + 1).await;
    }
    let acme = TenantId::new("acme").unwrap();
    let notes = CollectionName::new("notes").unwrap();
    let recall = sampler.recall(&acme, &notes).expect("30 samples");
    println!("recall of 30 sampled searches of {ROWS} notes: {recall}");
    assert!(recall >= 0.99, "{recall}");
    let text = served.app.metrics().encoded();
    assert!(
        text.contains(r#"vellev_recall{tenant="acme",collection="notes"}"#),
        "{text}"
    );
    assert_eq!(
        series(
            &served,
            r#"vellev_recall_samples_total{outcome="compared"}"#
        ),
        Some(30.0)
    );
    assert_eq!(series(&served, "vellev_recall_worker_up"), Some(1.0));
    assert!(series(&served, "vellev_recall_ratio_count").unwrap() >= 30.0);
    served.stop().await;
}

/// R3: a write between the search and its scan moves the position.
#[tokio::test]
async fn a_write_between_the_search_and_its_scan_discards_the_sample_as_moved() {
    let (served, sampler) = sampling(1.0).await;
    let held = sampler.hold();
    for n in 0..4 {
        nearest(&served, asked(0.2 + n as f64)).await;
    }
    written(&served, ROWS, ROWS + 1).await;
    drop(held);
    until(&sampler, Outcome::Moved, 4).await;
    assert_eq!(sampler.count(Outcome::Compared), 0);
    // Quiet again, the next are compared.
    nearest(&served, asked(1.3)).await;
    until(&sampler, Outcome::Compared, 1).await;
    served.stop().await;
}

/// A flush leaves rows as they are but moves them between layers, and a
/// scan of layers in steps must not go on across it.
#[tokio::test]
async fn a_flush_between_the_search_and_its_scan_discards_the_sample_as_moved() {
    let (served, sampler) = sampling(1.0).await;
    written(&served, ROWS, ROWS + 100).await;
    let held = sampler.hold();
    for n in 0..4 {
        nearest(&served, asked(0.4 + n as f64)).await;
    }
    flush(&served).await;
    drop(held);
    until(&sampler, Outcome::Moved, 4).await;
    assert_eq!(sampler.count(Outcome::Compared), 0);
    served.stop().await;
}

#[tokio::test]
async fn a_search_that_scored_every_row_or_chose_its_oversample_is_not_scanned() {
    let (served, sampler) = sampling(1.0).await;
    for _ in 0..3 {
        let mut body = asked(0.5);
        body["oversample"] = json!(7);
        nearest(&served, body).await;
    }
    assert_eq!(sampler.count(Outcome::Custom), 3);
    let by_filter = json!({
        "vector": [1.0, 0.0],
        "limit": 10,
        "filter": { "eq": { "property": "n", "value": 99 } }
    });
    nearest(&served, by_filter).await;
    // Nothing allowed: nothing shortlisted, nothing to scan.
    assert_eq!(sampler.count(Outcome::Exact), 1);
    assert_eq!(sampler.queued(), 0);
    assert_eq!(sampler.count(Outcome::Compared), 0);
    served.stop().await;
}

const HYBRID: &str = "/v1/tenants/acme/collections/notes/hybrid";

/// A hybrid search is sampled for its vector leg, not for the fused answer.
/// Thirty notes far from every query, saying "fox" six times, come to the
/// top of the fused answer when the words weigh most, and are nowhere near
/// the vector leg's nearest: a sampler that compared the fused list would
/// report a recall far under the floor.
#[tokio::test]
async fn a_hybrid_search_is_sampled_for_its_vector_leg_and_not_its_fused_answer() {
    let (served, sampler) = sampling(1.0).await;
    let loud: Vec<Value> = (0..30u64)
        .map(|n| {
            json!({
                "op": "upsert", "collection": "notes", "id": id(100_000 + n),
                "properties": { "title": "fox fox fox fox fox fox", "n": 1 },
                "vector": [-1.0, 0.001 * n as f64],
            })
        })
        .collect();
    served
        .ok(
            Method::POST,
            "/v1/tenants/acme/changes",
            Some(json!({ "changes": loud })),
        )
        .await;
    for n in 0..20u64 {
        let angle = 0.1 + n as f64 * 0.2;
        let (status, answer) = served
            .post(
                HYBRID,
                json!({ "text": "fox", "vector": [angle.cos(), angle.sin()],
                        "alpha": 0.3, "limit": 10 }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let first = answer.to_string();
        assert!(
            first.contains("-0000001000"),
            "the loud notes lead the fused answer: {answer}"
        );
        until(&sampler, Outcome::Compared, n + 1).await;
    }
    let acme = TenantId::new("acme").unwrap();
    let notes = CollectionName::new("notes").unwrap();
    let recall = sampler.recall(&acme, &notes).expect("20 samples");
    assert!(recall >= 0.99, "{recall}");
    served.stop().await;
}

/// A hybrid search that names its oversample is not the default
/// configuration, and is counted as that and not scanned: as a `nearest`
/// search is. (More than 100 candidates, which the node refuses unless its
/// limits are raised, is `custom` too.)
#[tokio::test]
async fn a_hybrid_search_with_its_own_oversample_is_custom() {
    let (served, sampler) = sampling(1.0).await;
    for (n, extra) in [
        json!({ "oversample": 4 }),
        json!({ "oversample": 2, "candidates": 50 }),
    ]
    .into_iter()
    .enumerate()
    {
        let mut body = json!({ "text": "fox", "vector": [1.0, 0.0], "limit": 10 });
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let (status, answer) = served.post(HYBRID, body).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(sampler.count(Outcome::Custom), n as u64 + 1);
    }
    assert_eq!(sampler.queued(), 0);
    assert_eq!(sampler.count(Outcome::Compared), 0);
    served.stop().await;
}

/// Words alone, or no weight on the meaning, run no vector leg: nothing to
/// sample, and nothing counted.
#[tokio::test]
async fn a_hybrid_search_with_no_vector_leg_is_not_sampled() {
    let (served, sampler) = sampling(1.0).await;
    for body in [
        json!({ "text": "fox", "alpha": 0.0, "vector": [1.0, 0.0], "limit": 10 }),
        json!({ "text": "fox", "limit": 10, "alpha": 0.0 }),
    ] {
        let (status, answer) = served.post(HYBRID, body).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(Outcome::ALL.map(|o| sampler.count(o)), [0; 10]);
    assert_eq!(sampler.queued(), 0);
    served.stop().await;
}

#[tokio::test]
async fn a_sample_not_scanned_in_time_is_stale() {
    let (served, sampler) =
        sampling_with(Sampler::waiting(1.0, 1 << 30, Duration::from_millis(150))).await;
    let held = sampler.hold();
    nearest(&served, asked(0.9)).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    drop(held);
    until(&sampler, Outcome::Stale, 1).await;
    served.stop().await;
}

/// A collection with more vectors than a sample may scan is refused before
/// a row is looked at, not after the bytes are read.
#[tokio::test]
async fn a_collection_too_large_to_scan_is_counted_before_it_is_scanned() {
    let (served, sampler) = sampling_with(Sampler::new(1.0, 1_000)).await;
    nearest(&served, asked(0.9)).await;
    until(&sampler, Outcome::TooLarge, 1).await;
    assert_eq!(sampler.count(Outcome::Compared), 0);
    served.stop().await;
}

/// A collection small enough to be scored whole is exact by construction.
#[tokio::test]
async fn a_small_collection_is_exact_by_construction_and_never_scanned() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    written(&served, 0, 100).await;
    let sampler = Sampler::new(1.0, 1 << 30);
    let served = {
        served.stop().await;
        let kept = sampler.clone();
        let served = Cluster::new()
            .serve_made(|settings| settings, move |app| app.sampling(kept))
            .await;
        served.with_notes(supplied()).await;
        written(&served, 0, 100).await;
        served
    };
    for n in 0..5 {
        nearest(&served, asked(0.3 + n as f64)).await;
    }
    assert_eq!(sampler.count(Outcome::Exact), 5);
    assert_eq!(sampler.queued(), 0);
    assert_eq!(sampler.count(Outcome::Compared), 0);
    let text = served.app.metrics().encoded();
    assert!(
        text.contains(r#"vellev_recall_pair_samples_total{tenant="acme",collection="notes",outcome="exact"} 5"#),
        "{text}"
    );
    served.stop().await;
}

/// R9 at the API: one tenant's burst keeps four samples and the rest are
/// counted as dropped, not queued without end.
#[tokio::test]
async fn a_burst_of_one_tenants_searches_keeps_four_samples_and_counts_the_rest() {
    let (served, sampler) = sampling(1.0).await;
    let held = sampler.hold();
    for n in 0..10 {
        nearest(&served, asked(0.1 + n as f64)).await;
    }
    assert_eq!(sampler.queued(), 4);
    assert_eq!(sampler.count(Outcome::Dropped), 6);
    drop(held);
    until(&sampler, Outcome::Compared, 4).await;
    assert_eq!(sampler.queued(), 0);
    served.stop().await;
}
