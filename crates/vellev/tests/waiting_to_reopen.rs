//! A tenant that waits to be opened again after panics, over HTTP.

mod common;

use common::*;
use reqwest::header::RETRY_AFTER;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};
use std::time::Duration;

const POINTS: &str = "/v1/tenants/acme/restore-points";
const RESTORE: &str = "/v1/tenants/acme/restore";

fn note(n: u64) -> Value {
    json!({ "properties": { "title": format!("note {n}"), "n": n }, "vector": [1.0, 0.0] })
}

/// A node that has yet to open `acme`, which another wrote two notes to and
/// let go, and the position between the two.
async fn node_to_open_it() -> (Served, Value) {
    let cluster = Cluster::new();
    let first = cluster.serve().await;
    first.with_notes(supplied()).await;
    first.ok(Method::PUT, &object(1), Some(note(1))).await;
    let between = first.ok(Method::GET, POINTS, None).await["latest"]["position"].clone();
    first.ok(Method::PUT, &object(2), Some(note(2))).await;
    first.stop().await;
    (
        cluster.serve_unstarted_with(|settings| settings).await,
        between,
    )
}

#[tokio::test]
async fn a_write_to_a_tenant_that_waits_is_told_how_long() {
    let (served, _) = node_to_open_it().await;
    let _stopped = clock_stopped();
    open_panics(&served.node, "acme").await;
    open_panics(&served.node, "acme").await;

    for (passed, left) in [(0, "5"), (2_500, "3")] {
        tokio::time::advance(Duration::from_millis(passed)).await;
        let answer = served
            .http
            .put(format!("{}{}", served.url, object(3)))
            .bearer_auth(KEY)
            .json(&note(3))
            .send()
            .await
            .unwrap();

        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(answer.headers()[RETRY_AFTER], left);
        assert_eq!(code(&answer.json::<Value>().await.unwrap()), "unavailable");
    }
}

#[tokio::test]
async fn a_tenant_that_waits_is_restored_through_the_api() {
    let (served, between) = node_to_open_it().await;
    let _stopped = clock_stopped();
    open_panics(&served.node, "acme").await;
    open_panics(&served.node, "acme").await;

    served
        .ok(Method::POST, RESTORE, Some(json!({ "position": between })))
        .await;

    served.ok(Method::PUT, &object(3), Some(note(3))).await;
}
