//! A backup asked for more than once under one name is made once.
//!
//! The name is the `x-vellev-request` header, as for a restore. A try sent
//! again after its answer was lost is answered with the backup the first
//! made, so that a client that retries does not leave a second copy of the
//! tenant behind. Asked with no name, a backup is made each time, as it
//! always was.
//!
//! The tests marked as guards pass today and must go on passing; the rest
//! fail until the name is taken.

mod common;

use common::*;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};

const BACKUPS: &str = "/v1/tenants/acme/backups";
const REQUEST: &str = "x-vellev-request";

fn titled(n: u64) -> Value {
    json!({ "properties": { "title": format!("note {n}"), "n": n }, "vector": [1.0, 0.0] })
}

fn named() -> String {
    vellev_core::RequestId::generate().to_string()
}

/// Ask for a backup, naming the request if `name` is given.
async fn back_up(served: &Served, name: Option<&str>, body: Value) -> (StatusCode, Value) {
    let headers: Vec<(&str, &str)> = name.into_iter().map(|name| (REQUEST, name)).collect();
    served
        .call_headed(Some(KEY), Method::POST, BACKUPS, Some(body), &headers)
        .await
}

async fn kept(served: &Served) -> Vec<Value> {
    let listed = served.ok(Method::GET, BACKUPS, None).await;
    listed["backups"].as_array().expect("backups").clone()
}

async fn with_one_note(served: &Served) {
    served.with_notes(supplied()).await;
    served.ok(Method::PUT, &object(1), Some(titled(1))).await;
}

#[tokio::test]
async fn a_backup_asked_for_again_under_its_name_is_answered_as_it_was() {
    let served = Cluster::new().serve_backing_up_to(memory()).await;
    with_one_note(&served).await;
    let name = named();

    let (status, first) = back_up(&served, Some(&name), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let (status, again) = back_up(&served, Some(&name), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{again}");

    assert_eq!(again, first, "answered with the backup the first made");
    assert_eq!(kept(&served).await, [first], "and no other made");
}

#[tokio::test]
async fn a_name_asked_again_of_another_node_after_the_first_stopped_is_answered_as_it_was() {
    let cluster = Cluster::new();
    let store = memory();
    let first = cluster.serve_backing_up_to(store.clone()).await;
    with_one_note(&first).await;
    let name = named();
    let (status, made) = back_up(&first, Some(&name), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    first.node.shutdown().await;
    first.stop().await;

    let other = cluster.serve_backing_up_to(store).await;
    let (status, again) = back_up(&other, Some(&name), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{again}");
    assert_eq!(
        again, made,
        "the name is kept with the backup, not the node"
    );
    assert_eq!(kept(&other).await, [made]);
}

#[tokio::test]
async fn a_name_asked_again_with_other_settings_is_refused_and_makes_nothing() {
    let served = Cluster::new().serve_backing_up_to(memory()).await;
    with_one_note(&served).await;
    let name = named();
    let (status, first) = back_up(&served, Some(&name), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");

    // Holding the one collection is the same backup as no choice, but not
    // the same request: a name stands for what was asked, not what came of it.
    let other = json!({ "collections": { "notes": true } });
    let (status, refused) = back_up(&served, Some(&name), other).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{refused}");
    assert_eq!(kept(&served).await, [first], "nothing made for it");
}

/// Guard: passes today, as nothing is yet kept under a name. It must go on
/// passing once names are kept with the backup made.
#[tokio::test]
async fn a_backup_that_failed_leaves_its_name_free() {
    let served = Cluster::new().serve_backing_up_to(memory()).await;
    with_one_note(&served).await;
    let name = named();

    let nowhere = json!({ "collections": { "nowhere": true } });
    let (status, failed) = back_up(&served, Some(&name), nowhere).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{failed}");
    assert_eq!(kept(&served).await, Vec::<Value>::new(), "none was made");

    // Other settings than the failed try's are not a reuse of its name: a
    // name is used by a backup made, not by one asked for.
    let (status, made) = back_up(&served, Some(&name), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    assert_eq!(kept(&served).await, [made]);
}

#[tokio::test]
async fn a_name_that_is_not_a_uuid_is_refused() {
    let served = Cluster::new().serve_backing_up_to(memory()).await;
    with_one_note(&served).await;
    let (status, body) = back_up(&served, Some("first-backup"), json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(kept(&served).await, Vec::<Value>::new());
}

/// Guard: passes today, and must go on passing. A backup asked for with no
/// name is made each time.
#[tokio::test]
async fn without_a_name_each_ask_makes_a_backup() {
    let served = Cluster::new().serve_backing_up_to(memory()).await;
    with_one_note(&served).await;

    let (status, first) = back_up(&served, None, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let (status, second) = back_up(&served, None, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{second}");

    assert_ne!(first["id"], second["id"]);
    assert_eq!(kept(&served).await.len(), 2);
}

/// Guard of the other half: a name answers only what names it. An ask with
/// no name, or with another, made after a named one is a backup of its own.
#[tokio::test]
async fn an_ask_with_no_name_or_another_is_not_answered_from_a_named_backup() {
    let served = Cluster::new().serve_backing_up_to(memory()).await;
    with_one_note(&served).await;
    let (status, first) = back_up(&served, Some(&named()), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");

    let (status, unnamed) = back_up(&served, None, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{unnamed}");
    let (status, other) = back_up(&served, Some(&named()), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{other}");

    let ids = [&first, &unnamed, &other].map(|backup| backup["id"].clone());
    assert_ne!(ids[0], ids[1]);
    assert_ne!(ids[0], ids[2]);
    assert_ne!(ids[1], ids[2]);
    assert_eq!(kept(&served).await.len(), 3);
}
