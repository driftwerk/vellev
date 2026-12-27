//! Putting a tenant back as it stood, through the API.

mod common;

use common::*;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};

const POINTS: &str = "/v1/tenants/acme/restore-points";
const RESTORE: &str = "/v1/tenants/acme/restore";

fn titled(n: u64) -> Value {
    json!({ "properties": { "title": format!("note {n}"), "n": n }, "vector": [1.0, 0.0] })
}

async fn titles(served: &Served) -> Vec<String> {
    let listed = served
        .ok(
            Method::POST,
            &format!("{NOTES}/list"),
            Some(json!({ "limit": 10 })),
        )
        .await;
    listed["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|found| found["properties"]["title"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn a_tenant_is_put_back_by_position_or_moment_from_any_node() {
    let cluster = Cluster::new();
    let (holding, other) = (cluster.serve().await, cluster.serve().await);
    holding.with_notes(supplied()).await;
    holding.put(&object(1), titled(1)).await;
    let kept = holding.ok(Method::GET, POINTS, None).await["latest"].clone();
    holding.put(&object(2), titled(2)).await;
    holding.delete(&object(1)).await;
    assert_eq!(titles(&holding).await, ["note 2"]);

    let restored = other
        .ok(
            Method::POST,
            RESTORE,
            Some(json!({ "position": kept["position"] })),
        )
        .await;
    assert_eq!(restored["from"], kept);
    assert_eq!(titles(&holding).await, ["note 1"]);

    let points = holding.ok(Method::GET, POINTS, None).await;
    assert_eq!(points["latest"]["position"], restored["position"]);
    assert_eq!(points["window_secs"], json!(14 * 24 * 60 * 60));
    let undone = holding
        .ok(
            Method::POST,
            RESTORE,
            Some(json!({ "at": points["latest"]["at"] })),
        )
        .await;
    assert_eq!(undone["from"]["position"], restored["position"]);
    assert_eq!(titles(&holding).await, ["note 1"]);
}

#[tokio::test]
async fn a_point_out_of_reach_is_not_found_and_the_window_is_set_per_tenant() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    served.put(&object(1), titled(1)).await;
    for (to, why) in [
        (json!({ "position": 999 }), "never committed"),
        (json!({ "at": "2999-01-01T00:00:00Z" }), "in the future"),
        (json!({ "at": "2000-01-01T00:00:00Z" }), "before the window"),
    ] {
        let (status, body) = served.post(RESTORE, to).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{why}: {body}");
    }
    let (status, _) = served.post(RESTORE, json!({ "everything": true })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = served
        .post("/v1/tenants/gamma/restore", json!({ "position": 1 }))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = served.get("/v1/tenants/gamma/restore-points").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let window = "/v1/tenants/acme/restore-window";
    let (status, _) = served.put(window, json!({ "secs": 3_600 })).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let points = served.ok(Method::GET, POINTS, None).await;
    assert_eq!(points["window_secs"], json!(3_600));
    for secs in [0_u64, 1_000_000_000_000] {
        let (status, _) = served.put(window, json!({ "secs": secs })).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{secs}");
    }
    let (status, _) = served.put(window, json!({ "secs": null })).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let points = served.ok(Method::GET, POINTS, None).await;
    assert_eq!(points["window_secs"], json!(14 * 24 * 60 * 60));
    let (status, _) = served
        .put("/v1/tenants/gamma/restore-window", json!({ "secs": 60 }))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn only_an_admin_key_restores_a_tenant_even_its_own_key() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let issued = served.ok(Method::POST, "/v1/tenants/acme/keys", None).await;
    let key = issued["key"].as_str().unwrap();
    for (method, path, body) in [
        (Method::GET, POINTS, None),
        (Method::POST, RESTORE, Some(json!({ "position": 1 }))),
        (
            Method::PUT,
            "/v1/tenants/acme/restore-window",
            Some(json!({ "secs": 60 })),
        ),
    ] {
        let (status, answer) = served.call_as(Some(key), method.clone(), path, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {answer}");
    }
}

const COLLECTIONS: &str = "/v1/tenants/acme/collections";

/// The identity of `notes` as `served` describes it, got of it alone and
/// listed, which must agree.
async fn identity_of(served: &Served) -> String {
    let got = served
        .ok(Method::GET, &format!("{COLLECTIONS}/notes"), None)
        .await;
    let listed = served.ok(Method::GET, COLLECTIONS, None).await;
    let listed = listed["collections"][0]["identity"].clone();
    assert_eq!(got["identity"], listed, "the same where it is listed");
    got["identity"].as_str().expect("an identity").to_string()
}

/// DW-672: a collection is described with an identity that changes
/// whenever what it holds may have gone back, and not otherwise.
#[tokio::test]
async fn a_collection_is_described_with_an_identity_that_a_restore_changes() {
    let cluster = Cluster::new();
    let (holding, other) = (cluster.serve().await, cluster.serve().await);
    holding.with_notes(supplied()).await;
    holding.put(&object(1), titled(1)).await;
    let kept = holding.ok(Method::GET, POINTS, None).await["latest"].clone();
    let first = identity_of(&holding).await;
    assert!(
        !first.is_empty() && first.split('.').count() == 4,
        "{first}"
    );

    // Writes and merges of its rows leave it as it was; another node says the
    // same.
    holding.put(&object(2), titled(2)).await;
    assert_eq!(identity_of(&holding).await, first);
    assert_eq!(identity_of(&other).await, first);

    // A restore changes it, and a second changes it again. (A node still
    // behind reads the content it has with the identity it had: the two
    // are one state.)
    other
        .ok(
            Method::POST,
            RESTORE,
            Some(json!({ "position": kept["position"] })),
        )
        .await;
    let restored = identity_of(&holding).await;
    assert_ne!(restored, first);
    let latest = holding.ok(Method::GET, POINTS, None).await["latest"].clone();
    other
        .ok(
            Method::POST,
            RESTORE,
            Some(json!({ "position": latest["position"] })),
        )
        .await;
    let again = identity_of(&holding).await;
    assert_ne!(again, restored);
    assert_ne!(again, first);

    // What is read can be sent back to make a collection: the identity is
    // not part of what a collection is.
    let mut body = holding
        .ok(Method::GET, &format!("{COLLECTIONS}/notes"), None)
        .await;
    body["name"] = json!("copy");
    holding
        .ok(Method::PUT, &format!("{COLLECTIONS}/copy"), Some(body))
        .await;
}

/// DW-672: a restore asked of a node that does not hold the tenant is not
/// sent on to the holder while a node of the release before runs: the
/// holder may be it.
#[tokio::test]
async fn a_restore_is_not_sent_on_while_a_node_of_the_release_before_runs() {
    let cluster = Cluster::new();
    let (holding, other) = (cluster.serve().await, cluster.serve().await);
    holding.with_notes(supplied()).await;
    holding.put(&object(1), titled(1)).await;
    let kept = holding.ok(Method::GET, POINTS, None).await["latest"].clone();
    holding.put(&object(2), titled(2)).await;
    let old = vellev_core::NodeId::generate("old");
    let before = vellev_storage::coordinator::Versions {
        format: 1,
        protocol: vellev_node::PROTOCOL - 1,
    };
    cluster.coordinator().announce(&old, before).await.unwrap();

    let (status, body) = other
        .post(RESTORE, json!({ "position": kept["position"] }))
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.to_string().contains("old-"), "names the node: {body}");
    assert_eq!(titles(&holding).await, ["note 1", "note 2"]);

    cluster.coordinator().depart(&old).await.unwrap();
    other
        .ok(
            Method::POST,
            RESTORE,
            Some(json!({ "position": kept["position"] })),
        )
        .await;
    assert_eq!(titles(&holding).await, ["note 1"]);
}

/// Start `acme`'s shipping again, naming the request `request`.
async fn restart(served: &Served, request: &str) -> (StatusCode, Value) {
    served
        .call_headed(
            Some(KEY),
            Method::POST,
            "/v1/tenants/acme/backups/shipping-restart",
            Some(json!({})),
            &[("x-vellev-request", request)],
        )
        .await
}

/// DW-1139: a run stalled with the backup store ahead is started again over
/// the API, and the same request asked again is answered the same, with
/// nothing more committed.
#[tokio::test]
async fn shipping_is_started_again_over_the_api_and_asked_again_answers_the_same() {
    const STATUS: &str = "/v1/tenants/acme/backups/status";
    let cluster = Cluster::new();
    let backups = memory();
    let shipping = |settings: vellev_node::Settings| vellev_node::Settings {
        backups: Some(backups.clone()),
        backups_scheduled: false,
        shipping: true,
        ..settings
    };
    let first = cluster.serve_unstarted_with(shipping).await;
    first.with_notes(supplied()).await;
    first.put(&object(1), titled(1)).await;
    first.node.begin_shipping().await.unwrap();
    first.node.ship_due().await.unwrap();
    let shipped = first.ok(Method::GET, STATUS, None).await["shipped"]
        .as_u64()
        .expect("shipped");
    first.stop().await;

    // A link past everything committed, as a database put back leaves. A
    // node looks for one as it first ships a run.
    let links = backups.list("").await.unwrap();
    let link = links.iter().find(|file| file.key.ends_with(".link"));
    let (under, _) = link.expect("a link").key.rsplit_once('/').unwrap();
    let ahead = shipped + 100;
    let planted = format!("{under}/{ahead:020}.link");
    backups
        .put(&planted, bytes::Bytes::from_static(b"ahead"))
        .await
        .unwrap();
    let served = cluster.serve_unstarted_with(shipping).await;
    served.put(&object(2), titled(2)).await;
    served.node.ship_due().await.unwrap();
    let status = served.ok(Method::GET, STATUS, None).await;
    let why = status["stalled"].as_str().unwrap_or_default();
    assert!(why.starts_with("T8: "), "{status}");

    let request = vellev_core::RequestId::generate().to_string();
    let (status, made) = restart(&served, &request).await;
    assert_eq!(status, StatusCode::OK, "{made}");
    assert_eq!(made.as_object().map(|fields| fields.len()), Some(2));
    assert_eq!(made["shared"], json!(shipped), "{made}");
    assert!(made["base"].as_u64() > Some(ahead), "{made}");
    let committed = served.ok(Method::GET, STATUS, None).await["committed"].clone();
    let (status, again) = restart(&served, &request).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again, made);
    let after = served.ok(Method::GET, STATUS, None).await;
    assert_eq!(after["committed"], committed, "{after}");
    assert!(after["stalled"].is_null(), "{after}");
}

/// DW-1139: starting shipping again commits a restore, so it is not sent on
/// to the holder while a node of protocol 3 runs: the holder may be it.
#[tokio::test]
async fn starting_shipping_again_is_not_sent_on_while_a_node_of_protocol_3_runs() {
    let cluster = Cluster::new();
    let (holding, other) = (cluster.serve().await, cluster.serve().await);
    holding.with_notes(supplied()).await;
    holding.put(&object(1), titled(1)).await;
    let old = vellev_core::NodeId::generate("old");
    // Written as a number: this protocol must stay past it.
    let before = vellev_storage::coordinator::Versions {
        format: 1,
        protocol: 3,
    };
    cluster.coordinator().announce(&old, before).await.unwrap();

    let (status, body) = other
        .post("/v1/tenants/acme/backups/shipping-restart", json!({}))
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.to_string().contains("old-"), "names the node: {body}");
}
