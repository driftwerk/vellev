//! What a node writes of the admin operations it is asked to do: who asked,
//! what, of which tenant and how it ended, and never a key.

mod common;

use std::io;
use std::sync::{Arc, Mutex};

use axum::http::{Method, StatusCode};
use common::*;
use serde_json::{json, Value};
use tracing_subscriber::fmt::MakeWriter;
use vellev::audit::AdminLabel;

/// What the process's log writes, line by line, while this is held.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Captured {
        self.clone()
    }
}

impl Captured {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    /// The events of target `audit`, their fields.
    fn audit(&self) -> Vec<Value> {
        self.of("audit")
    }

    fn of(&self, target: &str) -> Vec<Value> {
        self.text()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|line| line["target"] == target)
            .map(|line| line["fields"].clone())
            .collect()
    }
}

/// Capture the log of this test's thread, which is the whole of a test on
/// the default runtime: the node serves on it too.
fn capturing() -> (Captured, tracing::subscriber::DefaultGuard) {
    let captured = Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_writer(captured.clone())
        .with_max_level(tracing::Level::INFO)
        .finish();
    (captured, tracing::subscriber::set_default(subscriber))
}

fn is_uuid(text: &Value) -> bool {
    text.as_str()
        .is_some_and(|text| uuid::Uuid::try_parse(text).is_ok())
}

/// Every method of every route only an admin reaches, as the node describes
/// them, with a path that names a tenant `acme`.
async fn admin_operations(served: &Served) -> Vec<(Method, String, String)> {
    let (_, described) = served
        .call_as(None, Method::GET, "/openapi.json", None)
        .await;
    let mut operations = Vec::new();
    for route in vellev::server::ADMIN_ONLY {
        for method in described["paths"][route].as_object().unwrap().keys() {
            let path = route
                .replace("{tenant}", "acme")
                .replace("{id}", "00000000-0000-0000-0000-000000000000");
            operations.push((
                method.to_uppercase().parse().unwrap(),
                path,
                route.to_string(),
            ));
        }
    }
    assert!(operations.len() >= vellev::server::ADMIN_ONLY.len());
    operations
}

#[tokio::test]
async fn every_operation_only_an_admin_may_do_leaves_one_event_saying_who_what_and_how_it_ended() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let operations = admin_operations(&served).await;
    let (captured, _guard) = capturing();
    for (method, path, _) in &operations {
        served.call(method.clone(), path, Some(json!({}))).await;
    }
    let events = captured.audit();
    assert_eq!(events.len(), operations.len(), "{events:#?}");
    for ((method, path, route), event) in operations.iter().zip(&events) {
        assert_eq!(event["actor"], "admin-1", "{method} {path}");
        assert_eq!(event["action"], route.as_str(), "{method} {path}");
        assert_eq!(event["method"], method.as_str(), "{method} {path}");
        assert_eq!(
            event["tenant"],
            if path == "/v1/tenants" { "" } else { "acme" }
        );
        assert!(is_uuid(&event["request_id"]), "{event}");
        assert!(
            event["outcome"].is_string() && event["status"].is_u64(),
            "{event}"
        );
    }
}

#[tokio::test]
async fn an_event_says_how_the_request_ended_from_the_answer_it_got() {
    let served = Served::new().await;
    let (captured, _guard) = capturing();
    served.ok(Method::PUT, "/v1/tenants/beta", None).await;
    let (gone, _) = served.get("/v1/tenants/ghost/restore-points").await;
    assert_eq!(gone, StatusCode::NOT_FOUND);
    let outcomes: Vec<(u64, String)> = captured
        .audit()
        .iter()
        .map(|event| {
            (
                event["status"].as_u64().unwrap(),
                event["outcome"].as_str().unwrap().into(),
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        [(204, "ok".to_string()), (404, "not_found".to_string())]
    );
}

#[tokio::test]
async fn a_request_that_is_no_admin_operation_leaves_no_event() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let (captured, _guard) = capturing();
    served.ok(Method::GET, "/v1/limits", None).await;
    served
        .ok(Method::GET, "/v1/tenants/acme/collections", None)
        .await;
    assert_eq!(captured.audit(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_tenants_key_refused_on_an_admin_route_leaves_an_event_for_each_request() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let issued = served.ok(Method::POST, "/v1/tenants/acme/keys", None).await;
    let key = issued["key"].as_str().unwrap().to_string();
    let (captured, _guard) = capturing();
    for _ in 0..3 {
        let (status, _) = served
            .call_as(Some(&key), Method::GET, "/v1/tenants", None)
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    let events = captured.audit();
    assert_eq!(events.len(), 3, "{events:#?}");
    for event in &events {
        assert_eq!(event["actor"], "tenant:acme");
        assert_eq!(event["outcome"], "forbidden");
        assert_eq!(event["status"], 403);
    }
    assert!(!captured.text().contains(&key), "a key in the log");
}

#[tokio::test]
async fn each_admin_key_is_called_by_its_name_or_its_place_and_never_by_the_key() {
    let cluster = Cluster::new();
    let named = cluster
        .serve_made(
            |settings| settings,
            |app| app.naming(vec![AdminLabel::unnamed(1), "ci".parse().unwrap()]),
        )
        .await;
    let (captured, _guard) = capturing();
    named
        .call_as(Some("second-key"), Method::PUT, "/v1/tenants/one", None)
        .await;
    named
        .call_as(Some(KEY), Method::PUT, "/v1/tenants/two", None)
        .await;
    let actors: Vec<String> = captured
        .audit()
        .iter()
        .map(|event| event["actor"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(actors, ["ci", "admin-1"]);
    for key in [KEY, "second-key"] {
        assert!(!captured.text().contains(key), "{key} in the log");
    }
}

#[tokio::test]
async fn the_request_id_is_the_clients_where_it_sent_one_and_made_otherwise() {
    let served = Served::new().await;
    let (captured, _guard) = capturing();
    let sent = "0b9a5e1c-5b0e-4a5e-8d52-2f5d3a7c9f01";
    served
        .call_headed(
            Some(KEY),
            Method::PUT,
            "/v1/tenants/one",
            None,
            &[("x-vellev-request", sent)],
        )
        .await;
    served.call(Method::PUT, "/v1/tenants/two", None).await;
    served.call(Method::PUT, "/v1/tenants/three", None).await;
    let ids: Vec<Value> = captured
        .audit()
        .iter()
        .map(|e| e["request_id"].clone())
        .collect();
    assert_eq!(ids[0], sent);
    assert!(
        is_uuid(&ids[1]) && is_uuid(&ids[2]) && ids[1] != ids[2],
        "{ids:?}"
    );
}

#[tokio::test]
async fn no_event_holds_a_key_a_bearer_string_or_a_body() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let (captured, _guard) = capturing();
    let secret_body = json!({ "at": "2001-01-01T00:00:00Z", "note": "BODYSECRET" });
    let bogus = "sk-bogus-presented-key-0123456789";
    served
        .call(Method::POST, "/v1/tenants/acme/restore", Some(secret_body))
        .await;
    served
        .call_as(Some(bogus), Method::GET, "/v1/tenants", None)
        .await;
    served
        .call_as(Some("second-key"), Method::GET, "/v1/tenants", None)
        .await;
    let text = captured.text();
    for secret in [KEY, "second-key", bogus, "BODYSECRET", "Bearer", "bearer"] {
        assert!(!text.contains(secret), "{secret:?} in the log: {text}");
    }
}

#[tokio::test]
async fn a_request_with_no_key_is_counted_and_logged_at_most_once_a_second_with_the_number_skipped()
{
    let served = Served::new().await;
    let (captured, _guard) = capturing();
    for _ in 0..5 {
        let (status, _) = served.call_as(None, Method::GET, "/v1/tenants", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(
        captured.audit(),
        Vec::<Value>::new(),
        "a probe is no audit event"
    );
    let text = served.app.metrics().encoded();
    assert_eq!(
        sample(&text, "vellev_unauthenticated_requests_total", &[]),
        Some(5.0),
        "{text}"
    );
    let lines = captured.of("probe");
    assert_eq!(lines.len(), 1, "{lines:#?}");
}

#[tokio::test]
async fn a_key_that_is_nobodys_is_counted_with_the_probes_and_never_written() {
    let served = Served::new().await;
    let (captured, _guard) = capturing();
    let bogus = "sk-bogus-presented-key-0123456789";
    for _ in 0..4 {
        let (status, _) = served
            .call_as(Some(bogus), Method::GET, "/v1/tenants", None)
            .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    let text = served.app.metrics().encoded();
    assert_eq!(
        sample(&text, "vellev_unknown_key_requests_total", &[]),
        Some(4.0),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_unauthenticated_requests_total", &[]),
        Some(0.0)
    );
    assert_eq!(captured.audit(), Vec::<Value>::new());
    assert!(!captured.text().contains(bogus));
    assert!(captured.of("probe").len() <= 1);
}

#[tokio::test]
async fn a_restore_sent_on_to_the_node_that_holds_the_tenant_is_audited_by_both_with_one_request_id(
) {
    let cluster = Cluster::new();
    let (holder, receiver) = (cluster.serve().await, cluster.serve().await);
    holder.with_notes(supplied()).await;
    let (captured, _guard) = capturing();
    let (status, _) = receiver
        .call(
            Method::POST,
            "/v1/tenants/acme/restore",
            Some(json!({ "at": "2001-01-01T00:00:00Z" })),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let events = captured.audit();
    assert_eq!(events.len(), 2, "{events:#?}");
    assert_eq!(
        events[0]["request_id"], events[1]["request_id"],
        "{events:#?}"
    );
    assert!(is_uuid(&events[0]["request_id"]));
    for event in &events {
        assert_eq!(event["action"], "/v1/tenants/{tenant}/restore");
        assert_eq!(event["status"], 404);
    }
}

#[tokio::test]
async fn the_exposition_has_the_counters_of_requests_with_no_key_or_a_wrong_one_from_the_start() {
    let served = Served::new().await;
    let text = served.app.metrics().encoded();
    assert_eq!(
        sample(&text, "vellev_unauthenticated_requests_total", &[]),
        Some(0.0),
        "{text}"
    );
    assert_eq!(
        sample(&text, "vellev_unknown_key_requests_total", &[]),
        Some(0.0)
    );
}
