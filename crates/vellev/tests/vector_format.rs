//! What a response carries of a vector when asked: the array as ever, or
//! one string of base64 holding the bits as stored (F8, response side).

mod common;

use std::sync::Arc;

use axum::http::{Method, StatusCode};
use common::*;
use serde_json::{json, Value};
use vellev_api::wire::encode;
use vellev_core::{CollectionName, ObjectId, TenantId};
use vellev_storage::blobs::CachedBlobs;

/// Vectors with awkward values, of two dimensions.
fn vectors() -> Vec<[f32; 2]> {
    vec![
        [0.0, -0.0],
        [1.0, 0.0],
        [f32::MIN_POSITIVE, f32::from_bits(1)],
        [1e15, -1e15],
        [0.1, 0.2],
        [-3.5, 2.25],
    ]
}

async fn stocked() -> Served {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    for (n, vector) in vectors().iter().enumerate() {
        let content =
            json!({ "properties": { "title": format!("fox {n}"), "n": n }, "vector": vector });
        served
            .ok(Method::PUT, &object(n as u64 + 1), Some(content))
            .await;
    }
    served
}

/// The objects an answer holds, whichever route.
fn objects(answer: &Value) -> Vec<&Value> {
    let list = answer
        .get("results")
        .or_else(|| answer.get("objects"))
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("{answer}"));
    list.iter()
        .map(|found| found.get("object").unwrap_or(found))
        .collect()
}

/// What each route is asked, to answer every object with its vector.
fn routes(extra: Value) -> Vec<(&'static str, Value)> {
    let mut asked = vec![
        (
            "nearest",
            json!({ "vector": [1.0, 0.0], "limit": 10, "vectors": true }),
        ),
        (
            "keyword",
            json!({ "text": "fox", "limit": 10, "vectors": true }),
        ),
        (
            "hybrid",
            json!({ "text": "fox", "vector": [1.0, 0.0], "limit": 10, "vectors": true }),
        ),
        ("list", json!({ "limit": 10, "vectors": true })),
    ];
    for (_, body) in &mut asked {
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
    }
    asked
}

fn path(route: &str) -> String {
    format!("{NOTES}/{route}")
}

#[tokio::test]
async fn every_route_that_returns_objects_can_answer_a_vector_as_base64_exactly_as_stored() {
    let served = stocked().await;
    let by_title: std::collections::HashMap<String, [f32; 2]> = vectors()
        .into_iter()
        .enumerate()
        .map(|(n, v)| (format!("fox {n}"), v))
        .collect();
    for (route, body) in routes(json!({ "vector_format": "base64" })) {
        let answer = served.ok(Method::POST, &path(route), Some(body)).await;
        let found = objects(&answer);
        assert_eq!(found.len(), vectors().len(), "{route}: {answer}");
        for object in found {
            assert!(
                object.get("vector").is_none(),
                "{route}: instead of: {object}"
            );
            let sent = by_title[object["properties"]["title"].as_str().unwrap()];
            assert_eq!(
                object["vector_base64"].as_str(),
                Some(encode(&sent).as_str()),
                "{route}: the bits stored, as stored: {object}"
            );
        }
    }
}

/// R4: a request that does not ask is answered as it always was.
#[tokio::test]
async fn an_answer_that_is_not_asked_to_be_base64_is_the_array_and_has_no_new_field() {
    let served = stocked().await;
    for json_or_none in [json!({}), json!({ "vector_format": "json" })] {
        for (route, body) in routes(json_or_none) {
            let answer = served.ok(Method::POST, &path(route), Some(body)).await;
            for object in objects(&answer) {
                assert!(object["vector"].is_array(), "{route}: {object}");
                assert!(object.get("vector_base64").is_none(), "{route}: {object}");
            }
        }
    }
}

/// R6: a format with no vectors asked for is accepted and carries none.
#[tokio::test]
async fn a_format_without_vectors_is_accepted_and_carries_no_vector() {
    let served = stocked().await;
    for (route, mut body) in routes(json!({ "vector_format": "base64" })) {
        body["vectors"] = json!(false);
        let answer = served.ok(Method::POST, &path(route), Some(body)).await;
        for object in objects(&answer) {
            assert!(object.get("vector").is_none() && object.get("vector_base64").is_none());
        }
    }
}

#[tokio::test]
async fn an_unknown_format_is_refused_as_invalid_on_every_route() {
    let served = stocked().await;
    for (route, body) in routes(json!({ "vector_format": "hex" })) {
        let (status, answer) = served.post(&path(route), body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{route}: {answer}");
        assert_eq!(
            answer["error"]["code"],
            json!("invalid"),
            "{route}: {answer}"
        );
    }
    let (status, answer) = served
        .get(&format!("{}?vector_format=hex", object(1)))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
}

#[tokio::test]
async fn one_object_can_be_read_with_its_vector_as_base64_by_a_query_parameter() {
    let served = stocked().await;
    let plain = served.ok(Method::GET, &object(3), None).await;
    assert!(plain["vector"].is_array() && plain.get("vector_base64").is_none());
    let packed = served
        .ok(
            Method::GET,
            &format!("{}?vector_format=base64", object(3)),
            None,
        )
        .await;
    assert!(packed.get("vector").is_none(), "{packed}");
    assert_eq!(
        packed["vector_base64"].as_str(),
        Some(encode(&vectors()[2]).as_str())
    );
    let json = served
        .ok(
            Method::GET,
            &format!("{}?vector_format=json", object(3)),
            None,
        )
        .await;
    assert_eq!(json, plain);
}

/// R7's other half: a client reads the node's `/v1/limits` before it asks
/// for base64, as a node of an earlier release refuses the unknown field.
#[tokio::test]
async fn the_node_says_it_can_answer_base64() {
    let served = Served::new().await;
    let limits = served.ok(Method::GET, "/v1/limits", None).await;
    assert_eq!(limits["vector_base64"], json!(true), "{limits}");
}

/// R5, response side: the document says what the node does.
#[tokio::test]
async fn the_openapi_document_describes_the_format_the_field_and_the_limit() {
    let described: Value = serde_json::to_value(vellev::server::openapi()).unwrap();
    let schemas = &described["components"]["schemas"];
    assert!(schemas["Stored"]["properties"]["vector_base64"].is_object());
    assert!(schemas["Limits"]["properties"]["vector_base64"].is_object());
    for body in ["Nearest", "Keyword", "Hybrid", "Page"] {
        let field = &schemas[body]["properties"]["vector_format"];
        assert!(field.is_object(), "{body}: {}", schemas[body]);
        assert!(
            field.to_string().contains("VectorFormat"),
            "{body}'s field names its type: {field}"
        );
    }
    let formats = schemas["VectorFormat"].to_string();
    assert!(
        formats.contains("json") && formats.contains("base64"),
        "{formats}"
    );
    let get =
        &described["paths"]["/v1/tenants/{tenant}/collections/{collection}/objects/{id}"]["get"];
    let asked = get["parameters"]
        .as_array()
        .unwrap()
        .iter()
        .find(|parameter| parameter["name"] == "vector_format")
        .unwrap_or_else(|| panic!("{get}"));
    assert_eq!(asked["in"], "query");
    assert_eq!(asked["required"], false);
}

/// R4 for the one route that took no query before: what it does not know it
/// still ignores, as it did, and the freshness headers keep working beside
/// the new parameter.
#[tokio::test]
async fn a_read_of_one_object_still_ignores_a_query_parameter_it_does_not_know() {
    let served = stocked().await;
    let plain = served.ok(Method::GET, &object(3), None).await;
    let with_extra = served
        .ok(Method::GET, &format!("{}?_=1699999999", object(3)), None)
        .await;
    assert_eq!(with_extra, plain);
    let both = served
        .ok(
            Method::GET,
            &format!("{}?_=1&vector_format=base64", object(3)),
            None,
        )
        .await;
    assert!(
        both.get("vector").is_none() && both["vector_base64"].is_string(),
        "{both}"
    );
}

/// DW-1054: a vector that lies in a mapped file is copied with the thread's
/// other work handed off, on a runtime that has threads to hand it to, and
/// is answered as stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn an_object_whose_vector_is_read_from_disk_is_fetched_as_stored() {
    let cache = tempfile::tempdir().unwrap();
    let blobs = Arc::new(CachedBlobs::new(memory(), cache.path()));
    let served = Cluster::new().through(blobs).serve().await;
    served.with_notes(supplied()).await;
    for (n, vector) in vectors().iter().enumerate() {
        let content = json!({ "properties": { "title": "fox" }, "vector": vector });
        served
            .ok(Method::PUT, &object(n as u64 + 1), Some(content))
            .await;
    }
    let tenant = TenantId::new("acme").unwrap();
    let tenant = served.node.tenant(&tenant).await.unwrap();
    tenant.flush().await.unwrap();
    let notes = CollectionName::new("notes").unwrap();
    let third = ObjectId(uuid::Uuid::from_u128(3));
    assert!(
        tenant.read(|state| state.vector_may_read_disk(&notes, third)),
        "the vector lies in a mapped file"
    );

    let asked = format!("{}?vector_format=base64", object(3));
    let found = served.ok(Method::GET, &asked, None).await;
    assert_eq!(
        found["vector_base64"].as_str(),
        Some(encode(&vectors()[2]).as_str()),
        "{found}"
    );
}
