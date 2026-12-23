//! A client set to base64 sends its vectors as strings, asks for them back
//! as strings, and reads them through `Stored::vector()`; a client that is
//! not set so does as it always did (F8, client side).

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::response::IntoResponse;
use common::*;
use serde_json::{json, Value};
use vellev_api::wire::encode;
use vellev_api::{Change, Changes, Content, Hybrid, Keyword, Nearest, Page, VectorFormat};
use vellev_client::{Client, Error, Options};
use vellev_core::{Collection, CollectionName, ObjectId, TenantId};

fn quick() -> Options {
    Options::default()
        .timeout(Duration::from_secs(10))
        .attempts(1)
        .backoff(Duration::from_millis(1))
}

fn base64() -> Options {
    quick().vector_format(VectorFormat::Base64)
}

fn notes_named() -> CollectionName {
    CollectionName::new("notes").unwrap()
}

fn oid(n: u64) -> ObjectId {
    serde_json::from_value(json!(id(n))).unwrap()
}

/// Vectors of two dimensions with awkward values.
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

fn bits(vector: &[f32]) -> Vec<u32> {
    vector.iter().map(|value| value.to_bits()).collect()
}

/// What passed through: method, path and query, and the body as JSON.
type Seen = Arc<Mutex<Vec<(String, String, Value)>>>;

/// A proxy to `served` that notes every request.
async fn watched(served: &str) -> (String, Seen) {
    let served = served.to_string();
    let seen: Seen = Arc::default();
    let noted = seen.clone();
    let router = axum::Router::new().fallback(
        move |method: axum::http::Method,
              uri: axum::http::Uri,
              headers: axum::http::HeaderMap,
              body: axum::body::Bytes| {
            let (served, noted) = (served.clone(), noted.clone());
            async move {
                let parsed = if body.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&body)
                        .unwrap_or_else(|error| panic!("a body that is not JSON: {error}"))
                };
                noted
                    .lock()
                    .unwrap()
                    .push((method.to_string(), uri.to_string(), parsed));
                let passed = headers
                    .iter()
                    .filter(|(name, _)| *name != axum::http::header::HOST)
                    .fold(reqwest::header::HeaderMap::new(), |mut passed, (n, v)| {
                        passed.append(n.clone(), v.clone());
                        passed
                    });
                let method = reqwest::Method::from_bytes(method.as_str().as_bytes()).unwrap();
                let answer = reqwest::Client::new()
                    .request(method, format!("{served}{uri}"))
                    .headers(passed)
                    .body(body)
                    .send()
                    .await
                    .unwrap();
                let status = axum::http::StatusCode::from_u16(answer.status().as_u16()).unwrap();
                (status, answer.bytes().await.unwrap()).into_response()
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (url, seen)
}

async fn stocked(options: Options) -> (Served, Client, Seen) {
    let served = Served::new().await;
    let (url, seen) = watched(&served.url).await;
    let client = Client::connect(&[&url], KEY, options).unwrap();
    let acme = client.tenant(&TenantId::new("acme").unwrap());
    acme.create().await.unwrap();
    let schema: Collection = serde_json::from_value(notes(supplied())).unwrap();
    acme.collection(&notes_named())
        .create(&schema)
        .await
        .unwrap();
    (served, client, seen)
}

fn records(client: &Client) -> vellev_client::Records {
    client
        .tenant(&TenantId::new("acme").unwrap())
        .collection(&notes_named())
}

/// R5: what a client set to base64 sends, a node reads, and what comes back
/// through `.vector()` is what was sent, to the bit.
#[tokio::test]
async fn every_way_to_store_and_read_a_vector_is_exact_through_a_client_set_to_base64() {
    let (_served, client, seen) = stocked(base64()).await;
    let notes = records(&client);
    let sent = vectors();
    // One by one (PUT), as a batch (store_all), as a patch (PATCH).
    for (n, vector) in sent.iter().enumerate().take(2) {
        let content = Content::new(
            json!({ "title": format!("fox {n}") })
                .as_object()
                .unwrap()
                .clone(),
        )
        .vector(vector.to_vec());
        notes.put(oid(n as u64 + 1), &content).await.unwrap();
    }
    let rest = sent.iter().enumerate().skip(2).map(|(n, vector)| {
        let content = Content::new(
            json!({ "title": format!("fox {n}") })
                .as_object()
                .unwrap()
                .clone(),
        )
        .vector(vector.to_vec());
        (oid(n as u64 + 1), content)
    });
    notes.store_all(rest).await.unwrap();
    notes
        .patch(
            oid(1),
            &Changes::new(Default::default()).vector(vec![9.5, -9.5]),
        )
        .await
        .unwrap();
    let mut expected = sent.clone();
    expected[0] = [9.5, -9.5];

    // Read back every way.
    let by_id = |found: &vellev_api::Stored| found.id;
    let check = |found: &vellev_api::Stored, who: &str| {
        let n = serde_json::from_value::<ObjectId>(json!(found.id)).unwrap();
        let n = (1..=expected.len() as u64).find(|k| oid(*k) == n).unwrap() as usize - 1;
        assert!(
            found.vector.is_none() && found.vector_base64.is_some(),
            "{who}: {found:?}"
        );
        let got = found.vector().unwrap().unwrap();
        assert_eq!(bits(&got), bits(&expected[n]), "{who}: object {n}");
    };
    let _ = by_id;
    for n in 1..=expected.len() as u64 {
        check(&notes.get(oid(n)).await.unwrap().unwrap(), "get");
    }
    let nearest = notes
        .nearest(&Nearest::to_vector(vec![1.0, 0.0], 10).vectors(true))
        .await
        .unwrap();
    assert_eq!(nearest.results.len(), expected.len());
    for found in &nearest.results {
        check(&found.object, "nearest");
    }
    let keyword = notes
        .keyword(&Keyword::new("fox", 10).vectors(true))
        .await
        .unwrap();
    assert_eq!(keyword.results.len(), expected.len());
    for found in &keyword.results {
        check(&found.object, "keyword");
    }
    let hybrid = notes
        .hybrid(&Hybrid::new("fox", 10).vector(vec![1.0, 0.0]).vectors(true))
        .await
        .unwrap();
    assert_eq!(hybrid.results.len(), expected.len());
    for found in &hybrid.results {
        check(&found.object, "hybrid");
    }
    let listed = notes.list(&Page::new(10).vectors(true)).await.unwrap();
    assert_eq!(listed.objects.len(), expected.len());
    for object in &listed.objects {
        check(object, "list");
    }

    // And on the wire, no array of numbers went out or came back as a vector.
    for (method, path, body) in seen.lock().unwrap().iter() {
        if path.ends_with("/limits") || method == "GET" && !path.contains("/objects/") {
            continue;
        }
        assert!(
            !body.get("vector").is_some_and(Value::is_array),
            "{method} {path}: {body}"
        );
        for change in body
            .get("changes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            assert!(
                !change.get("vector").is_some_and(Value::is_array),
                "{path}: {change}"
            );
        }
        if body.get("vectors") == Some(&json!(true)) {
            assert_eq!(body["vector_format"], json!("base64"), "{path}");
        }
        if method == "GET" && path.contains("/objects/") {
            assert!(path.contains("vector_format=base64"), "{path}");
        }
    }
}

#[tokio::test]
async fn the_wire_carries_the_bits_as_base64_for_the_vector_of_a_put() {
    let (_served, client, seen) = stocked(base64()).await;
    let vector = vec![f32::from_bits(1), -0.0];
    records(&client)
        .put(
            oid(1),
            &Content::new(Default::default()).vector(vector.clone()),
        )
        .await
        .unwrap();
    let seen = seen.lock().unwrap();
    let (_, _, body) = seen
        .iter()
        .find(|(method, path, _)| method == "PUT" && path.contains("/objects/"))
        .unwrap();
    assert_eq!(body["vector"], json!(encode(&vector)));
}

/// R4 from the client's side: a client not set to base64 sends arrays, asks
/// for none, and gets `vector` as it did.
#[tokio::test]
async fn a_client_not_set_to_base64_sends_and_reads_arrays_as_it_always_did() {
    let (_served, client, seen) = stocked(quick()).await;
    let notes = records(&client);
    notes
        .put(
            oid(1),
            &Content::new(Default::default()).vector(vec![1.0, 0.0]),
        )
        .await
        .unwrap();
    let got = notes.get(oid(1)).await.unwrap().unwrap();
    assert_eq!(got.vector, Some(vec![1.0, 0.0]));
    assert!(got.vector_base64.is_none());
    let found = notes
        .nearest(&Nearest::to_vector(vec![1.0, 0.0], 3).vectors(true))
        .await
        .unwrap();
    assert_eq!(found.results[0].object.vector, Some(vec![1.0, 0.0]));
    for (method, path, body) in seen.lock().unwrap().iter() {
        if method == "PUT" && path.contains("/objects/") {
            assert!(body["vector"].is_array(), "{body}");
        }
        assert!(!path.contains("vector_format"), "{path}");
        assert!(body.get("vector_format").is_none(), "{body}");
        assert!(
            !path.ends_with("/limits"),
            "no need to ask what it will not use"
        );
    }
    // A format chosen on the request is left as chosen.
    let chosen = notes
        .nearest(
            &Nearest::to_vector(vec![1.0, 0.0], 3)
                .vectors(true)
                .vector_format(VectorFormat::Base64),
        )
        .await
        .unwrap();
    assert!(chosen.results[0].object.vector.is_none());
    assert!(chosen.results[0].object.vector_base64.is_some());
}

/// A node that does not say it knows base64 is not sent it: the client
/// refuses itself, having asked `/v1/limits` and nothing else.
#[tokio::test]
async fn a_client_set_to_base64_refuses_a_node_that_does_not_say_it_knows_it() {
    let asked: Arc<Mutex<Vec<String>>> = Arc::default();
    let noted = asked.clone();
    let router = axum::Router::new().fallback(move |uri: axum::http::Uri| {
        let noted = noted.clone();
        async move {
            noted.lock().unwrap().push(uri.path().to_string());
            if uri.path() == "/v1/limits" {
                axum::Json(json!({ "results": 100, "candidates": 100 })).into_response()
            } else {
                axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = Client::connect(&[&url], KEY, base64()).unwrap();
    let notes = records(&client);
    let refused = notes
        .put(
            oid(1),
            &Content::new(Default::default()).vector(vec![1.0, 0.0]),
        )
        .await
        .unwrap_err();
    assert!(matches!(refused, Error::Unusable(_)), "{refused}");
    let refused = notes.get(oid(1)).await.unwrap_err();
    assert!(matches!(refused, Error::Unusable(_)), "{refused}");
    let refused = notes.list(&Page::new(5).vectors(true)).await.unwrap_err();
    assert!(matches!(refused, Error::Unusable(_)), "{refused}");
    assert!(
        asked
            .lock()
            .unwrap()
            .iter()
            .all(|path| path == "/v1/limits"),
        "{:?}",
        asked.lock().unwrap()
    );
    // A no is not kept: each of the three asked again, in case the node was
    // upgraded meanwhile.
    assert_eq!(asked.lock().unwrap().len(), 3);
    // What carries no vector and asks for none needs no base64: it goes.
    let plain = notes.count(None).await;
    assert!(
        plain.is_err(),
        "the stub answers 500 to anything but the limits"
    );
    assert!(asked
        .lock()
        .unwrap()
        .iter()
        .any(|path| path.ends_with("/count")));
}

/// The limits are asked once, not before every request.
#[tokio::test]
async fn the_limits_are_asked_once_and_only_when_a_request_needs_base64() {
    let (_served, client, seen) = stocked(base64()).await;
    let notes = records(&client);
    let before = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, p, _)| p.ends_with("/limits"))
        .count();
    assert_eq!(before, 0, "creating a tenant and a collection needs none");
    for n in 1..=3 {
        notes
            .put(
                oid(n),
                &Content::new(Default::default()).vector(vec![1.0, 0.0]),
            )
            .await
            .unwrap();
    }
    let asked = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, p, _)| p.ends_with("/limits"))
        .count();
    assert_eq!(asked, 1);
}

#[tokio::test]
async fn a_batch_of_changes_with_vectors_goes_as_strings_too() {
    let (_served, client, seen) = stocked(base64()).await;
    let tenant = client.tenant(&TenantId::new("acme").unwrap());
    let vector = vec![0.25, -4.0];
    tenant
        .apply(vec![
            Change::upsert(
                notes_named(),
                oid(1),
                Content::new(Default::default()).vector(vector.clone()),
            ),
            Change::Insert {
                collection: notes_named(),
                id: oid(2),
                properties: Default::default(),
                vector: Some(vector.clone()),
            },
            Change::patch(
                notes_named(),
                oid(1),
                Changes::new(Default::default()).vector(vec![8.0, 8.0]),
            ),
        ])
        .await
        .unwrap();
    {
        let seen = seen.lock().unwrap();
        let (_, _, body) = seen
            .iter()
            .rev()
            .find(|(_, p, _)| p.ends_with("/changes"))
            .unwrap();
        let changes = body["changes"].as_array().unwrap();
        assert_eq!(changes[0]["vector"], json!(encode(&vector)));
        assert_eq!(changes[1]["vector"], json!(encode(&vector)));
        assert_eq!(changes[2]["vector"], json!(encode(&[8.0, 8.0])));
    }
    let got = records(&client).get(oid(2)).await.unwrap().unwrap();
    assert_eq!(got.vector().unwrap().unwrap().as_ref(), &vector[..]);
}

/// A node of the release before has no `/v1/limits` for an admin key: it
/// says there is no such route. That is a no, not a failure of its own.
#[tokio::test]
async fn a_node_that_has_no_limits_route_is_one_that_does_not_know_base64() {
    let router = axum::Router::new().fallback(|uri: axum::http::Uri| async move {
        if uri.path() == "/v1/limits" {
            (
                axum::http::StatusCode::NOT_FOUND,
                axum::Json(json!({ "error": { "code": "not_found", "message": "no such route" } })),
            )
                .into_response()
        } else {
            axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = Client::connect(&[&url], KEY, base64()).unwrap();
    let refused = records(&client)
        .put(
            oid(1),
            &Content::new(Default::default()).vector(vec![1.0, 0.0]),
        )
        .await
        .unwrap_err();
    assert!(matches!(refused, Error::Unusable(_)), "{refused}");
    // And a request that asks for base64 itself, with no vector to send.
    let asked = Nearest::to_text("fox", 3)
        .vectors(true)
        .vector_format(VectorFormat::Base64);
    let refused = records(&client).nearest(&asked).await.unwrap_err();
    assert!(matches!(refused, Error::Unusable(_)), "{refused}");
}

/// A try sent again is the same request: the same body, as base64, and the
/// same name, so that a node answers it as it answered the first.
#[tokio::test]
async fn a_write_sent_again_is_sent_as_it_was_with_the_same_name() {
    let seen: Arc<Mutex<Vec<(String, Value)>>> = Arc::default();
    let noted = seen.clone();
    let router = axum::Router::new().fallback(
        move |method: axum::http::Method, uri: axum::http::Uri, headers: axum::http::HeaderMap, body: axum::body::Bytes| {
            let noted = noted.clone();
            async move {
                if uri.path() == "/v1/limits" {
                    return axum::Json(json!({ "results": 100, "vector_base64": true })).into_response();
                }
                let name = headers
                    .get(vellev_api::REQUEST)
                    .map(|name| name.to_str().unwrap().to_string())
                    .unwrap_or_default();
                let tries = {
                    let mut noted = noted.lock().unwrap();
                    noted.push((name, serde_json::from_slice(&body).unwrap()));
                    noted.len()
                };
                if method == axum::http::Method::PUT && tries == 1 {
                    return (
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(json!({ "error": { "code": "unavailable", "message": "later" } })),
                    )
                        .into_response();
                }
                axum::Json(json!({ "incarnation": 1, "position": 1, "outcomes": [{ "outcome": "applied" }] }))
                    .into_response()
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = Client::connect(&[&url], KEY, base64().attempts(3)).unwrap();
    records(&client)
        .put(
            oid(1),
            &Content::new(Default::default()).vector(vec![1.0, 0.0]),
        )
        .await
        .unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert!(!seen[0].0.is_empty(), "a write is named");
    assert_eq!(seen[0], seen[1], "the same name and the same body");
    assert_eq!(seen[0].1["vector"], json!(encode(&[1.0, 0.0])));
}

#[tokio::test]
async fn an_object_that_is_not_stored_is_none_to_a_client_set_to_base64() {
    let (_served, client, _) = stocked(base64()).await;
    assert!(records(&client).get(oid(404)).await.unwrap().is_none());
}
