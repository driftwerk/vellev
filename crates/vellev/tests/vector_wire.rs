//! A vector sent as a string of base64 is the vector of the same numbers
//! sent as an array, wherever a request takes one.

mod common;

use axum::http::{Method, StatusCode};
use common::*;
use serde_json::{json, Value};
use vellev_api::wire::encode;

/// Vectors with awkward values, of two dimensions: both zeros, a subnormal,
/// large and small numbers.
fn vectors() -> Vec<[f32; 2]> {
    let mut vectors = vec![
        [0.0, -0.0],
        [1.0, 0.0],
        [0.0, 1.0],
        [f32::MIN_POSITIVE, f32::from_bits(1)],
        [1e15, -1e15],
        [0.1, 0.2],
        [-3.5, 2.25],
    ];
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for _ in 0..40 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let a = ((state >> 40) as f32 / 16_777_216.0) * 2.0 - 1.0;
        let b = ((state >> 8 & 0xff_ffff) as f32 / 16_777_216.0) * 2.0 - 1.0;
        vectors.push([a, b]);
    }
    vectors
}

async fn stocked() -> Served {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    for (n, vector) in vectors().iter().enumerate() {
        let content =
            json!({ "properties": { "title": format!("n{n}"), "n": n }, "vector": vector });
        served
            .ok(Method::PUT, &object(n as u64 + 1), Some(content))
            .await;
    }
    served
}

fn bits(value: &Value) -> Vec<u32> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|number| (number.as_f64().unwrap() as f32).to_bits())
        .collect()
}

#[tokio::test]
async fn a_search_by_a_string_answers_what_a_search_by_the_array_does() {
    let served = stocked().await;
    for vector in vectors() {
        let by_array = served
            .ok(
                Method::POST,
                &format!("{NOTES}/nearest"),
                Some(json!({ "vector": vector, "limit": 10, "vectors": true })),
            )
            .await;
        let by_string = served
            .ok(
                Method::POST,
                &format!("{NOTES}/nearest"),
                Some(json!({ "vector": encode(&vector), "limit": 10, "vectors": true })),
            )
            .await;
        assert_eq!(by_array, by_string, "{vector:?}");
    }
    served.stop().await;
}

#[tokio::test]
async fn a_hybrid_search_takes_a_string_too() {
    let served = stocked().await;
    let body = |vector: Value| json!({ "text": "n1", "vector": vector, "limit": 10 });
    let vector = [0.5f32, -0.25];
    let array = served
        .ok(
            Method::POST,
            &format!("{NOTES}/hybrid"),
            Some(body(json!(vector))),
        )
        .await;
    let string = served
        .ok(
            Method::POST,
            &format!("{NOTES}/hybrid"),
            Some(body(json!(encode(&vector)))),
        )
        .await;
    assert_eq!(array, string);
    served.stop().await;
}

#[tokio::test]
async fn a_write_by_a_string_stores_the_bits_sent() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let sent = [f32::from_bits(1), -0.0];
    let content = json!({ "properties": { "title": "x", "n": 1 }, "vector": encode(&sent) });
    served.ok(Method::PUT, &object(1), Some(content)).await;
    let stored = served.get(&object(1)).await.1;
    assert_eq!(bits(&stored["vector"]), sent.map(f32::to_bits));
    // Merged in by a change, and as one of a batch.
    let patched = [0.25f32, 8.0];
    served
        .ok(
            Method::PATCH,
            &object(1),
            Some(json!({ "vector": encode(&patched) })),
        )
        .await;
    assert_eq!(
        bits(&served.get(&object(1)).await.1["vector"]),
        patched.map(f32::to_bits)
    );
    let batch = [1.5f32, -1.5];
    let changes = json!({ "changes": [
        { "op": "upsert", "collection": "notes", "id": id(2), "properties": { "title": "y", "n": 2 }, "vector": encode(&batch) },
        { "op": "insert", "collection": "notes", "id": id(3), "properties": { "title": "z", "n": 3 }, "vector": encode(&batch) },
        { "op": "patch", "collection": "notes", "id": id(3), "vector": encode(&patched) },
    ] });
    served
        .ok(Method::POST, "/v1/tenants/acme/changes", Some(changes))
        .await;
    assert_eq!(
        bits(&served.get(&object(2)).await.1["vector"]),
        batch.map(f32::to_bits)
    );
    assert_eq!(
        bits(&served.get(&object(3)).await.1["vector"]),
        patched.map(f32::to_bits)
    );
    served.stop().await;
}

#[tokio::test]
async fn a_string_that_is_no_vector_is_refused_as_invalid_wherever_a_vector_goes() {
    let served = stocked().await;
    let nan = encode(&[f32::NAN, 0.0]);
    let infinite = encode(&[f32::INFINITY, 0.0]);
    let three = encode(&[1.0, 2.0, 3.0]);
    let one = encode(&[1.0]);
    for (what, vector) in [
        ("not base64", json!("not base64!")),
        ("empty", json!("")),
        ("three bytes", json!("AAAA")),
        ("a NaN", json!(nan)),
        ("an infinity", json!(infinite)),
        ("too long", json!(three)),
        ("too short", json!(one)),
        ("base64 in an array", json!([encode(&[1.0, 2.0])])),
        ("a number", json!(5)),
        // An array value beyond f32's range is an infinity once read.
        ("an array holding 1e39", json!([1e39, 0.0])),
    ] {
        let routes = [
            (
                Method::POST,
                format!("{NOTES}/nearest"),
                json!({ "vector": vector, "limit": 1 }),
            ),
            (
                Method::POST,
                format!("{NOTES}/hybrid"),
                json!({ "text": "a", "vector": vector, "limit": 1 }),
            ),
            (
                Method::PUT,
                object(99),
                json!({ "properties": { "title": "q", "n": 1 }, "vector": vector }),
            ),
            (Method::PATCH, object(1), json!({ "vector": vector })),
        ];
        for (method, path, body) in routes {
            let (status, answer) = served.call(method.clone(), &path, Some(body)).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "{what}: {method} {path}: {answer}"
            );
            assert_eq!(
                code(&answer),
                "invalid",
                "{what}: {method} {path}: {answer}"
            );
        }
    }
    served.stop().await;
}

#[tokio::test]
async fn an_unknown_field_beside_a_string_is_still_refused() {
    // Two checks guard it, and this holds both: `deny_unknown_fields`, and
    // `Strict`'s comparison of what was sent with what was understood, which
    // must let a string through against the array it reads back as (the
    // other tests in this file, which send strings and are answered, would
    // fail if it did not) and still find the field that is not understood.
    let served = stocked().await;
    let (status, answer) = served
        .call(
            Method::POST,
            &format!("{NOTES}/nearest"),
            Some(json!({ "vector": encode(&[1.0, 0.0]), "limit": 1, "limt": 3 })),
        )
        .await;
    assert_eq!(
        (status, code(&answer)),
        (StatusCode::BAD_REQUEST, "invalid"),
        "{answer}"
    );
    let batch = json!({ "changes": [
        { "op": "upsert", "collection": "notes", "id": id(50), "properties": {}, "vector": encode(&[1.0, 0.0]), "extra": 1 },
    ] });
    let (status, answer) = served
        .call(Method::POST, "/v1/tenants/acme/changes", Some(batch))
        .await;
    assert_eq!(
        (status, code(&answer)),
        (StatusCode::BAD_REQUEST, "invalid"),
        "{answer}"
    );
    served.stop().await;
}

#[tokio::test]
async fn a_response_is_what_it_was_before_a_string_was_accepted() {
    let served = stocked().await;
    let object = served.get(&object(1)).await.1;
    assert_eq!(object["vector"], json!([0.0, -0.0]));
    assert!(object.get("vector_base64").is_none());
    served.stop().await;
}

#[tokio::test]
async fn the_description_says_a_vector_is_an_array_of_numbers_or_a_base64_string() {
    let described = serde_json::to_value(vellev::server::openapi()).unwrap();
    for schema in ["Content", "Changes", "Nearest", "Hybrid", "Change"] {
        let text = described["components"]["schemas"][schema].to_string();
        assert!(text.contains(r#""format":"byte""#), "{schema}: {text}");
    }
    let vector = &described["components"]["schemas"]["Nearest"]["properties"]["vector"];
    let kinds: Vec<&str> = vector["oneOf"]
        .as_array()
        .unwrap_or_else(|| panic!("{vector}"))
        .iter()
        .map(|one| one["type"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["array", "string", "null"], "{vector}");
    assert!(vector["description"].is_string(), "{vector}");
    // Still optional.
    for schema in ["Content", "Changes", "Nearest", "Hybrid"] {
        let required = described["components"]["schemas"][schema]["required"].to_string();
        assert!(!required.contains("\"vector\""), "{schema}: {required}");
    }
    assert_eq!(vector["oneOf"][1]["format"], "byte");
}
