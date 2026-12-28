//! What a changes request is refused with, byte for byte, whatever reads it
//! (DW-1052). A client may go by any of these, so how the body is parsed may
//! not change one. The answers are in `changes_refusals.txt`, as the parser
//! that built two trees of every body gave them.

mod common;

use common::{Served, KEY};
use serde_json::json;

const ID: &str = "00000000-0000-4000-8000-000000000001";
const JSON: Option<&str> = Some("application/json");

/// `changes` as the list of a batch.
fn batch(changes: &[String]) -> Vec<u8> {
    format!("{{\"changes\":[{}]}}", changes.join(",")).into_bytes()
}

fn upsert(rest: &str) -> String {
    format!("{{\"op\":\"upsert\",\"collection\":\"notes\",\"id\":\"{ID}\"{rest}}}")
}

fn delete(rest: &str) -> String {
    format!("{{\"op\":\"delete\",\"collection\":\"notes\",\"id\":\"{ID}\"{rest}}}")
}

/// `n` arrays one inside another.
fn nested(n: usize) -> String {
    format!("{}{}", "[".repeat(n), "]".repeat(n))
}

type Case = (String, Option<&'static str>, Vec<u8>);

fn cases() -> Vec<Case> {
    let mut cases: Vec<Case> = Vec::new();
    let mut add = |name: &str, body: Vec<u8>| cases.push((name.to_string(), JSON, body));

    let one = |change: String| batch(&[change]);
    add(
        "number out of range in a vector",
        one(upsert(",\"vector\":[1e999,0]")),
    );
    add(
        "number out of range in a property",
        one(upsert(",\"properties\":{\"body\":1e999}")),
    );
    add(
        "bad escape",
        one(upsert(",\"properties\":{\"body\":\"a\\qb\"}")),
    );
    add(
        "lone surrogate",
        one(upsert(",\"properties\":{\"body\":\"\\ud800\"}")),
    );
    add(
        "lone surrogate in a name",
        one(upsert(",\"properties\":{\"\\udc00\":1}")),
    );
    let mut utf8 = one(upsert(",\"properties\":{\"body\":\"X\"}"));
    let at = utf8.iter().position(|b| *b == b'X').unwrap();
    utf8[at] = 0xff;
    add("invalid utf-8", utf8);
    add(
        "control character in a string",
        one(upsert(",\"properties\":{\"body\":\"a\u{1}b\"}")),
    );
    for n in [122, 123, 124, 125, 200] {
        add(
            &format!("{n} arrays in a property"),
            one(upsert(&format!(
                ",\"properties\":{{\"body\":{}}}",
                nested(n)
            ))),
        );
    }
    add(
        "200 arrays beside a change",
        format!("{{\"changes\":[],\"z\":{}}}", nested(200)).into_bytes(),
    );
    add(
        "syntax error in change 2 after a wrong field in change 1",
        format!(
            "{{\"changes\":[\n {},\n {{\"op\":\"delete\",, }}\n]}}",
            delete(",\"nope\":1")
        )
        .into_bytes(),
    );
    add(
        "syntax error after a wrong type",
        format!("{{\"changes\":[{},\n {{]}}", upsert(",\"vector\":\"!\"")).into_bytes(),
    );
    add("cut short", b"{\"changes\":[{\"op\":\"delete\"".to_vec());
    add("trailing characters", b"{\"changes\":[]} x".to_vec());
    add("empty body", Vec::new());
    add("white space", b"  \n ".to_vec());
    add("not json", b"{ not json".to_vec());

    add("empty list", b"{\"changes\":[]}".to_vec());
    add("no changes", b"{}".to_vec());
    add("changes not a list", b"{\"changes\":\"x\"}".to_vec());
    add("changes null", b"{\"changes\":null}".to_vec());
    add("changes an object", b"{\"changes\":{\"a\":1}}".to_vec());
    add(
        "duplicate changes, the last empty",
        b"{\"changes\":[{\"op\":\"nope\"}],\"changes\":[]}".to_vec(),
    );
    add(
        "duplicate changes, the last wrong",
        b"{\"changes\":[],\"changes\":[{\"op\":\"nope\"}]}".to_vec(),
    );
    add(
        "an unknown field before changes",
        b"{\"a\":1,\"changes\":[{\"op\":\"nope\"}]}".to_vec(),
    );
    add(
        "an unknown field after changes",
        b"{\"changes\":[],\"z\":1}".to_vec(),
    );
    add(
        "an unknown field after wrong changes",
        b"{\"z\":1,\"changes\":[{\"op\":\"nope\"}]}".to_vec(),
    );
    add(
        "two unknown fields",
        b"{\"z\":1,\"y\":2,\"changes\":[]}".to_vec(),
    );
    add(
        "an unknown field that is null",
        b"{\"changes\":[],\"z\":null}".to_vec(),
    );
    for (name, root) in [
        ("root null", "null"),
        ("root number", "7"),
        ("root string", "\"x\""),
        ("root empty array", "[]"),
        ("root array of a list", "[[]]"),
        ("root array of a wrong change", "[[{\"op\":\"nope\"}]]"),
        ("root array of two", "[[],[]]"),
        ("root array of a number", "[7]"),
    ] {
        add(name, root.as_bytes().to_vec());
    }

    add("unknown op", one("{\"op\":\"nope\"}".into()));
    add("no op", one("{\"collection\":\"notes\"}".into()));
    add("change a number", one("7".into()));
    add("change a string", one("\"delete\"".into()));
    add("change an empty array", one("[]".into()));
    add(
        "change an array",
        one(format!(
            "[\"delete\",{{\"collection\":\"notes\",\"id\":\"{ID}\"}}]"
        )),
    );
    add(
        "missing id",
        one("{\"op\":\"delete\",\"collection\":\"notes\"}".into()),
    );
    add(
        "wrong id",
        one("{\"op\":\"delete\",\"collection\":\"notes\",\"id\":\"x\"}".into()),
    );
    add(
        "wrong collection name",
        one(format!(
            "{{\"op\":\"delete\",\"collection\":\"No!\",\"id\":\"{ID}\"}}"
        )),
    );
    add("unknown field in a change", one(delete(",\"nope\":1")));
    add("unknown field that is null", one(delete(",\"nope\":null")));
    add(
        "unknown field in the second change",
        batch(&[delete(""), delete(",\"nope\":1")]),
    );
    add(
        "two changes with unknown fields",
        batch(&[delete(",\"b\":1"), delete(",\"a\":1")]),
    );
    add(
        "a wrong type after an unknown field",
        batch(&[delete(",\"nope\":1"), delete(",\"only_if_version\":\"x\"")]),
    );
    add("duplicate field in a change", one(delete(",\"id\":\"x\"")));
    add("unknown field in only_if", one(format!("{{\"op\":\"patch\",\"collection\":\"notes\",\"id\":\"{ID}\",\"only_if\":{{\"nope\":1}}}}")));
    add("unknown field in a filter", one("{\"op\":\"delete_where\",\"collection\":\"notes\",\"filter\":{\"property\":\"body\",\"equal\":\"a\",\"nope\":1}}".into()));
    let embedding = json!({"provider": "none", "model": "client", "dimensions": 2});
    let schema = json!({"name": "other", "nope": 1, "properties": [], "embedding": embedding});
    add(
        "unknown field in a schema",
        one(format!(
            "{{\"op\":\"create_collection\",\"schema\":{schema}}}"
        )),
    );
    let schema = json!({
        "name": "other",
        "properties": [{"name": "a", "data_type": "text", "nope": 1}],
        "embedding": embedding,
    });
    add(
        "unknown field in a property of a schema",
        one(format!(
            "{{\"op\":\"create_collection\",\"schema\":{schema}}}"
        )),
    );
    add("unknown field in an added property", one("{\"op\":\"add_property\",\"collection\":\"notes\",\"property\":{\"name\":\"a\",\"data_type\":\"text\",\"nope\":1}}".into()));
    // A field a change's own reading lets by, and only the writing back finds.
    let added = |name: &str, field: &str| {
        format!("{{\"op\":\"add_property\",\"collection\":\"notes\",\"property\":{{\"name\":\"{name}\",\"data_type\":\"text\",\"{field}\":1}}}}")
    };
    add(
        "an added property with an unknown field second",
        batch(&[delete(""), added("a", "nope")]),
    );
    add(
        "two added properties with unknown fields",
        batch(&[added("a", "y"), added("b", "x")]),
    );
    add(
        "an unreadable change after an unknown field",
        batch(&[added("a", "nope"), delete(",\"only_if_version\":\"x\"")]),
    );
    add(
        "a raw value key of no JSON before a trailing comma",
        r#"{"changes":[],"z":{"$serde_json::private::RawValue":"x"},}"#.into(),
    );
    add("vector of the wrong type", one(upsert(",\"vector\":{}")));
    add("vector not base64", one(upsert(",\"vector\":\"!!\"")));
    add(
        "properties not an object",
        one(upsert(",\"properties\":[]")),
    );
    // Beside `properties`, which is read apart from the rest of its change.
    add(
        "a delete with properties",
        one(delete(",\"properties\":{}")),
    );
    add(
        "properties given twice, the last an object",
        one(upsert(",\"properties\":1,\"properties\":{}")),
    );
    add(
        "properties given twice, the last not",
        one(upsert(",\"properties\":{},\"properties\":1")),
    );
    add(
        "an unknown field beside properties",
        one(upsert(",\"properties\":{\"nope\":1},\"nope\":1")),
    );
    add(
        "a wrong version beside properties",
        one(upsert(
            ",\"properties\":{\"body\":\"a\"},\"only_if_version\":\"x\"",
        )),
    );
    add(
        "an unknown op with properties",
        one("{\"op\":\"nope\",\"properties\":{}}".into()),
    );
    add(
        "a property named as serde_json's raw value is",
        one(upsert(
            ",\"properties\":{\"$serde_json::private::RawValue\":\"1\"}",
        )),
    );
    // Swapped for what its string holds, and so taken: here an empty batch.
    add(
        "a batch under serde_json's raw value key",
        r#"{"$serde_json::private::RawValue":"{\"changes\":[]}"}"#.into(),
    );

    let empty = b"{\"changes\":[]}".to_vec();
    let mut big = b"{\"changes\":[],\"z\":\"".to_vec();
    big.resize(common::MAX_BODY + 10, b'a');
    for (name, kind, body) in [
        ("no content type", None, empty.clone()),
        ("plain text", Some("text/plain"), empty.clone()),
        (
            "json with a charset",
            Some("application/json; charset=utf-8"),
            empty.clone(),
        ),
        (
            "a json suffix",
            Some("application/vnd.api+json"),
            empty.clone(),
        ),
        ("too large", JSON, big.clone()),
        ("too large and plain text", Some("text/plain"), big),
    ] {
        cases.push((name.to_string(), kind, body));
    }
    cases
}

#[tokio::test]
async fn what_a_changes_request_applies_is_what_was_sent() {
    let served = Served::new().await;
    served.put("/v1/tenants/t", json!({})).await;
    let schema = json!({
        "name": "notes",
        "properties": [
            {"name": "body", "data_type": "text"},
            {"name": "count", "data_type": "int"},
        ],
        "embedding": {"provider": "none", "model": "client", "dimensions": 2},
    });
    let (status, body) = served.put("/v1/tenants/t/collections/notes", schema).await;
    assert!(status.is_success(), "{body}");

    let changes = batch(&[
        upsert(",\"properties\":{\"body\":\"before \\u00e9\",\"count\":1},\"vector\":[1,0]"),
        format!("{{\"op\":\"patch\",\"collection\":\"notes\",\"id\":\"{ID}\",\"properties\":{{\"count\":9007199254740993}}}}"),
    ]);
    let response = served
        .http
        .post(format!("{}/v1/tenants/t/changes", served.url))
        .bearer_auth(KEY)
        .header("content-type", "application/json")
        .body(changes)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);

    let (status, object) = served
        .get(&format!("/v1/tenants/t/collections/notes/objects/{ID}"))
        .await;
    assert!(status.is_success(), "{object}");
    assert_eq!(
        object["properties"],
        json!({"body": "before é", "count": 9_007_199_254_740_993_u64}),
    );
}

#[tokio::test]
async fn a_changes_request_is_refused_as_it_always_was() {
    let served = Served::new().await;
    served.put("/v1/tenants/t", json!({})).await;
    let schema = json!({
        "name": "notes",
        "properties": [{"name": "body", "data_type": "text"}],
        "embedding": {"provider": "none", "model": "client", "dimensions": 2},
    });
    let (status, body) = served.put("/v1/tenants/t/collections/notes", schema).await;
    assert!(status.is_success(), "{body}");

    let mut answers = String::new();
    for (name, kind, body) in cases() {
        let request = served
            .http
            .post(format!("{}/v1/tenants/t/changes", served.url))
            .bearer_auth(KEY)
            .body(body);
        let request = match kind {
            Some(kind) => request.header("content-type", kind),
            None => request,
        };
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let said = response.text().await.unwrap();
        // What was applied says versions and positions, which are not the parser's.
        let said = if status == 200 { String::new() } else { said };
        answers.push_str(&format!("{name} => {status} {said}\n"));
    }
    for line in answers.lines() {
        println!("PIN|{line}");
    }
    assert_eq!(answers, include_str!("changes_refusals.txt"));
}
