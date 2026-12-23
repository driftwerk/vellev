//! A collection's access rule, applied to every read made with a tenant's
//! key on behalf of the person an identity token names.

mod common;

use std::time::{SystemTime, UNIX_EPOCH};

use common::signer::*;
use common::*;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};
use vellev_api::IDENTITY;

const MEMORIES: &str = "/v1/tenants/acme/collections/memories";

fn without(mut claims: Value, claim: &str) -> Value {
    claims.as_object_mut().unwrap().remove(claim);
    claims
}

async fn count(served: &Served, key: &str, collection: &str, token: &str) -> (StatusCode, Value) {
    served
        .call_headed(
            Some(key),
            Method::POST,
            &format!("/v1/tenants/acme/collections/{collection}/count"),
            Some(json!({})),
            &[(IDENTITY, token)],
        )
        .await
}

fn memories() -> Value {
    json!({
        "name": "memories",
        "properties": [
            { "name": "title", "data_type": "text", "searchable": true },
            { "name": "owner", "data_type": "text" },
            { "name": "visibility", "data_type": "text" },
        ],
        "embedding": supplied(),
        "distance": "cosine",
        "access_rule": { "owner": "owner", "team": "visibility", "team_prefix": "team:" },
    })
}

/// Memories: one of ada's own, one of bob's own, one shared with team
/// core and one with team ops; and a key for acme.
async fn ruled(trusted: &[String]) -> (Served, String) {
    let served = Cluster::new().serve_trusting(trusted).await;
    served.ok(Method::PUT, "/v1/tenants/acme", None).await;
    served.ok(Method::PUT, MEMORIES, Some(memories())).await;
    let rows = [
        (1, "ada's own note", "ada", "private"),
        (2, "bob's own note", "bob", "private"),
        (3, "core team note", "carl", "team:core"),
        (4, "ops team note", "dee", "team:ops"),
    ];
    for (n, title, owner, visibility) in rows {
        let object = json!({
            "properties": { "title": title, "owner": owner, "visibility": visibility },
            "vector": [1.0, n as f32],
        });
        served
            .ok(
                Method::PUT,
                &format!("{MEMORIES}/objects/{}", id(n)),
                Some(object),
            )
            .await;
    }
    let issued = served.ok(Method::POST, "/v1/tenants/acme/keys", None).await;
    (served, issued["key"].as_str().unwrap().to_string())
}

/// The titles each kind of read finds, as one caller sees them.
async fn seen(served: &Served, key: &str, token: Option<&str>) -> Vec<(String, Value)> {
    let headers: Vec<(&str, &str)> = token.map(|token| (IDENTITY, token)).into_iter().collect();
    let ask = |method: Method, path: String, body: Option<Value>| {
        let headers = headers.clone();
        async move {
            served
                .call_headed(Some(key), method, &path, body, &headers)
                .await
        }
    };
    let titles = |answer: &Value, field: &str| {
        let mut titles: Vec<String> = answer[field]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .map(|found| found["properties"]["title"].as_str().unwrap().to_string())
            .collect();
        titles.sort();
        json!(titles)
    };
    let searched = json!({ "vector": [1.0, 2.0], "limit": 10 });
    let mut seen = Vec::new();
    let (_, listed) = ask(
        Method::POST,
        format!("{MEMORIES}/list"),
        Some(json!({ "limit": 10 })),
    )
    .await;
    seen.push(("list".into(), titles(&listed, "objects")));
    let (_, near) = ask(Method::POST, format!("{MEMORIES}/nearest"), Some(searched)).await;
    seen.push(("nearest".into(), titles(&near, "results")));
    let words = json!({ "text": "note", "limit": 10 });
    let (_, found) = ask(Method::POST, format!("{MEMORIES}/keyword"), Some(words)).await;
    seen.push(("keyword".into(), titles(&found, "results")));
    let hybrid = json!({ "text": "note", "vector": [1.0, 2.0], "limit": 10 });
    let (_, fused) = ask(Method::POST, format!("{MEMORIES}/hybrid"), Some(hybrid)).await;
    seen.push(("hybrid".into(), titles(&fused, "results")));
    let (_, counted) = ask(Method::POST, format!("{MEMORIES}/count"), Some(json!({}))).await;
    seen.push(("count".into(), counted["count"].clone()));
    let mut fetched = Vec::new();
    for n in 1..=4 {
        let (status, _) = ask(Method::GET, format!("{MEMORIES}/objects/{}", id(n)), None).await;
        if status == StatusCode::OK {
            fetched.push(n);
        }
    }
    seen.push(("get".into(), json!(fetched)));
    seen
}

fn every_read(titles: &[&str], ids: &[u64]) -> Vec<(String, Value)> {
    let mut titles: Vec<&str> = titles.to_vec();
    titles.sort();
    ["list", "nearest", "keyword", "hybrid"]
        .iter()
        .map(|read| (read.to_string(), json!(titles)))
        .chain([
            ("count".to_string(), json!(titles.len())),
            ("get".to_string(), json!(ids)),
        ])
        .collect()
}

#[tokio::test]
async fn a_person_reads_what_is_theirs_or_their_teams_and_nothing_else() {
    let signer = Signer::new("hub-1");
    let (served, key) = ruled(std::slice::from_ref(&signer.trusted)).await;

    let ada = signer.token("acme", "ada", &["core"], 300);
    assert_eq!(
        seen(&served, &key, Some(&ada)).await,
        every_read(&["ada's own note", "core team note"], &[1, 3])
    );
    let bob = signer.token("acme", "bob", &["ops", "sales"], 300);
    assert_eq!(
        seen(&served, &key, Some(&bob)).await,
        every_read(&["bob's own note", "ops team note"], &[2, 4])
    );
    assert_eq!(
        seen(&served, &key, None).await,
        every_read(&[], &[]),
        "a tenant's key naming nobody reads nothing of a ruled collection"
    );
    let (status, everything) = served
        .call(Method::POST, &format!("{MEMORIES}/count"), Some(json!({})))
        .await;
    assert_eq!(
        (status, everything["count"].clone()),
        (StatusCode::OK, json!(4)),
        "an admin key reads all"
    );
}

#[tokio::test]
async fn a_filter_cannot_widen_what_the_rule_allows() {
    let signer = Signer::new("hub-1");
    let (served, key) = ruled(std::slice::from_ref(&signer.trusted)).await;
    let ada = signer.token("acme", "ada", &[], 300);
    let widening = json!({ "limit": 10, "filter": { "or": [
        { "eq": { "property": "owner", "value": "bob" } },
        { "not": { "eq": { "property": "owner", "value": "nobody" } } }
    ] } });
    let (status, listed) = served
        .call_headed(
            Some(&key),
            Method::POST,
            &format!("{MEMORIES}/list"),
            Some(widening),
            &[(IDENTITY, &ada)],
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let titles: Vec<&str> = listed["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|found| found["properties"]["title"].as_str().unwrap())
        .collect();
    assert_eq!(titles, ["ada's own note"]);
}

#[tokio::test]
async fn a_token_not_trusted_not_current_or_not_for_this_tenant_is_refused() {
    let (signer, stranger) = (Signer::new("hub-1"), Signer::new("hub-1"));
    let (served, key) = ruled(std::slice::from_ref(&signer.trusted)).await;
    let many: Vec<String> = (0..257).map(|n| n.to_string()).collect();
    let many: Vec<&str> = many.iter().map(String::as_str).collect();
    let mut wrong_audience = claims("acme", "ada", &[], 300);
    wrong_audience["aud"] = json!("another-service");
    for (why, token) in [
        ("expired", signer.token("acme", "ada", &[], -120)),
        (
            "never expiring",
            signer.signed(&without(claims("acme", "ada", &[], 300), "exp")),
        ),
        (
            "for no audience",
            signer.signed(&without(claims("acme", "ada", &[], 300), "aud")),
        ),
        ("for another audience", signer.signed(&wrong_audience)),
        ("naming no identity", signer.token("acme", "", &[], 300)),
        (
            "naming an empty team",
            signer.token("acme", "ada", &[""], 300),
        ),
        (
            "naming too many teams",
            signer.token("acme", "ada", &many, 300),
        ),
        ("too long", {
            let mut padded = claims("acme", "ada", &[], 300);
            padded["padding"] = json!("p".repeat(9000));
            signer.signed(&padded)
        }),
        ("for another tenant", signer.token("beta", "ada", &[], 300)),
        (
            "signed by another key of the same id",
            stranger.token("acme", "ada", &[], 300),
        ),
        (
            "signed by a key id not trusted",
            Signer::new("other").token("acme", "ada", &[], 300),
        ),
        ("not a token", "not.a.token".to_string()),
    ] {
        let (status, body) = count(&served, &key, "memories", &token).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{why}: {body}");
        assert_eq!(code(&body), "unauthorized", "{why}");
    }
}

#[tokio::test]
async fn a_key_is_rotated_by_trusting_the_new_one_beside_the_old() {
    let (old, new) = (Signer::new("hub-1"), Signer::new("hub-2"));
    let (served, key) = ruled(&[old.trusted.clone(), new.trusted.clone()]).await;
    for signer in [&old, &new] {
        let token = signer.token("acme", "ada", &[], 300);
        let (status, counted) = count(&served, &key, "memories", &token).await;
        assert_eq!(
            (status, counted["count"].clone()),
            (StatusCode::OK, json!(1))
        );
    }
}

#[tokio::test]
async fn the_rule_chooses_the_rows_before_the_best_are_taken() {
    let signer = Signer::new("hub-1");
    let (served, key) = ruled(std::slice::from_ref(&signer.trusted)).await;
    for n in 10..30 {
        let object = json!({
            "properties": { "title": "bob's nearer note", "owner": "bob", "visibility": "private" },
            "vector": [1.0, 0.0],
        });
        served
            .ok(
                Method::PUT,
                &format!("{MEMORIES}/objects/{}", id(n)),
                Some(object),
            )
            .await;
    }
    let ada = signer.token("acme", "ada", &[], 300);
    for (read, body, field) in [
        (
            "nearest",
            json!({ "vector": [1.0, 0.0], "limit": 1 }),
            "results",
        ),
        ("keyword", json!({ "text": "note", "limit": 1 }), "results"),
        (
            "hybrid",
            json!({ "text": "note", "vector": [1.0, 0.0], "limit": 1 }),
            "results",
        ),
        ("list", json!({ "limit": 1 }), "objects"),
    ] {
        let (status, found) = served
            .call_headed(
                Some(&key),
                Method::POST,
                &format!("{MEMORIES}/{read}"),
                Some(body),
                &[(IDENTITY, &ada)],
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{read}: {found}");
        assert_eq!(
            found[field][0]["properties"]["title"],
            json!("ada's own note"),
            "{read}: {found}"
        );
    }
}

#[tokio::test]
async fn a_collection_without_a_rule_and_an_admin_key_are_not_narrowed() {
    let signer = Signer::new("hub-1");
    let (served, key) = ruled(std::slice::from_ref(&signer.trusted)).await;
    let mut open = memories();
    open["name"] = json!("open");
    open.as_object_mut().unwrap().remove("access_rule");
    served
        .ok(Method::PUT, "/v1/tenants/acme/collections/open", Some(open))
        .await;
    let object =
        json!({ "properties": { "title": "anyone's", "owner": "bob" }, "vector": [1.0, 0.0] });
    served
        .ok(
            Method::PUT,
            &format!("/v1/tenants/acme/collections/open/objects/{}", id(1)),
            Some(object),
        )
        .await;
    let ada = signer.token("acme", "ada", &[], 300);
    let (status, counted) = count(&served, &key, "open", &ada).await;
    assert_eq!(
        (status, counted["count"].clone()),
        (StatusCode::OK, json!(1))
    );
    let (status, counted) = count(&served, KEY, "memories", "not.a.token").await;
    assert_eq!(
        (status, counted["count"].clone()),
        (StatusCode::OK, json!(4)),
        "an admin key reads all whatever token comes with it"
    );
}

#[tokio::test]
async fn an_object_the_rule_hides_is_missing_just_as_one_never_stored() {
    let signer = Signer::new("hub-1");
    let (served, key) = ruled(std::slice::from_ref(&signer.trusted)).await;
    let ada = signer.token("acme", "ada", &[], 300);
    let (served, key, ada) = (&served, key.as_str(), ada.as_str());
    let get = |n: u64| async move {
        let path = format!("{MEMORIES}/objects/{}", id(n));
        served
            .call_headed(Some(key), Method::GET, &path, None, &[(IDENTITY, ada)])
            .await
    };
    let absent = |n: u64| {
        let message = format!("object {} does not exist in memories", id(n));
        let body =
            json!({ "error": { "code": "not_found", "message": message, "missing": "object" } });
        (StatusCode::NOT_FOUND, body)
    };
    assert_eq!(get(1).await.0, StatusCode::OK, "ada's own");
    assert_eq!(get(2).await, absent(2), "bob's own, hidden from ada");
    assert_eq!(get(9).await, absent(9), "never stored");
}

#[tokio::test]
async fn a_token_is_not_taken_before_its_not_before_time() {
    let signer = Signer::new("hub-1");
    let (served, key) = ruled(std::slice::from_ref(&signer.trusted)).await;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let from = |nbf: Value| {
        let mut claims = claims("acme", "ada", &[], 600);
        claims["nbf"] = nbf;
        signer.signed(&claims)
    };
    // Past the clock leeway that expiry is given, within it, and past.
    for (why, nbf, expected) in [
        (
            "from the future",
            json!(now + 120),
            StatusCode::UNAUTHORIZED,
        ),
        ("within the leeway", json!(now + 30), StatusCode::OK),
        ("in the past", json!(now - 120), StatusCode::OK),
        ("not a time", json!("tomorrow"), StatusCode::UNAUTHORIZED),
        ("past any clock", json!(1e20), StatusCode::UNAUTHORIZED),
    ] {
        let (status, body) = count(&served, &key, "memories", &from(nbf)).await;
        assert_eq!(status, expected, "{why}: {body}");
    }
}

/// `filter` under `nots` negations, which is `filter` again for an even
/// number of them.
fn under(nots: usize, filter: Value) -> Value {
    (0..nots).fold(filter, |filter, _| json!({ "not": filter }))
}

#[tokio::test]
async fn a_filter_at_the_depth_limit_is_still_narrowed_for_a_person() {
    let signer = Signer::new("hub-1");
    let (served, key) = ruled(std::slice::from_ref(&signer.trusted)).await;
    let ada = signer.token("acme", "ada", &[], 300);
    // Everyone's notes: what comes back is what the rule lets through.
    let all = json!({ "not": { "eq": { "property": "owner", "value": "nobody" } } });
    // 32 deep, the most a caller may send.
    let deepest = under(30, all.clone());
    let too_deep = json!({ "not": under(30, all) });
    let reads = [
        ("list", json!({ "limit": 10 }), "objects"),
        ("count", json!({}), "count"),
        (
            "nearest",
            json!({ "vector": [1.0, 2.0], "limit": 10 }),
            "results",
        ),
        ("keyword", json!({ "text": "note", "limit": 10 }), "results"),
        (
            "hybrid",
            json!({ "text": "note", "vector": [1.0, 2.0], "limit": 10 }),
            "results",
        ),
    ];
    for (read, body, field) in reads {
        let path = format!("{MEMORIES}/{read}");
        let ask = |filter: &Value| {
            let mut body = body.clone();
            body["filter"] = filter.clone();
            let (served, key, path, ada) = (&served, &key, &path, &ada);
            async move {
                served
                    .call_headed(
                        Some(key),
                        Method::POST,
                        path,
                        Some(body),
                        &[(IDENTITY, ada)],
                    )
                    .await
            }
        };
        let (status, found) = ask(&deepest).await;
        assert_eq!(status, StatusCode::OK, "{read}: {found}");
        if field == "count" {
            assert_eq!(found[field], 1, "{read}");
        } else {
            let found = found[field].as_array().unwrap();
            assert_eq!(found.len(), 1, "{read}");
            assert_eq!(found[0]["properties"]["owner"], "ada", "{read}");
        }
        let (status, refused) = ask(&too_deep).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{read}: {refused}");
        // An `and` at the root is not counted, under a rule as without one.
        let (status, found) = ask(&json!({ "and": [deepest.clone()] })).await;
        assert_eq!(status, StatusCode::OK, "{read}: {found}");
    }
}
