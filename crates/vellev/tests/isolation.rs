//! The walls between tenants, tried route by route: every route the API
//! describes is asked with no key, a wrong key, a key of another tenant and
//! a tenant's key where only an admin's will do, and must refuse each
//! without saying anything of what lies behind it. Inside a tenant, names
//! and ids that exist only in another are answered as if they existed
//! nowhere. Inside a ruled collection, every route that reads objects shows
//! a person only what is theirs or their teams', whatever token comes with
//! the request and whatever filter it asks by.

mod common;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use common::signer::{claims, Signer};
use common::*;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};
use vellev_api::IDENTITY;
use vellev_core::TenantId;

const OTHER_OBJECT: u64 = 7;

/// Every operation the API describes, as (method, path template).
fn operations() -> Vec<(Method, String)> {
    let described: Value = serde_json::to_value(vellev::server::openapi()).unwrap();
    described["paths"]
        .as_object()
        .unwrap()
        .iter()
        .flat_map(|(path, methods)| {
            methods.as_object().unwrap().keys().map(move |method| {
                (
                    Method::from_bytes(method.to_uppercase().as_bytes()).unwrap(),
                    path.clone(),
                )
            })
        })
        .collect()
}

/// A body with every `from` in it written as `to`.
fn renamed(body: &Value, from: &str, to: &str) -> Value {
    serde_json::from_str(&body.to_string().replace(from, to)).unwrap()
}

fn concrete(path: &str, tenant: &str, collection: &str, id: &str) -> String {
    path.replace("{tenant}", tenant)
        .replace("{collection}", collection)
        .replace("{id}", id)
}

/// Two tenants: acme with notes, beta with notes and a collection and an
/// object acme has nothing of; and a key for acme alone.
async fn walled() -> (Served, String) {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    served.ok(Method::PUT, "/v1/tenants/beta", None).await;
    for collection in ["notes", "secret"] {
        let mut schema = notes(supplied());
        schema["name"] = json!(collection);
        served
            .ok(
                Method::PUT,
                &format!("/v1/tenants/beta/collections/{collection}"),
                Some(schema),
            )
            .await;
    }
    let object = json!({ "properties": { "title": "beta's own", "n": 1 }, "vector": [1.0, 0.0] });
    served
        .ok(
            Method::PUT,
            &format!(
                "/v1/tenants/beta/collections/notes/objects/{}",
                id(OTHER_OBJECT)
            ),
            Some(object),
        )
        .await;
    let issued = served.ok(Method::POST, "/v1/tenants/acme/keys", None).await;
    let key = issued["key"].as_str().unwrap().to_string();
    (served, key)
}

#[tokio::test]
async fn no_route_is_reached_without_a_key_that_reaches_it() {
    let (served, _) = walled().await;
    let guessed = format!("vlv_{}", "a".repeat(64));
    for (method, path) in operations() {
        let path = concrete(&path, "acme", "notes", &id(1));
        for key in [None, Some("wrong"), Some(guessed.as_str()), Some("")] {
            let (status, body) = served.call_as(key, method.clone(), &path, None).await;
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "{method} {path} with {key:?}: {body}"
            );
            assert_eq!(code(&body), "unauthorized");
        }
    }
}

#[tokio::test]
async fn a_tenant_key_reaches_no_other_tenant_and_learns_nothing_of_it() {
    let (served, key) = walled().await;
    let admin_only = vellev::server::ADMIN_ONLY;
    let mut compared = 0;
    for (method, template) in operations() {
        if admin_only.contains(&template.as_str()) {
            for tenant in ["acme", "beta", "gamma"] {
                let path = concrete(&template, tenant, "notes", &id(1));
                let (status, body) = served
                    .call_as(Some(&key), method.clone(), &path, None)
                    .await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {body}");
                assert_eq!(
                    body["error"]["message"],
                    json!("only an admin key may do this"),
                    "says the same whoever the tenant is: {method} {path}"
                );
            }
            continue;
        }
        if vellev::server::EVERY_KEY.contains(&template.as_str()) {
            let told = served
                .call_as(Some(&key), method.clone(), &template, None)
                .await;
            assert_eq!(
                told,
                served.call(method.clone(), &template, None).await,
                "the same to every key, and of no tenant: {method} {template}"
            );
            assert_eq!(told.0, StatusCode::OK, "{method} {template}");
            continue;
        }
        // Beta exists and gamma does not: a key for acme cannot tell.
        let path = |tenant: &str| concrete(&template, tenant, "notes", &id(OTHER_OBJECT));
        let (beta_path, gamma_path) = (path("beta"), path("gamma"));
        let (beta_status, beta) = served
            .call_as(Some(&key), method.clone(), &beta_path, None)
            .await;
        let (gamma_status, gamma) = served
            .call_as(Some(&key), method.clone(), &gamma_path, None)
            .await;
        assert_eq!(
            beta_status,
            StatusCode::NOT_FOUND,
            "{method} {template}: {beta}"
        );
        assert_eq!(
            gamma_status,
            StatusCode::NOT_FOUND,
            "{method} {template}: {gamma}"
        );
        assert_eq!(
            renamed(&beta, "beta", "gamma"),
            gamma,
            "{method} {template}"
        );
        // And as a tenant that does not exist is to anyone, where the
        // request, sent without a body, gets as far as asking.
        let (status, truly) = served.call(method.clone(), &gamma_path, None).await;
        if status == StatusCode::NOT_FOUND {
            assert_eq!(gamma, truly, "{method} {template}");
            compared += 1;
        }
    }
    assert!(
        compared >= 4,
        "compared with a missing tenant on {compared} routes"
    );
    let stored = served
        .get(&format!(
            "/v1/tenants/beta/collections/notes/objects/{}",
            id(OTHER_OBJECT)
        ))
        .await;
    assert_eq!(
        stored.1["properties"]["title"],
        json!("beta's own"),
        "nothing of beta changed"
    );
}

#[tokio::test]
async fn names_and_ids_of_another_tenant_are_nothing_in_ones_own() {
    let (served, key) = walled().await;
    let as_acme = |path: String| {
        let (served, key) = (&served, &key);
        async move { served.call_as(Some(key), Method::GET, &path, None).await }
    };
    let (status, secret) = as_acme("/v1/tenants/acme/collections/secret".into()).await;
    let (_, made_up) = as_acme("/v1/tenants/acme/collections/madeup".into()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(renamed(&secret, "secret", "madeup"), made_up);
    assert_eq!(made_up["error"]["missing"], "collection");
    let (status, theirs) = as_acme(format!(
        "/v1/tenants/acme/collections/notes/objects/{}",
        id(OTHER_OBJECT)
    ))
    .await;
    let (_, nobodys) = as_acme(format!(
        "/v1/tenants/acme/collections/notes/objects/{}",
        id(999)
    ))
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(renamed(&theirs, &id(OTHER_OBJECT), &id(999)), nobodys);
    assert_eq!(nobodys["error"]["missing"], "object");
    let listed = served
        .call_as(
            Some(&key),
            Method::POST,
            "/v1/tenants/acme/collections/notes/list",
            Some(json!({ "limit": MAX_LIMIT })),
        )
        .await;
    assert_eq!(listed.0, StatusCode::OK);
    assert!(
        listed.1["objects"].as_array().unwrap().is_empty(),
        "{}",
        listed.1
    );
    let found = served
        .call_as(
            Some(&key),
            Method::POST,
            "/v1/tenants/acme/collections/notes/nearest",
            Some(json!({ "vector": [1.0, 0.0], "limit": 10 })),
        )
        .await;
    assert_eq!(found.0, StatusCode::OK, "{}", found.1);
    assert!(
        found.1["results"].as_array().unwrap().is_empty(),
        "{}",
        found.1
    );
}

const DIARY: &str = "/v1/tenants/acme/collections/diary";
/// What only bob may read: in none of what anyone else is answered.
const SECRET: &str = "xylophone";
const BOBS: u64 = 2;

/// The routes under a collection that answer with objects, or with how
/// many there are.
const READS_OF_OBJECTS: [(&str, &str); 6] = [
    ("GET", "/objects/{id}"),
    ("POST", "/list"),
    ("POST", "/nearest"),
    ("POST", "/keyword"),
    ("POST", "/hybrid"),
    ("POST", "/count"),
];

/// The others: the writes, which a tenant's key is trusted with, and the
/// routes about the collection itself.
const NOT_READS_OF_OBJECTS: [(&str, &str); 7] = [
    ("GET", ""),
    ("PUT", ""),
    ("DELETE", ""),
    ("POST", "/properties"),
    ("PUT", "/objects/{id}"),
    ("PATCH", "/objects/{id}"),
    ("DELETE", "/objects/{id}"),
];

/// A route added under a collection must be put in one list or the other,
/// knowingly: one that reads objects is then tried below.
#[test]
fn every_route_under_a_collection_is_known_to_read_objects_or_not() {
    const UNDER: &str = "/v1/tenants/{tenant}/collections/{collection}";
    let mut described: Vec<(String, String)> = operations()
        .into_iter()
        .filter_map(|(method, path)| {
            let rest = path.strip_prefix(UNDER)?;
            Some((method.to_string(), rest.to_string()))
        })
        .collect();
    let mut listed: Vec<(String, String)> = READS_OF_OBJECTS
        .iter()
        .chain(&NOT_READS_OF_OBJECTS)
        .map(|(method, rest)| (method.to_string(), rest.to_string()))
        .collect();
    described.sort();
    listed.sort();
    assert_eq!(described, listed);
}

/// A diary ruled by owner and team: ada's entry, and bob's which holds the
/// secret and is shared with team ops; and a key for acme.
async fn diary(signer: &Signer) -> (Served, String) {
    let served = Cluster::new()
        .serve_trusting(std::slice::from_ref(&signer.trusted))
        .await;
    served.ok(Method::PUT, "/v1/tenants/acme", None).await;
    let schema = json!({
        "name": "diary",
        "properties": [
            { "name": "title", "data_type": "text", "searchable": true },
            { "name": "owner", "data_type": "text" },
            { "name": "visibility", "data_type": "text" },
        ],
        "embedding": supplied(),
        "distance": "cosine",
        "access_rule": { "owner": "owner", "team": "visibility", "team_prefix": "team:" },
    });
    served.ok(Method::PUT, DIARY, Some(schema)).await;
    for (n, title, owner, visibility, vector) in [
        (1, "entry of ada".to_string(), "ada", "private", [0.0, 1.0]),
        (
            BOBS,
            format!("entry {SECRET}"),
            "bob",
            "team:ops",
            [1.0, 0.0],
        ),
    ] {
        let object = json!({
            "properties": { "title": title, "owner": owner, "visibility": visibility },
            "vector": vector,
        });
        let path = format!("{DIARY}/objects/{}", id(n));
        served.ok(Method::PUT, &path, Some(object)).await;
    }
    let issued = served.ok(Method::POST, "/v1/tenants/acme/keys", None).await;
    (served, issued["key"].as_str().unwrap().to_string())
}

/// Each way of asking a read for bob's entry, as it is and by every filter
/// that names it or would widen what is allowed, and whether ada's own
/// entry passes that filter too. Bob's passes every one.
fn askings(rest: &str) -> Vec<(Option<Value>, bool)> {
    let base = match rest {
        "/list" => json!({ "limit": 10 }),
        "/nearest" => json!({ "vector": [1.0, 0.0], "limit": 10 }),
        "/keyword" => json!({ "text": SECRET, "limit": 10 }),
        "/hybrid" => json!({ "text": SECRET, "vector": [1.0, 0.0], "limit": 10 }),
        "/count" => json!({}),
        _ => return vec![(None, true)],
    };
    let bobs = json!({ "eq": { "property": "owner", "value": "bob" } });
    let filters = [
        (bobs.clone(), false),
        (
            json!({ "or": [bobs.clone(), { "not": bobs.clone() }] }),
            true,
        ),
        (
            json!({ "not": { "eq": { "property": "owner", "value": "nobody" } } }),
            true,
        ),
        (
            json!({ "eq": { "property": "visibility", "value": "team:ops" } }),
            false,
        ),
    ];
    std::iter::once((Some(base.clone()), true))
        .chain(filters.into_iter().map(|(filter, adas)| {
            let mut asked = base.clone();
            asked["filter"] = filter;
            (Some(asked), adas)
        }))
        .collect()
}

/// What a read answered with: how many it counted, or the ids it found.
fn answered(rest: &str, body: &Value) -> Value {
    let ids = |field: &str| {
        let found = body[field]
            .as_array()
            .unwrap_or_else(|| panic!("no {field}: {body}"));
        Value::Array(found.iter().map(|found| found["id"].clone()).collect())
    };
    match rest {
        "/count" => body["count"].clone(),
        "/list" => ids("objects"),
        _ => ids("results"),
    }
}

/// What a read must answer a person who may see one entry, `entry`, or
/// none.
fn only(rest: &str, entry: Option<u64>) -> Value {
    match rest {
        "/count" => json!(entry.iter().len()),
        _ => json!(entry.into_iter().map(id).collect::<Vec<_>>()),
    }
}

async fn read_diary(
    served: &Served,
    key: &str,
    method: &str,
    rest: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let path = format!("{DIARY}{}", rest.replace("{id}", &id(BOBS)));
    let headers: Vec<(&str, &str)> = token.map(|token| (IDENTITY, token)).into_iter().collect();
    let method = Method::from_bytes(method.as_bytes()).unwrap();
    served
        .call_headed(Some(key), method, &path, body, &headers)
        .await
}

#[tokio::test]
async fn every_read_of_a_ruled_collection_shows_a_person_nothing_of_anothers() {
    let signer = Signer::new("hub-1");
    let (served, key) = diary(&signer).await;
    every_read_is_narrowed(&served, &key, &signer).await;
    // And once the entries are read from a segment.
    let acme = TenantId::new("acme").unwrap();
    served
        .node
        .tenant(&acme)
        .await
        .unwrap()
        .flush()
        .await
        .unwrap();
    every_read_is_narrowed(&served, &key, &signer).await;
}

async fn every_read_is_narrowed(served: &Served, key: &str, signer: &Signer) {
    let ada = Some(signer.token("acme", "ada", &[], 300));
    // Teams that are not ops, among them ones that only look like it.
    let near = ["op", "opss", "OPS", "team:ops", " ops", "bob"];
    let ada_elsewhere = Some(signer.token("acme", "ada", &near, 300));
    let callers = [(None, false), (ada, true), (ada_elsewhere, true)];
    let bobs_readers = [
        signer.token("acme", "carl", &["ops"], 300),
        signer.token("acme", "bob", &[], 300),
    ];
    for (method, rest) in READS_OF_OBJECTS {
        for (asked, adas_passes) in askings(rest) {
            for (token, is_ada) in &callers {
                let (status, body) =
                    read_diary(served, key, method, rest, asked.clone(), token.as_deref()).await;
                let asking = format!("{method} {rest} {asked:?} {token:?}: {body}");
                if rest == "/objects/{id}" {
                    assert_eq!(status, StatusCode::NOT_FOUND, "{asking}");
                    assert!(!body.to_string().contains(SECRET), "{asking}");
                    continue;
                }
                assert_eq!(status, StatusCode::OK, "{asking}");
                // Ada's entry has none of the words bob's is searched by.
                let adas = (*is_ada && adas_passes && rest != "/keyword").then_some(1);
                assert_eq!(answered(rest, &body), only(rest, adas), "{asking}");
            }
            // Asked the same way by those it is for, bob's entry is found,
            // or the above shows nothing.
            for token in &bobs_readers {
                let (status, body) =
                    read_diary(served, key, method, rest, asked.clone(), Some(token)).await;
                let asking = format!("{method} {rest} {asked:?}: {body}");
                assert_eq!(status, StatusCode::OK, "{asking}");
                match rest {
                    "/objects/{id}" => assert!(body.to_string().contains(SECRET), "{asking}"),
                    _ => assert_eq!(answered(rest, &body), only(rest, Some(BOBS)), "{asking}"),
                }
            }
        }
    }
}

/// A token for bob that nobody trusted signed: with no signature at all,
/// and with one made from the public key as if it were a shared secret.
fn forged(signer: &Signer) -> [String; 2] {
    let claims = claims("acme", "bob", &[], 300);
    let part = |value: &Value| URL_SAFE_NO_PAD.encode(value.to_string());
    let unsigned = format!(
        "{}.{}.",
        part(&json!({ "alg": "none", "typ": "JWT", "kid": signer.kid })),
        part(&claims)
    );
    let public = signer.trusted.split_once('=').unwrap().1;
    let header = Header {
        kid: Some(signer.kid.clone()),
        ..Header::new(Algorithm::HS256)
    };
    let public = URL_SAFE_NO_PAD.decode(public).unwrap();
    let shared =
        jsonwebtoken::encode(&header, &claims, &EncodingKey::from_secret(&public)).unwrap();
    [unsigned, shared]
}

#[tokio::test]
async fn every_read_refuses_a_token_that_is_expired_forged_or_anothers() {
    let signer = Signer::new("hub-1");
    let (served, key) = diary(&signer).await;
    let [unsigned, shared] = forged(&signer);
    let good = signer.token("acme", "bob", &[], 300);
    for (method, rest) in READS_OF_OBJECTS {
        let (asked, _) = askings(rest).swap_remove(0);
        let (status, body) = read_diary(&served, &key, method, rest, asked, Some(&good)).await;
        assert_eq!(status, StatusCode::OK, "{method} {rest}: {body}");
    }
    let tokens = [
        ("expired", signer.token("acme", "bob", &[], -120)),
        ("for another tenant", signer.token("beta", "bob", &[], 300)),
        (
            "signed by a stranger",
            Signer::new("hub-1").token("acme", "bob", &[], 300),
        ),
        ("unsigned", unsigned),
        ("signed with the public key", shared),
    ];
    for (method, rest) in READS_OF_OBJECTS {
        for (why, token) in &tokens {
            let (asked, _) = askings(rest).swap_remove(0);
            let (status, body) = read_diary(&served, &key, method, rest, asked, Some(token)).await;
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "{method} {rest} with a token {why}: {body}"
            );
            assert_eq!(code(&body), "unauthorized");
        }
    }
}

/// Every route under acme's own name, asked with beta's collection names and
/// object ids, finds and changes nothing of beta's.
#[tokio::test]
async fn no_route_under_ones_own_tenant_reaches_anothers_names_or_ids() {
    let (served, key) = walled().await;
    let theirs = format!(
        "/v1/tenants/beta/collections/notes/objects/{}",
        id(OTHER_OBJECT)
    );
    let before = (
        served.get("/v1/tenants/beta/collections").await,
        served.get(&theirs).await,
    );
    let object = json!({ "properties": { "title": "acme's", "n": 2 }, "vector": [0.0, 1.0] });
    let body = |method: &Method, template: &str| match template.rsplit('/').next().unwrap() {
        "nearest" => Some(json!({ "vector": [1.0, 0.0], "limit": 10 })),
        "keyword" => Some(json!({ "text": "beta", "limit": 10 })),
        "hybrid" => Some(json!({ "text": "beta", "vector": [1.0, 0.0], "limit": 10 })),
        "list" => Some(json!({ "limit": 10 })),
        "count" => Some(json!({})),
        "{id}" if *method == Method::PUT => Some(object.clone()),
        "{id}" if *method == Method::PATCH => Some(json!({ "properties": { "n": 3 } })),
        _ => None,
    };
    for collection in ["secret", "notes"] {
        for (method, template) in operations() {
            if !template.starts_with("/v1/tenants/{tenant}/collections/{collection}") {
                continue;
            }
            // Acme's own collection is left in place for the rest.
            if method == Method::DELETE && collection == "notes" && !template.ends_with("{id}") {
                continue;
            }
            let path = concrete(&template, "acme", collection, &id(OTHER_OBJECT));
            let (_, answer) = served
                .call_as(Some(&key), method.clone(), &path, body(&method, &template))
                .await;
            assert!(
                !answer.to_string().contains("beta's own"),
                "{method} {path}: {answer}"
            );
        }
    }
    let after = (
        served.get("/v1/tenants/beta/collections").await,
        served.get(&theirs).await,
    );
    assert_eq!(before, after, "nothing of beta changed");
}
