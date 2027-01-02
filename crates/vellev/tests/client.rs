mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::{Method as Asked, StatusCode as Answered, Uri};
use common::*;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};
use vellev::server::App;
use vellev_api::{
    Bounded, Change, Changes, Code, Content, Hybrid, Keyword, Limit, Missing, Nearest, OnlyIf,
    Outcome, Page, Reason, RestoreTo, AFTER, REQUEST,
};
use vellev_client::api::After;
use vellev_client::{Client, Error, Options};
use vellev_core::{Collection, CollectionName, NodeId, ObjectId, Partition, Property, TenantId};
use vellev_index::filter::Filter;
use vellev_storage::coordinator::{Acquired, PartitionKey};

/// A wait so long that a test which waits it has failed.
const NEVER: Duration = Duration::from_secs(600);

fn tries(attempts: u32) -> Options {
    Options::default()
        .timeout(Duration::from_secs(10))
        .attempts(attempts)
        .backoff(NEVER)
}

/// As [`tries`], for a client of one node, which waits between tries.
fn quick(attempts: u32) -> Options {
    tries(attempts).backoff(Duration::from_millis(1))
}

fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

fn notes_named() -> CollectionName {
    CollectionName::new("notes").unwrap()
}

fn schema() -> Collection {
    serde_json::from_value(notes(supplied())).unwrap()
}

fn oid(n: u64) -> ObjectId {
    serde_json::from_value(json!(id(n))).unwrap()
}

fn content(title: &str, n: u64, vector: Option<[f32; 2]>) -> Content {
    let properties = json!({ "title": title, "n": n });
    let mut content = Content::new(properties.as_object().unwrap().clone());
    content.vector = vector.map(Vec::from);
    content
}

fn increment() -> Vec<Change> {
    vec![Change::Increment {
        collection: notes_named(),
        id: oid(1),
        property: "n".into(),
        by: 1.0,
    }]
}

/// A stand-in node that answers each request as `answer` says and
/// remembers what it was asked, with the freshness each request asked for
/// and the name each write was sent under.
#[derive(Clone)]
struct Stub {
    url: String,
    asked: Arc<Mutex<Vec<Request>>>,
}

/// A request's method and path, the freshness it asked for, and its name.
type Request = (String, Option<String>, Option<String>);

impl Stub {
    async fn answering(
        answer: impl Fn(&Asked, &str) -> (u16, Value) + Send + Sync + 'static,
    ) -> Self {
        let answer = Arc::new(answer);
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        let router = axum::Router::new().fallback(
            move |method: Asked, uri: Uri, headers: axum::http::HeaderMap| {
                let answer = answer.clone();
                let seen = seen.clone();
                async move {
                    let header = |name| {
                        headers.get(name).map(|value: &axum::http::HeaderValue| {
                            value.to_str().unwrap().to_string()
                        })
                    };
                    seen.lock().unwrap().push((
                        format!("{method} {}", uri.path()),
                        header(AFTER),
                        header(REQUEST),
                    ));
                    let (status, body) = answer(&method, uri.path());
                    let status = Answered::from_u16(status).unwrap();
                    match body {
                        Value::String(text) => (status, text).into_response(),
                        body => (status, axum::Json(body)).into_response(),
                    }
                }
            },
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { url, asked }
    }

    /// How many requests it has had whose path contains `part`.
    fn asked(&self, part: &str) -> usize {
        let asked = self.asked.lock().unwrap();
        asked
            .iter()
            .filter(|(request, ..)| request.contains(part))
            .count()
    }
}

use axum::response::IntoResponse;

fn failure(code: &str) -> Value {
    json!({ "error": { "code": code, "message": format!("stand-in {code}") } })
}

/// Every tenant is named for how the stub answers for it.
fn by_tenant(_: &Asked, path: &str) -> (u16, Value) {
    let named = |tenant: &str| path.contains(&format!("/tenants/{tenant}"));
    match () {
        () if named("away") => (503, failure("unavailable")),
        () if named("torn") => (503, failure("uncertain")),
        () if named("proxied") => (502, json!("<html>Bad Gateway</html>")),
        () if named("missing") => (404, failure("not_found")),
        () if named("clash") => (409, failure("conflict")),
        () if named("wrong") => (400, failure("invalid")),
        () if named("locked") => (401, failure("unauthorized")),
        () if named("broken") => (500, failure("internal")),
        () if named("modelless") => (501, failure("model_unavailable")),
        () if named("newer") => (503, failure("something_new")),
        () if named("garbled") => (200, json!("not what was asked for")),
        () => (
            200,
            json!({ "incarnation": 3, "position": 7, "outcomes": [{ "outcome": "from the future" }] }),
        ),
    }
}

#[tokio::test]
async fn the_whole_api_is_reached_through_the_client() {
    let served = Served::new().await;
    let client = Client::connect(&[&served.url], KEY, tries(1)).unwrap();
    client.live().await.unwrap();
    client.ready().await.unwrap();
    let acme = client.tenant(&tenant("acme"));
    let notes = acme.collection(&notes_named());

    assert!(acme.collections().await.unwrap_err().is_not_found());
    acme.create().await.unwrap();
    acme.create().await.unwrap();
    assert_eq!(
        client.tenants(None, 10).await.unwrap().tenants,
        [tenant("acme")]
    );
    assert_eq!(notes.schema().await.unwrap(), None);

    let created = notes.create(&schema()).await.unwrap();
    assert_eq!(created.outcomes, [Outcome::Applied]);
    assert_eq!(
        notes.create(&schema()).await.unwrap().outcomes,
        [Outcome::Unchanged]
    );
    assert_eq!(notes.schema().await.unwrap(), Some(schema()));
    assert_eq!(acme.collections().await.unwrap(), [schema()]);
    // Its identity is there to read, and the same listed.
    let identity = acme.collection_identity(&schema().name).await.unwrap();
    let identity = identity.expect("a node of this release says one");
    let listed = acme.collections_described().await.unwrap();
    assert_eq!(listed[0].identity.as_deref(), Some(identity.as_str()));
    let reviewed: Property =
        serde_json::from_value(json!({ "name": "reviewed", "data_type": "bool" })).unwrap();
    notes.add_property(&reviewed).await.unwrap();

    assert_eq!(notes.get(oid(1)).await.unwrap(), None);
    notes
        .put(oid(1), &content("a red fox", 1, Some([1.0, 0.0])))
        .await
        .unwrap();
    notes
        .put(oid(2), &content("a hen", 2, Some([0.0, 1.0])))
        .await
        .unwrap();
    let stored = notes.get(oid(1)).await.unwrap().unwrap();
    assert_eq!((stored.id, stored.vector), (oid(1), Some(vec![1.0, 0.0])));
    let patched = Changes::new(json!({ "n": 5 }).as_object().unwrap().clone()).only_if(OnlyIf {
        property: "n".into(),
        equals: json!(1),
    });
    notes.patch(oid(1), &patched).await.unwrap();
    let clash = notes.patch(oid(1), &patched).await.unwrap_err();
    assert_eq!(clash.code(), Some(Code::Conflict));
    assert!(!clash.is_unknown_outcome());

    // Every object read says its version, a write can be made only at
    // it, and a refusal says the one the object is at.
    let at = notes.get(oid(1)).await.unwrap().unwrap().version.unwrap();
    assert_eq!(clash.version(), Some(at));
    let listed = notes.list(&Page::new(10)).await.unwrap();
    assert_eq!(listed.objects[0].version, Some(at));
    let found = notes
        .nearest(&Nearest::to_vector(vec![1.0, 0.0], 1))
        .await
        .unwrap();
    assert_eq!(found.results[0].object.version, Some(at));
    let stale = "00000000000000000000000000000000".parse().unwrap();
    let refused = notes
        .put(
            oid(1),
            &content("a red fox", 6, Some([1.0, 0.0])).only_if_version(stale),
        )
        .await
        .unwrap_err();
    assert_eq!(
        (refused.code(), refused.version()),
        (Some(Code::Conflict), Some(at))
    );
    let refused = notes.delete_if_version(oid(1), stale).await.unwrap_err();
    assert_eq!(
        (refused.code(), refused.version()),
        (Some(Code::Conflict), Some(at))
    );
    let moved = Changes::new(json!({ "n": 6 }).as_object().unwrap().clone()).only_if_version(at);
    notes.patch(oid(1), &moved).await.unwrap();
    let now = notes.get(oid(1)).await.unwrap().unwrap().version.unwrap();
    assert_ne!(now, at);
    // A store refused part of the way at a stale version says the
    // version too, through the partial failure.
    let partial = notes
        .store_all([
            (oid(3), content("owl", 3, None)),
            (oid(1), content("a red fox", 7, None).only_if_version(stale)),
        ])
        .await
        .unwrap_err();
    assert!(
        matches!(partial, Error::Partial { stored: 0, .. }),
        "{partial:?}"
    );
    assert_eq!(
        (partial.code(), partial.version()),
        (Some(Code::Conflict), Some(now))
    );
    assert_eq!(notes.get(oid(3)).await.unwrap(), None);
    let deleted = notes.delete_if_version(oid(1), now).await.unwrap();
    assert_eq!(deleted.outcomes, vec![Outcome::Applied]);
    let gone = notes.delete_if_version(oid(1), now).await.unwrap_err();
    assert_eq!(
        (gone.code(), gone.missing()),
        (Some(Code::NotFound), Some(Missing::Object))
    );
    notes
        .put(oid(1), &content("a red fox", 5, Some([1.0, 0.0])))
        .await
        .unwrap();

    let changed = acme
        .apply(
            [
                increment(),
                vec![Change::Delete {
                    collection: notes_named(),
                    id: oid(9),
                    only_if_version: None,
                }],
            ]
            .concat(),
        )
        .await
        .unwrap();
    assert_eq!(
        changed.outcomes,
        [Outcome::Value { value: json!(6) }, Outcome::Unchanged]
    );
    assert_eq!(client.after(&tenant("acme")), Some(changed.after()));

    let nearest = Nearest::to_vector(vec![1.0, 0.0], 1).vectors(true);
    let found = notes.nearest(&nearest).await.unwrap();
    assert_eq!(
        (found.results[0].object.id, found.results[0].distance),
        (oid(1), Some(0.0))
    );
    assert_eq!(found.results[0].object.vector, Some(vec![1.0, 0.0]));
    let keyword = Keyword::new("hen", 5);
    let found = notes.keyword(&keyword).await.unwrap();
    assert_eq!(found.results.len(), 1);
    assert!(found.results[0].keyword.unwrap() > 0.0);
    let hybrid = Hybrid::new("fox", 5).vector(vec![1.0, 0.0]);
    let fused = notes.hybrid(&hybrid).await.unwrap();
    assert_eq!(fused.results[0].object.id, oid(1));
    assert!(!fused.degraded);

    let first = notes.list(&Page::new(1)).await.unwrap();
    assert_eq!((first.objects.len(), first.next), (1, Some(oid(1))));
    let big = Filter::Gte {
        property: "n".into(),
        value: json!(5),
    };
    assert_eq!(notes.count(None).await.unwrap(), 2);
    assert_eq!(notes.count(Some(&big)).await.unwrap(), 1);
    let none = notes.list(&Page::new(0)).await.unwrap_err();
    assert_eq!(none.code(), Some(Code::Invalid));

    notes.delete(oid(2)).await.unwrap();
    assert_eq!(notes.count(None).await.unwrap(), 1);
    notes.drop().await.unwrap();
    assert!(notes.count(None).await.unwrap_err().is_not_found());
    assert!(acme.drop().await.unwrap());
    assert!(!acme.drop().await.unwrap());
    assert_eq!(client.after(&tenant("acme")), None);

    let stranger = Client::connect(&[&served.url], "not-a-key", quick(3)).unwrap();
    let refused = stranger.tenants(None, 5).await.unwrap_err();
    assert!(
        matches!(
            refused,
            Error::Api {
                status: StatusCode::UNAUTHORIZED,
                code: Code::Unauthorized,
                ..
            }
        ),
        "{refused}"
    );
    for unusable in [
        Client::connect(&[], KEY, tries(1)),
        Client::connect(&[&served.url], KEY, tries(0)),
        Client::connect(&["no scheme"], KEY, tries(1)),
    ] {
        assert!(matches!(unusable, Err(Error::Unusable(_))));
    }
}

#[tokio::test]
async fn a_request_is_sent_again_unless_it_was_refused_for_good() {
    let stub = Stub::answering(by_tenant).await;
    let client = Client::connect(&[&stub.url], KEY, quick(3)).unwrap();
    let write = |name: &'static str| {
        let tenant = client.tenant(&tenant(name));
        async move { tenant.apply(increment()).await }
    };
    let read = |name: &'static str| {
        let tenant = client.tenant(&tenant(name));
        async move { tenant.collections().await.map(|_| ()) }
    };
    let asked = |name: &str, method: &str| {
        let asked = stub.asked.lock().unwrap();
        let of = |(request, ..): &&Request| {
            request.starts_with(method) && request.contains(&format!("/tenants/{name}/"))
        };
        asked.iter().filter(of).count()
    };
    // The names the writes to a tenant were sent under.
    let named = |name: &str| {
        let asked = stub.asked.lock().unwrap();
        let names: std::collections::HashSet<String> = asked
            .iter()
            .filter(|(request, ..)| {
                request.starts_with("POST") && request.contains(&format!("/tenants/{name}/"))
            })
            .map(|(.., named)| named.clone().expect("every write is named"))
            .collect();
        names
    };

    for (name, sends, unknown) in [
        ("away", 3, false),
        ("torn", 3, true),
        ("proxied", 3, true),
        ("missing", 1, false),
        ("clash", 1, false),
        ("wrong", 1, false),
        ("locked", 1, false),
        ("broken", 1, false),
        ("modelless", 1, false),
        ("newer", 1, false),
        ("garbled", 3, true),
    ] {
        let failed = write(name).await.unwrap_err();
        assert_eq!(asked(name, "POST"), sends, "a write to {name}: {failed}");
        assert_eq!(
            named(name).len(),
            1,
            "every try of a write to {name} has one name"
        );
        assert_eq!(
            failed.is_unknown_outcome(),
            unknown,
            "a write to {name}: {failed}"
        );
    }
    for (name, sends) in [
        ("away", 3),
        ("proxied", 3),
        ("garbled", 3),
        ("missing", 1),
        ("wrong", 1),
        ("locked", 1),
        ("broken", 1),
        ("modelless", 3),
        ("newer", 1),
    ] {
        let failed = read(name).await.unwrap_err();
        assert_eq!(asked(name, "GET"), sends, "a read of {name}: {failed}");
    }

    let put = |name: &'static str| {
        let notes = client.tenant(&tenant(name)).collection(&notes_named());
        async move { notes.put(oid(1), &content("fox", 1, None)).await }
    };
    let patch = |name: &'static str| {
        let notes = client.tenant(&tenant(name)).collection(&notes_named());
        let changes = Changes::new(json!({ "n": 2 }).as_object().unwrap().clone());
        async move { notes.patch(oid(1), &changes).await }
    };
    for (name, sends) in [("torn", 3), ("proxied", 3), ("garbled", 3), ("wrong", 1)] {
        let failed = put(name).await.unwrap_err();
        assert_eq!(
            asked(name, "PUT"),
            sends,
            "a whole object put to {name}, made twice as once: {failed}"
        );
    }
    patch("torn").await.unwrap_err();
    assert_eq!(asked("torn", "PATCH"), 3, "and a patch, which is named");
    let posted = asked("torn", "POST");
    let stored = client
        .tenant(&tenant("torn"))
        .collection(&notes_named())
        .store_all([(oid(1), content("fox", 1, None))])
        .await;
    assert!(matches!(stored, Err(Error::Partial { stored: 0, .. })));
    assert_eq!(
        asked("torn", "POST") - posted,
        3,
        "whole objects stored together are sent again"
    );

    let proxied = write("proxied").await.unwrap_err();
    assert!(
        matches!(&proxied, Error::Status { status: StatusCode::BAD_GATEWAY, body } if body.contains("Bad Gateway")),
        "{proxied}"
    );
    assert!(matches!(write("garbled").await, Err(Error::Decode(_))));
    assert_eq!(write("fine").await.unwrap().outcomes, [Outcome::Unknown]);
}

#[tokio::test]
async fn each_tenant_is_asked_of_the_node_that_last_answered_for_it() {
    let away = Stub::answering(|_, _| (503, failure("unavailable"))).await;
    let served = Served::new().await;
    let client = Client::connect(&[&away.url, &served.url], KEY, tries(2)).unwrap();
    let acme = client.tenant(&tenant("acme"));
    acme.create().await.unwrap();
    acme.collection(&notes_named())
        .create(&schema())
        .await
        .unwrap();
    for n in 0..5 {
        let notes = acme.collection(&notes_named());
        notes.put(oid(n), &content("fox", n, None)).await.unwrap();
        assert_eq!(notes.count(None).await.unwrap(), n + 1);
    }
    assert_eq!(
        away.asked("/tenants/acme"),
        1,
        "the node with nothing to offer was asked once"
    );
    client.tenants(None, 5).await.unwrap();
    client.tenants(None, 5).await.unwrap();
    assert_eq!(away.asked("/v1/tenants"), 2);

    let cluster = Cluster::new();
    let (first, second) = (cluster.serve().await, cluster.serve().await);
    let both = Client::connect(&[&first.url, &second.url], KEY, tries(2)).unwrap();
    for (served, name) in [(&first, "aaa"), (&second, "bbb")] {
        let direct = Client::connect(&[&served.url], KEY, tries(1)).unwrap();
        direct.tenant(&tenant(name)).create().await.unwrap();
        direct
            .tenant(&tenant(name))
            .collection(&notes_named())
            .create(&schema())
            .await
            .unwrap();
    }
    for _ in 0..10 {
        for name in ["aaa", "bbb"] {
            let notes = both.tenant(&tenant(name)).collection(&notes_named());
            assert_eq!(notes.count(None).await.unwrap(), 0, "{name}");
        }
    }
}

#[tokio::test]
async fn a_node_still_starting_is_waited_for() {
    let served = Cluster::new().unstarted(&[], None).await;
    let patient = tries(8).backoff(Duration::from_millis(50));
    let client = Client::connect(&[&served.url], KEY, patient).unwrap();
    let (app, node) = (served.app.clone(), served.node.clone());
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        app.start(node);
    });
    client.tenant(&tenant("acme")).create().await.unwrap();
    assert_eq!(
        client.tenants(None, 5).await.unwrap().tenants,
        [tenant("acme")]
    );
}

/// A node that takes a request and then drops the connection, or never
/// answers it, counting the connections it was sent.
async fn faulty(answers: bool) -> (String, Arc<AtomicUsize>) {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let counted = connections.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((mut socket, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            let mut request = [0; 1024];
            let _ = socket.read(&mut request).await;
            if !answers {
                held.push(socket);
            }
        }
    });
    (url, connections)
}

#[tokio::test]
async fn a_request_cut_off_or_left_unanswered_is_sent_again() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let (dropping, dropped) = faulty(true).await;
    let client = Client::connect(&[&dropping, &served.url], KEY, tries(2)).unwrap();
    let acme = client.tenant(&tenant("acme"));
    acme.collection(&notes_named())
        .put(oid(1), &content("fox", 1, None))
        .await
        .unwrap();
    assert_eq!(
        dropped.load(Ordering::SeqCst),
        1,
        "a write cut off is sent again"
    );
    let reader = Client::connect(&[&dropping, &served.url], KEY, tries(2)).unwrap();
    let collections = reader.tenant(&tenant("acme")).collections().await.unwrap();
    assert_eq!(collections.len(), 1);
    assert_eq!(dropped.load(Ordering::SeqCst), 2, "and so is a read");

    let (silent, kept) = faulty(false).await;
    let patient = Client::connect(&[&silent], KEY, quick(2)).unwrap();
    let impatient = patient.within(Duration::from_millis(100));
    let started = Instant::now();
    let unanswered = impatient
        .tenant(&tenant("acme"))
        .collections()
        .await
        .unwrap_err();
    assert!(
        matches!(&unanswered, Error::Http(error) if error.is_timeout()),
        "{unanswered}"
    );
    assert_eq!(kept.load(Ordering::SeqCst), 2, "a read is asked again");
    let unwritten = impatient
        .tenant(&tenant("acme"))
        .apply(increment())
        .await
        .unwrap_err();
    assert!(unwritten.is_unknown_outcome());
    assert_eq!(kept.load(Ordering::SeqCst), 4, "and a write");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the client's own timeout was not waited"
    );

    let nobody = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        format!("http://{}", listener.local_addr().unwrap())
    };
    let client = Client::connect(&[&nobody, &served.url], KEY, tries(2)).unwrap();
    let acme = client.tenant(&tenant("acme")).collection(&notes_named());
    acme.put(oid(1), &content("fox", 1, None)).await.unwrap();
    assert_eq!(
        acme.count(None).await.unwrap(),
        1,
        "a write that never arrived is sent on"
    );
}

#[tokio::test]
async fn a_read_asks_to_be_as_fresh_as_the_clients_own_last_write() {
    let written = Arc::new(Mutex::new(vec![(3, 9), (3, 7), (5, 1)].into_iter()));
    let stub = {
        let written = written.clone();
        Stub::answering(move |method, _| match *method {
            Asked::GET => (200, json!({ "collections": [] })),
            _ => {
                let (incarnation, position) = written.lock().unwrap().next().unwrap();
                let answer = json!({
                    "incarnation": incarnation,
                    "position": position,
                    "outcomes": [{ "outcome": "applied" }],
                });
                (200, answer)
            }
        })
        .await
    };
    let client = Client::connect(&[&stub.url], KEY, tries(1)).unwrap();
    let acme = client.tenant(&tenant("acme"));
    let notes = acme.collection(&notes_named());
    acme.collections().await.unwrap();
    notes.put(oid(1), &content("fox", 1, None)).await.unwrap();
    acme.collections().await.unwrap();
    notes.put(oid(2), &content("hen", 2, None)).await.unwrap();
    acme.collections().await.unwrap();
    notes.put(oid(3), &content("owl", 3, None)).await.unwrap();
    acme.collections().await.unwrap();
    client.tenant(&tenant("other")).collections().await.unwrap();
    let fresh: Vec<Option<String>> = stub
        .asked
        .lock()
        .unwrap()
        .iter()
        .filter(|(asked, ..)| asked.starts_with("GET "))
        .map(|(_, fresh, _)| fresh.clone())
        .collect();
    let at = |text: &str| Some(text.to_string());
    assert_eq!(
        fresh,
        [None, at("3.9"), at("3.9"), at("5.1"), None],
        "an older position is kept; a new incarnation replaces it"
    );
    assert_eq!(
        client.after(&tenant("acme")),
        Some(After {
            incarnation: 5,
            position: 1
        })
    );
    assert_eq!(client.after(&tenant("other")), None);
}

#[tokio::test]
async fn many_objects_are_stored_a_few_requests_at_a_time() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let notes_of = |options: Options| {
        let client = Client::connect(&[&served.url], KEY, options).unwrap();
        client.tenant(&tenant("acme")).collection(&notes_named())
    };
    let objects = || {
        (0..25).map(|n| {
            (
                oid(n),
                content(&format!("note {n}"), n, Some([1.0, n as f32])),
            )
        })
    };
    let start = 1;

    let by_count = notes_of(tries(1).batch_objects(10));
    assert_eq!(
        by_count.store_all(objects()).await.unwrap(),
        Some(start + 3)
    );
    assert_eq!(by_count.count(None).await.unwrap(), 25);
    assert_eq!(by_count.store_all([]).await.unwrap(), None);
    let whole = notes_of(tries(1));
    assert_eq!(
        whole.store_all(objects()).await.unwrap(),
        Some(start + 4),
        "storing the same again changes nothing, but is remembered as asked"
    );
    assert_eq!(whole.count(None).await.unwrap(), 25);

    served.ok(reqwest::Method::DELETE, NOTES, None).await;
    served
        .ok(reqwest::Method::PUT, NOTES, Some(notes(supplied())))
        .await;
    let one_each = notes_of(tries(1).batch_bytes(1));
    assert_eq!(
        one_each.store_all(objects()).await.unwrap(),
        Some(start + 4 + 2 + 25)
    );

    served.ok(reqwest::Method::DELETE, NOTES, None).await;
    served
        .ok(reqwest::Method::PUT, NOTES, Some(notes(supplied())))
        .await;
    let spoilt = objects().map(|(id, content)| match id == oid(14) {
        true => (id, content.vector(vec![1.0; 3])),
        false => (id, content),
    });
    let failed = by_count.store_all(spoilt).await.unwrap_err();
    assert!(
        matches!(
            &failed,
            Error::Partial {
                stored: 10,
                position: Some(_),
                ..
            }
        ),
        "{failed}"
    );
    assert_eq!(failed.code(), Some(Code::Invalid));
    assert_eq!(by_count.count(None).await.unwrap(), 10);
}

/// Holds the next call, among those it is armed for, until it is let go.
#[derive(Debug, Default)]
struct Gate {
    /// What the key of the call to hold begins with, while armed.
    armed: Mutex<Option<String>>,
    held: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl Gate {
    /// Hold the next call whose key begins with `prefix`.
    fn arm(&self, prefix: &str) {
        *self.armed.lock().unwrap() = Some(prefix.to_string());
    }

    async fn pass(&self, key: &str) {
        let holds = {
            let mut armed = self.armed.lock().unwrap();
            let holds = armed
                .as_deref()
                .is_some_and(|prefix| key.starts_with(prefix));
            if holds {
                *armed = None;
            }
            holds
        };
        if holds {
            self.held.notify_one();
            self.release.notified().await;
        }
    }

    async fn held(&self) {
        tokio::time::timeout(Duration::from_secs(30), self.held.notified())
            .await
            .expect("the call is held");
    }

    fn release(&self) {
        self.release.notify_one();
    }
}

/// A node's way to the cluster's store, holding its calls as its gates
/// are armed: one for puts, one for fetches.
#[derive(Debug)]
struct Holding {
    store: Arc<dyn vellev_storage::blobs::Blobs>,
    puts: Gate,
    fetches: Gate,
}

impl Holding {
    fn to(cluster: &Cluster) -> Arc<Self> {
        Arc::new(Self {
            store: cluster.blobs(),
            puts: Gate::default(),
            fetches: Gate::default(),
        })
    }
}

#[async_trait::async_trait]
impl vellev_storage::blobs::Blobs for Holding {
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
        self.puts.pass(key).await;
        self.store.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
        self.fetches.pass(key).await;
        self.store.get(key).await
    }
    async fn list(
        &self,
        prefix: &str,
    ) -> vellev_storage::Result<Vec<vellev_storage::blobs::Listed>> {
        self.fetches.pass(prefix).await;
        self.store.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.store.delete(key).await
    }
}

/// What a caller is answered, said without the client that tries again.
async fn answered(
    http: &reqwest::Client,
    method: Method,
    url: &str,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Option<String>, Value) {
    let request = http
        .request(method, format!("{url}{path}"))
        .bearer_auth(KEY);
    let request = body
        .into_iter()
        .fold(request, |request, body| request.json(&body));
    let response = request.send().await.expect("the node answers");
    let status = response.status();
    let wait = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .map(|wait| wait.to_str().unwrap().to_string());
    let body = response.json().await.unwrap_or(Value::Null);
    (status, wait, body)
}

/// The cluster's coordinator as a node reaches it, holding its releases of
/// leases as its gate is armed.
mod releasing {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use uuid::Uuid;
    use vellev_core::{NodeId, RequestId, TenantId};
    use vellev_storage::coordinator::{
        Acquired, Adoption, Cleaned, ClusterId, Commit, Committed, Coordinator, CoordinatorError,
        Forgotten, Identity, Incarnation, KeyHash, Lease, LogPosition, ManifestRef, PartitionKey,
        Point, PurgeClaim, Purges, Removed, RestorePoint, Restored, Result, ShipBase, Shipping,
        TenantKey, Unshipped, Versions,
    };

    use super::{Cluster, Gate};

    #[derive(Debug)]
    pub(super) struct Releasing {
        inner: Arc<dyn Coordinator>,
        pub(super) releases: Gate,
        /// Whether look-ups of who holds a tenant are held, every one.
        pub(super) looks_held: tokio::sync::watch::Sender<bool>,
        pub(super) looks: Arc<Looks>,
    }

    /// The look-ups of who holds a tenant.
    #[derive(Debug, Default)]
    pub(super) struct Looks {
        /// Whether each is to fail.
        pub(super) fail: AtomicBool,
        pub(super) failed: AtomicUsize,
        /// How many were ever begun.
        pub(super) all: AtomicUsize,
        /// How many are unanswered now, by tenant.
        now: Mutex<HashMap<TenantId, usize>>,
        /// The most there were at once, of all tenants and of any one.
        pub(super) most: AtomicUsize,
        pub(super) most_of_one: AtomicUsize,
    }

    impl Looks {
        fn begun(&self, tenant: &TenantId) {
            self.all.fetch_add(1, Ordering::SeqCst);
            let mut now = self.now.lock().unwrap();
            *now.entry(tenant.clone()).or_default() += 1;
            let (all, one) = (now.values().sum(), now[tenant]);
            self.most.fetch_max(all, Ordering::SeqCst);
            self.most_of_one.fetch_max(one, Ordering::SeqCst);
        }

        fn ended(&self, tenant: &TenantId) {
            *self.now.lock().unwrap().get_mut(tenant).unwrap() -= 1;
        }
    }

    impl Releasing {
        pub(super) fn to(cluster: &Cluster) -> Arc<Self> {
            Arc::new(Self {
                inner: cluster.coordinator(),
                releases: Gate::default(),
                looks_held: tokio::sync::watch::Sender::new(false),
                looks: Arc::default(),
            })
        }
    }

    #[async_trait]
    impl Coordinator for Releasing {
        async fn mark(&self) -> Result<Option<(u64, vellev_storage::coordinator::Era)>> {
            self.inner.mark().await
        }
        async fn raise_mark(
            &self,
            at_least: u64,
        ) -> Result<Option<(u64, vellev_storage::coordinator::Era)>> {
            self.inner.raise_mark(at_least).await
        }
        async fn register(&self, key: &PartitionKey) -> Result<()> {
            self.inner.register(key).await
        }

        async fn remove(&self, key: &PartitionKey) -> Result<bool> {
            self.inner.remove(key).await
        }

        async fn acquire(
            &self,
            key: &PartitionKey,
            holder: &NodeId,
            ttl: Duration,
        ) -> Result<Acquired> {
            self.inner.acquire(key, holder, ttl).await
        }

        async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<Lease> {
            self.inner.renew(lease, ttl).await
        }

        async fn release(&self, lease: &Lease) -> Result<()> {
            self.releases.pass(&lease.key.tenant.to_string()).await;
            self.inner.release(lease).await
        }

        async fn commit(&self, lease: &Lease, commit: Commit) -> Result<Committed> {
            self.inner.commit(lease, commit).await
        }

        /// Goes on until it is answered though its caller leaves, as what a
        /// database was asked does.
        async fn holder(&self, key: &PartitionKey) -> Result<Option<NodeId>> {
            let (inner, looks) = (self.inner.clone(), self.looks.clone());
            let (key, mut held) = (key.clone(), self.looks_held.subscribe());
            let look = tokio::spawn(async move {
                looks.begun(&key.tenant);
                let _ = held.wait_for(|held| !*held).await;
                let found = inner.holder(&key).await;
                looks.ended(&key.tenant);
                if looks.fail.load(Ordering::SeqCst) {
                    looks.failed.fetch_add(1, Ordering::SeqCst);
                    let error = std::io::Error::other("the look-up fails, as a test asks");
                    return Err(CoordinatorError::backend(error));
                }
                found
            });
            look.await.unwrap()
        }

        async fn committed(&self, key: &PartitionKey) -> Result<Option<Committed>> {
            self.inner.committed(key).await
        }
        async fn committed_held(
            &self,
            key: &PartitionKey,
        ) -> Result<Option<(Committed, Option<NodeId>)>> {
            self.inner.committed_held(key).await
        }

        async fn cleaned(&self, key: &PartitionKey) -> Result<Option<Cleaned>> {
            self.inner.cleaned(key).await
        }

        async fn clean_below(
            &self,
            lease: &Lease,
            base: &ManifestRef,
            position: LogPosition,
        ) -> Result<Cleaned> {
            self.inner.clean_below(lease, base, position).await
        }

        async fn shipping(&self, key: &PartitionKey) -> Result<Shipping> {
            self.inner.shipping(key).await
        }
        async fn hold_for_shipping(
            &self,
            key: &PartitionKey,
            incarnation: Incarnation,
            cap: LogPosition,
        ) -> Result<Shipping> {
            self.inner.hold_for_shipping(key, incarnation, cap).await
        }
        async fn record_base(
            &self,
            key: &PartitionKey,
            incarnation: Incarnation,
            base: &ShipBase,
        ) -> Result<Shipping> {
            self.inner.record_base(key, incarnation, base).await
        }
        async fn raise_ship_cap(
            &self,
            key: &PartitionKey,
            incarnation: Incarnation,
            base: LogPosition,
            cap: LogPosition,
        ) -> Result<Shipping> {
            self.inner.raise_ship_cap(key, incarnation, base, cap).await
        }
        async fn note_shipped(
            &self,
            key: &PartitionKey,
            incarnation: Incarnation,
            base: LogPosition,
            position: LogPosition,
        ) -> Result<Shipping> {
            self.inner
                .note_shipped(key, incarnation, base, position)
                .await
        }
        async fn note_shipped_commit(
            &self,
            key: &PartitionKey,
            incarnation: Incarnation,
            base: LogPosition,
            position: LogPosition,
            head: &str,
        ) -> Result<Shipping> {
            self.inner
                .note_shipped_commit(key, incarnation, base, position, head)
                .await
        }
        async fn stall_shipping(
            &self,
            key: &PartitionKey,
            incarnation: Incarnation,
            base: LogPosition,
            seen: Option<LogPosition>,
            through: Option<LogPosition>,
            reason: &str,
        ) -> Result<Shipping> {
            self.inner
                .stall_shipping(key, incarnation, base, seen, through, reason)
                .await
        }
        async fn stall_shipping_commit(
            &self,
            key: &PartitionKey,
            incarnation: Incarnation,
            base: LogPosition,
            seen: Option<LogPosition>,
            through: Option<(LogPosition, &str)>,
            reason: &str,
        ) -> Result<Shipping> {
            self.inner
                .stall_shipping_commit(key, incarnation, base, seen, through, reason)
                .await
        }

        async fn commits_after(
            &self,
            key: &PartitionKey,
            incarnation: Incarnation,
            after: LogPosition,
            limit: usize,
        ) -> Result<Vec<RestorePoint>> {
            self.inner
                .commits_after(key, incarnation, after, limit)
                .await
        }

        async fn commits_to_ship(
            &self,
            key: &PartitionKey,
            incarnation: Incarnation,
            base: LogPosition,
            seen: Option<LogPosition>,
            limit: usize,
        ) -> Result<Vec<RestorePoint>> {
            self.inner
                .commits_to_ship(key, incarnation, base, seen, limit)
                .await
        }

        async fn unshipped(
            &self,
            after: Option<&PartitionKey>,
            limit: usize,
        ) -> Result<Vec<Unshipped>> {
            self.inner.unshipped(after, limit).await
        }

        async fn partitions(
            &self,
            after: Option<&PartitionKey>,
            limit: usize,
        ) -> Result<Vec<PartitionKey>> {
            self.inner.partitions(after, limit).await
        }

        async fn ping(&self) -> Result<()> {
            self.inner.ping().await
        }

        async fn announce(&self, node: &NodeId, versions: Versions) -> Result<u16> {
            self.inner.announce(node, versions).await
        }

        async fn depart(&self, node: &NodeId) -> Result<()> {
            self.inner.depart(node).await
        }

        async fn oldest(&self) -> Result<Option<Versions>> {
            self.inner.oldest().await
        }

        async fn older_node(
            &self,

            protocol: u16,

            seen_within: std::time::Duration,
        ) -> vellev_storage::coordinator::Result<Option<vellev_storage::coordinator::OlderNode>>
        {
            self.inner.older_node(protocol, seen_within).await
        }

        async fn format(&self) -> Result<u16> {
            self.inner.format().await
        }

        async fn raise_format(&self, format: u16) -> Result<u16> {
            self.inner.raise_format(format).await
        }

        async fn issue_key(
            &self,
            tenant: &TenantId,
            id: Uuid,
            hash: &KeyHash,
        ) -> Result<Option<TenantKey>> {
            self.inner.issue_key(tenant, id, hash).await
        }

        async fn keys(&self, tenant: &TenantId) -> Result<Vec<TenantKey>> {
            self.inner.keys(tenant).await
        }

        async fn revoke_key(&self, tenant: &TenantId, id: Uuid) -> Result<bool> {
            self.inner.revoke_key(tenant, id).await
        }

        async fn key_tenant(&self, hash: &KeyHash) -> Result<Option<TenantId>> {
            self.inner.key_tenant(hash).await
        }

        async fn restore_point(
            &self,
            key: &PartitionKey,
            point: Point,
            window: Duration,
        ) -> Result<Option<RestorePoint>> {
            self.inner.restore_point(key, point, window).await
        }

        async fn restore_points(
            &self,
            key: &PartitionKey,
            window: Duration,
        ) -> Result<Option<(RestorePoint, RestorePoint)>> {
            self.inner.restore_points(key, window).await
        }

        async fn forget_history(&self, key: &PartitionKey, window: Duration) -> Result<u64> {
            self.inner.forget_history(key, window).await
        }

        async fn restored(
            &self,
            key: &PartitionKey,
            request: RequestId,
        ) -> Result<Option<Restored>> {
            self.inner.restored(key, request).await
        }

        async fn forget_removed(
            &self,
            key: &PartitionKey,
            after: Option<Forgotten>,
            limit: usize,
        ) -> Result<Option<Forgotten>> {
            self.inner.forget_removed(key, after, limit).await
        }

        async fn forget_restores(&self) -> Result<u64> {
            self.inner.forget_restores().await
        }

        async fn identity(&self, tenant: &TenantId) -> Result<Option<Identity>> {
            self.inner.identity(tenant).await
        }

        async fn cluster(&self) -> Result<ClusterId> {
            self.inner.cluster().await
        }

        async fn adopt_on_commit(&self, lease: &Lease, adoption: &Adoption) -> Result<bool> {
            self.inner.adopt_on_commit(lease, adoption).await
        }

        async fn adopt_no_more(&self, lease: &Lease) -> Result<()> {
            self.inner.adopt_no_more(lease).await
        }

        async fn claim_backup(
            &self,
            tenant: &TenantId,
            claim: Uuid,
            due: Option<Duration>,
            hold: Duration,
        ) -> Result<bool> {
            self.inner.claim_backup(tenant, claim, due, hold).await
        }

        async fn renew_backup(
            &self,
            tenant: &TenantId,
            claim: Uuid,
            hold: Duration,
        ) -> Result<bool> {
            self.inner.renew_backup(tenant, claim, hold).await
        }

        async fn release_backup(&self, tenant: &TenantId, claim: Uuid, made: bool) -> Result<()> {
            self.inner.release_backup(tenant, claim, made).await
        }

        async fn backup_ages(
            &self,
            worst: usize,
            overdue_over: Duration,
        ) -> Result<vellev_storage::coordinator::BackupAges> {
            self.inner.backup_ages(worst, overdue_over).await
        }

        async fn purges(&self, due: Duration, lately: Duration) -> Result<Purges> {
            self.inner.purges(due, lately).await
        }

        async fn claim_purge(
            &self,
            tenant: &TenantId,
            due: Duration,
            hold: Duration,
        ) -> Result<Option<PurgeClaim>> {
            self.inner.claim_purge(tenant, due, hold).await
        }

        async fn renew_purge(
            &self,
            tenant: &TenantId,
            claim: Uuid,
            hold: Duration,
        ) -> Result<bool> {
            self.inner.renew_purge(tenant, claim, hold).await
        }

        async fn release_purge(&self, tenant: &TenantId, claim: Uuid) -> Result<()> {
            self.inner.release_purge(tenant, claim).await
        }

        async fn reopen_purge(&self, tenant: &TenantId) -> Result<bool> {
            self.inner.reopen_purge(tenant).await
        }

        async fn look_overs(
            &self,
            lately: Duration,
            every: Duration,
            limit: usize,
        ) -> Result<Vec<Removed>> {
            self.inner.look_overs(lately, every, limit).await
        }

        async fn purged(
            &self,
            tenant: &TenantId,
            claim: Uuid,
            forget_after: Duration,
        ) -> Result<()> {
            self.inner.purged(tenant, claim, forget_after).await
        }

        async fn restore_window(&self, tenant: &TenantId) -> Result<Option<Duration>> {
            self.inner.restore_window(tenant).await
        }

        async fn set_restore_window(
            &self,
            tenant: &TenantId,
            window: Option<Duration>,
        ) -> Result<bool> {
            self.inner.set_restore_window(tenant, window).await
        }
    }
}

/// A caller's answer: its status, how long it is asked to wait, its body.
type Answer = (StatusCode, Option<String>, Value);

/// What the held write stores.
fn stored() -> Value {
    json!({ "properties": { "title": "fox", "n": 1 }, "vector": [1.0, 0.0] })
}

/// A node to stop, reaching the cluster's store through `holding`, and a
/// peer reaching it directly.
async fn leaving_and_staying() -> (Arc<Holding>, Served, Served) {
    let cluster = Cluster::new();
    let holding = Holding::to(&cluster);
    let leaving = cluster.through(holding.clone()).serve().await;
    (holding, leaving, cluster.serve().await)
}

/// How many of the node's waits for a stopping one ended as `outcome` says.
fn waits(node: &Served, outcome: &str) -> Option<f64> {
    let labels = [("outcome", outcome)];
    let measured = node.app.metrics().encoded();
    sample(&measured, "vellev_hand_over_waits_total", &labels)
}

/// How many bytes of writes wait at the node now, as it counts them.
fn waiting(node: &Served) -> Option<f64> {
    let measured = node.app.metrics().encoded();
    sample(&measured, "vellev_hand_over_waiting_bytes", &[])
}

/// Wait until `is` so.
async fn until(what: &str, is: impl Fn() -> bool) {
    let so = async {
        while !is() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), so)
        .await
        .unwrap_or_else(|_| panic!("not so in time: {what}"));
}

/// A write of [`stored`] to the notes at `node`, held in flight at its put.
async fn a_write_held(node: &Served, holding: &Holding) -> tokio::task::JoinHandle<Answer> {
    node.with_notes(supplied()).await;
    holding.puts.arm("acme/");
    let (http, url) = (node.http.clone(), node.url.clone());
    let write = tokio::spawn(async move {
        answered(&http, Method::PUT, &url, &object(1), Some(stored())).await
    });
    holding.puts.held().await;
    write
}

/// How many requests of `method` to `route` the node answered `5xx`.
fn failed(measured: &str, method: &str, route: &str) -> Option<f64> {
    let labels = [("route", route), ("method", method), ("status", "5xx")];
    sample(measured, "vellev_request_seconds_count", &labels)
}

const OBJECT: &str = "/v1/tenants/{tenant}/collections/{collection}/objects/{id}";

#[tokio::test]
async fn a_stopping_node_refuses_new_work_with_a_retry_and_finishes_what_it_was_doing() {
    let cluster = Cluster::new();
    let holding = Holding::to(&cluster);
    let leaving = cluster.through(holding.clone()).serve().await;
    // Its peer waits for the stopping node, but not for long.
    let staying = waiting_out(&cluster, Duration::from_millis(300), WAITING_ROOM).await;
    let write = a_write_held(&leaving, &holding).await;
    let (http, url, other) = (
        leaving.http.clone(),
        leaving.url.clone(),
        staying.url.clone(),
    );
    let app = leaving.app.clone();
    assert_eq!(failed(&app.metrics().encoded(), "GET", "/v1/limits"), None);
    let stopping = tokio::spawn(leaving.stop());

    let draining = async {
        loop {
            let (status, wait, _) = answered(&http, Method::GET, &url, "/v1/limits", None).await;
            if status == StatusCode::SERVICE_UNAVAILABLE {
                break wait;
            }
            tokio::task::yield_now().await;
        }
    };
    let refused = tokio::time::timeout(Duration::from_secs(30), draining)
        .await
        .expect("the stopping node begins to refuse");
    assert!(refused.is_some(), "told when to ask again");
    assert_eq!(
        failed(&app.metrics().encoded(), "GET", "/v1/limits"),
        Some(1.0),
        "a refusal is measured"
    );

    let (status, wait, _) = answered(&http, Method::PUT, &url, &object(2), Some(stored())).await;
    assert_eq!(
        (status, wait.is_some()),
        (StatusCode::SERVICE_UNAVAILABLE, true),
        "asked of the node"
    );
    let (status, wait, _) = answered(&http, Method::PUT, &other, &object(2), Some(stored())).await;
    assert_eq!(
        (status, wait.is_some()),
        (StatusCode::SERVICE_UNAVAILABLE, true),
        "sent on by a peer"
    );
    assert_eq!(waits(&staying, "timed_out"), Some(1.0), "which waited");
    let (status, _, _) = answered(&http, Method::GET, &url, "/health/ready", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    for (path, expected) in [
        ("/health/live", StatusCode::OK),
        ("/openapi.json", StatusCode::OK),
        ("/no/such/route", StatusCode::NOT_FOUND),
    ] {
        let (status, _, _) = answered(&http, Method::GET, &url, path, None).await;
        assert_eq!(status, expected, "{path}");
    }

    holding.puts.release();
    let (status, _, _) = write.await.unwrap();
    assert_eq!(status, StatusCode::OK, "what was being done is finished");
    stopping.await.unwrap();

    let (status, _, _) = answered(&http, Method::GET, &other, &object(1), None).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a peer holds the tenant now, and has the write"
    );
    let (status, _, _) = answered(&http, Method::PUT, &other, &object(2), Some(stored())).await;
    assert_eq!(status, StatusCode::OK);
}

/// Wait until the node at `url` refuses new work, as one does that has
/// begun to hand over.
async fn refusing(http: &reqwest::Client, url: &str) {
    let refused = async {
        while answered(http, Method::GET, url, "/v1/limits", None).await.0
            != StatusCode::SERVICE_UNAVAILABLE
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), refused)
        .await
        .expect("the stopping node begins to refuse");
}

/// DW-1267: a node that stops keeps every tenant until the last request it
/// had taken on has ended. However long one of them takes, within what a
/// peer waits, no write a client then makes through the peer fails: not
/// one for the tenant of the slow request, nor for another.
#[tokio::test]
async fn one_slow_request_on_a_stopping_node_fails_no_write_made_through_a_peer() {
    let (holding, leaving, staying) = leaving_and_staying().await;
    leaving.ok(Method::PUT, "/v1/tenants/beta", None).await;
    let beta_notes = "/v1/tenants/beta/collections/notes";
    leaving
        .ok(Method::PUT, beta_notes, Some(notes(supplied())))
        .await;
    let slow = a_write_held(&leaving, &holding).await;
    let (http, url) = (leaving.http.clone(), leaving.url.clone());
    let stopping = tokio::spawn(leaving.stop());
    refusing(&http, &url).await;

    // Longer than the client's tries last, told to wait a second between.
    const HELD: Duration = Duration::from_secs(6);
    let client = Client::connect(&[&staying.url], KEY, Options::default()).unwrap();
    let write = |name: &'static str, n: u64| {
        let notes = client.tenant(&tenant(name)).collection(&notes_named());
        async move {
            let content = content("hen", n, Some([1.0, 0.0]));
            (name, notes.put(oid(n), &content).await.map(drop))
        }
    };
    let writes = futures::future::join_all(
        ["acme", "beta"]
            .into_iter()
            .flat_map(|name| (2..5).map(move |n| (name, n)))
            .map(|(name, n)| write(name, n)),
    );
    let (written, ()) = tokio::join!(writes, async {
        tokio::time::sleep(HELD).await;
        holding.puts.release();
    });
    let failed: Vec<_> = written.iter().filter(|(_, wrote)| wrote.is_err()).collect();
    assert!(
        failed.is_empty(),
        "writes failed while the node stopped: {failed:?}"
    );

    let (status, _, _) = slow.await.unwrap();
    assert_eq!(status, StatusCode::OK, "the slow write is finished");
    stopping.await.unwrap();
    for (name, n) in [("acme", 1), ("acme", 4), ("beta", 4)] {
        let notes = client.tenant(&tenant(name)).collection(&notes_named());
        let found = notes.get(oid(n)).await.unwrap();
        assert!(found.is_some(), "{name} has object {n}");
    }
}

const WAITING_ROOM: usize = 1024 * 1024;

/// A node that waits for one that stops until `within` a write's coming,
/// with no more than `room` bytes of writes at once.
async fn waiting_out(cluster: &Cluster, within: Duration, room: usize) -> Served {
    cluster
        .serve_made(
            |settings| settings,
            |app| app.waiting_out_stops(within, room),
        )
        .await
}

/// The address of a stand-in node that answers every request `503` with
/// `code` and `message`, and `Retry-After`, once it has read it whole; and
/// how many it has had.
async fn refuser(code: &'static str, message: &'static str) -> (String, Arc<AtomicUsize>) {
    let asked = Arc::new(AtomicUsize::new(0));
    let seen = asked.clone();
    let refuse = move |_whole: axum::body::Bytes| {
        seen.fetch_add(1, Ordering::SeqCst);
        async move {
            let body = json!({ "error": { "code": code, "message": message } });
            let after = [(axum::http::header::RETRY_AFTER, "1")];
            (Answered::SERVICE_UNAVAILABLE, after, axum::Json(body))
        }
    };
    let router = axum::Router::new()
        .fallback(refuse)
        .layer(axum::extract::DefaultBodyLimit::disable());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (url, asked)
}

/// A stand-in for the node that holds the notes, which answers every write
/// `503` with `code` and `message`, and `Retry-After`, as a node that stops
/// does; and a peer that waits as [`waiting_out`] says.
struct Refusing {
    /// How many writes the stand-in was sent.
    asked: Arc<AtomicUsize>,
    peer: Served,
    /// The node that holds the tenant's lease under the stand-in's address.
    _holder: Served,
}

impl Refusing {
    async fn with(
        code: &'static str,
        message: &'static str,
        within: Duration,
        room: usize,
    ) -> Self {
        let (url, asked) = refuser(code, message).await;
        let cluster = Cluster::new();
        let holder = cluster.serve_advertising(&url).await;
        holder.with_notes(supplied()).await;
        Self {
            asked,
            peer: waiting_out(&cluster, within, room).await,
            _holder: holder,
        }
    }

    fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }

    /// What a write made through the peer is answered.
    async fn write(&self) -> (StatusCode, Option<String>, Value) {
        let (http, url, path) = (&self.peer.http, &self.peer.url, object(1));
        let write = answered(http, Method::PUT, url, &path, Some(stored()));
        tokio::time::timeout(Duration::from_secs(30), write)
            .await
            .expect("the write is answered")
    }

    /// Assert that a write was answered with the stand-in's own refusal.
    fn passed_back(&self, (status, wait, body): &(StatusCode, Option<String>, Value), code: &str) {
        assert_eq!(*status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(wait.as_deref(), Some("1"), "with its Retry-After");
        assert_eq!(body["error"]["code"], code);
    }
}

/// What a stopping node says, written out: nodes built since DW-682 say it
/// too, so a node must go on knowing it.
const IS_STOPPING: &str = "the node is stopping";

#[tokio::test]
async fn a_refusal_of_a_holder_that_is_not_stopping_is_passed_back_at_once() {
    let refusing = Refusing::with("unavailable", "the node is busy", NEVER, WAITING_ROOM).await;
    refusing.passed_back(&refusing.write().await, "unavailable");
    assert_eq!(refusing.asked(), 1);
    for outcome in ["let_go", "timed_out", "no_room", "stopping"] {
        assert_eq!(waits(&refusing.peer, outcome), Some(0.0), "{outcome}");
    }
}

#[tokio::test]
async fn a_restore_does_not_wait_for_a_stopping_holder() {
    let refusing = Refusing::with("unavailable", IS_STOPPING, NEVER, WAITING_ROOM).await;
    let (http, url) = (&refusing.peer.http, &refusing.peer.url);
    let path = "/v1/tenants/acme/restore";
    let to = json!({ "position": 1 });
    let answer = answered(http, Method::POST, url, path, Some(to)).await;
    refusing.passed_back(&answer, "unavailable");
    assert_eq!(refusing.asked(), 1);
}

#[tokio::test]
async fn a_write_that_may_have_been_done_is_not_sent_again() {
    // All but the code is as a node that stops refuses.
    let refusing = Refusing::with("uncertain", IS_STOPPING, NEVER, WAITING_ROOM).await;
    refusing.passed_back(&refusing.write().await, "uncertain");
    assert_eq!(refusing.asked(), 1);
}

/// A caller that waits for longer than a node does for another.
fn patient() -> reqwest::Client {
    let within = Duration::from_secs(60);
    reqwest::Client::builder().timeout(within).build().unwrap()
}

/// What a holder does with a write it has taken, in place of answering it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Fails {
    /// Closes the connection.
    Drops,
    /// Says nothing.
    Hangs,
    /// Begins a stopping node's refusal, and closes the connection before
    /// the end it gave for it.
    CutsShort,
}

/// Assert that a write whose holder `fails` is answered `uncertain`, was
/// sent once, and waited for nothing.
async fn is_sent_once(fails: Fails) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let taken = Arc::new(AtomicUsize::new(0));
    let seen = taken.clone();
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((mut socket, _)) = listener.accept().await {
            // To the end of the object, the last of the request.
            let mut request = Vec::new();
            while !request.ends_with(b"}") {
                if socket.read_buf(&mut request).await.unwrap() == 0 {
                    break;
                }
            }
            if request.starts_with(b"PUT ") {
                seen.fetch_add(1, Ordering::SeqCst);
            }
            match fails {
                Fails::Drops => {}
                Fails::Hangs => open.push(socket),
                Fails::CutsShort => {
                    let body =
                        json!({ "error": { "code": "unavailable", "message": IS_STOPPING } });
                    let answer = format!(
                        "HTTP/1.1 503 Service Unavailable\r\nretry-after: 1\r\ncontent-type: application/json\r\ncontent-length: 1000\r\n\r\n{body}"
                    );
                    socket.write_all(answer.as_bytes()).await.unwrap();
                }
            }
        }
    });
    let cluster = Cluster::new();
    let holder = cluster.serve_advertising(&url).await;
    holder.with_notes(supplied()).await;
    let peer = waiting_out(&cluster, NEVER, WAITING_ROOM).await;

    let http = patient();
    let path = object(1);
    let write = answered(&http, Method::PUT, &peer.url, &path, Some(stored()));
    let (status, _, body) = tokio::time::timeout(Duration::from_secs(60), write)
        .await
        .expect("the write is answered");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "uncertain", "{fails:?}");
    assert_eq!(taken.load(Ordering::SeqCst), 1, "{fails:?}: sent once");
    for outcome in ["let_go", "timed_out", "no_room", "stopping"] {
        assert_eq!(waits(&peer, outcome), Some(0.0), "{fails:?}: {outcome}");
    }
}

#[tokio::test]
async fn a_write_whose_holder_drops_the_connection_is_not_sent_again() {
    is_sent_once(Fails::Drops).await;
}

/// Takes as long as a node waits for the one it sent a write on to.
#[tokio::test]
async fn a_write_whose_holder_does_not_answer_in_time_is_not_sent_again() {
    is_sent_once(Fails::Hangs).await;
}

#[tokio::test]
async fn a_write_whose_refusal_is_cut_short_is_not_sent_again() {
    is_sent_once(Fails::CutsShort).await;
}

#[tokio::test]
async fn a_holder_that_cannot_be_connected_to_is_not_taken_for_one_that_stops() {
    let cluster = Cluster::new();
    let holder = cluster.serve_advertising("http://127.0.0.1:1").await;
    holder.with_notes(supplied()).await;
    let peer = waiting_out(&cluster, NEVER, WAITING_ROOM).await;
    let path = object(1);
    let write = answered(&peer.http, Method::PUT, &peer.url, &path, Some(stored()));
    let (status, _, body) = tokio::time::timeout(Duration::from_secs(30), write)
        .await
        .expect("the write is answered");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "unavailable");
    for outcome in ["let_go", "timed_out", "no_room", "stopping"] {
        assert_eq!(waits(&peer, outcome), Some(0.0), "{outcome}");
    }
}

/// A node that holds the notes, whose stand-in refuses what it is sent as a
/// node that stops does; and a peer whose look-ups of who holds a tenant a
/// test can hold, so that another node has the tenant before the peer finds
/// that `first` has let it go.
struct Handing {
    cluster: Cluster,
    first: Served,
    /// How many requests the stand-in was sent.
    asked: Arc<AtomicUsize>,
    looking: Arc<releasing::Releasing>,
    peer: Served,
}

impl Handing {
    async fn over(cluster: Cluster, made: impl FnOnce(App) -> App) -> Self {
        Self::adjusted(cluster, |settings| settings, made).await
    }

    /// As [`Self::over`], with the peer's node of settings `adjusted`.
    async fn adjusted(
        cluster: Cluster,
        adjusted: impl FnOnce(vellev_node::Settings) -> vellev_node::Settings,
        made: impl FnOnce(App) -> App,
    ) -> Self {
        let (url, asked) = refuser("unavailable", IS_STOPPING).await;
        let first = cluster.serve_advertising(&url).await;
        first.with_notes(supplied()).await;
        first.ok(Method::PUT, &object(1), Some(stored())).await;
        let looking = releasing::Releasing::to(&cluster);
        let peer = cluster
            .coordinated_through(looking.clone())
            .serve_made(adjusted, made)
            .await;
        Self {
            cluster,
            first,
            asked,
            looking,
            peer,
        }
    }
}

const CHANGES: &str = "/v1/tenants/acme/changes";

/// What a caller of `node` that is patient is answered.
fn asking(
    node: &Served,
    method: Method,
    path: &str,
    body: Value,
) -> tokio::task::JoinHandle<Answer> {
    let (url, path) = (node.url.clone(), path.to_string());
    tokio::spawn(async move { answered(&patient(), method, &url, &path, Some(body)).await })
}

/// Assert that a write was answered with a stopping node's refusal.
fn is_refusal((status, wait, body): &Answer) {
    assert_eq!(*status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(wait.as_deref(), Some("1"), "with its Retry-After");
    assert_eq!(body["error"]["message"], IS_STOPPING);
}

#[tokio::test]
async fn a_write_a_stopping_holder_refused_is_sent_to_the_next_and_applied_once() {
    let made = |app: App| app.waiting_out_stops(NEVER, WAITING_ROOM);
    let handing = Handing::over(Cluster::new(), made).await;
    let (asked, peer) = (handing.asked, handing.peer);
    let next = handing.cluster.serve().await;

    handing.looking.looks_held.send_replace(true);
    let add_one = json!({ "changes": increment() });
    let write = asking(&peer, Method::POST, CHANGES, add_one);
    until("the first is asked", || asked.load(Ordering::SeqCst) == 1).await;
    handing.first.stop().await;
    next.ok(Method::PUT, &object(2), Some(stored())).await;
    handing.looking.looks_held.send_replace(false);
    let (status, _, body) = write.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");

    assert_eq!(asked.load(Ordering::SeqCst), 1, "the first had it once");
    let labels = [
        ("route", "/v1/tenants/{tenant}/changes"),
        ("method", "POST"),
        ("status", "2xx"),
    ];
    let measured = next.app.metrics().encoded();
    let had = sample(&measured, "vellev_request_seconds_count", &labels);
    assert_eq!(had, Some(1.0), "and the next once");
    let (_, found) = next.get(&object(1)).await;
    assert_eq!(found["properties"]["n"], 2, "added to 1 once");
    assert_eq!(waits(&peer, "let_go"), Some(1.0));
}

/// DW-1214. A write whose holder stops, and whose tenant then cannot be opened
/// here as its copy is in use, is told that refusal's own wait.
#[tokio::test]
async fn a_write_refused_for_a_held_copy_after_a_handover_keeps_that_wait() {
    let adjusted = |settings| vellev_node::Settings {
        copy_waited_for_from: Some(0),
        copy_let_go_within: Duration::from_millis(300),
        ..settings
    };
    let made = |app: App| app.waiting_out_stops(NEVER, WAITING_ROOM);
    let handing = Handing::adjusted(Cluster::new(), adjusted, made).await;
    let (asked, peer) = (handing.asked, handing.peer);
    let acme = tenant("acme");
    let held = peer.node.reader(&acme, vellev_node::Freshness::Eventual);
    let _held = held.await.unwrap();

    let write = asking(&peer, Method::PUT, &object(2), stored());
    until("the first is asked", || asked.load(Ordering::SeqCst) == 1).await;
    handing.first.stop().await;
    let (status, wait, body) = write.await.unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_ne!(body["error"]["message"], IS_STOPPING, "{body}");
    assert_eq!(wait.as_deref(), Some("5"), "{body}");
}

/// With room for one write, which must give it back between its two waits.
#[tokio::test]
async fn a_write_waits_for_a_second_holder_that_stops_too_and_is_applied_once() {
    let made = |app: App| app.waiting_out_stops(NEVER, 64 * 1024);
    let handing = Handing::over(Cluster::new(), made).await;
    let (asked, peer) = (handing.asked, handing.peer);
    let (url, next_asked) = refuser("unavailable", IS_STOPPING).await;
    let next = handing.cluster.serve_advertising(&url).await;

    handing.looking.looks_held.send_replace(true);
    let add_one = json!({ "changes": increment() });
    let write = asking(&peer, Method::POST, CHANGES, add_one);
    until("the first is asked", || asked.load(Ordering::SeqCst) == 1).await;
    handing.first.stop().await;
    next.ok(Method::PUT, &object(2), Some(stored())).await;
    handing.looking.looks_held.send_replace(false);
    until("the next is asked", || {
        next_asked.load(Ordering::SeqCst) == 1
    })
    .await;
    next.stop().await;
    let (status, _, body) = write.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");

    assert_eq!(asked.load(Ordering::SeqCst), 1, "the first had it once");
    assert_eq!(next_asked.load(Ordering::SeqCst), 1, "and the next once");
    let (_, found) = peer.get(&object(1)).await;
    assert_eq!(found["properties"]["n"], 2, "added to 1 once");
    assert_eq!(waits(&peer, "let_go"), Some(2.0), "one for each holder");
    assert_eq!(waits(&peer, "no_room"), Some(0.0));
    assert_eq!(waiting(&peer), Some(0.0));
}

/// Of the node that waits only: the stand-in reads all of what it refuses,
/// and a node that stops does not.
#[tokio::test]
async fn a_large_write_waits_at_its_size_and_is_sent_whole() {
    const SPACES: usize = 2 * 1024 * 1024;
    let made = |app: App| app.waiting_out_stops(NEVER, 2 * SPACES);
    let handing = Handing::over(Cluster::new().taking(2 * SPACES), made).await;
    let peer = handing.peer;
    let next = handing.cluster.serve().await;

    // What is asked for last is past the spaces.
    let body = format!(
        r#"{{"properties":{{"title":"hen","n":7}},{}"vector":[1.0,0.0]}}"#,
        " ".repeat(SPACES)
    );
    let counted = body.len().div_ceil(1024) * 1024;
    handing.looking.looks_held.send_replace(true);
    let write = patient()
        .put(format!("{}{}", peer.url, object(3)))
        .bearer_auth(KEY)
        .header("content-type", "application/json")
        .body(body);
    let write = tokio::spawn(write.send());
    until("the write waits", || waiting(&peer) == Some(counted as f64)).await;
    handing.first.stop().await;
    next.ok(Method::PUT, &object(2), Some(stored())).await;
    handing.looking.looks_held.send_replace(false);
    let answer = write.await.unwrap().unwrap();
    assert_eq!(answer.status(), StatusCode::OK);

    let (status, found) = next.get(&object(3)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(found["properties"]["n"], 7);
    assert_eq!(handing.asked.load(Ordering::SeqCst), 1);
    assert_eq!(waiting(&peer), Some(0.0));
}

/// Takes the 15 seconds a node gives a write to wait and its tenant to open.
/// The lease is held and let go by itself, with no node to stop.
#[tokio::test]
async fn a_write_whose_tenant_does_not_open_after_the_wait_is_refused_as_it_was() {
    let cluster = Cluster::new();
    let first = cluster.serve().await;
    first.with_notes(supplied()).await;
    first.stop().await;
    let (url, asked) = refuser("unavailable", IS_STOPPING).await;
    let coordinator = cluster.coordinator();
    let key = PartitionKey {
        tenant: tenant("acme"),
        partition: Partition::DEFAULT,
    };
    let holder = NodeId::reachable_at(&url, "node");
    let held = coordinator.acquire(&key, &holder, Duration::from_secs(60));
    let Acquired::Lease { lease, .. } = held.await.unwrap() else {
        panic!("the node that stopped let the tenant go");
    };
    let peer = cluster.serve().await;

    let sent = Instant::now();
    let write = asking(&peer, Method::PUT, &object(2), stored());
    until("the holder is asked", || asked.load(Ordering::SeqCst) == 1).await;
    peer.node.hold_openings(vellev_node::OpeningHeld::Waiting);
    coordinator.release(&lease).await.unwrap();

    is_refusal(&write.await.unwrap());
    let took = sent.elapsed();
    assert!(took >= Duration::from_secs(15), "it had the time: {took:?}");
    assert!(took < Duration::from_secs(25), "and no more: {took:?}");
    assert_eq!(waits(&peer, "let_go"), Some(1.0));
    assert_eq!(waiting(&peer), Some(0.0));
    assert_eq!(asked.load(Ordering::SeqCst), 1);
}

/// A node with a model it cannot run takes no tenant up to learn who holds
/// it: the look-up that ended the waits says so to every write.
#[tokio::test]
async fn writes_that_wait_at_a_node_lacking_a_model_do_not_each_look_the_holder_up_after() {
    const WRITES: usize = 8;
    let handing = Handing::over(Cluster::new(), |app| app).await;
    let (cluster, asked) = (handing.cluster, handing.asked);
    let next = cluster.serve().await;
    let url = keyed_embedding_server("sk-right-0123456789abcdef").await;
    let wrong_key = vellev_embed::Settings {
        keys: [(url.clone(), "sk-wrong-0123456789abcdef".to_string())].into(),
        fault_stands: Duration::from_secs(3600),
        ..Default::default()
    };
    let peer = cluster
        .coordinated_through(handing.looking.clone())
        .serve_embedding_made(&url, wrong_key, |app| {
            app.waiting_out_stops(NEVER, WAITING_ROOM)
        })
        .await;
    let embedding = json!({
        "provider": "http", "api": "openai", "url": url, "model": "stand-in",
        "dimensions": 2, "properties": ["title"],
    });
    let beta = "/v1/tenants/beta";
    let beta_notes = format!("{beta}/collections/notes");
    peer.ok(Method::PUT, beta, None).await;
    peer.ok(Method::PUT, &beta_notes, Some(notes(embedding)))
        .await;
    let fox = json!({ "properties": { "title": "a red fox" } });
    peer.put(&format!("{beta_notes}/objects/{}", id(1)), fox)
        .await;
    assert_eq!(peer.node.unusable_models(), 1);

    let writes: Vec<_> = (0..WRITES as u64)
        .map(|n| asking(&peer, Method::PUT, &object(10 + n), stored()))
        .collect();
    until("all wait", || {
        waiting(&peer) == Some(WRITES as f64 * 65_536.0)
    })
    .await;
    handing.looking.looks_held.send_replace(true);
    let looks = handing.looking.looks.clone();
    let before = looks.all.load(Ordering::SeqCst);
    handing.first.stop().await;
    next.ok(Method::PUT, &object(2), Some(stored())).await;
    handing.looking.looks_held.send_replace(false);
    for write in writes {
        let (status, _, body) = write.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    // One or two are due. A machine that stalls may have it make another,
    // but not one for each write.
    let made = looks.all.load(Ordering::SeqCst) - before;
    assert!(made < WRITES, "{made} look-ups");
    assert_eq!(asked.load(Ordering::SeqCst), WRITES, "each was sent once");
    assert_eq!(waits(&peer, "let_go"), Some(WRITES as f64));
}

#[tokio::test]
async fn a_write_whose_caller_leaves_waits_no_more_and_gives_its_room_back() {
    let refusing = Refusing::with("unavailable", IS_STOPPING, NEVER, WAITING_ROOM).await;
    let write = asking(&refusing.peer, Method::PUT, &object(1), stored());
    until("the write waits", || {
        waiting(&refusing.peer) == Some(65_536.0)
    })
    .await;
    write.abort();
    until("its room is given back", || {
        waiting(&refusing.peer) == Some(0.0)
    })
    .await;
    assert_eq!(refusing.asked(), 1);
    for outcome in ["let_go", "timed_out", "no_room", "stopping"] {
        assert_eq!(waits(&refusing.peer, outcome), Some(0.0), "{outcome}");
    }
}

#[tokio::test]
async fn a_look_up_that_fails_tells_no_write_that_its_holder_let_go() {
    let made = |app: App| app.waiting_out_stops(NEVER, WAITING_ROOM);
    let handing = Handing::over(Cluster::new(), made).await;
    let (asked, peer) = (handing.asked, handing.peer);
    let looks = handing.looking.looks.clone();
    let (url, next_asked) = refuser("unavailable", IS_STOPPING).await;
    let next = handing.cluster.serve_advertising(&url).await;

    // One write waits for the first, and then one for the next.
    looks.fail.store(true, Ordering::SeqCst);
    let one = asking(&peer, Method::PUT, &object(3), stored());
    until("the first is asked", || asked.load(Ordering::SeqCst) == 1).await;
    handing.first.stop().await;
    next.ok(Method::PUT, &object(2), Some(stored())).await;
    let other = asking(&peer, Method::PUT, &object(4), stored());
    until("both wait", || waiting(&peer) == Some(2.0 * 65_536.0)).await;
    let before = looks.failed.load(Ordering::SeqCst);
    until("look-ups fail", || {
        looks.failed.load(Ordering::SeqCst) >= before + 8
    })
    .await;
    assert_eq!(waits(&peer, "let_go"), Some(0.0));

    peer.app.stopping();
    is_refusal(&one.await.unwrap());
    is_refusal(&other.await.unwrap());
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    assert_eq!(next_asked.load(Ordering::SeqCst), 1);
    assert_eq!(waits(&peer, "stopping"), Some(2.0));
}

#[tokio::test]
async fn a_slow_coordinator_has_two_look_ups_to_answer_and_one_of_a_tenant() {
    const TENANTS: [&str; 5] = ["beta", "gamma", "delta", "epsilon", "zeta"];
    let made = |app: App| app.waiting_out_stops(NEVER, WAITING_ROOM);
    let handing = Handing::over(Cluster::new(), made).await;
    let (first, asked, peer) = (handing.first, handing.asked, handing.peer);
    for name in TENANTS {
        let path = format!("/v1/tenants/{name}");
        first.ok(Method::PUT, &path, None).await;
        let path = format!("{path}/collections/notes");
        first.ok(Method::PUT, &path, Some(notes(supplied()))).await;
    }

    handing.looking.looks_held.send_replace(true);
    let writes = TENANTS.map(|name| {
        let path = format!("/v1/tenants/{name}/collections/notes/objects/{}", id(1));
        asking(&peer, Method::PUT, &path, stored())
    });
    let all = TENANTS.len();
    until("all wait", || waiting(&peer) == Some(all as f64 * 65_536.0)).await;
    let looks = handing.looking.looks.clone();
    until("two are asked", || looks.most.load(Ordering::SeqCst) == 2).await;
    // Time for more to be asked, if a node gave up on those.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(looks.most.load(Ordering::SeqCst), 2, "of all tenants");
    assert_eq!(looks.most_of_one.load(Ordering::SeqCst), 1, "of any one");

    first.stop().await;
    handing.looking.looks_held.send_replace(false);
    for write in writes {
        let (status, _, body) = write.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    assert_eq!(looks.most.load(Ordering::SeqCst), 2, "of all tenants");
    assert_eq!(asked.load(Ordering::SeqCst), all, "each was sent once");
}

#[tokio::test]
async fn a_write_waits_for_a_stopping_holder_and_is_refused_as_it_was_when_the_time_is_up() {
    let within = Duration::from_millis(600);
    let refusing = Refusing::with("unavailable", IS_STOPPING, within, WAITING_ROOM).await;
    let began = Instant::now();
    refusing.passed_back(&refusing.write().await, "unavailable");
    assert!(began.elapsed() >= within, "it waited");
    assert_eq!(refusing.asked(), 1, "sent once while the tenant is held");
    assert_eq!(waits(&refusing.peer, "timed_out"), Some(1.0));
}

#[tokio::test]
async fn writes_past_the_room_to_wait_are_refused_at_once_and_a_node_that_stops_waits_no_more() {
    // Room for one: the least a write is counted as.
    let refusing = Refusing::with("unavailable", IS_STOPPING, NEVER, 64 * 1024).await;
    let (first, second) = (Box::pin(refusing.write()), Box::pin(refusing.write()));
    let (refused, waiting) = futures::future::select(first, second).await.factor_first();
    refusing.passed_back(&refused, "unavailable");
    assert_eq!(waits(&refusing.peer, "no_room"), Some(1.0));
    assert_eq!(waits(&refusing.peer, "stopping"), Some(0.0));

    refusing.peer.app.stopping();
    refusing.passed_back(&waiting.await, "unavailable");
    assert_eq!(waits(&refusing.peer, "stopping"), Some(1.0));
    assert_eq!(refusing.asked(), 2, "each was sent once");
}

/// What became of a write held in flight for ever at a node stopped as
/// `stop` stops it.
struct HandedOver {
    /// What the held write was answered.
    cut: (StatusCode, Value),
    /// What a peer then answered a write to the tenant.
    peer: StatusCode,
    /// What the stopped node measured.
    measured: String,
}

async fn handed_over<F>(stop: impl FnOnce(Served) -> F) -> HandedOver
where
    F: std::future::Future<Output = ()>,
{
    let (holding, leaving, staying) = leaving_and_staying().await;
    let write = a_write_held(&leaving, &holding).await;
    let (http, other, app) = (
        leaving.http.clone(),
        staying.url.clone(),
        leaving.app.clone(),
    );
    assert_eq!(failed(&app.metrics().encoded(), "PUT", OBJECT), None);
    assert!(!write.is_finished(), "the write is open as the node stops");

    let handing_over = tokio::time::timeout(Duration::from_secs(30), async {
        stop(leaving).await;
        let (status, _, _) = answered(&http, Method::PUT, &other, &object(2), Some(stored())).await;
        status
    });
    let (cut, peer) = tokio::join!(write, handing_over);
    holding.puts.release();
    let (status, _, body) = cut.unwrap();
    HandedOver {
        cut: (status, body),
        peer: peer.expect("the handover is not held up"),
        measured: app.metrics().encoded(),
    }
}

/// Asserts that the write was cut, as one that may or may not have been
/// done, and that a peer took the tenant up.
fn cut_and_taken_up(handed: &HandedOver) {
    let (status, body) = &handed.cut;
    assert_eq!(*status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "uncertain");
    assert_eq!(handed.peer, StatusCode::OK, "a peer takes the tenant up");
}

#[tokio::test]
async fn a_request_open_at_the_bound_is_cut_and_does_not_hold_up_the_handover() {
    let handed = handed_over(|leaving| leaving.stop_within(Duration::from_millis(100))).await;
    cut_and_taken_up(&handed);
    assert_eq!(
        failed(&handed.measured, "PUT", OBJECT),
        Some(1.0),
        "the cut is measured"
    );
}

#[tokio::test]
async fn a_stop_with_no_drain_cuts_what_is_open_at_once() {
    cut_and_taken_up(&handed_over(|leaving| leaving.stop_within(Duration::ZERO)).await);
}

#[tokio::test]
async fn a_node_asked_again_to_stop_cuts_what_is_open_and_hands_over_at_once() {
    cut_and_taken_up(&handed_over(Served::stop_twice).await);
}

#[tokio::test]
async fn a_node_stops_warming_as_it_begins_to_hand_over() {
    let cluster = Cluster::new();
    let staying = cluster.serve().await;
    staying.ok(Method::PUT, "/v1/tenants/warmed", None).await;
    let warmed_notes = "/v1/tenants/warmed/collections/notes";
    staying
        .ok(Method::PUT, warmed_notes, Some(notes(supplied())))
        .await;
    let dir = tempfile::tempdir().unwrap();
    let list = dir.path().join("warm-tenants.json");
    std::fs::write(&list, json!([{ "tenant": "warmed" }]).to_string()).unwrap();

    let holding = Holding::to(&cluster);
    holding.fetches.arm("warmed/");
    let leaving = cluster
        .through(holding.clone())
        .serve_made(
            |settings| vellev_node::Settings {
                warm: Some(list),
                ..settings
            },
            |app| app,
        )
        .await;
    holding.fetches.held().await;
    assert!(leaving.node.warming_now(), "warming waits on its fetch");
    let write = a_write_held(&leaving, &holding).await;

    let node = leaving.node.clone();
    let stopping = tokio::spawn(leaving.stop());
    let stopped_warming = async {
        while node.warming_now() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), stopped_warming)
        .await
        .expect("warming stops as the drain begins");
    assert!(!write.is_finished(), "the drain has not ended");

    holding.puts.release();
    holding.fetches.release();
    let (status, _, _) = write.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    stopping.await.unwrap();
}

#[tokio::test]
async fn a_node_answers_new_connections_while_it_gives_up_its_tenants() {
    let cluster = Cluster::new();
    let releasing = releasing::Releasing::to(&cluster);
    let leaving = cluster
        .coordinated_through(releasing.clone())
        .serve_made(
            |settings| vellev_node::Settings {
                release_within: STOP_WITHIN,
                ..settings
            },
            |app| app,
        )
        .await;
    leaving.with_notes(supplied()).await;
    releasing.releases.arm("acme");
    let url = leaving.url.clone();
    let stopping = tokio::spawn(leaving.stop());
    releasing.releases.held().await;

    let fresh = reqwest::Client::new();
    let asked = answered(&fresh, Method::GET, &url, "/v1/limits", None);
    let (status, wait, _) = tokio::time::timeout(Duration::from_secs(10), asked)
        .await
        .expect("a new connection is answered while the tenants go");
    assert_eq!(
        (status, wait.is_some()),
        (StatusCode::SERVICE_UNAVAILABLE, true)
    );
    assert!(
        !stopping.is_finished(),
        "answered while the tenants still go"
    );
    releasing.releases.release();
    tokio::time::timeout(Duration::from_secs(30), stopping)
        .await
        .expect("it stops")
        .unwrap();
}

#[tokio::test]
async fn a_node_that_never_started_stops_without_a_hand_over() {
    let unstarted = Cluster::new().unstarted(&[], None).await;
    tokio::time::timeout(Duration::from_secs(30), unstarted.stop())
        .await
        .expect("it stops");
}

#[tokio::test]
async fn a_node_stopped_and_replaced_under_load_fails_no_request() {
    let cluster = Cluster::new();
    let (leaving, staying) = (cluster.serve().await, cluster.serve().await);
    let replacement = cluster.unstarted(&[], None).await;
    let nodes = [&leaving.url, &staying.url, &replacement.url];
    let client = Client::connect(&nodes.map(String::as_str), KEY, Options::default()).unwrap();
    let acme = client.tenant(&tenant("acme"));
    acme.create().await.unwrap();
    acme.collection(&notes_named())
        .create(&schema())
        .await
        .unwrap();

    const WORKERS: u64 = 8;
    let (done, after_stop) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let load: Vec<_> = (0..WORKERS)
        .map(|worker| {
            let notes = acme.collection(&notes_named());
            let (done, after_stop, stopped) = (done.clone(), after_stop.clone(), stopped.clone());
            tokio::spawn(async move {
                let mut failures = Vec::new();
                let mut n = worker;
                while after_stop.load(Ordering::SeqCst) < 200 {
                    n += WORKERS;
                    let put = notes
                        .put(oid(n), &content("fox", n, Some([1.0, 0.0])))
                        .await;
                    let read = notes.get(oid(n)).await;
                    match (put, read) {
                        (Ok(_), Ok(Some(_))) => {}
                        other => failures.push((n, format!("{other:?}"))),
                    }
                    done.fetch_add(1, Ordering::SeqCst);
                    if stopped.load(Ordering::SeqCst) {
                        after_stop.fetch_add(1, Ordering::SeqCst);
                    }
                }
                failures
            })
        })
        .collect();

    while done.load(Ordering::SeqCst) < 100 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    leaving.app.stopping();
    stopped.store(true, Ordering::SeqCst);
    let (status, _) = leaving.get("/health/ready").await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "not ready once stopping"
    );
    let live = leaving
        .http
        .get(format!("{}/health/live", leaving.url))
        .send()
        .await
        .unwrap();
    assert_eq!(live.status(), StatusCode::OK);
    assert_eq!(
        live.headers()
            .get("connection")
            .and_then(|value| value.to_str().ok()),
        Some("close"),
        "callers are asked to close the connection"
    );
    leaving.stop().await;
    replacement.app.start(replacement.node.clone());

    let mut failures = Vec::new();
    for worker in load {
        failures.extend(worker.await.unwrap());
    }
    assert!(failures.is_empty(), "{failures:?}");
    let written = done.load(Ordering::SeqCst);
    let count = acme.collection(&notes_named()).count(None).await.unwrap();
    assert_eq!(count, written as u64);
    assert_eq!(replacement.get("/health/ready").await.0, StatusCode::OK);
}

/// A node in front of `served` that passes every request on and answers
/// as it answered, except that it loses the answer to the first write,
/// after `meanwhile` has run, saying instead that the write's fate is
/// unknown.
async fn losing_first_answer(
    served: &str,
    meanwhile: impl Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync
        + 'static,
) -> String {
    let served = served.to_string();
    let lost = Arc::new(AtomicUsize::new(0));
    let meanwhile = Arc::new(meanwhile);
    let router = axum::Router::new().fallback(
        move |method: Asked, uri: Uri, headers: axum::http::HeaderMap, body: axum::body::Bytes| {
            let (served, lost, meanwhile) = (served.clone(), lost.clone(), meanwhile.clone());
            async move {
                let passed = headers
                    .iter()
                    .filter(|(name, _)| *name != axum::http::header::HOST)
                    .fold(
                        reqwest::header::HeaderMap::new(),
                        |mut passed, (name, value)| {
                            passed.append(name.clone(), value.clone());
                            passed
                        },
                    );
                let method = reqwest::Method::from_bytes(method.as_str().as_bytes()).unwrap();
                let writes = method != reqwest::Method::GET;
                let answer = reqwest::Client::new()
                    .request(method, format!("{served}{uri}"))
                    .headers(passed)
                    .body(body)
                    .send()
                    .await
                    .unwrap();
                let status = Answered::from_u16(answer.status().as_u16()).unwrap();
                let body = answer.bytes().await.unwrap();
                if writes && lost.fetch_add(1, Ordering::SeqCst) == 0 {
                    meanwhile().await;
                    return (
                        Answered::SERVICE_UNAVAILABLE,
                        axum::Json(failure("uncertain")),
                    )
                        .into_response();
                }
                (status, body).into_response()
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}

#[tokio::test]
async fn a_write_whose_answer_was_lost_is_answered_as_it_was_and_a_later_write_survives() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let direct = Client::connect(&[&served.url], KEY, tries(1)).unwrap();
    let notes = direct.tenant(&tenant("acme")).collection(&notes_named());
    notes.put(oid(1), &content("fox", 1, None)).await.unwrap();

    let other = notes.clone();
    let lossy = losing_first_answer(&served.url, move || {
        let other = other.clone();
        Box::pin(async move {
            other.put(oid(1), &content("fox", 100, None)).await.unwrap();
        })
    })
    .await;
    let client = Client::connect(&[&lossy], KEY, quick(3)).unwrap();
    let written = client
        .tenant(&tenant("acme"))
        .apply(increment())
        .await
        .unwrap();
    assert_eq!(written.outcomes, [Outcome::Value { value: json!(2) }]);
    let stored = notes.get(oid(1)).await.unwrap().unwrap();
    assert_eq!(
        stored.properties["n"],
        json!(100),
        "the later write survives"
    );
}

#[tokio::test]
async fn a_restore_whose_answer_was_lost_is_answered_as_it_was_and_a_later_write_survives() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let direct = Client::connect(&[&served.url], KEY, tries(1)).unwrap();
    let notes = direct.tenant(&tenant("acme")).collection(&notes_named());
    let kept = notes.put(oid(1), &content("fox", 1, None)).await.unwrap();
    notes.put(oid(2), &content("hen", 2, None)).await.unwrap();

    let other = notes.clone();
    let lossy = losing_first_answer(&served.url, move || {
        let other = other.clone();
        Box::pin(async move {
            other.put(oid(3), &content("owl", 3, None)).await.unwrap();
        })
    })
    .await;
    let client = Client::connect(&[&lossy], KEY, quick(3)).unwrap();
    let restored = client
        .tenant(&tenant("acme"))
        .restore(RestoreTo::Position(kept.position))
        .await
        .unwrap();
    assert_eq!(restored.from.position, kept.position);
    assert!(notes.get(oid(2)).await.unwrap().is_none(), "it went back");
    assert!(
        notes.get(oid(3)).await.unwrap().is_some(),
        "the later write survives"
    );
    assert_eq!(restored.incarnation, kept.incarnation);
    assert_eq!(client.after(&tenant("acme")), Some(restored.after()));
}

#[tokio::test]
async fn a_request_turned_away_for_asking_too_much_is_asked_again_once_the_wait_is_over() {
    let served = Cluster::new().serve_limited(2.0).await;
    served.with_notes(supplied()).await;
    let client = Client::connect(&[&served.url], KEY, quick(4)).unwrap();
    let acme = client.tenant(&tenant("acme"));
    let started = Instant::now();
    for _ in 0..4 {
        acme.collections().await.unwrap();
    }
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "waited as told: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_read_a_busy_node_turns_away_is_asked_again_once_the_wait_it_gave_is_over() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    // Every turn the node has for a read is taken, for a while that is
    // longer than the client's own backoff and shorter than the second
    // the node says to wait.
    let other = tenant("beta");
    let mut taken = Vec::new();
    for _ in 0..READS {
        taken.push(served.app.reading(&other).await.unwrap());
    }
    let freeing = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        drop(taken);
    });
    let client = Client::connect(&[&served.url], KEY, quick(2)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let started = Instant::now();
    notes
        .list(&Page::new(1))
        .await
        .expect("answered on the second try");
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "waited as told: {:?}",
        started.elapsed()
    );
    freeing.await.unwrap();

    // With no try left, the failure says how long the node said to wait.
    let mut taken = Vec::new();
    for _ in 0..READS {
        taken.push(served.app.reading(&other).await.unwrap());
    }
    let once = Client::connect(&[&served.url], KEY, quick(1)).unwrap();
    let notes = once.tenant(&tenant("acme")).collection(&notes_named());
    let refused = notes.list(&Page::new(1)).await.unwrap_err();
    assert!(
        matches!(
            refused,
            Error::Api {
                code: Code::Unavailable,
                wait: Some(wait),
                ..
            } if wait == Duration::from_secs(1)
        ),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_failure_says_what_was_asked_too_much_of_or_is_missing_and_any_key_learns_the_limits() {
    let served = Served::new().await;
    served.with_notes(supplied()).await;
    let options = quick(3).batch_bytes(usize::MAX);
    let client = Client::connect(&[&served.url], KEY, options).unwrap();
    let limits = client
        .limits()
        .await
        .unwrap()
        .expect("this node tells them");
    assert_eq!(
        serde_json::to_value(limits).unwrap(),
        json!({
            "results": MAX_LIMIT,
            "candidates": 100,
            "oversample": 1_024,
            "body_bytes": MAX_BODY,
            "restore_window_secs": 10 * 366 * 24 * 60 * 60,
            "deleted": 8_192,
            "reads_at_once": READS,
            "vector_base64": true,
        })
    );
    assert_eq!(limits.max(Bounded::Deleted), Some(8_192));
    assert_eq!(limits.max(Bounded::ReadsAtOnce), Some(READS as u64));
    let issued = client.tenant(&tenant("acme")).issue_key().await.unwrap();
    let tenants_own = Client::connect(&[&served.url], &issued.key, quick(1)).unwrap();
    assert_eq!(tenants_own.limits().await.unwrap(), Some(limits));

    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let page = |limit: u64| Page::new(limit as u32);
    let too_many = notes.list(&page(limits.results + 1)).await.unwrap_err();
    assert_eq!(
        too_many.limit(),
        Some(Limit::new(Bounded::Results, limits.results))
    );
    assert_eq!(too_many.limit_max(Bounded::Results), Some(limits.results));
    assert_eq!(too_many.limit_max(Bounded::Oversample), None);
    assert_eq!(too_many.missing(), None);
    let none = notes.list(&page(0)).await.unwrap_err();
    assert_eq!(
        (none.code(), none.limit()),
        (Some(Code::Invalid), None),
        "asking for none is not asking too much"
    );
    let large = content(&"x".repeat(MAX_BODY), 1, Some([1.0, 0.0]));
    let unsent = notes.store_all([(oid(1), large)]).await.unwrap_err();
    assert!(
        matches!(unsent, Error::Partial { stored: 0, .. }),
        "{unsent}"
    );
    assert_eq!(
        unsent.limit_max(Bounded::BodyBytes),
        Some(limits.body_bytes)
    );

    let ghost = client.tenant(&tenant("ghost")).collections().await;
    assert_eq!(ghost.unwrap_err().missing(), Some(Missing::Tenant));
    let absent = client
        .tenant(&tenant("acme"))
        .collection(&CollectionName::new("absent").unwrap());
    let unlisted = absent.list(&page(1)).await.unwrap_err();
    assert_eq!(
        (unlisted.missing(), unlisted.limit()),
        (Some(Missing::Collection), None)
    );
    let unstored = absent
        .store_all([(oid(1), content("fox", 1, Some([1.0, 0.0])))])
        .await
        .unwrap_err();
    assert!(
        matches!(unstored, Error::Partial { stored: 0, .. }),
        "{unstored}"
    );
    assert_eq!(unstored.missing(), Some(Missing::Collection));
    assert_eq!(
        notes.get(oid(9)).await.unwrap(),
        None,
        "a missing object is still none"
    );
}

#[tokio::test]
async fn a_node_from_before_the_limits_were_told_has_none_to_tell() {
    let answered = |code: &str, message: &str, more: Value| {
        let mut problem = json!({ "code": code, "message": message });
        let more = more.as_object().unwrap().clone();
        problem.as_object_mut().unwrap().extend(more);
        json!({ "error": problem })
    };
    let limits = |status: u16, answer: Value| async move {
        let node = Stub::answering(move |_, _| (status, answer.clone())).await;
        let client = Client::connect(&[&node.url], KEY, tries(1)).unwrap();
        let told = client.limits().await;
        assert_eq!(node.asked("/v1/limits"), 1);
        told
    };
    let admins_only = "only an admin key may do this";
    // As a release before the route answers an admin key, and a tenant's;
    // and as one since would, were the route taken out.
    for (status, answer) in [
        (404, answered("not_found", "no such route", json!({}))),
        (403, answered("forbidden", admins_only, json!({}))),
        (
            404,
            answered("not_found", "no such route", json!({ "missing": "route" })),
        ),
    ] {
        let told = limits(status, answer.clone()).await;
        assert_eq!(told.unwrap(), None, "{answer}");
    }
    // Nothing else is a node with none to tell: least of all anything
    // else that is forbidden.
    for (status, answer, code) in [
        (
            401,
            answered("unauthorized", "a valid API key is required", json!({})),
            Some(Code::Unauthorized),
        ),
        (
            403,
            answered("forbidden", "this key may not read limits", json!({})),
            Some(Code::Forbidden),
        ),
        (
            403,
            answered("forbidden", admins_only, json!({ "missing": "tenant" })),
            Some(Code::Forbidden),
        ),
        (403, json!("<html>Forbidden</html>"), None),
        (
            404,
            answered(
                "not_found",
                "tenant acme does not exist",
                json!({ "missing": "tenant" }),
            ),
            Some(Code::NotFound),
        ),
        (
            503,
            answered("unavailable", "not now", json!({})),
            Some(Code::Unavailable),
        ),
        (
            500,
            answered("internal", "the node failed", json!({})),
            Some(Code::Internal),
        ),
    ] {
        let failed = limits(status, answer.clone()).await.unwrap_err();
        assert_eq!(failed.code(), code, "{answer}");
    }
}

#[tokio::test]
async fn a_write_no_node_can_embed_is_asked_of_each_address_once_and_says_where_the_fault_lies() {
    let cannot = || {
        let refusal = json!({ "error": {
            "code": "model_unavailable", "message": "stand-in", "reason": "setup",
        } });
        Stub::answering(move |_, _| (501, refusal.clone()))
    };
    let (first, second) = (cannot().await, cannot().await);
    let client = Client::connect(&[&first.url, &second.url], KEY, tries(4)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let fox = content("fox", 1, None);
    let failed = tokio::time::timeout(Duration::from_secs(30), notes.put(oid(1), &fox))
        .await
        .expect("failed with no wait")
        .unwrap_err();
    assert!(failed.is_model_unavailable(), "{failed}");
    assert!(!failed.is_unknown_outcome());
    assert_eq!(failed.reason(), Some(Reason::Setup));
    assert_eq!((first.asked("acme"), second.asked("acme")), (1, 1));

    let stored = notes
        .store_all([(oid(1), content("fox", 1, None))])
        .await
        .unwrap_err();
    assert!(
        matches!(stored, Error::Partial { stored: 0, .. }),
        "{stored}"
    );
    assert!(stored.is_model_unavailable());
    assert_eq!(
        stored.reason(),
        Some(Reason::Setup),
        "told of the objects not stored as of any request"
    );
    assert_eq!((first.asked("acme"), second.asked("acme")), (2, 2));

    // One address has no other to ask, however many tries it has.
    let alone = Client::connect(&[&first.url], KEY, tries(4)).unwrap();
    let notes = alone.tenant(&tenant("acme")).collection(&notes_named());
    let failed = tokio::time::timeout(Duration::from_secs(30), notes.put(oid(1), &fox))
        .await
        .expect("failed with no wait")
        .unwrap_err();
    assert!(failed.is_model_unavailable(), "{failed}");
    assert_eq!(first.asked("acme"), 3);

    // A read of the same nodes is another matter: each embeds for itself.
    let client = Client::connect(&[&first.url, &second.url], KEY, tries(1)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let failed = notes.count(None).await.unwrap_err();
    assert!(failed.is_model_unavailable());
    assert_eq!((first.asked("count"), second.asked("count")), (1, 1));
}

#[tokio::test]
async fn a_write_one_node_cannot_embed_is_made_by_another_address() {
    let written = || {
        (
            200,
            json!({ "incarnation": 3, "position": 7, "outcomes": [{ "outcome": "applied" }] }),
        )
    };
    let (unable, _) = modelless(written()).await;
    let able = Stub::answering(move |_, _| written()).await;
    // One try: the other address costs none.
    let client = Client::connect(&[&unable.url, &able.url], KEY, tries(1)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let fox = content("fox", 1, None);
    notes.put(oid(1), &fox).await.unwrap();
    notes.put(oid(2), &fox).await.unwrap();
    assert_eq!(
        (unable.asked("acme"), able.asked("acme")),
        (1, 2),
        "and the address that could is asked first from then on"
    );
}

/// A stand-in node that cannot use the model, or answers as `otherwise`
/// says once it is told it can.
async fn modelless(otherwise: (u16, Value)) -> (Stub, Arc<std::sync::atomic::AtomicBool>) {
    let able = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let asked = able.clone();
    let stub = Stub::answering(move |_, _| match asked.load(Ordering::SeqCst) {
        true => otherwise.clone(),
        false => (501, failure("model_unavailable")),
    })
    .await;
    (stub, able)
}

#[tokio::test]
async fn a_request_one_node_cannot_do_as_it_is_set_up_is_asked_of_each_other_node_once() {
    let found = || (200, json!({ "collections": [] }));
    let (unable, _) = modelless(found()).await;
    let (other, _) = modelless(found()).await;
    let able = Stub::answering(move |_, _| found()).await;
    let ask = |client: &Client| {
        let acme = client.tenant(&tenant("acme"));
        async move { acme.collections().await.map(|_| ()) }
    };

    // One try, and a wait that would never end: the other nodes are asked
    // at once, for nothing but the first's being unable.
    let nodes = [unable.url.as_str(), other.url.as_str(), able.url.as_str()];
    let client = Client::connect(&nodes, KEY, tries(1)).unwrap();
    tokio::time::timeout(Duration::from_secs(30), ask(&client))
        .await
        .expect("no wait before another node is asked")
        .unwrap();
    ask(&client).await.unwrap();
    assert_eq!(
        (
            unable.asked("acme"),
            other.asked("acme"),
            able.asked("acme")
        ),
        (1, 1, 2),
        "and the node that could is asked first from then on"
    );

    // Once every address has said so, the tries are spent as on any
    // failure that may pass: behind an address there may be another node.
    let client = Client::connect(&[&unable.url, &other.url], KEY, quick(3)).unwrap();
    let before = (unable.asked("acme"), other.asked("acme"));
    let failed = ask(&client).await.unwrap_err();
    assert!(failed.is_model_unavailable(), "{failed}");
    assert!(!failed.is_unknown_outcome());
    assert_eq!(
        (unable.asked("acme"), other.asked("acme")),
        (before.0 + 2, before.1 + 2),
        "one send more than there are tries, for two addresses"
    );

    let alone = Client::connect(&[&unable.url], KEY, quick(4)).unwrap();
    assert!(ask(&alone).await.unwrap_err().is_model_unavailable());
    assert_eq!(
        unable.asked("acme"),
        before.0 + 2 + 4,
        "one address is asked as often as there are tries"
    );
}

#[tokio::test]
async fn one_address_with_a_node_behind_it_that_can_answers_on_a_later_try() {
    // A load balancer in front of two nodes, one of which cannot use the
    // model: every other request reaches it.
    let sent = Arc::new(AtomicUsize::new(0));
    let counted = sent.clone();
    let balancer = Stub::answering(
        move |_, _| match counted.fetch_add(1, Ordering::SeqCst) % 2 {
            0 => (501, failure("model_unavailable")),
            _ => (200, json!({ "collections": [] })),
        },
    )
    .await;
    let options = tries(4).backoff(Duration::from_millis(300));
    let client = Client::connect(&[&balancer.url], KEY, options).unwrap();
    let acme = client.tenant(&tenant("acme"));
    let started = Instant::now();
    acme.collections().await.unwrap();
    assert_eq!(balancer.asked("acme"), 2);
    assert!(
        started.elapsed() >= Duration::from_millis(300),
        "after the wait any other try has: {:?}",
        started.elapsed()
    );

    // With only the node that cannot behind it, the request fails once
    // its tries are spent, and says how.
    let (unable, _) = modelless((200, json!(null))).await;
    let client = Client::connect(&[&unable.url], KEY, quick(4)).unwrap();
    let failed = client
        .tenant(&tenant("acme"))
        .collections()
        .await
        .unwrap_err();
    assert!(failed.is_model_unavailable(), "{failed}");
    assert_eq!(unable.asked("acme"), 4);
}

/// A write to a node that cannot embed it, then to one that fails it as
/// `status` and `code` say.
async fn written_past_an_address_that_fails(status: u16, code: &'static str) {
    let (unable, _) = modelless((200, json!(null))).await;
    let other = Stub::answering(move |_, _| (status, failure(code))).await;
    let client = Client::connect(&[&unable.url, &other.url], KEY, quick(4)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let failed = notes
        .put(oid(1), &content("fox", 1, None))
        .await
        .unwrap_err();
    assert!(failed.is_model_unavailable(), "{code}: {failed}");
    assert_eq!(failed.is_unknown_outcome(), code == "uncertain", "{code}");
    assert_eq!(
        (unable.asked("acme"), other.asked("acme")),
        (1, 1),
        "{code}"
    );
}

#[tokio::test]
async fn the_model_is_still_told_past_an_unavailable_address() {
    written_past_an_address_that_fails(503, "unavailable").await;
}

#[tokio::test]
async fn the_model_is_still_told_past_an_address_that_does_not_serve_the_tenant() {
    written_past_an_address_that_fails(421, "not_served_here").await;
}

#[tokio::test]
async fn the_model_is_still_told_past_an_address_that_leaves_the_write_in_doubt() {
    written_past_an_address_that_fails(503, "uncertain").await;
}

#[tokio::test]
async fn a_patient_client_waits_out_nothing_once_a_node_cannot_embed_the_write() {
    let (unable, _) = modelless((200, json!(null))).await;
    let other = Stub::answering(|_, _| (429, failure("limited"))).await;
    let options = quick(4).turned_away_for(Duration::from_secs(30));
    let client = Client::connect(&[&unable.url, &other.url], KEY, options).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let failed = notes
        .put(oid(1), &content("fox", 1, None))
        .await
        .unwrap_err();
    assert!(failed.is_model_unavailable(), "{failed}");
    assert_eq!((unable.asked("acme"), other.asked("acme")), (1, 1));
    assert_eq!(client.times_waited(), 0);
}

#[tokio::test]
async fn a_strong_client_asks_for_every_read_to_be_strong() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    let router = axum::Router::new().fallback(move |headers: axum::http::HeaderMap| {
        let header = headers.get("x-vellev-consistency");
        seen.lock()
            .unwrap()
            .push(header.map(|value| value.to_str().unwrap().to_string()));
        async { axum::Json(json!({ "collections": [] })) }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = Client::connect(&[&url], KEY, tries(1)).unwrap();
    let acme = client.tenant(&tenant("acme"));
    acme.strong().collections().await.unwrap();
    acme.collections().await.unwrap();
    assert_eq!(*asked.lock().unwrap(), [Some("strong".to_string()), None]);
}

#[tokio::test]
async fn a_patient_client_waits_out_a_node_that_turns_it_away_and_an_ordinary_one_does_not() {
    // Turned away three times, a second apart, then taken.
    let taking = || async {
        let sent = AtomicUsize::new(0);
        Stub::answering(move |_, _| match sent.fetch_add(1, Ordering::SeqCst) {
            0..=2 => (429, failure("limited")),
            _ => (
                200,
                json!({ "incarnation": 3, "position": 7, "outcomes": [{ "outcome": "applied" }] }),
            ),
        })
        .await
    };
    let fox = content("fox", 1, None);

    let node = taking().await;
    let client = Client::connect(&[&node.url], KEY, quick(2)).unwrap();
    let acme = client.tenant(&tenant("acme"));
    let failed = acme.collection(&notes_named()).put(oid(1), &fox).await;
    assert!(matches!(failed, Err(Error::Limited { .. })), "{failed:?}");
    assert_eq!(node.asked("acme"), 2, "the tries, and no more");

    let node = taking().await;
    let client = Client::connect(&[&node.url], KEY, quick(1)).unwrap();
    let acme = client.tenant(&tenant("acme"));
    let notes = acme.patient(Duration::from_secs(30));
    notes
        .collection(&notes_named())
        .put(oid(1), &fox)
        .await
        .unwrap();
    assert_eq!(node.asked("acme"), 4);

    // A time that runs out ends the request, however many tries are left.
    let node = Stub::answering(|_, _| (429, failure("limited"))).await;
    let options = quick(10).turned_away_for(Duration::from_millis(1500));
    let client = Client::connect(&[&node.url], KEY, options).unwrap();
    let acme = client.tenant(&tenant("acme"));
    let failed = acme.collection(&notes_named()).put(oid(1), &fox).await;
    assert!(matches!(failed, Err(Error::Limited { .. })), "{failed:?}");
    assert_eq!(node.asked("acme"), 3);
}

#[tokio::test]
async fn a_patient_client_waits_as_long_as_it_is_told_and_through_other_failures() {
    let applied =
        json!({ "incarnation": 3, "position": 7, "outcomes": [{ "outcome": "applied" }] });
    let sent = Arc::new(AtomicUsize::new(0));
    let router = axum::Router::new().fallback(move || {
        let (nth, applied) = (sent.fetch_add(1, Ordering::SeqCst), applied.clone());
        async move {
            match nth {
                0 => (
                    Answered::TOO_MANY_REQUESTS,
                    [("retry-after", "2")],
                    axum::Json(failure("limited")),
                )
                    .into_response(),
                1..=3 => (
                    Answered::SERVICE_UNAVAILABLE,
                    axum::Json(failure("unavailable")),
                )
                    .into_response(),
                _ => axum::Json(applied).into_response(),
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let options = quick(2).turned_away_for(Duration::from_secs(30));
    let client = Client::connect(&[&url], KEY, options).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let started = Instant::now();
    notes.put(oid(1), &content("fox", 1, None)).await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_secs(2),
        "as long as told"
    );
    assert_eq!(
        client.times_waited(),
        4,
        "the turning away and the failures"
    );
}

/// A hybrid search's answer by the words alone, for the reason given.
fn by_words(degraded_by: &str) -> (u16, Value) {
    (
        200,
        json!({ "results": [], "degraded": true, "degraded_by": degraded_by }),
    )
}

/// A hybrid search for foxes through `client`.
async fn foxes(client: &Client) -> vellev_client::Result<vellev_api::Results> {
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let asked = Hybrid::new("fox", 5);
    // Nothing here is to wait: a search that does has gone wrong.
    tokio::time::timeout(Duration::from_secs(30), notes.hybrid(&asked))
        .await
        .expect("a search answered without the waits a failure has")
}

#[tokio::test]
async fn a_search_answered_by_the_words_alone_is_given_at_once_unless_an_address_not_yet_asked_does_better(
) {
    let cannot = || Stub::answering(|_, _| by_words("model_unavailable"));
    let full = Stub::answering(|_, _| (200, json!({ "results": [] }))).await;
    let later = Stub::answering(|_, _| by_words("unavailable")).await;
    let by_the_words = |found: &vellev_api::Results| {
        assert_eq!(
            (found.degraded, found.degraded_by),
            (true, Some(Code::ModelUnavailable))
        );
    };

    // One address: its answer is the answer, there and then, whatever
    // tries and waits a failure would have had.
    let alone = cannot().await;
    let client = Client::connect(&[&alone.url], KEY, tries(4)).unwrap();
    by_the_words(&foxes(&client).await.unwrap());
    assert_eq!(alone.asked("hybrid"), 1);

    // Several: each other address is asked once, at once, and the first
    // whole answer is the answer, which the client then asks first.
    let (first, second) = (cannot().await, cannot().await);
    let nodes = [first.url.as_str(), second.url.as_str(), full.url.as_str()];
    let client = Client::connect(&nodes, KEY, tries(1)).unwrap();
    let found = foxes(&client).await.unwrap();
    assert_eq!((found.degraded, found.degraded_by), (false, None));
    foxes(&client).await.unwrap();
    assert_eq!(
        (
            first.asked("hybrid"),
            second.asked("hybrid"),
            full.asked("hybrid")
        ),
        (1, 1, 2)
    );

    // Where none does better, the answer by the words is the answer,
    // not a failure, whatever the others said; and none is asked twice.
    for (status, said) in [
        (503, failure("unavailable")),
        (404, failure("not_found")),
        (501, failure("model_unavailable")),
        (429, failure("limited")),
        (200, by_words("model_unavailable").1),
    ] {
        let first = cannot().await;
        let answer = said.clone();
        let other = Stub::answering(move |_, _| (status, answer.clone())).await;
        let third = cannot().await;
        let nodes = [first.url.as_str(), other.url.as_str(), third.url.as_str()];
        let client = Client::connect(&nodes, KEY, tries(4)).unwrap();
        by_the_words(&foxes(&client).await.unwrap());
        assert_eq!(
            (
                first.asked("hybrid"),
                other.asked("hybrid"),
                third.asked("hybrid")
            ),
            (1, 1, 1),
            "{said}"
        );
    }

    // An address that failed before the answer came is not asked again.
    let away = Stub::answering(|_, _| (503, failure("unavailable"))).await;
    let first = cannot().await;
    let before = full.asked("hybrid");
    let nodes = [away.url.as_str(), first.url.as_str(), full.url.as_str()];
    let client = Client::connect(&nodes, KEY, tries(4)).unwrap();
    let found = foxes(&client).await.unwrap();
    assert_eq!((found.degraded, found.degraded_by), (false, None));
    assert_eq!(
        (
            away.asked("hybrid"),
            first.asked("hybrid"),
            full.asked("hybrid") - before
        ),
        (1, 1, 1)
    );

    // A text that may be embedded later is not worth another address now.
    let before = full.asked("hybrid");
    let client = Client::connect(&[&later.url, &full.url], KEY, tries(3)).unwrap();
    let found = foxes(&client).await.unwrap();
    assert_eq!(found.degraded_by, Some(Code::Unavailable));
    assert_eq!(
        (later.asked("hybrid"), full.asked("hybrid") - before),
        (1, 0)
    );
}

#[tokio::test]
async fn an_address_that_never_answers_does_not_keep_back_the_answer_in_hand() {
    let cannot = Stub::answering(|_, _| by_words("model_unavailable")).await;
    let silent = axum::Router::new().fallback(std::future::pending::<()>);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hung = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, silent).await.unwrap() });

    // Each try may take a minute; the answer in hand waits two seconds,
    // unless the client says otherwise.
    let options = tries(4).timeout(Duration::from_secs(60));
    let client = Client::connect(&[&cannot.url, &hung], KEY, options).unwrap();
    let started = Instant::now();
    let found = foxes(&client).await.unwrap();
    assert_eq!(found.degraded_by, Some(Code::ModelUnavailable));
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(1_900) && took < Duration::from_secs(10),
        "the other address was given two seconds, not its minute: {took:?}"
    );
    assert_eq!(cannot.asked("hybrid"), 1);

    let brief = tries(4)
        .timeout(Duration::from_secs(60))
        .better_within(Duration::from_millis(200));
    let client = Client::connect(&[&cannot.url, &hung], KEY, brief).unwrap();
    let started = Instant::now();
    foxes(&client).await.unwrap();
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(190) && took < Duration::from_millis(1_500),
        "as long as the client gives, and no longer: {took:?}"
    );

    // Given no time at all, no other address has time to better it.
    let at_once = tries(4)
        .timeout(Duration::from_secs(60))
        .better_within(Duration::ZERO);
    let client = Client::connect(&[&cannot.url, &hung], KEY, at_once).unwrap();
    let started = Instant::now();
    let found = foxes(&client).await.unwrap();
    assert_eq!(found.degraded_by, Some(Code::ModelUnavailable));
    assert!(started.elapsed() < Duration::from_millis(150));
}

#[tokio::test]
async fn an_answer_by_the_words_alone_does_not_teach_the_client_which_node_to_ask_first() {
    // One node lists collections and cannot embed; the other is the
    // other way about.
    let lists = Stub::answering(|_, path| match path.ends_with("/hybrid") {
        true => (503, failure("unavailable")),
        false => (200, json!({ "collections": [] })),
    })
    .await;
    let ranks = Stub::answering(|_, path| match path.ends_with("/hybrid") {
        true => by_words("model_unavailable"),
        false => (503, failure("unavailable")),
    })
    .await;
    let client = Client::connect(&[&ranks.url, &lists.url], KEY, quick(3)).unwrap();
    let acme = client.tenant(&tenant("acme"));
    acme.collections().await.unwrap();
    assert_eq!((ranks.asked("GET "), lists.asked("GET ")), (1, 1));
    let found = foxes(&client).await.unwrap();
    assert_eq!(found.degraded_by, Some(Code::ModelUnavailable));
    acme.collections().await.unwrap();
    assert_eq!(
        (ranks.asked("GET "), lists.asked("GET ")),
        (1, 2),
        "the node that listed is still the one asked first"
    );
}

#[tokio::test]
async fn a_node_that_cannot_is_left_out_while_the_others_are_tried_again() {
    let (unable, _) = modelless((200, json!(null))).await;
    let away = Stub::answering(|_, _| (503, failure("unavailable"))).await;
    let client = Client::connect(&[&unable.url, &away.url], KEY, quick(3)).unwrap();
    let failed = client.tenant(&tenant("acme")).collections().await;
    assert_eq!(failed.unwrap_err().code(), Some(Code::Unavailable));
    assert_eq!(
        (unable.asked("acme"), away.asked("acme")),
        (1, 3),
        "every try is spent on the node that may yet answer"
    );

    // The other way about: away first, then unable, then away again.
    let (unable, _) = modelless((200, json!(null))).await;
    let away = Stub::answering(|_, _| (503, failure("unavailable"))).await;
    let client = Client::connect(&[&away.url, &unable.url], KEY, quick(3)).unwrap();
    let failed = client.tenant(&tenant("acme")).collections().await;
    assert_eq!(failed.unwrap_err().code(), Some(Code::Unavailable));
    assert_eq!((unable.asked("acme"), away.asked("acme")), (1, 3));
}

#[tokio::test]
async fn a_search_a_node_cannot_embed_for_is_answered_by_one_that_can() {
    let url = keyed_embedding_server("sk-right-0123456789abcdef").await;
    let cluster = Cluster::new();
    let right = cluster
        .serve_embedding_keyed(&url, "sk-right-0123456789abcdef")
        .await;
    let wrong = cluster
        .serve_embedding_keyed(&url, "sk-wrong-0123456789abcdef")
        .await;
    let embedding = json!({
        "provider": "http",
        "api": "openai",
        "url": url,
        "model": "stand-in",
        "dimensions": 2,
        "properties": ["title"],
    });
    right.with_notes(embedding).await;
    // Asked of the node set up wrong first, with one try and no waiting.
    let client = Client::connect(&[&wrong.url, &right.url], KEY, tries(1)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let fox = Content::new(json!({ "title": "a red fox" }).as_object().unwrap().clone());
    notes.put(oid(1), &fox).await.unwrap();
    let nearest = Nearest::to_text("a red fox", 1).vectors(true);
    let found = notes.nearest(&nearest).await.unwrap();
    assert_eq!(found.results[0].object.vector, Some(vec![9.0, 3.0]));

    let hybrid = Hybrid::new("a red fox", 1);
    // A client that has yet to learn which node can: it asks the node set
    // up wrong first, and goes on past its answer by the words alone.
    let fresh = Client::connect(&[&wrong.url, &right.url], KEY, tries(1)).unwrap();
    let fresh = fresh.tenant(&tenant("acme")).collection(&notes_named());
    let fused = fresh.hybrid(&hybrid).await.unwrap();
    assert_eq!((fused.degraded, fused.degraded_by), (false, None));
    assert!(fused.results[0].distance.is_some(), "ranked by meaning too");

    // With no node set up right, the search fails once its tries are
    // spent, and says how and where the fault lies; a hybrid search is
    // answered by the words alone.
    // The node set up right gives the tenant up as it stops: while it held
    // it, the other sent the search on to it (DW-669).
    right.node.shutdown().await;
    let only_wrong = Client::connect(&[&wrong.url], KEY, quick(3)).unwrap();
    let notes = only_wrong
        .tenant(&tenant("acme"))
        .collection(&notes_named());
    let failed = notes.nearest(&nearest).await.unwrap_err();
    assert!(failed.is_model_unavailable(), "{failed}");
    assert_eq!(failed.reason(), Some(Reason::Setup));
    let by_words = notes.hybrid(&hybrid).await.unwrap();
    assert_eq!(
        (by_words.degraded, by_words.degraded_by),
        (true, Some(Code::ModelUnavailable))
    );
    assert!(by_words.results[0].distance.is_none());
}

/// A node of 0.1 ignores a query it does not know on a `DELETE`, and
/// would delete whatever the condition; it refuses a change it does not
/// know, 400 `invalid`, its `Change` being `deny_unknown_fields` and its
/// delete having `collection` and `id` alone. So the client sends a
/// conditional delete as a batch, and against such a node is refused
/// rather than obeyed: here against a stand-in that answers as 0.1 does.
#[tokio::test]
async fn a_conditional_delete_goes_as_a_change_a_node_of_0_1_refuses_rather_than_ignores() {
    use axum::body::to_bytes;
    use axum::extract::Request;
    let deletes = Arc::new(Mutex::new(0usize));
    let posts = Arc::new(Mutex::new(Vec::<String>::new()));
    let (deleted, posted) = (deletes.clone(), posts.clone());
    let applied =
        || json!({ "incarnation": 1, "position": 2, "outcomes": [{ "outcome": "applied" }] });
    let router = axum::Router::new().fallback(move |request: Request| {
        let (deleted, posted) = (deleted.clone(), posted.clone());
        async move {
            let method = request.method().clone();
            let path = request.uri().path().to_string();
            let body = to_bytes(request.into_body(), usize::MAX).await.unwrap();
            if method == Asked::DELETE {
                *deleted.lock().unwrap() += 1;
                return (Answered::OK, axum::Json(applied())).into_response();
            }
            if method == Asked::POST && path.ends_with("/changes") {
                posted
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&body).into_owned());
                #[derive(serde::Deserialize)]
                #[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
                #[allow(dead_code)]
                enum OldChange {
                    Delete { collection: String, id: uuid::Uuid },
                }
                #[derive(serde::Deserialize)]
                #[serde(deny_unknown_fields)]
                #[allow(dead_code)]
                struct OldBatch {
                    changes: Vec<OldChange>,
                }
                return match serde_json::from_slice::<OldBatch>(&body) {
                    Ok(_) => (Answered::OK, axum::Json(applied())).into_response(),
                    Err(error) => {
                        let message = format!("Failed to deserialize the JSON body: {error}");
                        let refused = json!({ "error": { "code": "invalid", "message": message } });
                        (Answered::BAD_REQUEST, axum::Json(refused)).into_response()
                    }
                };
            }
            (Answered::NOT_FOUND, axum::Json(failure("not_found"))).into_response()
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = Client::connect(&[&url], KEY, quick(3)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let at = "0123456789abcdef0123456789abcdef".parse().unwrap();
    let refused = notes.delete_if_version(oid(1), at).await.unwrap_err();
    assert!(
        matches!(&refused, Error::Api { status, code: Code::Invalid, .. } if status.as_u16() == 400),
        "{refused:?}"
    );
    assert_eq!(refused.code(), Some(Code::Invalid));
    assert!(!refused.is_unknown_outcome(), "final, not uncertain");
    assert_eq!(*deletes.lock().unwrap(), 0, "nothing deleted");
    let sent = posts.lock().unwrap().clone();
    assert_eq!(sent.len(), 1, "one try: a 400 is final");
    assert!(
        sent[0].contains("\"only_if_version\":\"0123456789abcdef0123456789abcdef\""),
        "{sent:?}"
    );
    assert!(sent[0].contains("\"op\":\"delete\""), "{sent:?}");
    // A plain delete still goes as a DELETE and is made.
    let made = notes.delete(oid(1)).await.unwrap();
    assert_eq!(made.outcomes, vec![Outcome::Applied]);
    assert_eq!(*deletes.lock().unwrap(), 1);
    assert_eq!(posts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_node_that_does_not_serve_the_tenant_is_not_asked_again_and_a_read_goes_elsewhere() {
    let misdirected = || (421, failure("not_served_here"));
    let elsewhere = Stub::answering(move |_, _| misdirected()).await;
    let serving = Stub::answering(|_, _| (200, json!({ "collections": [] }))).await;

    // A write is refused at the first node, once, and nothing was done.
    let client = Client::connect(&[&elsewhere.url, &serving.url], KEY, tries(4)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let failed = tokio::time::timeout(
        Duration::from_secs(30),
        notes.put(oid(1), &content("fox", 1, None)),
    )
    .await
    .expect("failed at once, with no wait")
    .unwrap_err();
    assert_eq!(failed.code(), Some(Code::NotServedHere), "{failed}");
    assert!(!failed.is_unknown_outcome());
    assert_eq!((elsewhere.asked("acme"), serving.asked("acme")), (1, 0));

    // A read is asked of the next node at once, which serves it.
    let acme = client.tenant(&tenant("acme"));
    tokio::time::timeout(Duration::from_secs(30), acme.collections())
        .await
        .expect("no wait before another node is asked")
        .unwrap();
    assert_eq!((elsewhere.asked("acme"), serving.asked("acme")), (2, 1));
}

#[tokio::test]
async fn a_write_too_large_to_hold_is_sent_once_and_to_one_node() {
    let large = || (413, failure("too_large"));
    let first = Stub::answering(move |_, _| large()).await;
    let second = Stub::answering(move |_, _| large()).await;
    let client = Client::connect(&[&first.url, &second.url], KEY, tries(4)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let failed = tokio::time::timeout(
        Duration::from_secs(30),
        notes.put(oid(1), &content("fox", 1, None)),
    )
    .await
    .expect("failed at once, with no wait")
    .unwrap_err();
    assert_eq!(failed.code(), Some(Code::TooLarge), "{failed}");
    assert!(!failed.is_unknown_outcome());
    assert_eq!((first.asked("acme"), second.asked("acme")), (1, 0));
}

/// A write past its tenant's share of a node is past it however often it is
/// sent (DW-1052).
#[tokio::test]
async fn a_write_past_its_tenants_share_is_sent_once_and_to_one_node() {
    let over = || (507, failure("over_capacity"));
    let first = Stub::answering(move |_, _| over()).await;
    let second = Stub::answering(move |_, _| over()).await;
    let client = Client::connect(&[&first.url, &second.url], KEY, tries(4)).unwrap();
    let notes = client.tenant(&tenant("acme")).collection(&notes_named());
    let failed = tokio::time::timeout(
        Duration::from_secs(30),
        notes.put(oid(1), &content("fox", 1, None)),
    )
    .await
    .expect("failed at once, with no wait")
    .unwrap_err();
    assert_eq!(failed.code(), Some(Code::OverCapacity), "{failed}");
    assert!(!failed.is_unknown_outcome());
    assert_eq!((first.asked("acme"), second.asked("acme")), (1, 0));
}

#[tokio::test]
async fn a_read_no_address_serves_fails_after_one_request_to_each() {
    let misdirected = || (421, failure("not_served_here"));
    let only = Stub::answering(move |_, _| misdirected()).await;
    let client = Client::connect(&[&only.url], KEY, tries(4)).unwrap();
    let failed = tokio::time::timeout(
        Duration::from_secs(30),
        client.tenant(&tenant("acme")).collections(),
    )
    .await
    .expect("failed at once, with no wait")
    .unwrap_err();
    assert_eq!(failed.code(), Some(Code::NotServedHere), "{failed}");
    assert_eq!(only.asked("acme"), 1, "one address, one request");

    let first = Stub::answering(move |_, _| misdirected()).await;
    let second = Stub::answering(move |_, _| misdirected()).await;
    let client = Client::connect(&[&first.url, &second.url], KEY, tries(4)).unwrap();
    let failed = client
        .tenant(&tenant("acme"))
        .collections()
        .await
        .unwrap_err();
    assert_eq!(failed.code(), Some(Code::NotServedHere), "{failed}");
    assert_eq!((first.asked("acme"), second.asked("acme")), (1, 1));
}

/// Answers the first try of each tenant's change as one that may have been
/// carried out, and every later one as `then` names the tenant for.
async fn unsure_then(then: fn(&Asked, &str) -> (u16, Value)) -> Stub {
    let tried = Mutex::new(std::collections::HashSet::new());
    Stub::answering(move |method, path| {
        if tried.lock().unwrap().insert(path.to_string()) {
            (503, failure("uncertain"))
        } else {
            then(method, path)
        }
    })
    .await
}

#[tokio::test]
async fn a_change_an_earlier_try_may_have_made_is_not_told_as_without_effect() {
    let stub = unsure_then(by_tenant).await;
    let client = Client::connect(&[&stub.url], KEY, quick(2)).unwrap();
    // What the last try was answered, which alone says the change had no
    // effect.
    for (name, code) in [
        ("away", Some(Code::Unavailable)),
        ("clash", Some(Code::Conflict)),
        ("locked", Some(Code::Unauthorized)),
        ("modelless", Some(Code::ModelUnavailable)),
        ("newer", Some(Code::Unknown)),
    ] {
        let failed = client
            .tenant(&tenant(name))
            .apply(increment())
            .await
            .unwrap_err();
        assert_eq!(stub.asked(&format!("/tenants/{name}/")), 2, "{name}");
        assert!(failed.is_unknown_outcome(), "{name}: {failed}");
        assert_eq!(failed.code(), code, "{name}: the last answer is still told");
    }

    // A backup is named too, and ended by the same last answer.
    let failed = client
        .tenant(&tenant("clash-backup"))
        .back_up()
        .await
        .unwrap_err();
    assert!(failed.is_unknown_outcome(), "{failed}");

    // Nor is one that is part of many.
    let failed = client
        .tenant(&tenant("clash-many"))
        .collection(&notes_named())
        .store_all([(oid(1), content("fox", 1, None))])
        .await
        .unwrap_err();
    assert!(matches!(failed, Error::Partial { .. }), "{failed}");
    assert!(failed.is_unknown_outcome(), "{failed}");

    // A read makes nothing.
    let failed = client
        .tenant(&tenant("clash-read"))
        .collections()
        .await
        .unwrap_err();
    assert!(!failed.is_unknown_outcome(), "{failed}");
}

#[tokio::test]
async fn a_change_turned_away_after_a_try_that_may_have_made_it_has_an_unknown_outcome() {
    let stub = unsure_then(|_, _| (429, failure("limited"))).await;
    let client = Client::connect(&[&stub.url], KEY, quick(2)).unwrap();
    let failed = client
        .tenant(&tenant("acme"))
        .apply(increment())
        .await
        .unwrap_err();
    assert!(failed.is_unknown_outcome(), "{failed}");
    assert_eq!(failed.code(), Some(Code::Limited), "{failed}");
}

#[tokio::test]
async fn a_removal_tried_again_does_not_answer_that_there_was_nothing_to_remove() {
    let stub = unsure_then(by_tenant).await;
    let client = Client::connect(&[&stub.url], KEY, quick(2)).unwrap();
    let missing = client.tenant(&tenant("missing"));
    for failed in [
        missing.drop().await.unwrap_err(),
        missing.revoke_key(uuid::Uuid::nil()).await.unwrap_err(),
    ] {
        assert!(failed.is_unknown_outcome(), "{failed}");
        assert!(failed.is_not_found(), "{failed}");
    }
}

/// A large body refused before it is read reaches the caller as the 429,
/// and not as a connection broken under it: from the node asked, and from
/// the holder through a node that sends it on (VEL-203).
#[tokio::test]
async fn a_large_write_refused_unread_reaches_the_caller_as_a_429() {
    for sent_on in [false, true] {
        let cluster = Cluster::new().taking(16 << 20);
        let bounded = |settings: vellev_node::Settings| vellev_node::Settings {
            waiting_bytes: Some(64 << 20),
            ..settings
        };
        let first = cluster.serve_embedding_adjusted(&[], bounded).await;
        let second = cluster.serve_embedding_adjusted(&[], bounded).await;
        first.with_notes(supplied()).await;
        // What the tenant holds leaves no room in its share for the write.
        let _held = first
            .node
            .ledger()
            .unwrap()
            .take(&tenant("acme"), 14 << 20, true)
            .unwrap();
        let through = if sent_on { &second } else { &first };
        let client = Client::connect(&[&through.url], KEY, tries(1)).unwrap();
        let large = content(&"x".repeat(8 << 20), 1, Some([1.0, 0.0]));
        let acme = client.tenant(&tenant("acme"));
        let refused = acme
            .collection(&notes_named())
            .put(oid(1), &large)
            .await
            .unwrap_err();
        assert!(
            matches!(refused, Error::Limited { .. }),
            "sent on: {sent_on}: {refused:?}"
        );
    }
}

/// The notes' row, its title `bytes` long.
fn titled(bytes: usize) -> Value {
    json!({ "properties": { "title": "x".repeat(bytes), "n": 1 }, "vector": [1.0, 0.0] })
}

/// A write to be sent on, whose holder stops, is made here under the permit
/// it came with (VEL-203). The write is over its tenant's share of the
/// count, so it is taken only while the tenant holds nothing else: counted
/// a second time, it would be refused.
#[tokio::test]
async fn a_write_kept_here_after_all_is_counted_once() {
    let adjusted = |settings| vellev_node::Settings {
        waiting_bytes: Some(100 * 1024),
        ..settings
    };
    let made = |app: App| app.waiting_out_stops(NEVER, WAITING_ROOM);
    let handing = Handing::adjusted(Cluster::new(), adjusted, made).await;
    let (asked, peer) = (handing.asked, handing.peer);

    let write = asking(&peer, Method::PUT, &object(2), titled(40 * 1024));
    until("the first is asked", || asked.load(Ordering::SeqCst) == 1).await;
    handing.first.stop().await;
    let (status, _, body) = write.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(asked.load(Ordering::SeqCst), 1, "made here");
    assert_eq!(waits(&peer, "let_go"), Some(1.0));
    assert_eq!(peer.node.ledger().unwrap().held(), (0, 0));
}

/// What a write waited for its permit is taken from the time it has to be
/// sent on in (VEL-203). Takes as long as a node waits for the one it sent a
/// write on to.
#[tokio::test]
async fn a_wait_for_a_permit_comes_off_the_time_to_send_a_write_on() {
    // A holder reached at an address that takes what it is sent and says
    // nothing.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((mut socket, _)) = listener.accept().await {
            open.push(tokio::spawn(async move {
                let mut sink = tokio::io::sink();
                tokio::io::copy(&mut socket, &mut sink).await
            }));
        }
    });
    let cluster = Cluster::new().taking(1 << 20);
    let holder = cluster.serve_advertising(&url).await;
    holder.with_notes(supplied()).await;
    let adjusted = |settings| vellev_node::Settings {
        waiting_bytes: Some(4 << 20),
        ..settings
    };
    let peer = cluster.serve_made(adjusted, |app| app).await;
    let ledger = peer.node.ledger().unwrap();
    let full: Vec<_> = ["a", "b", "c", "d"]
        .map(|name| ledger.take(&tenant(name), 1 << 20, true).unwrap())
        .into();

    let began = Instant::now();
    let write = asking(&peer, Method::PUT, &object(1), titled(300 * 1024));
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!write.is_finished(), "it waits for its permit");
    let room = Instant::now();
    drop(full);
    let (status, _, body) = write.await.unwrap();
    let (took, since_room) = (began.elapsed(), room.elapsed());
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], "uncertain", "{body}");
    // 25 seconds to send it on in, the five it waited among them: with
    // those not taken off, it would have 25 from when there was room.
    assert!(
        took >= Duration::from_secs(24) && since_room < Duration::from_secs(25),
        "{took:?}, {since_room:?} of it with room"
    );
}

/// What the cluster's store holds of `acme`.
async fn kept_of_acme(cluster: &Cluster) -> Vec<vellev_storage::blobs::Listed> {
    let mut listed = cluster.blobs().list("acme/").await.unwrap();
    listed.sort_by(|one, other| one.key.cmp(&other.key));
    listed
}

/// Two writes share an open of their tenant, which is dropped before the
/// open ends, so the writer it makes is given up. Each keeps its permit
/// while that writer's release is unanswered, and is then refused, not made,
/// and gives its permit back.
#[tokio::test]
async fn a_write_whose_writer_is_given_up_as_it_opens_gives_its_permit_back() {
    let cluster = Cluster::new();
    let first = cluster.serve().await;
    first.with_notes(supplied()).await;
    first.stop().await;

    let holding = Holding::to(&cluster);
    let releasing = releasing::Releasing::to(&cluster);
    let node = cluster
        .through(holding.clone())
        .coordinated_through(releasing.clone())
        .serve_unstarted_with(|settings| vellev_node::Settings {
            waiting_bytes: Some(1 << 20),
            // The release stays held for as long as the test holds it.
            release_within: Duration::from_secs(60),
            ..settings
        })
        .await;
    let acme = tenant("acme");
    let ledger = node.node.ledger().unwrap();
    let before = kept_of_acme(&cluster).await;

    holding.fetches.arm("acme/");
    // Padded past what the write is reckoned to hold, so that its permit is
    // for its stated length.
    let lengths = [16 * 1024, 32 * 1024];
    let writes = [(1, lengths[0]), (2, lengths[1])].map(|(n, length)| {
        let url = format!("{}{}", node.url, object(n));
        let mut body = stored().to_string();
        body.push_str(&" ".repeat(length - body.len()));
        tokio::spawn(async move {
            let request = patient()
                .put(url)
                .bearer_auth(KEY)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
            let response = request.send().await.expect("the node answers");
            let status = response.status();
            (status, response.json::<Value>().await.unwrap())
        })
    });
    let both: usize = lengths.iter().sum();
    holding.fetches.held().await;
    // The open sizes its backlog before it marks its replay: those reads are
    // let go, and the replay's is the one held.
    while node.node.replay_marks() == 0 {
        holding.fetches.arm("acme/");
        holding.fetches.release();
        holding.fetches.held().await;
    }
    // On this one thread, a write that holds its permit has also gone on to
    // wait for the open.
    until("both writes hold their permits", || {
        ledger.held_by(&acme) == both
    })
    .await;
    assert_eq!(node.node.replay_marks(), 1);

    releasing.releases.arm("acme");
    assert!(node.node.drop_tenant(&acme).await.unwrap());
    holding.fetches.release();
    releasing.releases.held().await;
    assert_eq!(ledger.held_by(&acme), both);
    assert!(writes.iter().all(|write| !write.is_finished()));

    releasing.releases.release();
    for write in writes {
        let (status, body) = tokio::time::timeout(Duration::from_secs(30), write)
            .await
            .expect("the write is answered")
            .unwrap();
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(code(&body), "not_found", "{body}");
    }
    assert_eq!(kept_of_acme(&cluster).await, before, "nothing was written");
    assert_eq!(node.node.ledger().unwrap().held(), (0, 0));
}

/// A node that answers the first `unavailable` tries of anything `503`,
/// unavailable and with a `Retry-After` of nothing, saying to ask again
/// under the request the try named, as a node does a backup asked for under
/// a name while another is made, and then a backup. The names of the tries
/// are what it notes.
async fn busy_then_a_backup(unavailable: usize) -> (String, Arc<Mutex<Vec<Option<String>>>>) {
    busy_then_a_backup_saying(unavailable, true).await
}

/// As [`busy_then_a_backup`]; with `says_the_request` false, what it says
/// of why is no word of the request's name.
async fn busy_then_a_backup_saying(
    unavailable: usize,
    says_the_request: bool,
) -> (String, Arc<Mutex<Vec<Option<String>>>>) {
    let sent = Arc::new(AtomicUsize::new(0));
    let names = Arc::new(Mutex::new(Vec::new()));
    let noted = names.clone();
    let backup = serde_json::to_value(vellev_api::Backup::new(
        uuid::Uuid::from_u128(7),
        chrono::Utc::now(),
        9,
        1,
    ))
    .unwrap();
    let router = axum::Router::new().fallback(move |headers: axum::http::HeaderMap| {
        let nth = sent.fetch_add(1, Ordering::SeqCst);
        let name = headers
            .get(REQUEST)
            .map(|value| value.to_str().unwrap().to_string());
        noted.lock().unwrap().push(name.clone());
        let backup = backup.clone();
        async move {
            let said = match (says_the_request, name) {
                (true, Some(name)) => json!({ "error": {
                    "code": "unavailable",
                    "message": format!("being backed up already; ask again under request {name}"),
                } }),
                _ => failure("unavailable"),
            };
            match nth < unavailable {
                true => (
                    Answered::SERVICE_UNAVAILABLE,
                    [("retry-after", "0")],
                    axum::Json(said),
                )
                    .into_response(),
                false => (Answered::CREATED, axum::Json(backup)).into_response(),
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (url, names)
}

#[tokio::test]
async fn a_backup_told_to_ask_again_goes_on_asking_under_one_name_past_its_tries() {
    let (url, names) = busy_then_a_backup(6).await;
    let options = quick(2).backup_wait(Duration::from_secs(30));
    let client = Client::connect(&[&url], KEY, options).unwrap();
    let backup = client
        .tenant(&tenant("acme"))
        .back_up()
        .await
        .expect("asked again past its tries");
    assert_eq!(backup.id, uuid::Uuid::from_u128(7));

    let names = names.lock().unwrap();
    assert_eq!(names.len(), 7, "six told to ask again, then the backup");
    let first = names[0].clone().expect("the call names its backup");
    assert!(names.iter().all(|name| name.as_ref() == Some(&first)));
    assert!(first.parse::<vellev_core::RequestId>().is_ok(), "{first}");
}

#[tokio::test]
async fn each_call_of_back_up_names_its_own_backup() {
    let (url, names) = busy_then_a_backup(0).await;
    let client = Client::connect(&[&url], KEY, quick(2)).unwrap();
    let acme = client.tenant(&tenant("acme"));
    acme.back_up().await.unwrap();
    acme.back_up_choosing(&vellev_api::BackupRequest::default())
        .await
        .unwrap();
    let names = names.lock().unwrap();
    assert_eq!(names.len(), 2);
    assert!(
        names.iter().all(Option::is_some),
        "each call names its backup"
    );
    assert_ne!(names[0], names[1]);
}

#[tokio::test]
async fn a_backup_asked_for_under_the_callers_name_sends_that_name() {
    let (url, names) = busy_then_a_backup(2).await;
    let options = quick(2).backup_wait(Duration::from_secs(30));
    let client = Client::connect(&[&url], KEY, options).unwrap();
    let acme = client.tenant(&tenant("acme"));
    let name = vellev_core::RequestId::generate();
    acme.back_up_as(name).await.unwrap();
    acme.back_up_choosing_as(name, &vellev_api::BackupRequest::default())
        .await
        .unwrap();
    let names = names.lock().unwrap();
    assert_eq!(names.len(), 4);
    assert!(names
        .iter()
        .all(|sent| sent.as_deref() == Some(&*name.to_string())));
}

#[tokio::test]
async fn a_backup_not_allowed_to_wait_keeps_to_its_tries() {
    let (url, names) = busy_then_a_backup(usize::MAX).await;
    let options = quick(3).backup_wait(Duration::ZERO);
    let client = Client::connect(&[&url], KEY, options).unwrap();
    let failed = client.tenant(&tenant("acme")).back_up().await.unwrap_err();
    assert_eq!(failed.code(), Some(Code::Unavailable), "{failed}");
    assert_eq!(names.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_backup_still_told_to_ask_again_when_its_time_is_up_ends_with_that_answer() {
    let (url, names) = busy_then_a_backup(usize::MAX).await;
    let options = quick(2).backup_wait(Duration::from_millis(100));
    let client = Client::connect(&[&url], KEY, options).unwrap();
    let started = Instant::now();
    let failed = client.tenant(&tenant("acme")).back_up().await.unwrap_err();
    assert_eq!(failed.code(), Some(Code::Unavailable), "{failed}");
    assert!(started.elapsed() >= Duration::from_millis(100));
    assert!(names.lock().unwrap().len() > 2, "more than its tries");
}

/// The time to ask again is a backup's: a write told the same keeps its
/// tries, whatever the client would wait for a backup.
#[tokio::test]
async fn no_other_request_waits_as_a_backup_does() {
    let (url, names) = busy_then_a_backup(usize::MAX).await;
    let options = quick(3).backup_wait(Duration::from_secs(30));
    let client = Client::connect(&[&url], KEY, options).unwrap();
    let failed = client
        .tenant(&tenant("acme"))
        .apply(increment())
        .await
        .unwrap_err();
    assert_eq!(failed.code(), Some(Code::Unavailable), "{failed}");
    assert_eq!(names.lock().unwrap().len(), 3);
}

/// A node that is unavailable for another reason, and says to ask again, is
/// not a backup to wait out: the backup keeps the tries of any request.
#[tokio::test]
async fn a_backup_told_to_ask_again_for_another_reason_keeps_its_tries() {
    let (url, names) = busy_then_a_backup_saying(usize::MAX, false).await;
    let options = quick(3).backup_wait(Duration::from_secs(30));
    let client = Client::connect(&[&url], KEY, options).unwrap();
    let failed = client.tenant(&tenant("acme")).back_up().await.unwrap_err();
    assert_eq!(failed.code(), Some(Code::Unavailable), "{failed}");
    assert_eq!(
        names.lock().unwrap().len(),
        3,
        "another reason keeps the tries"
    );
}
