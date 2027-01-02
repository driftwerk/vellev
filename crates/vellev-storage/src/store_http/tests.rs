//! The rules of DW-1113's pool, shares and bulk delete, against a stand-in
//! store on loopback, in plain HTTP.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use object_store::aws::AmazonS3Builder;
use object_store::client::{HttpConnector, HttpRequest, HttpRequestBody};
use object_store::ClientOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use vellev_core::TenantId;

use super::{Permit, Pool, Share, Side, StoreConnector};
use crate::backups::{delete, Held};
use crate::blobs::{Blobs, CachedBlobs, ObjectBlobs};
use crate::StorageError;

/// The longest any wait of a test may take.
const SOON: Duration = Duration::from_secs(10);

/// What the stand-in was asked: `METHOD /path?query` and the body.
#[derive(Default)]
struct Stand {
    asked: Mutex<Vec<(String, String)>>,
    open: AtomicUsize,
    most_open: AtomicUsize,
    /// A request whose path names `held` waits for a permit of this.
    held: Option<Semaphore>,
    /// Answer a bulk delete with this status instead of 200.
    refuse_bulk: Option<u16>,
    /// A key a bulk delete's reply lists an error for.
    refused_key: Option<&'static str>,
    /// How many deletes, single or bulk, are answered 503 first.
    unavailable: AtomicUsize,
}

impl Stand {
    fn asked(&self) -> Vec<(String, String)> {
        self.asked.lock().unwrap().clone()
    }

    fn bulk(&self) -> usize {
        let asked = self.asked();
        asked
            .iter()
            .filter(|(line, _)| line.contains("?delete"))
            .count()
    }

    fn singles(&self) -> usize {
        let asked = self.asked();
        asked
            .iter()
            .filter(|(line, _)| line.starts_with("DELETE "))
            .count()
    }

    async fn serve(self: Arc<Self>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let stand = self.clone();
                tokio::spawn(async move {
                    stand.most_open.fetch_max(
                        stand.open.fetch_add(1, Ordering::SeqCst) + 1,
                        Ordering::SeqCst,
                    );
                    stand.answer(stream).await;
                    stand.open.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        host
    }

    /// Requests of one connection, one after another, until it closes.
    async fn answer(&self, mut stream: TcpStream) {
        let mut read = Vec::new();
        loop {
            let head = loop {
                if let Some(at) = read.windows(4).position(|w| w == b"\r\n\r\n") {
                    break at + 4;
                }
                if stream.read_buf(&mut read).await.unwrap_or(0) == 0 {
                    return;
                }
            };
            let text = String::from_utf8_lossy(&read[..head]).to_ascii_lowercase();
            let length: usize = text
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .map_or(0, |value| value.trim().parse().unwrap());
            while read.len() < head + length {
                if stream.read_buf(&mut read).await.unwrap_or(0) == 0 {
                    return;
                }
            }
            // Owned at once, so that nothing borrows `read` past here.
            let line = String::from_utf8_lossy(&read[..head])
                .lines()
                .next()
                .unwrap_or_default()
                .trim_end_matches(" HTTP/1.1")
                .to_string();
            let body = String::from_utf8_lossy(&read[head..head + length]).into_owned();
            read.drain(..head + length);
            self.asked.lock().unwrap().push((line.clone(), body));
            if let (true, Some(held)) = (line.contains("held"), &self.held) {
                held.acquire().await.unwrap().forget();
            }
            let reply = self.reply(&line);
            if stream.write_all(reply.as_bytes()).await.is_err() {
                return;
            }
        }
    }

    fn reply(&self, line: &str) -> String {
        let delete = line.contains("?delete") || line.starts_with("DELETE ");
        let one_less = |left: usize| left.checked_sub(1);
        let unavailable = delete
            && self
                .unavailable
                .try_update(Ordering::SeqCst, Ordering::SeqCst, one_less)
                .is_ok();
        let (status, body) = if unavailable {
            (503, String::new())
        } else if line.contains("?delete") {
            match (self.refuse_bulk, self.refused_key) {
                (Some(status), _) => (status, String::new()),
                (None, Some(key)) => (
                    200,
                    format!(
                        "<DeleteResult><Error><Key>{key}</Key><Code>AccessDenied</Code>\
                         <Message>no</Message></Error></DeleteResult>"
                    ),
                ),
                // The library reads no reply that names nothing.
                (None, None) => (
                    200,
                    "<DeleteResult><Deleted><Key>k</Key></Deleted></DeleteResult>".to_string(),
                ),
            }
        } else if line.starts_with("DELETE ") {
            (204, String::new())
        } else if line.starts_with("GET ") && !line.contains("list-type=") {
            // The library asks for a range, and takes nothing but one.
            (206, "x".to_string())
        } else {
            (200, "x".to_string())
        };
        let range = match status {
            206 => "Content-Range: bytes 0-0/1\r\n",
            _ => "",
        };
        let length = body.len();
        // A HEAD's reply gives the length and no body.
        let body = match line.starts_with("HEAD ") {
            true => "",
            false => body.as_str(),
        };
        format!(
            "HTTP/1.1 {status} X\r\nContent-Length: {length}\r\n{range}ETag: \"1\"\r\n\
             Last-Modified: Fri, 01 Jan 2027 00:00:00 GMT\r\n\r\n{body}"
        )
    }
}

fn side(anyone: usize, kept: usize) -> Side {
    Side {
        share: Share::new(anyone, kept),
        pool: Pool::new(anyone + kept, None, Duration::from_secs(5)),
    }
}

/// A backup store as its client is built, over the stand-in at `host`.
fn store(host: &str, reads: &Side, other: &Side, shipper: bool) -> ObjectBlobs {
    let connector = StoreConnector {
        host: host.to_string(),
        before_key: "/bucket/".to_string(),
        before_tenant: "_backups/",
        shipper,
        reads: reads.clone(),
        other: other.clone(),
        within: SOON,
    };
    let s3 = AmazonS3Builder::new()
        .with_endpoint(format!("http://{host}"))
        .with_allow_http(true)
        .with_bucket_name("bucket")
        .with_access_key_id("key")
        .with_secret_access_key("secret")
        .with_region("here")
        .with_http_connector(connector)
        .build()
        .unwrap();
    ObjectBlobs::new(Arc::new(s3))
}

fn keys(count: usize) -> Vec<String> {
    (0..count).map(|n| format!("_backups/a/data/{n}")).collect()
}

fn tenant() -> TenantId {
    TenantId::new("a").unwrap()
}

/// A right whose answer the test sets.
struct Right(AtomicBool, AtomicUsize);

#[async_trait::async_trait]
impl Held for Right {
    async fn held(&self) -> crate::Result<bool> {
        self.1.fetch_add(1, Ordering::SeqCst);
        Ok(self.0.load(Ordering::SeqCst))
    }
    async fn confirmed(&self) -> crate::Result<bool> {
        self.held().await
    }
    fn still(&self) -> bool {
        true
    }
    fn asked_at_send(&self) -> bool {
        true
    }
}

/// A right that is never lost.
struct Kept;

#[async_trait::async_trait]
impl Held for Kept {
    async fn held(&self) -> crate::Result<bool> {
        Ok(true)
    }
    async fn confirmed(&self) -> crate::Result<bool> {
        Ok(true)
    }
    fn still(&self) -> bool {
        true
    }
}

async fn until(what: impl Fn() -> bool) {
    tokio::time::timeout(SOON, async {
        while !what() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("it did not happen");
}

/// The next permit a spawned take is given, and whose it was.
fn waiting(
    share: &Arc<Share>,
    tenant: &'static str,
    shipper: bool,
    told: &tokio::sync::mpsc::UnboundedSender<(&'static str, Permit)>,
) {
    let (share, told) = (share.clone(), told.clone());
    tokio::spawn(async move {
        let permit = share.take(tenant.to_string(), shipper).await;
        let _ = told.send((tenant, permit));
    });
}

#[tokio::test]
async fn a_freed_permit_goes_to_the_tenant_holding_the_fewest() {
    let share = Share::new(3, 0);
    let mut first = Vec::new();
    for _ in 0..3 {
        first.push(share.take("a".to_string(), false).await);
    }
    let (told, mut next) = tokio::sync::mpsc::unbounded_channel();
    waiting(&share, "a", false, &told);
    until(|| share.waiting() == 1).await;
    waiting(&share, "b", false, &told);
    until(|| share.waiting() == 2).await;
    first.pop();
    let (got, _permit) = next.recv().await.unwrap();
    assert_eq!(got, "b", "`a` came first and holds two; `b` holds none");
}

#[tokio::test(start_paused = true)]
async fn a_wait_is_given_up_only_once_nothing_is_granted() {
    let stuck = Duration::from_secs(10);
    let share = Share::new(1, 0);
    let mut held = share.take("a".to_string(), false).await;
    // Behind `b`, `c` waits longer than `stuck` in a queue that moves.
    let take = |tenant: &'static str| {
        let share = share.clone();
        async move {
            share
                .take_while_granting(tenant.to_string(), false, stuck)
                .await
        }
    };
    let first = tokio::spawn(take("b"));
    tokio::time::sleep(Duration::from_millis(1)).await;
    let second = tokio::spawn(take("c"));
    tokio::time::sleep(Duration::from_secs(8)).await;
    drop(held);
    held = first.await.unwrap().expect("granted within `stuck`");
    tokio::time::sleep(Duration::from_secs(8)).await;
    drop(held);
    let second = second.await.unwrap();
    assert!(
        second.is_some(),
        "a grant in the last `stuck` kept it waiting"
    );
    // Nothing is granted while `c` holds the one permit.
    assert!(take("d").await.is_none());
    assert_eq!(share.waiting(), 0, "the wait given up is gone");
}

#[tokio::test]
async fn only_the_shipper_takes_a_kept_permit_and_it_takes_the_others_too() {
    let share = Share::new(1, 1);
    let one = share.take("a".to_string(), false).await;
    let (told, mut next) = tokio::sync::mpsc::unbounded_channel();
    waiting(&share, "b", false, &told);
    until(|| share.waiting() == 1).await;
    let kept = share.take("c".to_string(), true).await;
    assert_eq!(share.held(), 2, "the shipper did not wait");
    assert_eq!(share.waiting(), 1, "no other request took the kept permit");
    drop(kept);
    assert_eq!(share.waiting(), 1, "nor once it was free again");
    drop(one);
    let (got, permit) = next.recv().await.unwrap();
    assert_eq!(got, "b");
    drop(permit);
    let both = (
        share.take("s".to_string(), true).await,
        share.take("s".to_string(), true).await,
    );
    assert_eq!(share.held(), 2, "alone, the shipper holds all of them");
    drop(both);
}

#[tokio::test]
async fn a_take_given_up_holds_nothing() {
    let share = Share::new(1, 0);
    let one = share.take("a".to_string(), false).await;
    let given_up = tokio::time::timeout(
        Duration::from_millis(20),
        share.take("b".to_string(), false),
    );
    assert!(given_up.await.is_err());
    drop(one);
    assert_eq!(share.held(), 0);
    let _again = tokio::time::timeout(SOON, share.take("c".to_string(), false))
        .await
        .expect("the permit came back");
}

#[tokio::test]
async fn no_more_sockets_are_open_than_the_pool_s_cap() {
    let stand = Arc::new(Stand::default());
    let host = stand.clone().serve().await;
    let (reads, other) = (side(2, 0), side(2, 0));
    let blobs = store(&host, &reads, &other, false);
    let gets = (0..20).map(|n| {
        let blobs = blobs.clone();
        async move { blobs.get(&format!("_backups/a/data/{n}")).await }
    });
    for got in futures::future::join_all(gets).await {
        got.unwrap();
    }
    assert!(stand.most_open.load(Ordering::SeqCst) <= 2);
    assert_eq!(reads.share.held(), 0);
}

#[tokio::test]
async fn a_shipper_s_request_goes_through_while_every_other_permit_is_held() {
    let stand = Arc::new(Stand {
        held: Some(Semaphore::new(0)),
        ..Stand::default()
    });
    let host = stand.clone().serve().await;
    let (reads, other) = (side(1, 1), side(1, 1));
    let blobs = store(&host, &reads, &other, false);
    let stuck = (0..2).map(|n| {
        let blobs = blobs.clone();
        tokio::spawn(async move { blobs.get(&format!("_backups/a/held/{n}")).await })
    });
    let stuck: Vec<_> = stuck.collect();
    until(|| reads.share.held() == 1 && reads.share.waiting() == 1).await;
    let shipper = store(&host, &reads, &other, true);
    tokio::time::timeout(SOON, shipper.get("_backups/b/log"))
        .await
        .expect("the kept permit served it")
        .unwrap();
    stuck.iter().for_each(|task| task.abort());
}

#[tokio::test]
async fn sixteen_files_are_deleted_in_one_request_and_one_file_alone() {
    let stand = Arc::new(Stand::default());
    let host = stand.clone().serve().await;
    let (reads, other) = (side(3, 1), side(3, 1));
    let blobs = store(&host, &reads, &other, false).deleting_in_bulk();
    blobs
        .delete_many(&keys(16), &tenant(), &Kept)
        .await
        .unwrap();
    assert_eq!((stand.bulk(), stand.singles()), (1, 0));
    assert_eq!(stand.asked()[0].1.matches("<Key>").count(), 16);
    blobs.delete_many(&keys(1), &tenant(), &Kept).await.unwrap();
    assert_eq!((stand.bulk(), stand.singles()), (1, 1));
}

#[tokio::test]
async fn a_store_not_built_to_deletes_one_file_a_request() {
    let stand = Arc::new(Stand::default());
    let host = stand.clone().serve().await;
    let (reads, other) = (side(3, 1), side(3, 1));
    let blobs = store(&host, &reads, &other, false);
    blobs
        .delete_many(&keys(16), &tenant(), &Kept)
        .await
        .unwrap();
    assert_eq!((stand.bulk(), stand.singles()), (0, 16));
}

#[tokio::test]
async fn a_key_refused_fails_the_batch_and_bulk_delete_stays_on() {
    let stand = Arc::new(Stand {
        refused_key: Some("_backups/a/data/3"),
        ..Stand::default()
    });
    let host = stand.clone().serve().await;
    let (reads, other) = (side(3, 1), side(3, 1));
    let blobs = store(&host, &reads, &other, false).deleting_in_bulk();
    assert!(blobs
        .delete_many(&keys(16), &tenant(), &Kept)
        .await
        .is_err());
    assert!(blobs
        .delete_many(&keys(16), &tenant(), &Kept)
        .await
        .is_err());
    assert_eq!((stand.bulk(), stand.singles()), (2, 0));
}

#[tokio::test]
async fn a_reply_naming_a_key_not_asked_for_fails_the_batch() {
    let stand = Arc::new(Stand {
        refused_key: Some("_backups/a/data/never"),
        ..Stand::default()
    });
    let host = stand.clone().serve().await;
    let (reads, other) = (side(3, 1), side(3, 1));
    let blobs = store(&host, &reads, &other, false).deleting_in_bulk();
    assert!(blobs.delete_many(&keys(2), &tenant(), &Kept).await.is_err());
}

/// 405 and not 501, which the library retries, with its waits, before it
/// gives up.
#[tokio::test]
async fn a_store_that_cannot_delete_in_bulk_is_deleted_from_singly_from_the_next_batch() {
    let stand = Arc::new(Stand {
        refuse_bulk: Some(405),
        ..Stand::default()
    });
    let host = stand.clone().serve().await;
    let (reads, other) = (side(3, 1), side(3, 1));
    let blobs = store(&host, &reads, &other, false).deleting_in_bulk();
    assert!(blobs
        .delete_many(&keys(16), &tenant(), &Kept)
        .await
        .is_err());
    blobs
        .delete_many(&keys(16), &tenant(), &Kept)
        .await
        .unwrap();
    assert_eq!((stand.bulk(), stand.singles()), (1, 16));
}

#[tokio::test]
async fn a_refusal_that_is_not_405_or_501_does_not_switch() {
    let stand = Arc::new(Stand {
        refuse_bulk: Some(400),
        ..Stand::default()
    });
    let host = stand.clone().serve().await;
    let (reads, other) = (side(3, 1), side(3, 1));
    let blobs = store(&host, &reads, &other, false).deleting_in_bulk();
    assert!(blobs
        .delete_many(&keys(16), &tenant(), &Kept)
        .await
        .is_err());
    assert!(blobs
        .delete_many(&keys(16), &tenant(), &Kept)
        .await
        .is_err());
    assert_eq!(stand.singles(), 0);
}

/// The right is lost while the delete waits for its permit: nothing is sent,
/// in bulk or alone.
#[tokio::test]
async fn a_right_lost_while_a_delete_waits_sends_nothing() {
    for count in [16, 1] {
        let stand = Arc::new(Stand::default());
        let host = stand.clone().serve().await;
        let (reads, other) = (side(1, 0), side(1, 0));
        let blobs = store(&host, &reads, &other, false).deleting_in_bulk();
        let taken = other.share.take("b".to_string(), false).await;
        let right = Arc::new(Right(AtomicBool::new(true), AtomicUsize::new(0)));
        let deleting = {
            let (blobs, right) = (blobs.clone(), right.clone());
            tokio::spawn(async move {
                let keys = keys(count);
                blobs.delete_many(&keys, &tenant(), right.as_ref()).await
            })
        };
        until(|| other.share.waiting() >= 1).await;
        assert_eq!(
            right.1.load(Ordering::SeqCst),
            0,
            "not asked before the grant"
        );
        right.0.store(false, Ordering::SeqCst);
        drop(taken);
        let deleted = tokio::time::timeout(Duration::from_secs(60), deleting);
        assert!(deleted.await.unwrap().unwrap().is_err());
        assert_eq!((stand.bulk(), stand.singles()), (0, 0));
        assert!(right.1.load(Ordering::SeqCst) >= 1);
    }
}

#[tokio::test]
async fn a_bulk_delete_is_ranked_by_the_tenant_its_caller_names() {
    let stand = Arc::new(Stand::default());
    let host = stand.clone().serve().await;
    let (reads, other) = (side(2, 0), side(2, 0));
    let blobs = store(&host, &reads, &other, false).deleting_in_bulk();
    let first = other.share.take("a".to_string(), false).await;
    let second = other.share.take("b".to_string(), false).await;
    let (told, mut next) = tokio::sync::mpsc::unbounded_channel();
    // Tenant `c`, holding nothing, waits behind the bulk delete of `a`.
    let deleting = {
        let blobs = blobs.clone();
        tokio::spawn(async move { blobs.delete_many(&keys(16), &tenant(), &Kept).await })
    };
    until(|| other.share.waiting() == 1).await;
    waiting(&other.share, "c", false, &told);
    until(|| other.share.waiting() == 2).await;
    drop(second);
    let (got, _permit) = tokio::time::timeout(SOON, next.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, "c", "the delete is `a`'s, which holds one already");
    assert_eq!(stand.bulk(), 0);
    drop(first);
    deleting.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_list_is_ranked_by_the_tenant_of_its_prefix() {
    let stand = Arc::new(Stand::default());
    let host = stand.clone().serve().await;
    let (reads, other) = (side(2, 0), side(2, 0));
    let blobs = store(&host, &reads, &other, false);
    let first = other.share.take("a".to_string(), false).await;
    let second = other.share.take("b".to_string(), false).await;
    let (told, mut next) = tokio::sync::mpsc::unbounded_channel();
    let listing = {
        let blobs = blobs.clone();
        tokio::spawn(async move { blobs.list("_backups/a/data").await.map(drop) })
    };
    until(|| other.share.waiting() == 1).await;
    waiting(&other.share, "c", false, &told);
    until(|| other.share.waiting() == 2).await;
    drop(second);
    let (got, _permit) = tokio::time::timeout(SOON, next.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, "c", "the list is `a`'s, which holds one already");
    drop(first);
    // The stand-in's reply is no listing: only that it was sent matters.
    let _ = listing.await.unwrap();
    assert!(stand.asked()[0].0.contains("list-type="));
}

// Threads, so that a take can be given up between the grant's look and its
// send.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn takes_given_up_as_they_are_granted_lose_no_permit() {
    let share = Share::new(2, 1);
    let takes = (0..2_000).map(|n| {
        let share = share.clone();
        tokio::spawn(async move {
            let take = share.take(format!("t{}", n % 5), n % 7 == 0);
            let soon = Duration::from_micros(n % 50);
            if let Ok(permit) = tokio::time::timeout(soon, take).await {
                tokio::task::yield_now().await;
                drop(permit);
            }
        })
    });
    for take in futures::future::join_all(takes).await {
        take.unwrap();
    }
    assert_eq!((share.held(), share.waiting()), (0, 0));
    // All three are there to be taken, the kept one by the shipper.
    let all = async {
        (
            share.take("a".to_string(), false).await,
            share.take("a".to_string(), false).await,
            share.take("a".to_string(), true).await,
        )
    };
    tokio::time::timeout(SOON, all)
        .await
        .expect("a permit was lost");
}

fn request(url: &str) -> HttpRequest {
    http::Request::get(url)
        .body(HttpRequestBody::from(bytes::Bytes::new()))
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_pool_never_has_more_sockets_than_its_cap_with_requests_given_up() {
    let stand = Arc::new(Stand::default());
    let host = stand.clone().serve().await;
    let pool = Pool::new(2, None, SOON);
    let sends = (0..400).map(|n| {
        let (pool, url) = (pool.clone(), format!("http://{host}/bucket/{n}"));
        tokio::spawn(async move {
            let sent = pool.send(request(&url), async { true });
            // Most are given up somewhere between the wait and the reply.
            let soon = Duration::from_micros(50 * (n % 40));
            let _ = tokio::time::timeout(soon, sent).await;
        })
    });
    for send in futures::future::join_all(sends).await {
        send.unwrap();
    }
    assert!(pool.sockets.most.load(Ordering::SeqCst) <= 2);
    // And the pool still serves.
    let url = format!("http://{host}/bucket/after");
    tokio::time::timeout(SOON, pool.send(request(&url), async { true }))
        .await
        .expect("no permit was lost")
        .unwrap();
}

#[tokio::test]
async fn a_connect_that_fails_gives_its_permit_back() {
    // Bound and let go, so that nothing listens there.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = listener.local_addr().unwrap();
    drop(listener);
    let pool = Pool::new(1, None, SOON);
    let url = format!("http://{host}/bucket/a");
    assert!(pool.send(request(&url), async { true }).await.is_err());
    assert_eq!(pool.free(), 1);
}

#[tokio::test]
async fn a_request_refused_at_the_send_is_not_sent_and_the_connection_is_kept() {
    let stand = Arc::new(Stand::default());
    let host = stand.clone().serve().await;
    let pool = Pool::new(1, None, SOON);
    let url = format!("http://{host}/bucket/a");
    assert!(pool.send(request(&url), async { false }).await.is_err());
    assert!(stand.asked().is_empty());
    let reply = tokio::time::timeout(SOON, pool.send(request(&url), async { true }));
    reply.await.unwrap().unwrap();
    assert_eq!(stand.asked()[0].0, "GET /bucket/a");
    assert_eq!(pool.sockets.most.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_request_for_another_host_takes_no_permit_and_no_pooled_connection() {
    let (stand, elsewhere) = (Arc::new(Stand::default()), Arc::new(Stand::default()));
    let host = stand.clone().serve().await;
    let other_host = elsewhere.clone().serve().await;
    let (reads, other) = (side(1, 0), side(1, 0));
    let _all = (
        reads.share.take("a".to_string(), false).await,
        other.share.take("a".to_string(), false).await,
    );
    let connector = StoreConnector {
        host,
        before_key: "/bucket/".to_string(),
        before_tenant: "",
        shipper: false,
        reads: reads.clone(),
        other,
        within: SOON,
    };
    let client = connector
        .connect(&ClientOptions::new().with_allow_http(true))
        .unwrap();
    let url = format!("http://{other_host}/token");
    tokio::time::timeout(SOON, client.execute(request(&url)))
        .await
        .expect("it waited for a permit")
        .unwrap();
    assert_eq!(elsewhere.asked()[0].0, "GET /token");
    assert_eq!(reads.pool.sockets.most.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_shipper_s_put_goes_through_while_every_other_permit_is_held() {
    let stand = Arc::new(Stand::default());
    let host = stand.clone().serve().await;
    let (reads, other) = (side(1, 1), side(1, 1));
    let _taken = other.share.take("a".to_string(), false).await;
    let shipper = store(&host, &reads, &other, true);
    let put = shipper.put("_backups/b/log", bytes::Bytes::from_static(b"x"));
    tokio::time::timeout(SOON, put)
        .await
        .expect("the kept permit served it")
        .unwrap();
}

/// With bulk delete off, the right is still asked as each delete is sent.
#[tokio::test]
async fn a_right_lost_while_a_delete_waits_sends_nothing_with_bulk_off() {
    let stand = Arc::new(Stand::default());
    let host = stand.clone().serve().await;
    let (reads, other) = (side(1, 0), side(1, 0));
    let blobs = store(&host, &reads, &other, false).deleting_singly();
    let taken = other.share.take("b".to_string(), false).await;
    let right = Arc::new(Right(AtomicBool::new(true), AtomicUsize::new(0)));
    let deleting = {
        let (blobs, right) = (blobs.clone(), right.clone());
        tokio::spawn(async move {
            let keys = keys(16);
            blobs.delete_many(&keys, &tenant(), right.as_ref()).await
        })
    };
    until(|| other.share.waiting() >= 1).await;
    right.0.store(false, Ordering::SeqCst);
    drop(taken);
    let deleted = tokio::time::timeout(Duration::from_secs(60), deleting);
    assert!(deleted.await.unwrap().unwrap().is_err());
    assert_eq!((stand.bulk(), stand.singles()), (0, 0));
}

/// A right that says yes once.
struct Once(AtomicUsize);

#[async_trait::async_trait]
impl Held for Once {
    async fn held(&self) -> crate::Result<bool> {
        Ok(self.0.fetch_add(1, Ordering::SeqCst) == 0)
    }
    async fn confirmed(&self) -> crate::Result<bool> {
        self.held().await
    }
    fn still(&self) -> bool {
        true
    }
    fn asked_at_send(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn a_right_lost_between_two_tries_stops_the_second() {
    for count in [16, 1] {
        let stand = Arc::new(Stand {
            unavailable: AtomicUsize::new(1),
            ..Stand::default()
        });
        let host = stand.clone().serve().await;
        let (reads, other) = (side(3, 1), side(3, 1));
        let blobs = store(&host, &reads, &other, false).deleting_in_bulk();
        let right = Once(AtomicUsize::new(0));
        let (keys, tenant) = (keys(count), tenant());
        let deleted = blobs.delete_many(&keys, &tenant, &right);
        let deleted = tokio::time::timeout(Duration::from_secs(60), deleted);
        assert!(deleted.await.unwrap().is_err());
        assert_eq!(stand.asked().len(), 1, "the retry was not sent");
        assert!(right.0.load(Ordering::SeqCst) >= 2, "it was asked again");
    }
}

/// A right the clock tells of, as a claim is: held until the store has been
/// asked to delete anything, as by a machine that slept as that was sent.
struct UntilSent(Arc<Stand>);

#[async_trait::async_trait]
impl Held for UntilSent {
    async fn held(&self) -> crate::Result<bool> {
        Ok(true)
    }
    async fn confirmed(&self) -> crate::Result<bool> {
        Ok(true)
    }
    fn still(&self) -> bool {
        self.0.singles() + self.0.bulk() == 0
    }
}

/// One permit, so that every delete but the first waits for it having
/// already been found held: each is asked again once it has it. By the
/// trait's own `delete_many`, through a cache, and with bulk delete off.
#[tokio::test]
async fn a_right_lost_while_singles_wait_for_the_only_permit_sends_no_more() {
    for way in ["no bulk", "bulk off", "through a cache"] {
        let stand = Arc::new(Stand::default());
        let host = stand.clone().serve().await;
        let (reads, other) = (side(1, 0), side(1, 0));
        let blobs = store(&host, &reads, &other, false);
        let dir = tempfile::tempdir().unwrap();
        let blobs: Arc<dyn Blobs> = match way {
            "no bulk" => Arc::new(blobs),
            "bulk off" => Arc::new(blobs.deleting_singly()),
            _ => Arc::new(CachedBlobs::new(Arc::new(blobs), dir.path())),
        };
        let right = UntilSent(stand.clone());
        let (keys, tenant) = (keys(4), tenant());
        let deleted = delete(blobs.as_ref(), &tenant, &keys, &right);
        let deleted = tokio::time::timeout(SOON, deleted).await.unwrap();
        assert!(
            matches!(deleted, Err(StorageError::Unheld(_))),
            "{way}: {deleted:?}"
        );
        assert_eq!((stand.bulk(), stand.singles()), (0, 1), "{way}");
    }
}
