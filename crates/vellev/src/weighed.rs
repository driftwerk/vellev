//! The permit a write's body is read under: see [`vellev_node::Ledger`]
//! (VEL-203).
//!
//! It is taken before a byte of the body is read where the request names its
//! length, and otherwise as the bytes arrive. The handler takes it over
//! from here; a request sent on to another node keeps it until that node
//! has answered. A body that arrives slower than the node's least speed is
//! cut off, so that it does not keep its permit.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::body::{Body, HttpBody};
use axum::extract::{MatchedPath, Request, State as Shared};
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use futures::StreamExt;
use tokio::time::Instant;
use vellev_node::{BeingRead, Permit, Refused};

use crate::problem::ApiError;
use crate::server::{reads, tenant_named, App, FORWARDED};

/// How long a body may take beside what its bytes take at the least speed.
const SPARE: Duration = Duration::from_secs(10);

#[derive(Default)]
struct Carried {
    permit: Option<Permit>,
    /// Why the body was not read to its end.
    refused: Option<Refused>,
    /// Whether it was, for arriving too slowly.
    slow: bool,
}

type Slot = Arc<Mutex<Carried>>;

tokio::task_local! {
    static CARRIED: Slot;
}

/// How long a request waited in line for its permit, which counts against
/// the time it has to be sent on in.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Waited(pub(crate) Duration);

fn carried(slot: &Slot) -> MutexGuard<'_, Carried> {
    slot.lock().expect("carried permit's lock")
}

/// The permit the request being answered holds, for its write to keep.
pub(crate) fn taken() -> Option<Permit> {
    CARRIED
        .try_with(|slot| carried(slot).permit.take())
        .ok()
        .flatten()
}

/// Whether a request may bring a body that is not a query's: whatever its
/// route, so that one added later is weighed too.
fn brings_a_body(request: &Request) -> bool {
    let route = request.extensions().get::<MatchedPath>();
    !reads(request.method(), route.map(MatchedPath::as_str))
        && request.body().size_hint().exact() != Some(0)
}

pub(crate) async fn weighed(
    Shared(app): Shared<App>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    if !brings_a_body(&request) {
        return Ok(next.run(request).await);
    }
    let node = app.node()?;
    let Some(ledger) = node.ledger() else {
        return Ok(next.run(request).await);
    };
    let (mut parts, body) = request.into_parts();
    // As the router read it, which is what the handler is given.
    let Some(tenant) = tenant_named(&mut parts, &app).await else {
        return Ok(next.run(Request::from_parts(parts, body)).await);
    };
    let length = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|length| length.to_str().ok()?.parse::<usize>().ok());
    // One sent on to this node has another waiting for its answer.
    let may_wait = !parts.headers.contains_key(FORWARDED);
    if length.is_some_and(|length| length > app.body_limit()) {
        // Refused unread, in the words of whoever would have read it: the
        // node that sends it on, or the route.
        let sent_on = may_wait
            && !node.writes_for(&tenant)
            && matches!(
                node.holder(&tenant).await,
                Ok(Some(holder)) if holder.address().is_some()
            );
        let message = match sent_on {
            true => "length limit exceeded",
            false => "Failed to buffer the request body: length limit exceeded",
        };
        return Err(ApiError::too_large(app.allowed().body_bytes, message));
    }
    let came = Instant::now();
    let permit = match length {
        Some(length) => ledger.arrive(&tenant, length, may_wait).await,
        None => Ok(ledger.unsized_body(&tenant)),
    };
    parts.extensions.insert(Waited(came.elapsed()));
    let permit = permit.map_err(|refused| ApiError::from(refused.error(&tenant)))?;
    let slot = Slot::new(Mutex::new(Carried {
        permit: Some(permit),
        refused: None,
        slow: false,
    }));
    let speed = node.least_body_speed();
    let body = charged(
        body,
        slot.clone(),
        ledger.being_read(),
        length.is_none(),
        speed,
    );
    let next = next.run(Request::from_parts(parts, body));
    let response = CARRIED.scope(slot.clone(), next).await;
    let (refused, slow) = {
        let mut carried = carried(&slot);
        (carried.refused.take(), carried.slow)
    };
    if slow {
        let message = format!(
            "the request's body arrived too slowly: it must come at {speed} bytes a second or \
             more once {} seconds have passed",
            SPARE.as_secs()
        );
        return Err(ApiError::refused(StatusCode::REQUEST_TIMEOUT, message));
    }
    match refused {
        Some(refused) => Err(refused.error(&tenant).into()),
        None => Ok(response),
    }
}

/// `body` as it arrives: charged to the permit in `slot` where it is
/// `unsized_body`, and ended where there is no room for more of it, or once
/// it is slower than `speed` bytes a second.
fn charged(body: Body, slot: Slot, reading: BeingRead, unsized_body: bool, speed: usize) -> Body {
    let arriving = Arriving {
        chunks: body.into_data_stream(),
        slot,
        reading,
        unsized_body,
        speed,
        began: None,
        received: 0,
    };
    Body::from_stream(futures::stream::unfold(arriving, Arriving::next))
}

struct Arriving {
    chunks: axum::body::BodyDataStream,
    slot: Slot,
    reading: BeingRead,
    unsized_body: bool,
    speed: usize,
    /// When reading began.
    began: Option<Instant>,
    received: usize,
}

impl Arriving {
    async fn next(mut self) -> Option<(Result<axum::body::Bytes, axum::Error>, Self)> {
        let began = *self.began.get_or_insert_with(Instant::now);
        let bytes = carried(&self.slot).permit.as_ref().map_or(0, Permit::bytes);
        self.reading.holds(bytes);
        let chunk = match self.speed {
            0 => Some(self.chunks.next().await),
            speed => {
                let at_speed = Duration::from_secs_f64(self.received as f64 / speed as f64);
                let by = began + SPARE + at_speed;
                // The body is looked at before the clock: a piece already
                // handed over is taken, though the node comes to it late.
                // The next must be ready too, or the body is cut off.
                tokio::time::timeout_at(by, self.chunks.next()).await.ok()
            }
        };
        let chunk = {
            let mut carried = carried(&self.slot);
            match chunk {
                None => {
                    carried.slow = true;
                    carried.permit = None;
                    Err(cut_off("the body arrived too slowly"))
                }
                Some(Some(Ok(chunk))) => {
                    self.received += chunk.len();
                    let received = self.received;
                    let read = match self.unsized_body {
                        true => carried.permit.as_mut().map(|permit| permit.read(received)),
                        false => None,
                    };
                    match read {
                        Some(Err(refused)) => {
                            carried.refused = Some(refused);
                            carried.permit = None;
                            Err(cut_off("no room for the body"))
                        }
                        _ => Ok(chunk),
                    }
                }
                Some(Some(Err(error))) => Err(error),
                Some(None) => {
                    if let Some(permit) = carried.permit.as_mut() {
                        permit.read_all();
                    }
                    self.reading.holds(0);
                    return None;
                }
            }
        };
        Some((chunk, self))
    }
}

fn cut_off(why: &'static str) -> axum::Error {
    axum::Error::new(std::io::Error::other(why))
}

#[cfg(test)]
mod tests {
    use axum::body::{Body, Bytes};
    use tokio::sync::mpsc;
    use vellev_core::TenantId;
    use vellev_node::Ledger;

    use super::*;

    const SPEED: usize = 1000;

    /// A body of `length` bytes being read at least `speed` fast, to be fed
    /// through the sender.
    async fn reading(
        length: usize,
        speed: usize,
    ) -> (mpsc::UnboundedSender<Bytes>, Body, Slot, Arc<Ledger>) {
        let ledger = Ledger::new(1 << 20).unwrap();
        let tenant = TenantId::new("acme").unwrap();
        let permit = ledger.arrive(&tenant, length, false).await.ok().unwrap();
        let slot = Slot::new(Mutex::new(Carried {
            permit: Some(permit),
            ..Default::default()
        }));
        let (send, sent) = mpsc::unbounded_channel::<Bytes>();
        let sent = Body::from_stream(futures::stream::unfold(sent, |mut sent| async {
            let chunk = sent.recv().await?;
            Some((Ok::<_, std::io::Error>(chunk), sent))
        }));
        let body = charged(sent, slot.clone(), ledger.being_read(), false, speed);
        (send, body, slot, ledger)
    }

    fn chunk(bytes: usize) -> Bytes {
        Bytes::from(vec![b'x'; bytes])
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_stops_is_cut_off_once_the_spare_time_is_gone() {
        let (send, body, slot, ledger) = reading(4096, SPEED).await;
        send.send(chunk(1)).unwrap();
        let began = Instant::now();
        assert!(axum::body::to_bytes(body, usize::MAX).await.is_err());
        assert!(began.elapsed() >= SPARE);
        assert!(began.elapsed() < SPARE + Duration::from_secs(1));
        assert!(carried(&slot).slow);
        assert_eq!(ledger.held(), (0, 0));
        assert_eq!(ledger.held_for_bodies(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_a_little_over_the_least_speed_is_taken() {
        let (send, body, slot, _) = reading(66_000, SPEED).await;
        tokio::spawn(async move {
            for _ in 0..60 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                send.send(chunk(1100)).unwrap();
            }
        });
        let read = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        assert_eq!(read.len(), 66_000);
        assert!(!carried(&slot).slow);
    }

    #[tokio::test(start_paused = true)]
    async fn what_has_arrived_is_taken_though_the_node_comes_to_it_late() {
        let (send, body, slot, _) = reading(2, SPEED).await;
        let mut body = body.into_data_stream();
        send.send(chunk(1)).unwrap();
        body.next().await.unwrap().unwrap();
        send.send(chunk(1)).unwrap();
        drop(send);
        tokio::time::advance(Duration::from_secs(60)).await;
        body.next().await.unwrap().unwrap();
        assert!(body.next().await.is_none());
        assert!(!carried(&slot).slow);
    }

    #[tokio::test(start_paused = true)]
    async fn no_least_speed_cuts_nothing_off() {
        let (send, body, _, _) = reading(1, 0).await;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            send.send(chunk(1)).unwrap();
        });
        let read = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        assert_eq!(read.len(), 1);
    }

    #[tokio::test]
    async fn what_bodies_being_read_hold_is_counted_until_their_end() {
        let (send, body, _, ledger) = reading(4096, SPEED).await;
        let mut body = body.into_data_stream();
        send.send(chunk(4096)).unwrap();
        body.next().await.unwrap().unwrap();
        assert_eq!(ledger.held_for_bodies(), 4096);
        drop(send);
        assert!(body.next().await.is_none());
        assert_eq!(ledger.held_for_bodies(), 0);
    }
}
