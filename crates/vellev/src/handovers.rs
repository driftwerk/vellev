//! Waiting out a node that stops (DW-1267).
//!
//! A node that stops refuses every new request at once, and keeps its
//! tenants until the last request it had taken on has ended. A write sent
//! on to it meanwhile is refused with no effect, and refused again each
//! time it is sent, for longer than a client goes on trying. So the node
//! that sent it on waits for the tenant to be let go, in place of telling
//! its caller to ask again, and then sends the write to whoever holds the
//! tenant, or takes the tenant up itself.
//!
//! Only a holder that says it is stopping is waited for. How long a wait
//! may be leaves time for what follows it: a client gives a try 30 seconds
//! by default. A wait ends within [`WITHIN`], 10, of the request's coming.
//! Finding who has the tenant then, or opening it here, ends by 15, and what
//! is sent on is given up at 25, as any write sent on is: so it has
//! [`SENT_ON_WITH`], 10, at the least. A write made here after a wait is
//! bounded no more than one that did not wait. A client's four tries, a second
//! apart, so last about 43 seconds.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use axum::http::header::{HeaderMap, RETRY_AFTER};
use axum::http::StatusCode;
use tokio::sync::{watch, Semaphore};
use tokio::time::Instant;
use vellev_api::{Code, Failure};
use vellev_core::{NodeId, TenantId};
use vellev_node::{Node, NodeError};

use crate::problem::ApiError;

/// What a node that stops says of itself as it refuses a request. Nodes of
/// the releases before are known by it too: it is never to change.
pub(crate) const STOPPING: &str = "the node is stopping";

/// How long after a request came it may still wait.
const WITHIN: Duration = Duration::from_secs(10);
/// The least time a request that has waited is sent on with.
pub(crate) const SENT_ON_WITH: Duration = Duration::from_secs(10);
/// How often the holder of a tenant is looked up, however many wait for it.
const LOOKED_UP_EVERY: Duration = Duration::from_millis(250);
/// How many look-ups are made at once, whatever the tenants: so that they
/// leave the database's connections to the leases and commits. One given up
/// may keep its connection until the database answers.
const LOOKED_UP_AT_ONCE: usize = 2;
/// How long a look-up may take, so that one that hangs does not keep the
/// others from being made.
const LOOKED_UP_WITHIN: Duration = Duration::from_secs(2);
/// The most bytes of requests' bodies that wait at once.
const ROOM: usize = 64 * 1024 * 1024;
/// The least a request that waits is counted as, whatever its body: so that
/// no more than 1,024 wait at once.
const COUNTED_AT_LEAST: usize = 64 * 1024;
/// What room is counted in.
const UNIT: usize = 1024;

/// How a wait ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    /// The holder let the tenant go.
    LetGo,
    /// It had not in time.
    TimedOut,
    /// There was no room to wait.
    NoRoom,
    /// This node was told to stop itself.
    Stopping,
}

const OUTCOMES: [&str; 4] = ["let_go", "timed_out", "no_room", "stopping"];

/// The waits of a node for others that stop.
#[derive(Debug)]
pub(crate) struct HandOvers {
    within: Duration,
    room: Semaphore,
    looking: Semaphore,
    looks: Mutex<HashMap<TenantId, Weak<Look>>>,
    stopping: watch::Sender<bool>,
    ended: [AtomicU64; OUTCOMES.len()],
}

impl Default for HandOvers {
    fn default() -> Self {
        Self::new(WITHIN, ROOM)
    }
}

impl HandOvers {
    /// Waits that end `within` a request's coming, of no more than `room`
    /// bytes at once.
    pub(crate) fn new(within: Duration, room: usize) -> Self {
        Self {
            within,
            room: Semaphore::new(room / UNIT),
            looking: Semaphore::new(LOOKED_UP_AT_ONCE),
            looks: Mutex::default(),
            stopping: watch::Sender::new(false),
            ended: Default::default(),
        }
    }

    /// End every wait, and begin none: this node is to stop.
    pub(crate) fn stop(&self) {
        self.stopping.send_replace(true);
    }

    async fn stopped(&self) {
        let _ = self.stopping.subscribe().wait_for(|told| *told).await;
    }

    /// How many waits have ended, by how.
    pub(crate) fn ended(&self) -> [(&'static str, u64); OUTCOMES.len()] {
        std::array::from_fn(|at| (OUTCOMES[at], self.ended[at].load(Ordering::Relaxed)))
    }

    /// Wait until `holder` no longer holds `tenant`, for a request of
    /// `bytes` that came at `came` and that `holder` has refused. Returns
    /// whether it was let go: if not, the refusal is the answer.
    pub(crate) async fn let_go(
        &self,
        node: &Node,
        tenant: &TenantId,
        holder: &NodeId,
        bytes: usize,
        came: Instant,
    ) -> bool {
        let ended = self.wait(node, tenant, holder, bytes, came).await;
        self.ended[ended as usize].fetch_add(1, Ordering::Relaxed);
        ended == Ended::LetGo
    }

    async fn wait(
        &self,
        node: &Node,
        tenant: &TenantId,
        holder: &NodeId,
        bytes: usize,
        came: Instant,
    ) -> Ended {
        let units = bytes.max(COUNTED_AT_LEAST).div_ceil(UNIT);
        let room = u32::try_from(units).map(|units| self.room.try_acquire_many(units));
        let Ok(Ok(_room)) = room else {
            return Ended::NoRoom;
        };
        let look = self.look(tenant);
        let let_go = async {
            loop {
                tokio::time::sleep(LOOKED_UP_EVERY).await;
                if look.let_go(node, tenant, holder, &self.looking).await {
                    return;
                }
            }
        };
        tokio::select! {
            biased;
            () = self.stopped() => Ended::Stopping,
            () = let_go => Ended::LetGo,
            () = tokio::time::sleep_until(came + self.within) => Ended::TimedOut,
        }
    }

    /// The look-ups of `tenant`'s holder, shared by all that wait for it.
    fn look(&self, tenant: &TenantId) -> Arc<Look> {
        let mut looks = self.looks.lock().expect("looks lock");
        if let Some(look) = looks.get(tenant).and_then(Weak::upgrade) {
            return look;
        }
        looks.retain(|_, look| look.strong_count() > 0);
        let look = Arc::<Look>::default();
        looks.insert(tenant.clone(), Arc::downgrade(&look));
        look
    }
}

/// Who was found to hold a tenant, and when.
#[derive(Debug, Default)]
struct Look {
    last: tokio::sync::Mutex<Option<(Instant, Option<NodeId>)>>,
}

impl Look {
    /// Whether `holder` holds `tenant` no longer, looked up unless it was
    /// just now. One that cannot be looked up is taken to hold it still.
    async fn let_go(
        &self,
        node: &Node,
        tenant: &TenantId,
        holder: &NodeId,
        looking: &Semaphore,
    ) -> bool {
        let mut last = self.last.lock().await;
        let found = match last.as_ref() {
            Some((at, found)) if at.elapsed() < LOOKED_UP_EVERY => found.clone(),
            _ => {
                let _turn = looking.acquire().await;
                let looked_up = tokio::time::timeout(LOOKED_UP_WITHIN, node.holder(tenant));
                let found = match looked_up.await {
                    Ok(Ok(found)) => found,
                    Ok(Err(error)) => {
                        tracing::debug!(%tenant, %error, "the holder of a tenant was not looked up");
                        Some(holder.clone())
                    }
                    Err(_) => {
                        tracing::debug!(%tenant, "looking up the holder of a tenant took too long");
                        Some(holder.clone())
                    }
                };
                *last = Some((Instant::now(), found.clone()));
                found
            }
        };
        found.as_ref() != Some(holder)
    }
}

/// Who a write for `tenant` is to be sent on to, now that a holder has let
/// it go; none if it is for this node, which takes the tenant up unless it
/// may be unable to serve it. A tenant that cannot be had just now is not
/// tried again by the handler: the write has waited already.
pub(crate) async fn holder_now(node: &Node, tenant: &TenantId) -> Result<Option<NodeId>, ApiError> {
    let holder = match node.unusable_models() {
        0 => match node.tenant(tenant).await {
            Ok(_) => None,
            Err(NodeError::Elsewhere { holder, .. }) => Some(holder),
            Err(error) => {
                let error = ApiError::from(error);
                if error.is_unavailable() {
                    return Err(error);
                }
                None
            }
        },
        _ => node.holder(tenant).await.ok().flatten(),
    };
    Ok(holder.filter(|holder| holder.address().is_some()))
}

/// Whether an answer is the refusal of a node that stops, which has done
/// nothing of what it was asked. No other refusal is, as one of a node that
/// is busy, nor an answer that leaves unsaid whether anything was done.
pub(crate) fn refused_by_stopping(status: StatusCode, headers: &HeaderMap, body: &[u8]) -> bool {
    status == StatusCode::SERVICE_UNAVAILABLE
        && headers.contains_key(RETRY_AFTER)
        && serde_json::from_slice::<Failure>(body).is_ok_and(|failure| {
            failure.error.code == Code::Unavailable && failure.error.message == STOPPING
        })
}
