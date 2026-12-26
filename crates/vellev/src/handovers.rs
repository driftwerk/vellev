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
//! Finding who has the tenant then, or opening it here, ends by 15. What is
//! sent on after a wait is given up 25 after the request came, and so has
//! [`SENT_ON_WITH`], 10, at the least; the first time it is sent, it has 25
//! from then. A write made here after a wait is bounded no more than one that
//! did not wait. A client's four tries, a second apart, so last about 43
//! seconds.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use axum::http::header::{HeaderMap, RETRY_AFTER};
use axum::http::StatusCode;
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore, SemaphorePermit};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use vellev_api::{Code, Failure};
use vellev_core::{NodeId, TenantId};
use vellev_node::{Node, NodeError};

use crate::problem::ApiError;

/// What a node that stops says of itself as it refuses a request. Nodes built
/// since DW-682 are known by it too: it is never to change. Release 0.1.0
/// refuses with no `Retry-After`, and is not waited for.
pub(crate) const STOPPING: &str = "the node is stopping";

/// How long after a request came it may still wait.
const WITHIN: Duration = Duration::from_secs(10);
/// How long after that finding who has the tenant, or opening it, may take.
const FOUND_WITHIN: Duration = Duration::from_secs(5);
/// The least time a request that has waited is sent on with.
pub(crate) const SENT_ON_WITH: Duration = Duration::from_secs(10);
/// How often the holder of a tenant is looked up, however many wait for it.
const LOOKED_UP_EVERY: Duration = Duration::from_millis(250);
/// How many look-ups writes that wait have made at once, whatever the
/// tenants: so that they leave the database's connections to the leases and
/// commits. Each keeps its turn until the coordinator has answered or has
/// given it up (`VELLEV_DATABASE_TIMEOUT_SECS`), whoever still waits for it;
/// one given up may keep its connection until the database answers.
/// A tenant opened after a wait asks what any opening does, past this.
const LOOKED_UP_AT_ONCE: usize = 2;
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

/// That a tenant was let go, to a write that waited for it.
#[derive(Debug)]
pub(crate) struct LetGo<'a> {
    /// The room the write has, to be kept until it is sent on.
    pub(crate) room: SemaphorePermit<'a>,
    /// Who was found to hold the tenant instead, if another node did.
    pub(crate) next: Option<NodeId>,
}

const OUTCOMES: [&str; 4] = ["let_go", "timed_out", "no_room", "stopping"];

/// The waits of a node for others that stop.
#[derive(Debug)]
pub(crate) struct HandOvers {
    within: Duration,
    /// All the room there is, in [`UNIT`]s.
    units: usize,
    room: Semaphore,
    looking: Arc<Semaphore>,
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
            units: room / UNIT,
            room: Semaphore::new(room / UNIT),
            looking: Arc::new(Semaphore::new(LOOKED_UP_AT_ONCE)),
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

    /// The bytes of the requests that wait now, as they are counted.
    pub(crate) fn waiting_bytes(&self) -> usize {
        self.units.saturating_sub(self.room.available_permits()) * UNIT
    }

    /// When who has the tenant of a request that came at `came`, and has
    /// waited, is to be known.
    pub(crate) fn found_by(&self, came: Instant) -> Instant {
        came + self.within + FOUND_WITHIN
    }

    /// Wait until `holder` no longer holds `tenant`, for a request of
    /// `bytes` that came at `came` and that `holder` has refused. If it was
    /// not let go, the refusal is the answer.
    pub(crate) async fn let_go(
        &self,
        node: &Node,
        tenant: &TenantId,
        holder: &NodeId,
        bytes: usize,
        came: Instant,
    ) -> Option<LetGo<'_>> {
        let units = u32::try_from(bytes.max(COUNTED_AT_LEAST).div_ceil(UNIT)).ok();
        let room = units.and_then(|units| self.room.try_acquire_many(units).ok());
        let (ended, next) = match room {
            Some(_) => self.wait(node, tenant, holder, came).await,
            None => (Ended::NoRoom, None),
        };
        self.ended[ended as usize].fetch_add(1, Ordering::Relaxed);
        let room = room.filter(|_| ended == Ended::LetGo)?;
        Some(LetGo { room, next })
    }

    /// How a wait ended, and who was found to hold the tenant instead.
    async fn wait(
        &self,
        node: &Node,
        tenant: &TenantId,
        holder: &NodeId,
        came: Instant,
    ) -> (Ended, Option<NodeId>) {
        let since = Instant::now();
        let look = self.look(tenant);
        let let_go = async {
            loop {
                tokio::time::sleep(LOOKED_UP_EVERY).await;
                let found = look.found(node, tenant, since, &self.looking).await;
                match found {
                    Found::Holder(found) if found.as_ref() != Some(holder) => return found,
                    _ => {}
                }
            }
        };
        tokio::select! {
            biased;
            () = self.stopped() => (Ended::Stopping, None),
            next = let_go => (Ended::LetGo, next),
            () = tokio::time::sleep_until(came + self.within) => (Ended::TimedOut, None),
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

/// What a look-up of a tenant's holder found.
#[derive(Debug, Clone)]
enum Found {
    Holder(Option<NodeId>),
    /// Nothing, as it failed: whoever held the tenant is taken to hold it
    /// still.
    Unknown,
}

/// The look-ups of one tenant's holder.
#[derive(Debug, Default)]
struct Look {
    looked: tokio::sync::Mutex<Looked>,
}

#[derive(Debug, Default)]
struct Looked {
    last: Option<Answer>,
    /// The one being made, and when it was begun. It goes on though all that
    /// wait for it leave, and those that come next wait for it in place of
    /// making another beside it.
    running: Option<(Instant, JoinHandle<Found>)>,
}

#[derive(Debug)]
struct Answer {
    begun: Instant,
    ended: Instant,
    found: Found,
}

impl Look {
    /// Who holds `tenant`, looked up unless it was just now. No answer of a
    /// look-up begun before `since` is given: it may be of a holder before
    /// the one that is waited for, or of none.
    async fn found(
        self: &Arc<Self>,
        node: &Node,
        tenant: &TenantId,
        since: Instant,
        looking: &Arc<Semaphore>,
    ) -> Found {
        let mut looked = self.looked.lock().await;
        let looked = &mut *looked;
        loop {
            if let Some(last) = &looked.last {
                if last.begun >= since && last.ended.elapsed() < LOOKED_UP_EVERY {
                    return last.found.clone();
                }
            }
            if looked.running.is_none() {
                let Ok(turn) = looking.clone().acquire_owned().await else {
                    return Found::Unknown;
                };
                let begun = Instant::now();
                let look_up = look_up(node.clone(), tenant.clone(), self.clone(), turn);
                looked.running = Some((begun, tokio::spawn(look_up)));
            }
            if let Some((begun, running)) = &mut looked.running {
                let (begun, found) = (*begun, running.await.unwrap_or(Found::Unknown));
                looked.running = None;
                looked.last = Some(Answer {
                    begun,
                    ended: Instant::now(),
                    found,
                });
            }
        }
    }
}

/// Look `tenant`'s holder up, keeping until it is done the turn it has, and
/// the look it is part of, so that who comes to wait meanwhile finds it.
async fn look_up(
    node: Node,
    tenant: TenantId,
    _look: Arc<Look>,
    _turn: OwnedSemaphorePermit,
) -> Found {
    match node.holder(&tenant).await {
        Ok(found) => Found::Holder(found),
        Err(error) => {
            tracing::debug!(%tenant, %error, "the holder of a tenant was not looked up");
            Found::Unknown
        }
    }
}

/// Who a write for `tenant` is to be sent on to, now that a holder has let
/// it go; none if it is for this node, which takes the tenant up unless it
/// may be unable to serve it, and then goes by who was found, `next`: when
/// that is another node, one look-up does for all that waited. A tenant that
/// cannot be had just now is not tried again by the handler: the write has
/// waited already.
pub(crate) async fn holder_now(
    node: &Node,
    tenant: &TenantId,
    next: Option<NodeId>,
) -> Result<Option<NodeId>, ApiError> {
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
        _ => next,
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
