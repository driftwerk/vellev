//! What the writes waiting for their commit hold, on the whole node
//! (VEL-203).
//!
//! A write takes a [`Permit`] for what it holds, from before its body is
//! read, or from [`Ledger::take`] where it has none, until the last of
//! those holding its parts lets go. There are two counts, under one lock
//! with each tenant's tally and the line of those waiting:
//!
//! * the **first**, which every write takes, of which one tenant may hold a
//!   quarter, or more for a write made while it holds nothing else there;
//! * the **reserve**, an eighth as much again, for small writes while the
//!   first is full for them, so that a full node still takes deletes. A
//!   write that adds rows may not stay in it once that is known. One tenant
//!   holds a quarter of it at the most, with no exception.

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::oneshot;
use vellev_core::TenantId;
use vellev_storage::Batch;

use crate::{unflushed, NodeError};

/// What the counts are kept in.
const UNIT: usize = 1024;
/// The most one tenant holds of a count, as a share of it.
const SHARE: usize = 4;
/// The reserve, as a share of the first count.
const RESERVE_SHARE: usize = 8;
/// The largest body the reserve takes, where it holds that much.
const SMALL: usize = 256 * UNIT;
/// What a body of no stated length is charged in.
const STEP: usize = 64 * UNIT;
/// How long a write waits in line for room.
const WAITS_FOR: Duration = Duration::from_secs(10);
/// The most writes that wait in line at once.
const LINE_AT_MOST: usize = 256;

/// Why there is no permit for a write. Nothing of it was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// It holds more than the whole count: sending it again changes
    /// nothing.
    TooLarge { reckoned: usize, limit: usize },
    /// It is over its tenant's share by itself, and the tenant holds other
    /// writes, or there is no room for it just now.
    OverShare { reckoned: usize, limit: usize },
    /// Its tenant's waiting writes are at their limit.
    TenantFull,
    /// The node's waiting writes are at theirs. `send_length` where it
    /// named no length and is large enough to have waited had it.
    NodeFull { send_length: bool },
}

/// One or two seconds, at random: the header says whole seconds. So those
/// refused together do not all come back together.
fn try_again() -> Duration {
    let random = RandomState::new().build_hasher().finish();
    Duration::from_secs(1 + random % 2)
}

impl Refused {
    /// What the node tells the caller.
    pub fn error(self, tenant: &TenantId) -> NodeError {
        let why = match self {
            Self::TooLarge { reckoned, limit } => {
                return NodeError::WriteTooLarge {
                    tenant: tenant.clone(),
                    reckoned,
                    limit,
                }
            }
            Self::OverShare { reckoned, limit } => format!(
                "the write is reckoned to hold {reckoned} bytes as it waits, over the {limit} \
                 one tenant's waiting writes may; send it in smaller batches"
            ),
            Self::TenantFull => {
                "this tenant's waiting writes are at their limit, try again".to_owned()
            }
            Self::NodeFull { send_length: false } => {
                "the node's writes are waiting on its store, and it takes no more just now; try again"
                    .to_owned()
            }
            Self::NodeFull { send_length: true } => {
                "the node's writes are waiting on its store, and it takes no more just now; a \
                 write that names no Content-Length never waits for room, so send one, or \
                 try again"
                    .to_owned()
            }
        };
        NodeError::WaitingFull {
            tenant: tenant.clone(),
            wait: try_again(),
            why,
        }
    }
}

/// Which count a permit is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pool {
    First,
    Reserve,
}

/// What one tenant holds and waits for, in units.
#[derive(Debug, Default, Clone, Copy)]
struct Tally {
    first: usize,
    reserve: usize,
    waiting: usize,
}

struct Waiter {
    id: u64,
    tenant: TenantId,
    units: usize,
    granted: oneshot::Sender<()>,
}

#[derive(Default)]
struct State {
    first: usize,
    reserve: usize,
    tenants: HashMap<TenantId, Tally>,
    line: VecDeque<Waiter>,
    next: u64,
}

impl std::fmt::Debug for Ledger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ledger")
            .field("first", &self.first)
            .field("reserve", &self.reserve)
            .finish_non_exhaustive()
    }
}

pub struct Ledger {
    /// The first count and the reserve, in units.
    first: usize,
    reserve: usize,
    state: Mutex<State>,
    /// The bytes held for bodies still being read, for the metrics.
    being_read: AtomicUsize,
}

/// What the permit of one body still being read holds, counted until this
/// is dropped.
#[derive(Debug)]
pub struct BeingRead {
    ledger: Arc<Ledger>,
    bytes: usize,
}

impl BeingRead {
    /// Its permit holds `bytes` now.
    pub fn holds(&mut self, bytes: usize) {
        let count = &self.ledger.being_read;
        count.fetch_add(bytes, Ordering::Relaxed);
        count.fetch_sub(self.bytes, Ordering::Relaxed);
        self.bytes = bytes;
    }
}

impl Drop for BeingRead {
    fn drop(&mut self) {
        self.holds(0);
    }
}

/// What one write holds, given back as it is dropped.
pub struct Permit {
    ledger: Arc<Ledger>,
    tenant: TenantId,
    pool: Pool,
    units: usize,
    /// The bytes of the body it was taken for.
    body: usize,
    /// Whether its body names no length, and is charged as it arrives.
    unsized_body: bool,
}

impl std::fmt::Debug for Permit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Permit")
            .field("tenant", &self.tenant)
            .field("pool", &self.pool)
            .field("units", &self.units)
            .finish_non_exhaustive()
    }
}

fn units(bytes: usize) -> usize {
    bytes.div_ceil(UNIT)
}

impl State {
    fn tally(&self, tenant: &TenantId) -> Tally {
        self.tenants.get(tenant).copied().unwrap_or_default()
    }

    fn change(&mut self, tenant: &TenantId, change: impl FnOnce(&mut Tally)) {
        let tally = self.tenants.entry(tenant.clone()).or_default();
        change(tally);
        if tally.first == 0 && tally.reserve == 0 && tally.waiting == 0 {
            self.tenants.remove(tenant);
        }
    }

    fn hold(&mut self, tenant: &TenantId, pool: Pool, units: usize) {
        match pool {
            Pool::First => {
                self.first += units;
                self.change(tenant, |tally| tally.first += units);
            }
            Pool::Reserve => {
                self.reserve += units;
                self.change(tenant, |tally| tally.reserve += units);
            }
        }
    }

    fn let_go(&mut self, tenant: &TenantId, pool: Pool, units: usize) {
        match pool {
            Pool::First => {
                self.first -= units;
                self.change(tenant, |tally| tally.first -= units);
            }
            Pool::Reserve => {
                self.reserve -= units;
                self.change(tenant, |tally| tally.reserve -= units);
            }
        }
    }
}

impl Ledger {
    /// Counts of `bytes`, and an eighth of it in reserve; none for no
    /// bytes, which is no bound.
    pub fn new(bytes: usize) -> Option<Arc<Self>> {
        let first = units(bytes);
        (first > 0).then(|| {
            Arc::new(Self {
                first,
                reserve: first / RESERVE_SHARE,
                state: Mutex::default(),
                being_read: AtomicUsize::new(0),
            })
        })
    }

    /// The bytes held in the first count and in the reserve.
    pub fn held(&self) -> (usize, usize) {
        let state = self.state();
        (state.first * UNIT, state.reserve * UNIT)
    }

    /// Count a body that is about to be read.
    pub fn being_read(self: &Arc<Self>) -> BeingRead {
        BeingRead {
            ledger: self.clone(),
            bytes: 0,
        }
    }

    /// The bytes held for bodies still being read.
    pub fn held_for_bodies(&self) -> usize {
        self.being_read.load(Ordering::Relaxed)
    }

    /// The bytes `tenant` holds in both.
    pub fn held_by(&self, tenant: &TenantId) -> usize {
        let tally = self.state().tally(tenant);
        (tally.first + tally.reserve) * UNIT
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("waiting writes' lock")
    }

    /// The largest body, or batch with no body, that the reserve takes.
    fn small(&self) -> usize {
        SMALL.min(self.reserve * UNIT)
    }

    /// Whether the first count has `more` units for a write of `tenant`
    /// that holds `own` of it already, the line aside.
    fn first_takes(
        &self,
        state: &State,
        tenant: &TenantId,
        own: usize,
        more: usize,
    ) -> Result<(), Refused> {
        let tally = state.tally(tenant);
        let others = tally.first + tally.waiting - own;
        let share = self.first / SHARE;
        if others > 0 && others + own + more > share {
            return Err(match own + more > share {
                true => Refused::OverShare {
                    reckoned: (own + more) * UNIT,
                    limit: share * UNIT,
                },
                false => Refused::TenantFull,
            });
        }
        if state.first + more > self.first {
            return Err(match own + more > share {
                true => Refused::OverShare {
                    reckoned: (own + more) * UNIT,
                    limit: share * UNIT,
                },
                false => Refused::NodeFull { send_length: false },
            });
        }
        Ok(())
    }

    /// As [`Self::first_takes`], for one that may not pass those in line
    /// where `behind`: there is no room for it then, though its tenant's
    /// share is still what it is told of.
    fn first_takes_in_turn(
        &self,
        state: &State,
        tenant: &TenantId,
        own: usize,
        more: usize,
        behind: bool,
    ) -> Result<(), Refused> {
        match self.first_takes(state, tenant, own, more) {
            Ok(()) if behind && own + more > self.first / SHARE => Err(Refused::OverShare {
                reckoned: (own + more) * UNIT,
                limit: self.first / SHARE * UNIT,
            }),
            Ok(()) if behind => Err(Refused::NodeFull { send_length: false }),
            taken => taken,
        }
    }

    /// As [`Self::first_takes`], of the reserve.
    fn reserve_takes(&self, state: &State, tenant: &TenantId, more: usize) -> bool {
        state.reserve + more <= self.reserve
            && state.tally(tenant).reserve + more <= self.reserve / SHARE
    }

    fn permit(
        self: &Arc<Self>,
        tenant: &TenantId,
        pool: Pool,
        units: usize,
        body: usize,
    ) -> Permit {
        Permit {
            ledger: self.clone(),
            tenant: tenant.clone(),
            pool,
            units,
            body,
            unsized_body: false,
        }
    }

    fn too_large(&self, bytes: usize) -> Result<(), Refused> {
        match units(bytes) > self.first {
            true => Err(Refused::TooLarge {
                reckoned: bytes,
                limit: self.first * UNIT,
            }),
            false => Ok(()),
        }
    }

    /// Take at once what `bytes` need, of the first count or, for a write
    /// that may, of the reserve where the first is full for it. A write
    /// over [`Self::small`] does not pass those in line.
    fn taken_now(
        self: &Arc<Self>,
        state: &mut State,
        tenant: &TenantId,
        bytes: usize,
        may_pass: bool,
        reserve: bool,
    ) -> Result<Permit, Refused> {
        let more = units(bytes);
        let behind = !state.line.is_empty() && !may_pass;
        let first = self.first_takes_in_turn(state, tenant, 0, more, behind);
        let pool = match first {
            Ok(()) => Pool::First,
            Err(_) if reserve && self.reserve_takes(state, tenant, more) => Pool::Reserve,
            Err(refused) => return Err(refused),
        };
        state.hold(tenant, pool, more);
        Ok(self.permit(tenant, pool, more, bytes))
    }

    /// A permit for a body of `bytes`, not yet read. One over [`SMALL`]
    /// that the node has no room for waits in line for it where it
    /// `may_wait`; nothing else waits.
    pub async fn arrive(
        self: &Arc<Self>,
        tenant: &TenantId,
        bytes: usize,
        may_wait: bool,
    ) -> Result<Permit, Refused> {
        self.too_large(bytes)?;
        let more = units(bytes);
        let (id, granted) = {
            let mut state = self.state();
            if bytes <= self.small() {
                return self.taken_now(&mut state, tenant, bytes, false, true);
            }
            match self.taken_now(&mut state, tenant, bytes, false, false) {
                Ok(permit) => return Ok(permit),
                // For want of room on the node alone: it waits.
                Err(Refused::NodeFull { .. })
                    if may_wait && bytes > SMALL && state.line.len() < LINE_AT_MOST => {}
                Err(refused) => return Err(refused),
            }
            let id = state.next;
            state.next += 1;
            let (grant, granted) = oneshot::channel();
            state.change(tenant, |tally| tally.waiting += more);
            state.line.push_back(Waiter {
                id,
                tenant: tenant.clone(),
                units: more,
                granted: grant,
            });
            (id, granted)
        };
        let mut waiting = Waiting {
            ledger: self,
            tenant,
            id,
            units: more,
            done: false,
        };
        let _ = tokio::time::timeout(WAITS_FOR, granted).await;
        let state = self.state();
        // Out of the line only once granted.
        if state.line.iter().any(|waiter| waiter.id == id) {
            drop(state);
            return Err(Refused::NodeFull { send_length: false });
        }
        waiting.done = true;
        Ok(self.permit(tenant, Pool::First, more, bytes))
    }

    /// A permit for a body of no stated length, holding nothing yet: see
    /// [`Permit::read`].
    pub fn unsized_body(self: &Arc<Self>, tenant: &TenantId) -> Permit {
        let mut permit = self.permit(tenant, Pool::First, 0, 0);
        permit.unsized_body = true;
        permit
    }

    /// A permit for a batch that came with no body, reckoned at `bytes`.
    /// It never waits.
    pub fn take(
        self: &Arc<Self>,
        tenant: &TenantId,
        bytes: usize,
        adds_rows: bool,
    ) -> Result<Permit, Refused> {
        self.too_large(bytes)?;
        let mut state = self.state();
        let small = bytes <= self.small();
        let reserve = small && !adds_rows;
        // A small write that adds rows may pass those in line; one that
        // adds none goes to the reserve instead.
        self.taken_now(&mut state, tenant, bytes, small && adds_rows, reserve)
    }

    /// Grant those in line what there is room for, in their order.
    fn pump(&self, state: &mut State) {
        while state
            .line
            .front()
            .is_some_and(|next| state.first + next.units <= self.first)
        {
            let next = state.line.pop_front().expect("a first in line");
            state.change(&next.tenant, |tally| tally.waiting -= next.units);
            state.hold(&next.tenant, Pool::First, next.units);
            // One that has gone gives it back as it drops.
            let _ = next.granted.send(());
        }
    }
}

/// A write in line, which leaves it, or gives back what it was granted, if
/// its caller goes away before it has its permit.
struct Waiting<'a> {
    ledger: &'a Ledger,
    tenant: &'a TenantId,
    id: u64,
    units: usize,
    done: bool,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let mut state = self.ledger.state();
        match state.line.iter().position(|waiter| waiter.id == self.id) {
            Some(at) => {
                state.line.remove(at);
                let units = self.units;
                state.change(self.tenant, |tally| tally.waiting -= units);
            }
            None => state.let_go(self.tenant, Pool::First, self.units),
        }
        self.ledger.pump(&mut state);
    }
}

impl Permit {
    /// `received` bytes of a body of no stated length have arrived: charge
    /// them, in steps, before more is read. It never waits.
    pub fn read(&mut self, received: usize) -> Result<(), Refused> {
        let ledger = self.ledger.clone();
        ledger.too_large(received)?;
        self.body = received;
        if units(received) <= self.units {
            // The reserve's body ends at its limit, within a step or not.
            return match self.pool == Pool::Reserve && received > ledger.small() {
                true => Err(Refused::NodeFull { send_length: true }),
                false => Ok(()),
            };
        }
        let target = units(received)
            .next_multiple_of(units(STEP))
            .min(ledger.first);
        let more = target - self.units;
        let mut state = ledger.state();
        let waited_for = Refused::NodeFull {
            send_length: received > SMALL,
        };
        match self.pool {
            Pool::First => {
                let behind = !state.line.is_empty();
                let first =
                    ledger.first_takes_in_turn(&state, &self.tenant, self.units, more, behind);
                match first {
                    Ok(()) => state.hold(&self.tenant, Pool::First, more),
                    Err(refused) => {
                        // Still small, it moves to the reserve with all it
                        // has taken.
                        if received > ledger.small()
                            || !ledger.reserve_takes(&state, &self.tenant, units(received))
                        {
                            return Err(match refused {
                                Refused::NodeFull { .. } => waited_for,
                                refused => refused,
                            });
                        }
                        state.let_go(&self.tenant, Pool::First, self.units);
                        state.hold(&self.tenant, Pool::Reserve, units(received));
                        self.pool = Pool::Reserve;
                        self.units = units(received);
                        ledger.pump(&mut state);
                        return Ok(());
                    }
                }
            }
            Pool::Reserve => {
                let more = units(received) - self.units;
                if received > ledger.small() || !ledger.reserve_takes(&state, &self.tenant, more) {
                    return Err(waited_for);
                }
                state.hold(&self.tenant, Pool::Reserve, more);
                self.units += more;
                return Ok(());
            }
        }
        self.units = target;
        Ok(())
    }

    /// The body has all arrived: give back what a last step took over it.
    pub fn read_all(&mut self) {
        if !self.unsized_body || self.units <= units(self.body) {
            return;
        }
        let ledger = self.ledger.clone();
        let mut state = ledger.state();
        let over = self.units - units(self.body);
        state.let_go(&self.tenant, self.pool, over);
        self.units -= over;
        ledger.pump(&mut state);
    }

    /// Hold `bytes`, what the parsed write is reckoned to, where that is
    /// more than is held, and move to the count it belongs in. It never
    /// waits, and passes those in line where there is room.
    pub fn raise(&mut self, bytes: usize, adds_rows: bool) -> Result<(), Refused> {
        let ledger = self.ledger.clone();
        ledger.too_large(bytes)?;
        let target = units(bytes).max(self.units);
        let more = target - self.units;
        let mut state = ledger.state();
        match self.pool {
            // Rows may not stay in the reserve.
            Pool::Reserve if adds_rows => {
                ledger.first_takes(&state, &self.tenant, 0, target)?;
                state.let_go(&self.tenant, Pool::Reserve, self.units);
                state.hold(&self.tenant, Pool::First, target);
                self.pool = Pool::First;
            }
            Pool::Reserve => {
                if !ledger.reserve_takes(&state, &self.tenant, more) {
                    return Err(Refused::NodeFull { send_length: false });
                }
                state.hold(&self.tenant, Pool::Reserve, more);
            }
            Pool::First if more == 0 => return Ok(()),
            Pool::First => match ledger.first_takes(&state, &self.tenant, self.units, more) {
                Ok(()) => state.hold(&self.tenant, Pool::First, more),
                Err(refused) => {
                    // The other way too: what adds no rows, and came small,
                    // moves to the reserve.
                    if adds_rows
                        || self.body > SMALL
                        || !ledger.reserve_takes(&state, &self.tenant, target)
                    {
                        return Err(refused);
                    }
                    state.let_go(&self.tenant, Pool::First, self.units);
                    state.hold(&self.tenant, Pool::Reserve, target);
                    self.pool = Pool::Reserve;
                    ledger.pump(&mut state);
                }
            },
        }
        self.units = target;
        Ok(())
    }

    /// Hold what `batch` is reckoned to, now that the body is parsed: see
    /// [`Self::raise`].
    pub fn parsed(&mut self, batch: &Batch) -> Result<(), Refused> {
        self.raise(batch.reckoned_bytes(), unflushed::adds_rows(batch))
    }

    /// Hold `bytes` more than is held, as for vectors the node is to make.
    pub fn add(&mut self, bytes: usize, adds_rows: bool) -> Result<(), Refused> {
        self.raise(self.bytes().saturating_add(bytes), adds_rows)
    }

    /// The bytes it holds.
    pub fn bytes(&self) -> usize {
        self.units * UNIT
    }

    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.units == 0 {
            return;
        }
        let ledger = self.ledger.clone();
        let mut state = ledger.state();
        state.let_go(&self.tenant, self.pool, self.units);
        ledger.pump(&mut state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1024 * UNIT;

    fn tenant(name: &str) -> TenantId {
        TenantId::new(name).unwrap()
    }

    /// A ledger of 64 MiB, its reserve 8, a tenant's quarter 16 and 2.
    fn ledger() -> Arc<Ledger> {
        Ledger::new(64 * MIB).unwrap()
    }

    fn paused() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
    }

    /// Permits that fill the first count, of four tenants.
    fn filled(ledger: &Arc<Ledger>) -> Vec<Permit> {
        ["a", "b", "c", "d"]
            .map(|name| ledger.take(&tenant(name), 16 * MIB, true).unwrap())
            .into()
    }

    #[test]
    fn what_is_taken_is_given_back_as_the_permit_drops() {
        let ledger = ledger();
        let permit = ledger.take(&tenant("a"), 3 * MIB, true).unwrap();
        assert_eq!(ledger.held(), (3 * MIB, 0));
        assert_eq!(ledger.held_by(&tenant("a")), 3 * MIB);
        drop(permit);
        assert_eq!(ledger.held(), (0, 0));
        assert_eq!(ledger.held_by(&tenant("a")), 0);
    }

    #[test]
    fn a_write_over_the_quarter_is_taken_only_alone() {
        let ledger = ledger();
        let a = tenant("a");
        drop(ledger.take(&a, 20 * MIB, true).unwrap());
        let _small = ledger.take(&a, MIB, true).unwrap();
        assert_eq!(
            ledger.take(&a, 20 * MIB, true).unwrap_err(),
            Refused::OverShare {
                reckoned: 20 * MIB,
                limit: 16 * MIB
            }
        );
        assert_eq!(
            ledger.take(&a, 16 * MIB, true).unwrap_err(),
            Refused::TenantFull
        );
        assert!(ledger.take(&tenant("b"), MIB, true).is_ok());
    }

    #[test]
    fn a_large_write_waits_in_line_and_later_large_ones_do_not_pass_it() {
        paused().block_on(async {
            let ledger = ledger();
            let mut held = filled(&ledger);
            drop(held.pop());
            let last = ledger.take(&tenant("d"), 8 * MIB, true).unwrap();
            let waits = tokio::spawn({
                let ledger = ledger.clone();
                async move { ledger.arrive(&tenant("e"), 16 * MIB, true).await }
            });
            tokio::task::yield_now().await;
            // There is room for this one, and it does not pass the other.
            assert_eq!(
                ledger
                    .arrive(&tenant("f"), 8 * MIB, false)
                    .await
                    .unwrap_err(),
                Refused::NodeFull { send_length: false }
            );
            drop(last);
            let permit = waits.await.unwrap().unwrap();
            assert_eq!(permit.bytes(), 16 * MIB);
            assert_eq!(ledger.held(), (64 * MIB, 0));
            drop((held, permit));
            assert_eq!(ledger.held(), (0, 0));
        });
    }

    #[test]
    fn a_caller_gone_from_the_line_holds_nothing() {
        paused().block_on(async {
            let ledger = ledger();
            let held = filled(&ledger);
            let e = tenant("e");
            let gone = tokio::time::timeout(Duration::from_secs(1), ledger.arrive(&e, MIB, true));
            assert!(gone.await.is_err());
            assert!(ledger.state().line.is_empty());
            drop(held);
            assert_eq!(ledger.held(), (0, 0));
            assert_eq!(ledger.held_by(&e), 0);
        });
    }

    #[test]
    fn a_waiting_write_is_refused_after_ten_seconds_and_holds_nothing() {
        paused().block_on(async {
            let ledger = ledger();
            let _full = filled(&ledger);
            let began = tokio::time::Instant::now();
            let refused = ledger.arrive(&tenant("e"), MIB, true).await.unwrap_err();
            assert_eq!(refused, Refused::NodeFull { send_length: false });
            assert_eq!(began.elapsed(), WAITS_FOR);
            assert_eq!(ledger.held_by(&tenant("e")), 0);
            assert!(ledger.state().line.is_empty());
        });
    }

    #[test]
    fn a_small_write_takes_the_reserve_on_a_full_node_and_rows_leave_it() {
        paused().block_on(async {
            let ledger = ledger();
            let _full = filled(&ledger);
            let e = tenant("e");
            let mut delete = ledger.arrive(&e, 1024, true).await.unwrap();
            delete.raise(8 * 1024, false).unwrap();
            assert_eq!(ledger.held(), (64 * MIB, 8 * 1024));
            let mut rows = ledger.arrive(&e, 1024, true).await.unwrap();
            assert_eq!(
                rows.raise(1024, true).unwrap_err(),
                Refused::NodeFull { send_length: false }
            );
            drop((delete, rows));
            assert_eq!(ledger.held(), (64 * MIB, 0));
        });
    }

    #[test]
    fn a_delete_whose_raise_does_not_fit_the_first_count_moves_to_the_reserve() {
        paused().block_on(async {
            let ledger = ledger();
            let mut full = filled(&ledger);
            drop(full.pop());
            full.push(
                ledger
                    .take(&tenant("d"), 16 * MIB - 64 * 1024, true)
                    .unwrap(),
            );
            let mut delete = ledger.arrive(&tenant("e"), 1024, true).await.unwrap();
            delete.raise(MIB, false).unwrap();
            assert_eq!(ledger.held(), (64 * MIB - 64 * 1024, MIB));
        });
    }

    #[test]
    fn one_tenant_holds_a_quarter_of_the_reserve_at_the_most() {
        paused().block_on(async {
            let ledger = ledger();
            let _full = filled(&ledger);
            let e = tenant("e");
            let mut delete = ledger.take(&e, 1024, false).unwrap();
            delete.raise(2 * MIB, false).unwrap();
            assert_eq!(
                delete.raise(2 * MIB + 1, false).unwrap_err(),
                Refused::NodeFull { send_length: false }
            );
            assert!(ledger.take(&e, 1024, false).is_err());
            assert!(ledger.take(&tenant("f"), 1024, false).is_ok());
        });
    }

    #[test]
    fn a_body_of_no_length_is_charged_as_it_arrives() {
        let ledger = ledger();
        let e = tenant("e");
        let mut body = ledger.unsized_body(&e);
        assert_eq!(ledger.held_by(&e), 0);
        body.read(1).unwrap();
        assert_eq!(ledger.held_by(&e), STEP);
        body.read(STEP + 1).unwrap();
        assert_eq!(ledger.held_by(&e), 2 * STEP);
        body.read_all();
        assert_eq!(ledger.held_by(&e), STEP + UNIT);
        drop(body);
        assert_eq!(ledger.held(), (0, 0));

        let _full = filled(&ledger);
        let mut large = ledger.unsized_body(&e);
        large.read(1).unwrap();
        assert_eq!(
            large.read(SMALL + 1).unwrap_err(),
            Refused::NodeFull { send_length: true }
        );
        drop(large);
        assert_eq!(ledger.held_by(&e), 0);
    }

    #[test]
    fn what_is_over_the_whole_count_is_too_large() {
        let ledger = ledger();
        assert_eq!(
            ledger.take(&tenant("a"), 65 * MIB, true).unwrap_err(),
            Refused::TooLarge {
                reckoned: 65 * MIB,
                limit: 64 * MIB
            }
        );
    }
}
