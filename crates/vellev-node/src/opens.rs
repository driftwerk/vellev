//! Which of the node's opens run at once (DW-1052). An open that finds a
//! backlog of logs to replay holds rows in memory until it commits them, and
//! one that is killed leaves the backlog as it was: several at once on a
//! small node are killed, start again and are killed again.
//!
//! What there is to load is sized first, [`SIZED_AT_ONCE`] at a time, a turn
//! held only while the sizing goes on. An open with nothing to replay then
//! goes straight on. One with little, under [`SMALL_BYTES`], goes on as one
//! of [`SMALL_AT_ONCE`]. The rest wait in
//! line for the one place, and, where the node has a bound on unflushed rows
//! ([`crate::Settings::unflushed_bytes`]), for room for a lot under it.
//! Small opens are not held to the bound together with the rows the node
//! already holds, and nothing here counts what tenants loaded without a
//! backlog take.
//!
//! An open that gets no further is given up ([`Inner::watched`]). Work of it
//! may run on, on a thread that cannot be stopped: its bytes stay counted
//! while it does, and the place is passed on after
//! [`crate::Settings::open_passed_after`].

use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use vellev_core::TenantId;
use vellev_storage::account::{Account, Accounted};
use vellev_storage::coordinator::Committed;
use vellev_storage::{backlog, Backlog, Disk};

use crate::unflushed::Reserve;
use crate::{key, Hold, Inner, NodeError, Result, LOTS_OF_THE_BOUND};

/// How many backlogs are sized at once. Each holds [`SMALL_BYTES`] at most,
/// but for one file the store gives no size for, and a checkpoint's manifest,
/// whose size is not counted however large it is.
const SIZED_AT_ONCE: usize = 4;

/// How many opens with a small backlog run at once.
const SMALL_AT_ONCE: usize = 4;

/// The most a backlog is for its open not to wait in line, and what each
/// such open is counted at.
const SMALL_BYTES: usize = 16 * 1024 * 1024;

/// How often one waiting looks again, told of a change or not: a tenant's
/// hold runs out unannounced, and the totals can be too high.
const LOOKED_AT_EVERY: Duration = Duration::from_secs(1);

/// How much longer an open may get no further than whoever waits for a turn
/// at a large file on local disk waits for one while nothing moves.
const STILL_BEYOND: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub(crate) struct Queue {
    sizing: Arc<Semaphore>,
    small: Arc<Semaphore>,
    line: Mutex<Line>,
    changed: Notify,
}

#[derive(Debug, Default)]
struct Line {
    queue: VecDeque<u64>,
    next: u64,
    /// Whether an open has the place.
    held: bool,
    abandoned: Vec<Abandoned>,
}

/// An open given up whose work has not ended.
#[derive(Debug)]
struct Abandoned {
    account: Weak<Account>,
    reserve: Arc<Reserve>,
    /// Until when it keeps the place, if it had it.
    place: Option<Instant>,
}

impl Default for Queue {
    fn default() -> Self {
        Self {
            sizing: Arc::new(Semaphore::new(SIZED_AT_ONCE)),
            small: Arc::new(Semaphore::new(SMALL_AT_ONCE)),
            line: Mutex::default(),
            changed: Notify::new(),
        }
    }
}

impl Queue {
    fn line(&self) -> std::sync::MutexGuard<'_, Line> {
        let mut line = self.line.lock().expect("opens lock");
        line.abandoned
            .retain(|abandoned| abandoned.account.strong_count() > 0);
        line
    }

    /// Have those waiting look again.
    pub(crate) fn look_again(&self) {
        self.changed.notify_waiters();
    }

    fn join(self: &Arc<Self>) -> Ticket {
        let mut line = self.line();
        line.next += 1;
        let number = line.next;
        line.queue.push_back(number);
        Ticket {
            opens: self.clone(),
            number,
        }
    }

    /// Whether `ticket` is first in line and the place is free.
    fn next(&self, ticket: &Ticket) -> bool {
        let line = self.line();
        let now = Instant::now();
        let kept = |abandoned: &Abandoned| abandoned.place.is_some_and(|until| now < until);
        !line.held && line.queue.front() == Some(&ticket.number) && !line.abandoned.iter().any(kept)
    }

    fn take(self: &Arc<Self>, ticket: Ticket) -> Place {
        self.line().held = true;
        drop(ticket);
        Place(self.clone())
    }

    pub(crate) fn abandoned_bytes(&self) -> usize {
        let line = self.line();
        line.abandoned
            .iter()
            .map(|abandoned| abandoned.reserve.bytes())
            .sum()
    }
}

/// A place in line, left as it goes.
#[derive(Debug)]
struct Ticket {
    opens: Arc<Queue>,
    number: u64,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.opens
            .line()
            .queue
            .retain(|number| *number != self.number);
        self.opens.look_again();
    }
}

/// The one place for an open with a backlog, free again as it goes, however
/// the open ends.
#[derive(Debug)]
struct Place(Arc<Queue>);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.line().held = false;
        self.0.look_again();
    }
}

/// What an open was let in with, kept until it ends.
#[derive(Debug, Default)]
pub(crate) struct Admission {
    small: Option<OwnedSemaphorePermit>,
    place: Option<Place>,
    /// What it is counted at under the bound.
    reserve: Option<Arc<Reserve>>,
}

impl Admission {
    /// Count what the open booked to `account` comes to hold.
    pub(crate) fn follows(&self, account: &Arc<Account>) {
        if let Some(reserve) = &self.reserve {
            reserve.follows(account);
        }
    }
}

impl Inner {
    /// The most a part of a backlog holds: of a writer's replay, and of a
    /// copy's first load (DW-1214). `None` with no bound on unflushed rows.
    pub(crate) fn lot_bytes(&self) -> Option<usize> {
        let limit = self.unflushed.limit()?;
        Some(limit / LOTS_OF_THE_BOUND)
    }

    /// Whether an open waiting here is still wanted.
    fn still_wanted(&self, tenant: &TenantId, hold: &Hold) -> Result<()> {
        if self.opened().stopped {
            return Err(NodeError::Stopped);
        }
        if hold.is_lost() {
            return Err(NodeError::Lost(tenant.clone()));
        }
        Ok(())
    }

    /// Wait for one of `turns`, while the open of `tenant` is still wanted.
    async fn turn(
        &self,
        tenant: &TenantId,
        hold: &Hold,
        turns: &Arc<Semaphore>,
    ) -> Result<OwnedSemaphorePermit> {
        let turn = turns.clone().acquire_owned();
        tokio::pin!(turn);
        loop {
            self.still_wanted(tenant, hold)?;
            if let Ok(turn) = tokio::time::timeout(LOOKED_AT_EVERY, &mut turn).await {
                return Ok(turn.expect("the turns of opens are never closed"));
            }
        }
    }

    /// How an open of `tenant` at what is `committed` compares with `budget`,
    /// given up like an open should it get no further. Each request it makes
    /// has its own time limit too.
    async fn sized(
        &self,
        tenant: &TenantId,
        committed: &Committed,
        hold: &Hold,
        budget: usize,
    ) -> Result<Backlog> {
        let _turn = self.turn(tenant, hold, &self.opens.sizing).await?;
        // Counted from here: the walk holds up to that much, and beside it a
        // checkpoint's manifest, whose size is not counted.
        let _reserve = self.unflushed.reserve(budget, false);
        let (blobs, coordinator) = (self.blobs.clone(), self.coordinator.clone());
        let key = key(tenant);
        let walk = backlog(blobs, coordinator, &key, committed, budget);
        let walk = Account::new().of(walk);
        // Let in with nothing: it is counted above.
        let unadmitted = Admission::default();
        let (found, _) = self.watched(tenant, hold, &unadmitted, walk).await?;
        Ok(found?)
    }

    /// Wait until the open of `tenant`, at what is `committed`, may begin.
    pub(crate) async fn admitted(
        &self,
        tenant: &TenantId,
        committed: &Committed,
        hold: &Hold,
    ) -> Result<Admission> {
        let mut admission = Admission::default();
        if committed.manifest.is_none() {
            return Ok(admission);
        }
        let lot = self.lot_bytes();
        let small_bytes = lot.map_or(SMALL_BYTES, |lot| lot.min(SMALL_BYTES));
        match self.sized(tenant, committed, hold, small_bytes).await? {
            Backlog::None => return Ok(admission),
            Backlog::Small => {
                let small = self.turn(tenant, hold, &self.opens.small).await?;
                let reserve = self.unflushed.reserve(small_bytes, false);
                if self.unflushed.under_the_bound() {
                    admission.small = Some(small);
                    admission.reserve = Some(reserve);
                    return Ok(admission);
                }
            }
            Backlog::Large => {}
        }
        let ticket = self.opens.join();
        let mut waiting: Option<Arc<Reserve>> = None;
        let (mut said, mut behind) = (false, false);
        let joined = Instant::now();
        loop {
            let changed = self.opens.changed.notified();
            let freed = self.unflushed.freed.notified();
            self.still_wanted(tenant, hold)?;
            if let Some(lot) = lot {
                let abandoned = self.opens.abandoned_bytes();
                if abandoned > 0 && self.unflushed.never_room(abandoned, lot) {
                    tracing::error!(
                        %tenant,
                        abandoned,
                        "opens given up hold the room a backlog needs: the tenant is not opened here until their work ends"
                    );
                    return Err(NodeError::OpenRefused(tenant.clone()));
                }
            }
            let next = self.opens.next(&ticket);
            if !next && !behind {
                behind = true;
                tracing::info!(%tenant, "a backlog to replay: waiting in line");
            }
            if next {
                let Some(lot) = lot else {
                    admission.place = Some(self.opens.take(ticket));
                    tracing::info!(%tenant, waited = ?joined.elapsed(), "replaying the backlog");
                    return Ok(admission);
                };
                let reserve = waiting.get_or_insert_with(|| self.unflushed.reserve(lot, true));
                if self.unflushed.room_for_open(reserve) {
                    admission.reserve = waiting.take();
                    admission.place = Some(self.opens.take(ticket));
                    tracing::info!(%tenant, waited = ?joined.elapsed(), "replaying the backlog");
                    return Ok(admission);
                }
                if !said {
                    said = true;
                    tracing::info!(%tenant, "waiting for room to replay the backlog");
                }
            }
            tokio::select! {
                () = changed => {}
                () = freed => {}
                () = tokio::time::sleep(LOOKED_AT_EVERY) => {}
            }
        }
    }

    /// How long an open may get no further before it is given up.
    fn stall(&self) -> Duration {
        self.settings.open_stall.unwrap_or_else(|| {
            let disk = Disk::shared().clone().fetching(&self.settings.transfers);
            disk.loading_still_for().saturating_add(STILL_BEYOND)
        })
    }

    /// Run `load`, the open of `tenant` let in by `admission`, for as long
    /// as it gets on and the node holds the tenant. Given up, what of it
    /// runs on stays counted. Ended, what it came to is given with its
    /// account, for the caller to hold until what was loaded is counted
    /// elsewhere.
    pub(crate) async fn watched<F: Future>(
        &self,
        tenant: &TenantId,
        hold: &Hold,
        admission: &Admission,
        load: Accounted<F>,
    ) -> Result<(F::Output, Option<Arc<Account>>)> {
        let account = load.account().expect("an open books to an account");
        admission.follows(&account);
        let account_left = Arc::downgrade(&account);
        let stall = self.stall();
        let every = (stall / 4).clamp(Duration::from_millis(5), LOOKED_AT_EVERY);
        let mut load = Box::pin(load);
        let (mut steps, mut since) = (account.steps(), Instant::now());
        drop(account);
        let why = loop {
            tokio::select! {
                biased;
                ended = &mut load => return Ok((ended, load.account())),
                () = tokio::time::sleep(every) => {}
            }
            // Only for a lost lease: a hold lost to shutdown ends no load.
            // Shutdown waits for none, and one under way runs on, as it did
            // before there was anything to give it up.
            if hold.lease_was_lost() {
                break NodeError::Lost(tenant.clone());
            }
            let now = account_left
                .upgrade()
                .map_or(steps, |account| account.steps());
            if now != steps {
                (steps, since) = (now, Instant::now());
            } else if since.elapsed() >= stall {
                tracing::error!(
                    %tenant,
                    after = ?stall,
                    small = admission.small.is_some(),
                    in_line = admission.place.is_some(),
                    "the open got no further and is given up"
                );
                break NodeError::OpenStalled(tenant.clone());
            }
        };
        drop(load);
        // Aborted tasks are let go of as the runtime comes to them.
        tokio::task::yield_now().await;
        if let Some(account) = account_left.upgrade() {
            let bytes = account.holds() + self.lot_bytes().unwrap_or(0);
            let reserve = self.unflushed.reserve(bytes, false);
            reserve.follows(&account);
            reserve.only_while_followed();
            let passed = Instant::now() + self.settings.open_passed_after;
            self.opens.line().abandoned.push(Abandoned {
                account: account_left,
                reserve,
                place: admission.place.as_ref().map(|_| passed),
            });
        }
        Err(why)
    }
}
