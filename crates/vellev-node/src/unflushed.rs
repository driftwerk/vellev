//! The bytes of unflushed rows the node holds across its tenants (DW-1052).
//! A tenant's rows are bounded by count, [`crate::Settings::backlog_rows`],
//! which says nothing of what many tenants hold between them: a few written
//! to at once fill a container before any of them is due a flush.
//!
//! Past half of [`crate::Settings::unflushed_bytes`] the tenants holding the
//! most are flushed early, [`AT_ONCE`] at a time. At the whole of it writes
//! are refused, [`NodeError::Full`], until a flush frees room, and so they
//! are while the measured memory is at the line for writes. A write is let in
//! while what is held is under the bound, whatever its own size. What each is
//! let in with is counted before the next is weighed, under one lock, so
//! while flushes work the bound is passed by one write and no more. While they
//! fail one more write of each tenant can pass it: with nothing that can be
//! freed a write is taken.
//!
//! A tenant is stuck while its flushes fail or its hold has run out: what it
//! holds cannot be freed. A failing tenant takes writes only while it holds
//! under a [`SHARE`] of the bound and the stuck hold under half of it
//! between them. A tenant that is not stuck is refused only while something
//! can be freed: at the line for writes, while what can be freed is worth a
//! flush (see [`WORTH`]), and at the bound while there is any. At the hard
//! line every write that adds rows is refused. All that is held is counted,
//! stuck or not.
//!
//! One write that would by itself hold more than the bound is refused for
//! good, [`NodeError::TooLarge`], before it is weighed against what others
//! hold.
//!
//! A write is counted until it is committed by what it is reckoned to add, a
//! row changed in part counted whole. One whose vectors are still to be made
//! is not counted as held while the embedder is at it, so that a slow one
//! holds no other tenant back: such writes wait within half the bound
//! between them, a tenant's within a share, each passed by at most one
//! write, and one more for each way of embedding with nothing waiting on it.
//! They are looked at again once their vectors are made.
//!
//! What the tenants hold between them is kept as two running totals, put
//! right for a tenant whenever a write of its takes or gives back room, so
//! that letting a write in does not walk every tenant open. Rows come to be
//! held no other way but by replay, as a tenant opens, and are counted then,
//! so the totals are not short of what the tenants open hold; they may be
//! long, by a flush or a tenant gone since. So a write they would refuse is
//! weighed again by a walk, unless one was made within [`REFUSED_FOR`]; and
//! a walk is made once they are [`SUMMED_FOR`] old.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;
use vellev_core::Embedding;
use vellev_storage::account::Account;
use vellev_storage::{Batch, Mutation};

use crate::{HardLine, NodeError, Result, TenantWork};

/// How long a reading of the process's memory is taken as current.
const LOOKED_FOR: Duration = Duration::from_millis(100);

/// How long the running totals are taken as they are before every tenant is
/// walked again.
const SUMMED_FOR: Duration = Duration::from_millis(100);

/// How old the totals may be and still have a write refused on them: under
/// overload each refusal would otherwise walk every tenant.
const REFUSED_FOR: Duration = Duration::from_millis(10);

/// What is worth a flush at the line for writes is one in this many of the
/// bound: 16 MiB of the 256 a 2 GiB node holds to, and in step with a bound
/// set smaller. It is of all that can be freed, not of any one tenant, so
/// that however many hold it, writes are not left waiting for it.
const WORTH: usize = 16;

/// What is worth a flush at the line where there is no bound.
const WORTH_UNBOUNDED: usize = 16 * 1024 * 1024;

/// The most tenants flushed early at once: each flush takes memory of its own
/// while it builds.
const AT_ONCE: usize = 2;

/// The part of the bound, one in this many, that a tenant whose flushes are
/// failing may hold, and that one tenant's writes may wait to be embedded
/// within.
const SHARE: usize = 4;
/// The part of a tenant's capacity over again that writes replacing its rows
/// may take: the rows replaced stay in memory until they are merged away.
const FOR_CORRECTIONS: usize = 12;
/// The part of a tenant's capacity over again that its memory may take with
/// the rows deleted or replaced and not yet merged away.
const FOR_THE_DEAD: usize = 6;
/// The least between two log lines saying writes are refused at the line.
const SAID_EVERY: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub(crate) struct Unflushed {
    /// `None` for no bound.
    limit: Option<usize>,
    /// Where the process's memory is read, and writes refused by it.
    line: Option<HardLine>,
    held: Mutex<Held>,
    /// Writes refused at the bound, or at the line for the measured memory.
    pub(crate) refused: AtomicU64,
    /// Writes refused while as many wait for their vectors as may.
    pub(crate) vectors_full: AtomicU64,
    /// Writes refused as what their tenant holds cannot be flushed now, and
    /// it, or those like it, hold as much as they may meanwhile.
    pub(crate) unflushable: AtomicU64,
    /// Writes refused for good as their tenant's data would not fit its
    /// share of the node.
    pub(crate) over_capacity: AtomicU64,
    /// Writes refused for now that would fit their tenant's share but for its
    /// writes not yet flushed or still being made.
    pub(crate) own_writes: AtomicU64,
    /// Writes refused for now while dead rows take a tenant past its share.
    pub(crate) full_of_dead: AtomicU64,
    /// Writes refused for good for dead rows no merge will give back.
    pub(crate) never_fit: AtomicU64,
    said_never_fit: Mutex<Option<Instant>>,
    /// Those of [`Self::refused`] refused for the measured memory.
    pub(crate) refused_at_line: AtomicU64,
    said_at_line: Mutex<Option<Instant>>,
    /// Told as a write gives back room, for an open waiting for it.
    pub(crate) freed: Notify,
}

/// Room counted for an open under way, or waiting first in line, until this
/// goes: at the more of what it was let in with and what it holds.
#[derive(Debug)]
pub(crate) struct Reserve {
    floor: usize,
    /// Still waiting: counted only while there can be room for it.
    waiting: AtomicBool,
    account: Mutex<Option<Weak<Account>>>,
    /// Counted only while the work followed goes on.
    only_while_followed: AtomicBool,
}

impl Reserve {
    /// Count what the work booked to `account` holds.
    pub(crate) fn follows(&self, account: &Arc<Account>) {
        *self.account.lock().expect("reserve lock") = Some(Arc::downgrade(account));
    }

    pub(crate) fn only_while_followed(&self) {
        self.only_while_followed.store(true, Ordering::SeqCst);
    }

    pub(crate) fn bytes(&self) -> usize {
        let account = self.account.lock().expect("reserve lock");
        match account.as_ref().and_then(Weak::upgrade) {
            Some(account) => self.floor.max(account.holds()),
            None if self.only_while_followed.load(Ordering::SeqCst) => 0,
            None => self.floor,
        }
    }
}

#[derive(Debug, Default)]
struct Held {
    /// A write just refused at the line, to be said once the lock is let go:
    /// how many have been.
    at_line: Option<u64>,
    tenants: Vec<Weak<TenantWork>>,
    /// What the writes waiting for their vectors are reckoned at.
    waiting: usize,
    /// How many writes wait on each way of embedding.
    waiting_on: HashMap<Embedding, usize>,
    /// The last reading of the process's memory, and when.
    looked: Option<(Instant, u64)>,
    /// What the tenants that can be flushed hold, the sum of what each is
    /// counted at.
    free: usize,
    /// And those that cannot.
    stuck: usize,
    /// Of `free`, what is still on its way.
    coming: usize,
    /// When every tenant was last walked.
    summed: Option<Instant>,
    /// Whether flushes have been asked for since that walk.
    pressed_since: bool,
    #[cfg(test)]
    pub(crate) walks: usize,
    /// The tenants last asked to flush early.
    asked: Vec<Weak<TenantWork>>,
    /// Those a refused write waits on that there was no room to ask for.
    wanting: std::collections::VecDeque<Weak<TenantWork>>,
    /// The room counted for opens.
    reserved: Vec<Weak<Reserve>>,
}

impl Held {
    /// Walk the tenants still open: count each afresh, and give each with
    /// about the bytes it holds unflushed.
    fn sum(&mut self) -> (Vec<Arc<TenantWork>>, Vec<usize>) {
        #[cfg(test)]
        {
            self.walks += 1;
        }
        let tenants: Vec<Arc<TenantWork>> = self.tenants.iter().filter_map(Weak::upgrade).collect();
        (self.free, self.stuck, self.coming) = (0, 0, 0);
        let sizes = tenants
            .iter()
            .map(|tenant| {
                let (size, bytes, stuck) = measured(tenant);
                let coming = if stuck { 0 } else { bytes - size };
                tenant.counted_coming.store(coming, Ordering::SeqCst);
                self.coming += coming;
                tenant.counted.store(bytes, Ordering::SeqCst);
                tenant.counted_stuck.store(stuck, Ordering::SeqCst);
                *self.total(stuck) += bytes;
                size
            })
            .collect();
        self.summed = Some(Instant::now());
        self.pressed_since = false;
        (tenants, sizes)
    }

    /// Put what `work` is counted at right, the others left as they are.
    fn count(&mut self, work: &TenantWork) {
        // One not opened to its end is in no walk, and so in no total.
        if !work.registered.load(Ordering::SeqCst) {
            return;
        }
        let (size, bytes, stuck) = measured(work);
        let coming = if stuck { 0 } else { bytes - size };
        let was_coming = work.counted_coming.swap(coming, Ordering::SeqCst);
        self.coming = self.coming.saturating_sub(was_coming) + coming;
        let was = work.counted.swap(bytes, Ordering::SeqCst);
        let was_stuck = work.counted_stuck.swap(stuck, Ordering::SeqCst);
        let total = self.total(was_stuck);
        *total = total.saturating_sub(was);
        *self.total(stuck) += bytes;
    }

    fn total(&mut self, stuck: bool) -> &mut usize {
        match stuck {
            true => &mut self.stuck,
            false => &mut self.free,
        }
    }
}

/// The bytes of unflushed rows `tenant` holds, those with the ones coming to
/// it, and whether what it holds cannot be freed.
fn measured(tenant: &TenantWork) -> (usize, usize, bool) {
    let size = tenant.held_bytes();
    let bytes = size + tenant.coming.load(Ordering::SeqCst);
    (size, bytes, tenant.failing() || !tenant.held())
}

/// A tenant's share of the node, which a write is to fit.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Share {
    /// The most bytes the tenant's data may take.
    pub(crate) capacity: usize,
    /// Whether the write only replaces rows there are, and takes no more
    /// than they did: looked up only once it would not fit, `None` until then.
    pub(crate) corrects: Option<bool>,
}

/// Why room was not given to a write.
#[derive(Debug)]
pub(crate) enum Refusal {
    Refused(NodeError),
    /// It would not fit unless it only corrects: to be asked again with
    /// [`Share::corrects`] said.
    LookUp,
    /// Only the vectors of its tenant's rows not yet flushed keep it out: they
    /// are to be flushed, and the write tried again.
    Unflushed,
    /// Dead rows take the tenant, with this write and those under way, too
    /// far past its share. `alone` where this write does by itself: only
    /// then may it be refused for good.
    Dead {
        alone: bool,
    },
}

/// The room a write takes until it is committed, or given up. Kept with the
/// write wherever it goes, so that a caller that stops waiting frees nothing
/// that is still to be applied.
#[derive(Debug)]
pub(crate) struct Coming {
    node: Arc<Unflushed>,
    tenant: Weak<TenantWork>,
    bytes: usize,
}

impl Drop for Coming {
    fn drop(&mut self) {
        let mut held = self.node.held.lock().expect("unflushed lock");
        if let Some(tenant) = self.tenant.upgrade() {
            tenant.coming.fetch_sub(self.bytes, Ordering::SeqCst);
            held.count(&tenant);
        }
        // Its rows are held by now, if it was committed: the last of a
        // burst is seen to here, whether or not its caller still waits.
        self.node.relieve_written(&mut held);
        self.node.freed.notify_waiters();
    }
}

/// The room a write takes while its vectors are made.
#[derive(Debug)]
pub(crate) struct Waiting {
    node: Arc<Unflushed>,
    tenant: Weak<TenantWork>,
    bytes: usize,
    on: Vec<Embedding>,
    /// Given back already, as the write was given room to come in.
    released: bool,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        if !self.released {
            let node = self.node.clone();
            let mut held = node.held.lock().expect("unflushed lock");
            self.release(&mut held);
        }
    }
}

impl Waiting {
    fn release(&mut self, held: &mut Held) {
        self.released = true;
        held.waiting -= self.bytes;
        for on in &self.on {
            if let Some(writes) = held.waiting_on.get_mut(on) {
                *writes -= 1;
                if *writes == 0 {
                    held.waiting_on.remove(on);
                }
            }
        }
        if let Some(tenant) = self.tenant.upgrade() {
            tenant.waiting.fetch_sub(self.bytes, Ordering::SeqCst);
        }
    }
}

/// What is held and coming, and what the memory reads.
struct Look {
    /// Of the tenants that can be flushed.
    free: usize,
    /// Of those that cannot.
    stuck: usize,
    /// What is counted for opens.
    reserved: usize,
    /// The memory is at the line for writes, or past it.
    over: bool,
    /// And at the hard line.
    hard: bool,
}

impl Unflushed {
    pub(crate) fn new(limit: Option<usize>, line: Option<HardLine>) -> Arc<Self> {
        Arc::new(Self {
            limit,
            line,
            held: Mutex::default(),
            refused: AtomicU64::new(0),
            vectors_full: AtomicU64::new(0),
            unflushable: AtomicU64::new(0),
            over_capacity: AtomicU64::new(0),
            own_writes: AtomicU64::new(0),
            full_of_dead: AtomicU64::new(0),
            never_fit: AtomicU64::new(0),
            said_never_fit: Mutex::default(),
            refused_at_line: AtomicU64::new(0),
            said_at_line: Mutex::default(),
            freed: Notify::new(),
        })
    }

    /// Count `floor` bytes for an open until what is given back goes. One
    /// `waiting` for room is counted only while what cannot be freed leaves
    /// room for it: else no healthy write is refused on its account.
    pub(crate) fn reserve(&self, floor: usize, waiting: bool) -> Arc<Reserve> {
        let reserve = Arc::new(Reserve {
            floor,
            waiting: AtomicBool::new(waiting),
            account: Mutex::default(),
            only_while_followed: AtomicBool::new(false),
        });
        let mut held = self.held.lock().expect("unflushed lock");
        held.reserved.push(Arc::downgrade(&reserve));
        reserve
    }

    /// Whether what is held and counted for opens is within the bound.
    pub(crate) fn under_the_bound(&self) -> bool {
        let Some(limit) = self.limit else {
            return true;
        };
        let mut held = self.held.lock().expect("unflushed lock");
        held.sum();
        let look = self.look(&mut held);
        look.free + look.stuck + look.reserved <= limit
    }

    /// Whether there is room now for the open waiting as `reserve`, asking
    /// for the flushes that would make it.
    pub(crate) fn room_for_open(&self, reserve: &Reserve) -> bool {
        let Some(limit) = self.limit else {
            return true;
        };
        let mut held = self.held.lock().expect("unflushed lock");
        let (tenants, sizes) = held.sum();
        let look = self.look(&mut held);
        let fits = look.stuck.saturating_add(reserve.bytes()) <= limit
            && look.free + look.stuck + look.reserved <= limit;
        match fits {
            true => reserve.waiting.store(false, Ordering::SeqCst),
            false => self.press_for(&mut held, &look, &tenants, &sizes),
        }
        fits
    }

    /// Whether, `kept` bytes being held by opens given up, no flush makes
    /// room for `lot` bytes.
    pub(crate) fn never_room(&self, kept: usize, lot: usize) -> bool {
        let mut held = self.held.lock().expect("unflushed lock");
        held.sum();
        self.limit
            .is_some_and(|limit| kept.saturating_add(held.stuck).saturating_add(lot) > limit)
    }

    /// The running totals, free and stuck together.
    #[cfg(test)]
    pub(crate) fn totals(&self) -> usize {
        let held = self.held.lock().expect("unflushed lock");
        held.free + held.stuck
    }

    #[cfg(test)]
    pub(crate) fn walks(&self) -> usize {
        self.held.lock().expect("unflushed lock").walks
    }

    pub(crate) fn opened(&self, work: &Arc<TenantWork>) {
        let mut held = self.held.lock().expect("unflushed lock");
        held.tenants.retain(|tenant| tenant.strong_count() > 0);
        held.tenants.push(Arc::downgrade(work));
        work.registered.store(true, Ordering::SeqCst);
        // What its open replayed.
        held.count(work);
    }

    /// Ask for early flushes if more than half of what can be freed of the
    /// bound is held, or the memory is at the line for writes.
    pub(crate) fn relieve(&self) {
        let mut held = self.held.lock().expect("unflushed lock");
        // Before any pressed for to make room: a write waits on each.
        self.ask_waiting(&mut held);
        if self.limit.is_none() && self.line.is_none() {
            return;
        }
        self.press_afresh(&mut held);
    }

    fn press_afresh(&self, held: &mut Held) {
        let (tenants, sizes) = held.sum();
        let look = self.look(held);
        self.press_for(held, &look, &tenants, &sizes);
    }

    /// As [`Self::relieve`] after a write: every tenant is walked only if
    /// the totals have something to ask for that the flushes asked for do
    /// not already see to. One of those that ends asks again itself.
    fn relieve_written(&self, held: &mut Held) {
        if self.limit.is_none() && self.line.is_none() {
            return;
        }
        let look = self.look(held);
        let under = self.under(&look);
        // Only what has arrived can be asked for.
        if look.free.saturating_sub(held.coming) < under {
            return;
        }
        let (mut under_way, mut being_freed) = (0, 0);
        for tenant in held.asked.iter().filter_map(Weak::upgrade) {
            if tenant.pressed.load(Ordering::SeqCst) && !tenant.failing() && tenant.held() {
                under_way += 1;
                being_freed += tenant.counted.load(Ordering::SeqCst);
            }
        }
        if under_way >= AT_ONCE || under_way > 0 && look.free.saturating_sub(being_freed) < under {
            return;
        }
        self.press_afresh(held);
    }

    /// What can be freed is pressed for once it is this much.
    fn under(&self, look: &Look) -> usize {
        let mut under = self
            .limit
            .map_or(usize::MAX, |limit| limit.saturating_sub(look.stuck) / 2);
        // Room for an open is made as for writes: what is left must fit
        // beside it.
        if let Some(limit) = self.limit.filter(|_| look.reserved > 0) {
            under = under.min(limit.saturating_sub(look.stuck + look.reserved) + 1);
        }
        if look.over {
            under = under.min(self.worth());
        }
        under
    }

    fn press_for(
        &self,
        held: &mut Held,
        look: &Look,
        tenants: &[Arc<TenantWork>],
        sizes: &[usize],
    ) {
        held.pressed_since = true;
        let under = self.under(look);
        if look.free >= under {
            held.asked = press(tenants, sizes, under);
        }
    }

    /// See [`WORTH`].
    fn worth(&self) -> usize {
        self.limit
            .map_or(WORTH_UNBOUNDED, |limit| (limit / WORTH).max(1))
    }

    /// The totals as they are kept, and the memory.
    fn look(&self, held: &mut Held) -> Look {
        let anon = self.anon(held);
        let line = self.line.as_ref();
        let past =
            |at: fn(&HardLine) -> u64| line.zip(anon).is_some_and(|(line, anon)| anon >= at(line));
        let limit = self.limit.unwrap_or(usize::MAX);
        let stuck = held.stuck;
        let mut reserved = 0usize;
        held.reserved.retain(|reserve| {
            let Some(reserve) = reserve.upgrade() else {
                return false;
            };
            let bytes = reserve.bytes();
            if !reserve.waiting.load(Ordering::SeqCst) || stuck.saturating_add(bytes) <= limit {
                reserved = reserved.saturating_add(bytes);
            }
            true
        });
        Look {
            reserved,
            free: held.free,
            stuck: held.stuck,
            over: past(|line| line.writes_at),
            hard: past(|line| line.at),
        }
    }

    /// Refuse a write to `work`'s tenant if there is no room for one now,
    /// asking for what would make room.
    fn room_for(&self, work: &Arc<TenantWork>, held: &mut Held) -> Result<()> {
        held.count(work);
        let older = |held: &Held, age| held.summed.is_none_or(|at| at.elapsed() >= age);
        // A stuck tenant is held to what the others hold that is stuck too,
        // and a tenant's hold runs out unannounced: walked for sooner.
        let kept = match work.failing() || !work.held() {
            true => REFUSED_FOR,
            false => SUMMED_FOR,
        };
        let mut walked = older(held, kept).then(|| held.sum());
        let mut look = self.look(held);
        if !self.refuses(work, &look) {
            return Ok(());
        }
        // No write is refused on totals that may be long by more than this,
        // nor with nothing asked to make room since the last walk.
        if walked.is_none() && (older(held, REFUSED_FOR) || !held.pressed_since) {
            walked = Some(held.sum());
            look = self.look(held);
            if !self.refuses(work, &look) {
                return Ok(());
            }
        }
        if let Some((tenants, sizes)) = walked {
            self.press_for(held, &look, &tenants, &sizes);
        }
        if work.failing() {
            // Tried again as its backoff allows until it goes through.
            work.press();
        }
        if look.over || look.hard {
            held.at_line = Some(self.refused_at_line.fetch_add(1, Ordering::Relaxed) + 1);
        }
        // Whether the node has no room, or only this tenant, and those that
        // cannot be flushed either, have none.
        let total = look.free + look.stuck + look.reserved;
        let node = look.over || look.hard || self.limit.is_some_and(|limit| total >= limit);
        match node || !(work.failing() || !work.held()) {
            true => Err(self.full(
                work,
                &self.refused,
                "the node has no memory for more writes now",
            )),
            false => Err(self.full(
                work,
                &self.unflushable,
                "rows not yet flushed cannot be flushed now, and hold as much of the node's \
                 memory as they may meanwhile",
            )),
        }
    }

    /// Let go of the lock every write takes, and only then say that writes
    /// are refused at the line, if this one was and it is time to.
    fn unlocked(
        &self,
        work: &TenantWork,
        mut held: MutexGuard<'_, Held>,
        refused: NodeError,
    ) -> Refusal {
        let at_line = held.at_line.take();
        drop(held);
        if let Some(refused) = at_line {
            self.say_at_line(work, refused);
        }
        Refusal::Refused(refused)
    }

    /// Say now and then that writes are refused as the whole process's memory
    /// is at the line, whatever their own tenants hold: it goes on as long as
    /// what the node holds stays there.
    fn say_at_line(&self, work: &TenantWork, refused: u64) {
        let mut said = self.said_at_line.lock().expect("said lock");
        if said.is_none_or(|at| at.elapsed() >= SAID_EVERY) {
            *said = Some(Instant::now());
            tracing::warn!(
                tenant = %work.id,
                refused,
                "writes are refused as the node's memory is at the line its tenants share"
            );
        }
    }

    /// Whether a write to `work`'s tenant is refused, with what `look` says
    /// is held.
    fn refuses(&self, work: &TenantWork, look: &Look) -> bool {
        let limit = self.limit.unwrap_or(usize::MAX);
        let total = look.free + look.stuck + look.reserved;
        let failing = work.failing();
        look.hard
            || match failing || !work.held() {
                true => {
                    let own = work.held_bytes() + work.coming.load(Ordering::SeqCst);
                    look.over
                        || total >= limit
                        || self
                            .limit
                            .is_some_and(|limit| own >= limit / SHARE || look.stuck >= limit / 2)
                }
                // With nothing that can be freed a write is taken: refused,
                // it might be refused for ever. None is over the bound by
                // itself: such a one is refused before it asks for room.
                // At the line, what is not worth a flush is let grow until it
                // is: flushed a write at a time it makes segments to merge.
                false => look.over && look.free >= self.worth() || look.free > 0 && total >= limit,
            }
    }

    fn full(&self, work: &TenantWork, counted: &AtomicU64, why: &'static str) -> NodeError {
        counted.fetch_add(1, Ordering::Relaxed);
        NodeError::Full {
            tenant: work.id.clone(),
            wait: work.flush_backoff.max(Duration::from_secs(1)),
            why,
        }
    }

    /// Ask for a flush of `work` for a write refused until it has had one,
    /// with no more than [`AT_ONCE`] under way, as [`press`] asks. One not
    /// asked for now is asked for as the write is tried again. One whose
    /// flushes are failing takes no other's place, and is tried again as its
    /// backoff allows. One with nothing to flush takes no place and waits for
    /// none. One already asked for takes no other, and its flush task is woken
    /// again: the wake-up may have been used up on a flush that failed. It is
    /// not marked afresh, as a flush that ends meanwhile would leave it marked
    /// with no place among those asked.
    pub(crate) fn ask_flush(&self, work: &Arc<TenantWork>) {
        if work.writer.partition().figures().unflushed == 0 {
            return;
        }
        if work.pressed.load(Ordering::SeqCst) {
            let _ = work.flushes.try_send(());
            return;
        }
        let mut held = self.held.lock().expect("unflushed lock");
        // Looked at again: another write of the tenant's may have had it
        // asked for while this one waited for the lock, and a tenant takes
        // one place at most.
        if work.pressed.load(Ordering::SeqCst) {
            let _ = work.flushes.try_send(());
            return;
        }
        if !work.failing() {
            held.asked.retain(|asked| {
                asked.upgrade().is_some_and(|tenant| {
                    tenant.pressed.load(Ordering::SeqCst) && !tenant.failing() && tenant.held()
                })
            });
            if held.asked.len() >= AT_ONCE {
                let work = Arc::downgrade(work);
                if !held.wanting.iter().any(|waits| waits.ptr_eq(&work)) {
                    held.wanting.push_back(work);
                }
                return;
            }
            held.asked.push(Arc::downgrade(work));
        }
        work.press();
    }

    /// Give a place among the flushes asked for that has come free to one
    /// waiting for it, and press no other: a tenant whose flush came to
    /// nothing, pressed for again, would come to nothing again at once.
    pub(crate) fn place_freed(&self) {
        self.ask_waiting(&mut self.held.lock().expect("unflushed lock"));
    }

    /// Ask for the flushes of those [`Self::ask_flush`] had to leave waiting,
    /// the longest waiting first, as far as there is room among those asked.
    fn ask_waiting(&self, held: &mut Held) {
        if held.wanting.is_empty() {
            return;
        }
        held.asked.retain(|asked| {
            asked.upgrade().is_some_and(|tenant| {
                tenant.pressed.load(Ordering::SeqCst) && !tenant.failing() && tenant.held()
            })
        });
        // Those whose hold is out keep their turn, and are passed over. Each
        // is woken, so that its flush task sees the hold out, and looks for
        // its turn again once it is back.
        let mut lapsed = Vec::new();
        while held.asked.len() < AT_ONCE {
            let Some(waits) = held.wanting.pop_front() else {
                break;
            };
            let Some(tenant) = waits.upgrade().filter(|tenant| !tenant.hold.is_lost()) else {
                continue;
            };
            if !tenant.held() {
                let _ = tenant.flushes.try_send(());
                lapsed.push(waits);
                continue;
            }
            if tenant.pressed.load(Ordering::SeqCst)
                || tenant.writer.partition().figures().unflushed == 0
            {
                continue;
            }
            tenant.press();
            if !tenant.failing() {
                held.asked.push(waits);
            }
        }
        for waits in lapsed.into_iter().rev() {
            held.wanting.push_front(waits);
        }
    }

    /// Hold `work`, marked for an early flush and failing no more, to the
    /// places: one marked while its flushes failed has none. It takes a free
    /// one, or waits for one unmarked.
    pub(crate) fn take_place(&self, work: &Arc<TenantWork>) {
        let mine = Arc::downgrade(work);
        let mut held = self.held.lock().expect("unflushed lock");
        held.asked.retain(|asked| {
            !asked.ptr_eq(&mine)
                && asked.upgrade().is_some_and(|tenant| {
                    tenant.pressed.load(Ordering::SeqCst) && !tenant.failing() && tenant.held()
                })
        });
        if held.asked.len() < AT_ONCE {
            held.asked.push(mine);
            return;
        }
        work.pressed.store(false, Ordering::SeqCst);
        if !held.wanting.iter().any(|waits| waits.ptr_eq(&mine)) {
            held.wanting.push_back(mine);
        }
    }

    /// The most bytes of unflushed rows held, and so the most of one write.
    pub(crate) fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// Whether `batch` is ever refused: what adds no rows is not, as deletes
    /// make room, and a client that declares its collections as it starts is
    /// not turned away.
    pub(crate) fn weighs(&self, batch: &Batch) -> bool {
        (self.limit.is_some() || self.line.is_some()) && adds_rows(batch)
    }

    /// Hold a write of `bytes` to `work`'s tenant to its share of the node,
    /// `own` of the bytes waiting to be embedded being this write's. Looked
    /// at under the lock every write takes its room under, so that no two
    /// both take the last of it.
    fn fits(
        &self,
        work: &TenantWork,
        bytes: usize,
        share: Option<Share>,
        own: usize,
    ) -> std::result::Result<(), Refusal> {
        let Some(Share { capacity, corrects }) = share else {
            return Ok(());
        };
        // One that adds nothing, rows sent again as they are among them,
        // takes its tenant no further, however far past it is.
        if bytes == 0 {
            return Ok(());
        }
        // Published before a commit gives back the room it held.
        let figures = work.writer.partition().figures();
        let in_flight = work.coming.load(Ordering::SeqCst)
            + work.waiting.load(Ordering::SeqCst).saturating_sub(own);
        let alone = figures.resident_live.saturating_add(bytes);
        let after = alone.saturating_add(in_flight);
        if after > capacity {
            let Some(corrects) = corrects else {
                return Err(Refusal::LookUp);
            };
            let allowed = match corrects {
                true => capacity.saturating_add(capacity / FOR_CORRECTIONS),
                false => capacity,
            };
            // For good only where it is too much with nothing else under
            // way: that may yet come to nothing, or be this very write.
            if alone > allowed {
                // A flush frees their vectors only where they are then read
                // from local disk. What it adds is not counted here: the
                // write may still be refused for good after it.
                let frees = match work.writer.partition().keeps_local() {
                    true => figures.unflushed_vectors,
                    false => 0,
                };
                // So too while flushes fail: a passing error of the store's is
                // not for good, and they are tried on their backoff, however
                // many writes ask.
                if alone - frees <= allowed {
                    return Err(Refusal::Unflushed);
                }
                return Err(Refusal::Refused(NodeError::OverCapacity {
                    tenant: work.id.clone(),
                    held: figures.resident_live,
                    capacity,
                    advice: "delete rows first, or give the node more memory",
                }));
            }
            if after > allowed {
                self.own_writes.fetch_add(1, Ordering::Relaxed);
                return Err(Refusal::Refused(NodeError::OwnWrites {
                    tenant: work.id.clone(),
                    wait: Duration::from_secs(1),
                }));
            }
        }
        let by_itself = figures.resident.saturating_add(bytes);
        let actual = by_itself.saturating_add(in_flight);
        let most = capacity.saturating_add(capacity / FOR_THE_DEAD);
        if figures.resident > figures.resident_live && actual > most {
            return Err(Refusal::Dead {
                alone: by_itself > most,
            });
        }
        Ok(())
    }

    /// Say that a write is refused for good for dead rows, now and then.
    pub(crate) fn never_fits(&self, work: &TenantWork, held: usize, capacity: usize) {
        let refused = self.never_fit.fetch_add(1, Ordering::Relaxed) + 1;
        let mut said = self.said_never_fit.lock().expect("said lock");
        if said.is_none_or(|at| at.elapsed() >= SAID_EVERY) {
            *said = Some(Instant::now());
            drop(said);
            tracing::warn!(
                tenant = %work.id,
                held,
                capacity,
                refused,
                "writes are refused for good: no merge of this node's can give back dead rows"
            );
        }
    }

    /// Take room for a write of `bytes` to `work`'s tenant while its vectors
    /// are made by `on`, or refuse it. One whose embedders have nothing
    /// waiting on them is taken however much waits on others: a slow one is
    /// not to stop the writes of the rest.
    pub(crate) fn wait(
        self: &Arc<Self>,
        work: &Arc<TenantWork>,
        bytes: usize,
        on: Vec<Embedding>,
        share: Option<Share>,
    ) -> std::result::Result<Waiting, Refusal> {
        let mut held = self.held.lock().expect("unflushed lock");
        self.fits(work, bytes, share, 0)?;
        if let Err(refused) = self.room_for(work, &mut held) {
            return Err(self.unlocked(work, held, refused));
        }
        if let Some(limit) = self.limit {
            let own = work.waiting.load(Ordering::SeqCst);
            let alone = on.iter().all(|on| !held.waiting_on.contains_key(on));
            if !alone && (held.waiting >= (limit / 2).max(1) || own >= (limit / SHARE).max(1)) {
                return Err(Refusal::Refused(self.full(
                    work,
                    &self.vectors_full,
                    "as many writes wait for their vectors to be made as may",
                )));
            }
        }
        held.waiting += bytes;
        for on in &on {
            *held.waiting_on.entry(on.clone()).or_default() += 1;
        }
        work.waiting.fetch_add(bytes, Ordering::SeqCst);
        Ok(Waiting {
            node: self.clone(),
            tenant: Arc::downgrade(work),
            bytes,
            on,
            released: false,
        })
    }

    /// [`Self::admit_within`] of a tenant with no share to fit.
    #[cfg(test)]
    pub(crate) fn admit(self: &Arc<Self>, work: &Arc<TenantWork>, bytes: usize) -> Result<Coming> {
        match self.admit_within(work, bytes, None, &mut None) {
            Ok(coming) => Ok(coming),
            Err(Refusal::Refused(refused)) => Err(refused),
            Err(other) => panic!("{other:?}"),
        }
    }

    /// Take room for a write of `bytes` to `work`'s tenant until it is
    /// committed, or refuse it, giving back in the same step the room it
    /// took as `waiting` for its vectors: nothing takes it in between.
    pub(crate) fn admit_within(
        self: &Arc<Self>,
        work: &Arc<TenantWork>,
        bytes: usize,
        share: Option<Share>,
        waiting: &mut Option<Waiting>,
    ) -> std::result::Result<Coming, Refusal> {
        let mut held = self.held.lock().expect("unflushed lock");
        let own = waiting.as_ref().map_or(0, |waiting| waiting.bytes);
        self.fits(work, bytes, share, own)?;
        if let Some(mut waiting) = waiting.take() {
            waiting.release(&mut held);
        }
        if let Err(refused) = self.room_for(work, &mut held) {
            return Err(self.unlocked(work, held, refused));
        }
        work.coming.fetch_add(bytes, Ordering::SeqCst);
        // The next write, to whichever tenant, is weighed with these.
        held.count(work);
        Ok(Coming {
            node: self.clone(),
            tenant: Arc::downgrade(work),
            bytes,
        })
    }

    /// The process's measured memory, where there is a line to hold it to
    /// and it can be read.
    fn anon(&self, held: &mut Held) -> Option<u64> {
        let line = self.line.as_ref()?;
        let now = Instant::now();
        let stale = held
            .looked
            .is_none_or(|(at, _)| now.duration_since(at) >= LOOKED_FOR);
        if stale {
            held.looked = line.anon.anon().map(|anon| (now, anon));
        }
        held.looked.map(|(_, anon)| anon)
    }
}

/// Ask for flushes of the tenants holding the most, [`AT_ONCE`] at a time,
/// until those not being flushed hold less than `under` between them. One
/// whose hold has run out is passed over, as is one whose flushes are
/// failing, which is tried again as its backoff allows. The next is asked
/// for as a flush ends. Those asked, and those still being flushed, are
/// given back.
fn press(tenants: &[Arc<TenantWork>], sizes: &[usize], under: usize) -> Vec<Weak<TenantWork>> {
    let mut asked = Vec::new();
    let mut waiting: Vec<(usize, &Arc<TenantWork>)> = Vec::new();
    let (mut left, mut under_way) = (0, 0);
    for (tenant, &size) in tenants.iter().zip(sizes) {
        if size == 0 || !tenant.held() || tenant.failing() {
            continue;
        }
        if tenant.pressed.load(Ordering::SeqCst) {
            under_way += 1;
            tenant.press();
            asked.push(Arc::downgrade(tenant));
            continue;
        }
        left += size;
        waiting.push((size, tenant));
    }
    waiting.sort_unstable_by_key(|(size, _)| std::cmp::Reverse(*size));
    for (size, tenant) in waiting {
        if under_way >= AT_ONCE || left < under || left == 0 {
            break;
        }
        tenant.press();
        asked.push(Arc::downgrade(tenant));
        left -= size;
        under_way += 1;
    }
    asked
}

/// Whether any of `batch` adds rows.
pub(crate) fn adds_rows(batch: &Batch) -> bool {
    !batch.mutations.iter().all(adds_no_rows)
}

fn adds_no_rows(mutation: &Mutation) -> bool {
    matches!(
        mutation,
        Mutation::Delete { .. }
            | Mutation::DeleteWhere { .. }
            | Mutation::DropCollection(_)
            | Mutation::CreateCollection(_)
            | Mutation::AddProperty { .. }
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::Instant;
    use vellev_core::{
        Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
        ObjectId, Property, TenantId,
    };
    use vellev_embed::{Embedders, Settings as EmbedSettings};
    use vellev_storage::blobs::ObjectBlobs;
    use vellev_storage::coordinator::MemoryCoordinator;
    use vellev_storage::{Mutation, Stop};

    use super::{FOR_CORRECTIONS, FOR_THE_DEAD};
    use crate::{Node, NodeError, Settings, Tenant};

    /// A node holding one tenant with one row not yet flushed, and no bound
    /// that would ask for its flush.
    async fn one_unflushed_row() -> (Node, Arc<Tenant>) {
        let node = empty_node();
        let tenant = unflushed_row(&node, "acme").await;
        (node, tenant)
    }

    fn empty_node() -> Node {
        empty_node_with(|_| {})
    }

    fn empty_node_with(set: impl FnOnce(&mut Settings)) -> Node {
        let store = ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new()));
        let mut settings = Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        };
        set(&mut settings);
        Node::new(
            Arc::new(MemoryCoordinator::default()),
            Arc::new(store),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        )
    }

    /// A tenant of `node`'s with one row not yet flushed.
    async fn unflushed_row(node: &Node, name: &str) -> Arc<Tenant> {
        let id = TenantId::new(name).unwrap();
        node.create_tenant(&id).await.unwrap();
        let tenant = node.tenant(&id).await.unwrap();
        let notes = CollectionName::new("notes").unwrap();
        let collection = Mutation::CreateCollection(Box::new(Collection {
            name: notes.clone(),
            properties: vec![Property::new("title", DataType::Text).searchable()],
            embedding: Embedding {
                provider: EmbeddingProvider::None,
                model: "stand-in".into(),
                dimensions: 2,
                query_prefix: None,
                document_prefix: None,
                properties: vec![],
            },
            distance: Distance::Cosine,
            bm25: Bm25::default(),
            access_rule: None,
            backup: true,
        }));
        let row = Mutation::Upsert {
            collection: notes,
            id: ObjectId(uuid::Uuid::from_u128(1)),
            properties: serde_json::Map::new(),
            vector: Some(vec![1.0, 0.0]),
            only_if_version: None,
        };
        tenant.write(vec![collection, row]).await.unwrap();
        tenant
    }

    /// Give `tenant` a place among the flushes asked for, its flush task not
    /// woken: as one whose flush is under way holds it.
    fn takes_a_place(node: &Node, tenant: &Tenant) {
        tenant.work.pressed.store(true, Ordering::SeqCst);
        let mut held = node.0.unflushed.held.lock().unwrap();
        held.asked.push(Arc::downgrade(&tenant.work));
    }

    async fn until(what: &str, holds: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !holds() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{what}"));
    }

    fn flushed(tenant: &Tenant) -> bool {
        tenant.partition().figures().unflushed == 0
    }

    /// A tenant whose hold runs out gives its place to one waiting, and is no
    /// longer marked, so that back again it waits for a place like any other.
    #[tokio::test]
    async fn a_lapsed_tenant_gives_up_its_place_and_waits_for_another() {
        let node = empty_node();
        let lapsed = unflushed_row(&node, "lapsed").await;
        let busy = unflushed_row(&node, "busy").await;
        let waits = unflushed_row(&node, "waits").await;
        let work = lapsed.work.clone();
        // All of this before any flush task runs: the runtime has one thread.
        node.0.unflushed.ask_flush(&work);
        takes_a_place(&node, &busy);
        node.0.unflushed.ask_flush(&waits.work);
        // Run out, and not lost.
        *work.deadline.lock().unwrap() = Instant::now();

        until("its place went to no other", || flushed(&waits)).await;
        assert!(!work.pressed.load(Ordering::SeqCst));
        assert!(!flushed(&lapsed));

        // Both places taken as the hold comes back.
        let also = unflushed_row(&node, "also").await;
        takes_a_place(&node, &also);
        *work.deadline.lock().unwrap() = Instant::now() + Duration::from_secs(60);
        let _ = work.flushes.try_send(());
        until("it did not wait for a place", || {
            !node.0.unflushed.held.lock().unwrap().wanting.is_empty()
        })
        .await;
        assert!(!flushed(&lapsed));

        busy.work.pressed.store(false, Ordering::SeqCst);
        node.0.unflushed.place_freed();

        until("it was never flushed", || flushed(&lapsed)).await;
    }

    /// Two writes of one tenant refused at once, each having seen no flush
    /// asked for before either has the lock, take one place between them.
    /// The runtime has one thread, which the test keeps, so the flush asked
    /// for cannot run in between.
    #[tokio::test]
    async fn two_refusals_of_one_tenant_at_once_take_one_place() {
        let (node, tenant) = one_unflushed_row().await;

        let unflushed = node.0.unflushed.clone();
        let held = unflushed.held.lock().unwrap();
        let asking: Vec<_> = (0..2)
            .map(|_| {
                let (unflushed, work) = (unflushed.clone(), tenant.work.clone());
                std::thread::spawn(move || unflushed.ask_flush(&work))
            })
            .collect();
        // Long enough for both to have come to the lock.
        std::thread::sleep(Duration::from_millis(200));
        drop(held);
        for thread in asking {
            thread.join().unwrap();
        }

        assert_eq!(unflushed.held.lock().unwrap().asked.len(), 1);
    }

    /// A tenant already asked for, whose wake-up has been used up, is sent
    /// one again by a refused write, and takes no second place.
    #[tokio::test]
    async fn a_tenant_already_asked_for_is_woken_again_and_takes_no_place() {
        let (node, tenant) = one_unflushed_row().await;
        // Marked, with nothing sent to its flush task: it looks by itself
        // only after a minute or more.
        tenant.work.pressed.store(true, Ordering::SeqCst);

        node.0.unflushed.ask_flush(&tenant.work);

        assert!(tenant.work.pressed.load(Ordering::SeqCst));
        assert_eq!(node.0.unflushed.held.lock().unwrap().asked.len(), 0);
        let flushed = async {
            while tenant.partition().figures().unflushed != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), flushed)
            .await
            .expect("the flush task was not woken");
    }

    /// A tenant waiting for a place keeps its turn through a hold that runs
    /// out, and then through another.
    #[tokio::test]
    async fn a_tenant_waiting_through_a_second_lapse_keeps_its_turn() {
        let node = empty_node();
        let lapsing = unflushed_row(&node, "lapsing").await;
        let busy = unflushed_row(&node, "busy").await;
        let also = unflushed_row(&node, "also").await;
        let work = lapsing.work.clone();
        let run_out = || *work.deadline.lock().unwrap() = Instant::now();
        let come_back = || {
            *work.deadline.lock().unwrap() = Instant::now() + Duration::from_secs(60);
        };
        let waiting = || node.0.unflushed.held.lock().unwrap().wanting.len();
        node.0.unflushed.ask_flush(&work);
        takes_a_place(&node, &busy);
        run_out();
        until("its mark stayed", || !work.pressed.load(Ordering::SeqCst)).await;
        takes_a_place(&node, &also);
        come_back();
        let _ = work.flushes.try_send(());
        until("it did not wait for a place", || waiting() == 1).await;

        // Passed over while out, which is all that wakes its flush task.
        run_out();
        busy.work.pressed.store(false, Ordering::SeqCst);
        node.0.unflushed.place_freed();
        assert_eq!(waiting(), 1);
        assert!(!flushed(&lapsing));
        until("the lapse was never seen", || {
            work.flushes.capacity() == work.flushes.max_capacity()
        })
        .await;

        // The task finds its hold back on its own, a third of a lease after
        // it last looked.
        come_back();
        tokio::time::timeout(Duration::from_secs(30), async {
            while !flushed(&lapsing) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("it was never flushed");
    }

    /// A write refused as its tenant's hold is out, its rows holding what they
    /// may until it is back, is counted with those of failing flushes.
    #[tokio::test]
    async fn a_write_refused_while_the_hold_is_out_is_counted_apart() {
        let node = empty_node_with(|settings| settings.unflushed_bytes = Some(200 * 1024));
        let tenant = unflushed_row(&node, "acme").await;
        // Reckoned at about 80 KiB, text counting twice: over a quarter of the
        // bound, and under the half that asks for a flush.
        let large = |id: u128| {
            let title = serde_json::json!({ "title": "x".repeat(40 * 1024) });
            vec![Mutation::Upsert {
                collection: CollectionName::new("notes").unwrap(),
                id: ObjectId(uuid::Uuid::from_u128(id)),
                properties: title.as_object().unwrap().clone(),
                vector: Some(vec![1.0, 0.0]),
                only_if_version: None,
            }]
        };
        tenant.write(large(2)).await.unwrap();
        *tenant.work.deadline.lock().unwrap() = Instant::now();

        let refused = tenant.write(large(3)).await;

        assert!(
            matches!(&refused, Err(NodeError::Full { why, .. }) if why.contains("cannot be flushed")),
            "{refused:?}"
        );
        assert_eq!(node.flushing().unflushable, 1);
        assert_eq!(node.flushing().full, 0);
    }

    /// A tenant passed over while waiting, whose hold is back before its flush
    /// task has looked, is given a free place all the same.
    #[tokio::test]
    async fn a_tenant_back_before_its_task_looks_is_given_a_free_place() {
        let node = empty_node();
        let lapsing = unflushed_row(&node, "lapsing").await;
        let busy = unflushed_row(&node, "busy").await;
        let also = unflushed_row(&node, "also").await;
        let work = lapsing.work.clone();
        takes_a_place(&node, &busy);
        takes_a_place(&node, &also);
        node.0.unflushed.ask_flush(&work);
        busy.work.pressed.store(false, Ordering::SeqCst);

        // All of this before any flush task runs: the runtime has one thread.
        *work.deadline.lock().unwrap() = Instant::now();
        node.0.unflushed.place_freed();
        assert_eq!(node.0.unflushed.held.lock().unwrap().wanting.len(), 1);
        *work.deadline.lock().unwrap() = Instant::now() + Duration::from_secs(60);

        until("it was never flushed", || flushed(&lapsing)).await;
    }

    /// A tenant marked while its flushes failed, with no place, waits for one
    /// once it fails no more.
    #[tokio::test]
    async fn a_tenant_marked_without_a_place_waits_for_one_once_it_recovers() {
        let node = empty_node();
        let recovered = unflushed_row(&node, "recovered").await;
        let busy = unflushed_row(&node, "busy").await;
        let also = unflushed_row(&node, "also").await;
        takes_a_place(&node, &busy);
        takes_a_place(&node, &also);
        recovered.work.pressed.store(true, Ordering::SeqCst);

        let _ = recovered.work.flushes.try_send(());

        until("it did not wait for a place", || {
            !node.0.unflushed.held.lock().unwrap().wanting.is_empty()
        })
        .await;
        assert!(!recovered.work.pressed.load(Ordering::SeqCst));
        assert!(!flushed(&recovered));
        busy.work.pressed.store(false, Ordering::SeqCst);
        node.0.unflushed.place_freed();
        until("it was never flushed", || flushed(&recovered)).await;
    }

    /// A flush asked for that finds its rows taken by another gives its place
    /// to one waiting.
    #[tokio::test]
    async fn a_flush_that_finds_nothing_gives_its_place_to_one_waiting() {
        let node = empty_node();
        let taken = unflushed_row(&node, "taken").await;
        let busy = unflushed_row(&node, "busy").await;
        let waits = unflushed_row(&node, "waits").await;
        let mut building = taken.work.writer.building_when_free().await;
        node.0.unflushed.ask_flush(&taken.work);
        takes_a_place(&node, &busy);
        node.0.unflushed.ask_flush(&waits.work);
        until("the flush asked for never came to wait", || {
            taken.work.settling.flushing.load(Ordering::SeqCst) == 1
        })
        .await;

        building.flush(&Stop::new()).await.unwrap();
        drop(building);

        until("its place went to no other", || flushed(&waits)).await;
        assert!(!taken.work.pressed.load(Ordering::SeqCst));
    }

    /// A tenant found failing from a flush made elsewhere, before its own
    /// could be tried, gives its place to one waiting.
    #[tokio::test]
    async fn a_failure_elsewhere_gives_the_place_to_one_waiting() {
        let node = empty_node();
        let failing = unflushed_row(&node, "failing").await;
        let busy = unflushed_row(&node, "busy").await;
        let waits = unflushed_row(&node, "waits").await;
        node.0.unflushed.ask_flush(&failing.work);
        takes_a_place(&node, &busy);
        node.0.unflushed.ask_flush(&waits.work);
        // As a flush made elsewhere that failed leaves it.
        let later = Instant::now() + Duration::from_secs(60);
        *failing.work.backoff.lock().unwrap() = (1, Some(later));

        until("its place went to no other", || flushed(&waits)).await;
        assert!(!flushed(&failing));
    }

    /// A tenant as far past its share as corrections are let, with as much of
    /// every segment dead as reclaiming leaves, is within what it may hold with
    /// the dead: past that it would be told to wait with no merge coming.
    #[test]
    fn what_reclaiming_leaves_fits_beside_the_corrections() {
        let corrected = 1.0 + 1.0 / FOR_CORRECTIONS as f64;
        let held = corrected / (1.0 - vellev_storage::RECLAIMED_STALE);
        assert!(held < 1.0 + 1.0 / FOR_THE_DEAD as f64, "{held}");
    }
}
