//! The bytes of unflushed rows the node holds across its tenants (DW-1052).
//! A tenant's rows are bounded by count, [`crate::Settings::backlog_rows`],
//! which says nothing of what many tenants hold between them: a few written
//! to at once fill a container before any of them is due a flush.
//!
//! Past half of [`crate::Settings::unflushed_bytes`] the tenants holding the
//! most are flushed early, [`AT_ONCE`] at a time. At the whole of it writes
//! are refused, [`NodeError::Full`], until a flush frees room, and so they
//! are while the measured memory is at the line for writes.
//!
//! A tenant is stuck while its flushes fail or its hold has run out: what it
//! holds cannot be freed. A failing tenant takes writes only while it holds
//! under a [`SHARE`] of the bound and the stuck hold under half of it
//! between them. A tenant that is not stuck is refused only while something
//! can be freed: at the line for writes, while what can be freed is worth a
//! flush (see [`WORTH`]), and at the bound while there is any. At the hard line every write that adds rows is refused. All that is held is
//! counted, stuck or not.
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

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::time::Instant;
use vellev_core::Embedding;
use vellev_storage::{Batch, Mutation};

use crate::{HardLine, NodeError, Result, TenantWork};

/// How long a reading of the process's memory is taken as current.
const LOOKED_FOR: Duration = Duration::from_millis(100);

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

#[derive(Debug)]
pub(crate) struct Unflushed {
    /// `None` for no bound.
    limit: Option<usize>,
    /// Where the process's memory is read, and writes refused by it.
    line: Option<HardLine>,
    held: Mutex<Held>,
    /// Writes refused at the bound.
    pub(crate) refused: AtomicU64,
}

#[derive(Debug, Default)]
struct Held {
    tenants: Vec<Weak<TenantWork>>,
    /// What the writes waiting for their vectors are reckoned at.
    waiting: usize,
    /// How many writes wait on each way of embedding.
    waiting_on: HashMap<Embedding, usize>,
    /// The last reading of the process's memory, and when.
    looked: Option<(Instant, u64)>,
}

impl Held {
    /// The tenants still open and about the bytes each holds unflushed.
    fn sizes(&self) -> (Vec<Arc<TenantWork>>, Vec<usize>) {
        let tenants: Vec<Arc<TenantWork>> = self.tenants.iter().filter_map(Weak::upgrade).collect();
        let sizes = tenants.iter().map(|tenant| tenant.held_bytes()).collect();
        (tenants, sizes)
    }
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
        if let Some(tenant) = self.tenant.upgrade() {
            let _held = self.node.held.lock().expect("unflushed lock");
            tenant.coming.fetch_sub(self.bytes, Ordering::SeqCst);
        }
        // Its rows are held by now, if it was committed: the last of a
        // burst is seen to here, whether or not its caller still waits.
        self.node.relieve();
    }
}

/// The room a write takes while its vectors are made.
#[derive(Debug)]
pub(crate) struct Waiting {
    node: Arc<Unflushed>,
    tenant: Weak<TenantWork>,
    bytes: usize,
    on: Vec<Embedding>,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut held = self.node.held.lock().expect("unflushed lock");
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
    tenants: Vec<Arc<TenantWork>>,
    sizes: Vec<usize>,
    /// Of the tenants that can be flushed.
    free: usize,
    /// Of those that cannot.
    stuck: usize,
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
        })
    }

    pub(crate) fn opened(&self, work: &Arc<TenantWork>) {
        let mut held = self.held.lock().expect("unflushed lock");
        held.tenants.retain(|tenant| tenant.strong_count() > 0);
        held.tenants.push(Arc::downgrade(work));
    }

    /// Ask for early flushes if more than half of what can be freed of the
    /// bound is held, or the memory is at the line for writes.
    pub(crate) fn relieve(&self) {
        if self.limit.is_none() && self.line.is_none() {
            return;
        }
        let look = self.look(&mut self.held.lock().expect("unflushed lock"));
        self.press_for(&look);
    }

    fn press_for(&self, look: &Look) {
        let mut under = self
            .limit
            .map_or(usize::MAX, |limit| limit.saturating_sub(look.stuck) / 2);
        if look.over {
            under = under.min(self.worth());
        }
        if look.free >= under {
            press(&look.tenants, &look.sizes, under);
        }
    }

    /// See [`WORTH`].
    fn worth(&self) -> usize {
        self.limit
            .map_or(WORTH_UNBOUNDED, |limit| (limit / WORTH).max(1))
    }

    fn look(&self, held: &mut Held) -> Look {
        let (tenants, sizes) = held.sizes();
        let (mut free, mut stuck) = (0, 0);
        for (tenant, &size) in tenants.iter().zip(&sizes) {
            let bytes = size + tenant.coming.load(Ordering::SeqCst);
            match tenant.failing() || !tenant.held() {
                true => stuck += bytes,
                false => free += bytes,
            }
        }
        let anon = self.anon(held);
        let line = self.line.as_ref();
        let past =
            |at: fn(&HardLine) -> u64| line.zip(anon).is_some_and(|(line, anon)| anon >= at(line));
        Look {
            tenants,
            sizes,
            free,
            stuck,
            over: past(|line| line.writes_at),
            hard: past(|line| line.at),
        }
    }

    /// Refuse a write to `work`'s tenant if there is no room for one now,
    /// asking for what would make room.
    fn room_for(&self, work: &Arc<TenantWork>, held: &mut Held) -> Result<()> {
        let limit = self.limit.unwrap_or(usize::MAX);
        let look = self.look(held);
        let total = look.free + look.stuck;
        let failing = work.failing();
        let refused = look.hard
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
            };
        if !refused {
            return Ok(());
        }
        self.press_for(&look);
        if failing {
            // Tried again as its backoff allows until it goes through.
            work.press();
        }
        Err(self.full(work))
    }

    fn full(&self, work: &TenantWork) -> NodeError {
        self.refused.fetch_add(1, Ordering::Relaxed);
        NodeError::Full {
            tenant: work.id.clone(),
            wait: work.flush_backoff.max(Duration::from_secs(1)),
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
        (self.limit.is_some() || self.line.is_some()) && !batch.mutations.iter().all(adds_no_rows)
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
    ) -> Result<Waiting> {
        let mut held = self.held.lock().expect("unflushed lock");
        self.room_for(work, &mut held)?;
        if let Some(limit) = self.limit {
            let own = work.waiting.load(Ordering::SeqCst);
            let alone = on.iter().all(|on| !held.waiting_on.contains_key(on));
            if !alone && (held.waiting >= (limit / 2).max(1) || own >= (limit / SHARE).max(1)) {
                return Err(self.full(work));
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
        })
    }

    /// Take room for a write of `bytes` to `work`'s tenant until it is
    /// committed, or refuse it.
    pub(crate) fn admit(self: &Arc<Self>, work: &Arc<TenantWork>, bytes: usize) -> Result<Coming> {
        let mut held = self.held.lock().expect("unflushed lock");
        self.room_for(work, &mut held)?;
        work.coming.fetch_add(bytes, Ordering::SeqCst);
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
/// for as a flush ends.
fn press(tenants: &[Arc<TenantWork>], sizes: &[usize], under: usize) {
    let mut waiting: Vec<(usize, &Arc<TenantWork>)> = Vec::new();
    let (mut left, mut under_way) = (0, 0);
    for (tenant, &size) in tenants.iter().zip(sizes) {
        if size == 0 || !tenant.held() || tenant.failing() {
            continue;
        }
        if tenant.pressed.load(Ordering::SeqCst) {
            under_way += 1;
            tenant.press();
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
        left -= size;
        under_way += 1;
    }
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
