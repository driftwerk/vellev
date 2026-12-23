//! The bytes of unflushed rows the node holds across its tenants (DW-1052).
//! A tenant's rows are bounded by count, [`crate::Settings::backlog_rows`],
//! which says nothing of what many tenants hold between them: a few written
//! to at once fill a container before any of them is due a flush.
//!
//! Past half of [`crate::Settings::unflushed_bytes`] the tenants holding the
//! most are flushed early, [`AT_ONCE`] at a time, until what the others hold
//! is under that half again. At the whole of it writes are refused,
//! [`NodeError::Full`], until a flush frees room. A tenant whose flushes are
//! failing counts for no more than a [`SHARE`] of the bound, and is refused
//! once it holds that much: what it cannot give up is not to stop the rest.
//!
//! A write let through is counted until it is committed by what it is
//! reckoned to add, a row changed in part counted whole, so that writes
//! arriving at once cannot all take the same room. One is let through while
//! there is any room, so the bound is passed by at most that write; besides
//! it, by what failing tenants hold past their share, by rows replayed as a
//! tenant is opened, and by what deletes add.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::time::Instant;
use vellev_storage::{Batch, Mutation};

use crate::{HardLine, NodeError, Result, TenantWork};

/// How long a reading of the process's memory is taken as current.
const LOOKED_FOR: Duration = Duration::from_millis(100);

/// The most tenants flushed early at once: each flush takes memory of its own
/// while it builds.
const AT_ONCE: usize = 2;

/// The part of the bound, one in this many, that a tenant whose flushes are
/// failing may hold.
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
    /// What the writes let through and not yet committed are reckoned at.
    coming: usize,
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
        self.node.held.lock().expect("unflushed lock").coming -= self.bytes;
        if let Some(tenant) = self.tenant.upgrade() {
            tenant.coming.fetch_sub(self.bytes, Ordering::SeqCst);
        }
        // Its rows are held by now, if it was committed: the last of a
        // burst is seen to here, whether or not its caller still waits.
        self.node.relieve();
    }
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

    /// Ask for early flushes if more than half the bound is held, or the
    /// memory is at the line for writes.
    pub(crate) fn relieve(&self) {
        if self.limit.is_none() && self.line.is_none() {
            return;
        }
        let ((tenants, sizes), over) = {
            let mut held = self.held.lock().expect("unflushed lock");
            (held.sizes(), self.over_the_line(&mut held))
        };
        let under = match over {
            true => 0,
            false => self.limit.map_or(usize::MAX, |limit| limit / 2),
        };
        if sizes.iter().sum::<usize>() >= under {
            press(&tenants, &sizes, under);
        }
    }

    /// Take room for `batch`, written to `work`'s tenant and reckoned to add
    /// `bytes`, or refuse it.
    pub(crate) fn admit(
        self: &Arc<Self>,
        work: &Arc<TenantWork>,
        batch: &Batch,
        bytes: impl FnOnce() -> usize,
    ) -> Result<Option<Coming>> {
        // What adds no rows is never refused: deletes make room, and a client
        // that declares its collections as it starts is not turned away.
        if (self.limit.is_none() && self.line.is_none()) || batch.mutations.iter().all(adds_no_rows)
        {
            return Ok(None);
        }
        let limit = self.limit.unwrap_or(usize::MAX);
        let share = self.limit.map_or(usize::MAX, |limit| limit / SHARE);
        // Reckoned first: it reads the tenant's state.
        let bytes = bytes();
        let mut held = self.held.lock().expect("unflushed lock");
        let (tenants, sizes) = held.sizes();
        let counted: usize = tenants
            .iter()
            .zip(&sizes)
            .map(|(tenant, &size)| match tenant.failing() {
                true => size.min(share),
                false => size,
            })
            .sum();
        let total = counted + held.coming;
        let over = self.over_the_line(&mut held);
        let its_share_taken =
            work.failing() && work.held_bytes() + work.coming.load(Ordering::SeqCst) >= share;
        // With nothing held and nothing coming a write is taken, however
        // large it is and whatever the memory: refused, it might be refused
        // for ever. It is flushed once it is in.
        if its_share_taken || total > 0 && (over || total >= limit) {
            // At the memory line, whatever is held is worth freeing.
            press(&tenants, &sizes, if over { 0 } else { limit / 2 });
            if its_share_taken {
                // Tried again as its backoff allows until it goes through.
                work.press();
            }
            self.refused.fetch_add(1, Ordering::Relaxed);
            return Err(NodeError::Full {
                tenant: work.id.clone(),
                wait: work.flush_backoff.max(Duration::from_secs(1)),
            });
        }
        held.coming += bytes;
        work.coming.fetch_add(bytes, Ordering::SeqCst);
        Ok(Some(Coming {
            node: self.clone(),
            tenant: Arc::downgrade(work),
            bytes,
        }))
    }
}

impl Unflushed {
    /// Whether the process's measured memory is at or past the line for
    /// writes. Not where it cannot be read.
    fn over_the_line(&self, held: &mut Held) -> bool {
        let Some(line) = &self.line else {
            return false;
        };
        let now = Instant::now();
        let stale = held
            .looked
            .is_none_or(|(at, _)| now.duration_since(at) >= LOOKED_FOR);
        if stale {
            held.looked = line.anon.anon().map(|anon| (now, anon));
        }
        held.looked.is_some_and(|(_, anon)| anon >= line.writes_at)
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
