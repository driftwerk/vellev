//! The bytes of unflushed rows the node holds across its tenants (DW-1052).
//! A tenant's rows are bounded by count, [`crate::Settings::backlog_rows`],
//! which says nothing of what many tenants hold between them: a few written
//! to at once fill a container before any of them is due a flush.
//!
//! Past half of [`crate::Settings::unflushed_bytes`] the tenants holding the
//! most are flushed early, until what the others hold is under that half
//! again. At the whole of it writes are refused, [`NodeError::Full`], until
//! a flush frees room. A write let through is counted by an estimate until
//! it is committed, so that writes arriving at once cannot all take the
//! same room; the bound is passed by at most one write.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::time::Instant;
use vellev_storage::{Batch, Mutation};

use crate::{HardLine, NodeError, Result, TenantWork};

/// How long a reading of the process's memory is taken as current.
const LOOKED_FOR: Duration = Duration::from_millis(100);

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

/// The room a write takes until it is committed, or given up.
#[derive(Debug)]
pub(crate) struct Coming {
    node: Arc<Unflushed>,
    bytes: usize,
}

impl Drop for Coming {
    fn drop(&mut self) {
        self.node.held.lock().expect("unflushed lock").coming -= self.bytes;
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

    /// Ask for early flushes if more than half the bound is held: after a
    /// write is applied, so that the last of a burst is seen to.
    pub(crate) fn relieve(&self) {
        let Some(limit) = self.limit else {
            return;
        };
        let (tenants, sizes) = self.held.lock().expect("unflushed lock").sizes();
        if sizes.iter().sum::<usize>() >= limit / 2 {
            press(&tenants, &sizes, limit / 2);
        }
    }

    /// Take room for `batch`, written to `work`'s tenant, or refuse it.
    pub(crate) fn admit(
        self: &Arc<Self>,
        work: &TenantWork,
        batch: &Batch,
    ) -> Result<Option<Coming>> {
        // What adds no rows is never refused: deletes make room, and a client
        // that declares its collections as it starts is not turned away.
        if (self.limit.is_none() && self.line.is_none()) || batch.mutations.iter().all(adds_no_rows)
        {
            return Ok(None);
        }
        let limit = self.limit.unwrap_or(usize::MAX);
        let bytes = reckoned(batch);
        let mut held = self.held.lock().expect("unflushed lock");
        let (tenants, sizes) = held.sizes();
        let total = sizes.iter().sum::<usize>() + held.coming;
        // With nothing held, any write is taken, however large: refused, it
        // would be refused for ever.
        let over = self.over_the_line(&mut held);
        if over || total >= limit {
            // At the memory line, whatever is held is worth freeing.
            press(&tenants, &sizes, if over { 0 } else { limit / 2 });
            self.refused.fetch_add(1, Ordering::Relaxed);
            return Err(NodeError::Full {
                tenant: work.id.clone(),
                wait: work.flush_backoff.max(Duration::from_secs(1)),
            });
        }
        held.coming += bytes;
        Ok(Some(Coming {
            node: self.clone(),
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

/// Ask for flushes of the tenants holding the most, until those not being
/// flushed hold less than `under` between them. One whose flushes are
/// failing, or whose hold has run out, is passed over.
fn press(tenants: &[Arc<TenantWork>], sizes: &[usize], under: usize) {
    let mut waiting: Vec<(usize, &Arc<TenantWork>)> = Vec::new();
    let mut left = 0;
    for (tenant, &size) in tenants.iter().zip(sizes) {
        if size == 0 || !tenant.held() || !tenant.flush_may_be_tried() {
            continue;
        }
        if tenant.pressed.load(Ordering::SeqCst) {
            let _ = tenant.flushes.try_send(());
            continue;
        }
        left += size;
        waiting.push((size, tenant));
    }
    waiting.sort_unstable_by_key(|(size, _)| std::cmp::Reverse(*size));
    for (size, tenant) in waiting {
        if left < under || left == 0 {
            break;
        }
        tenant.pressed.store(true, Ordering::SeqCst);
        let _ = tenant.flushes.try_send(());
        left -= size;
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

/// About what `batch` will add to the rows held: its vectors and text.
fn reckoned(batch: &Batch) -> usize {
    let vector = |vector: &Option<Vec<f32>>| vector.as_ref().map_or(0, |v| v.len() * 4);
    let json = |properties: &serde_json::Map<String, serde_json::Value>| {
        let value = |(key, value): (&String, &serde_json::Value)| {
            key.len() + value.as_str().map_or(16, str::len)
        };
        properties.iter().map(value).sum::<usize>()
    };
    let one = |mutation: &Mutation| match mutation {
        Mutation::Upsert {
            properties,
            vector: v,
            ..
        }
        | Mutation::Insert {
            properties,
            vector: v,
            ..
        }
        | Mutation::Patch {
            properties,
            vector: v,
            ..
        } => json(properties) + vector(v),
        _ => 0,
    };
    batch.mutations.iter().map(one).sum()
}
