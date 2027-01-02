//! The tenants whose opening ended in a panic here, and how long each waits
//! before it is opened again: a panic that repeats, as of a bad release or of
//! one tenant's data, would otherwise have the tenant loaded for every
//! request. Each node keeps its own, and loses it as it restarts.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use vellev_core::TenantId;

/// The wait after a second panic, which each one more doubles.
const FIRST_WAIT: Duration = Duration::from_secs(5);
const LONGEST_WAIT: Duration = Duration::from_secs(300);
/// How long after its last panic a tenant's count is forgotten.
const FORGOTTEN_AFTER: Duration = Duration::from_secs(30 * 60);

/// How a tenant stood as a panic of it was counted.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Standing {
    pub(crate) panics: u32,
    pub(crate) wait: Duration,
}

#[derive(Debug, Clone, Copy)]
struct Counted {
    panics: u32,
    last: Instant,
}

impl Counted {
    /// How long a tenant of `self.panics` waits from its last.
    fn waits(&self) -> Duration {
        self.panics.checked_sub(2).map_or(Duration::ZERO, |more| {
            FIRST_WAIT
                .saturating_mul(1 << more.min(16))
                .min(LONGEST_WAIT)
        })
    }

    /// What is left of the wait, if anything.
    fn left(&self) -> Option<Duration> {
        let left = self.waits().checked_sub(self.last.elapsed());
        left.filter(|left| !left.is_zero())
    }
}

/// Added to as a panic unwinds, so that nothing here panics.
#[derive(Debug, Default)]
pub(crate) struct Panicked(Mutex<HashMap<TenantId, Counted>>);

impl Panicked {
    pub(crate) fn add(&self, tenant: &TenantId) -> Standing {
        let mut counted = self.counted();
        counted.retain(|_, counted| counted.last.elapsed() < FORGOTTEN_AFTER);
        let last = Instant::now();
        let of_tenant = counted
            .entry(tenant.clone())
            .or_insert(Counted { panics: 0, last });
        of_tenant.panics = of_tenant.panics.saturating_add(1);
        of_tenant.last = last;
        Standing {
            panics: of_tenant.panics,
            wait: of_tenant.waits(),
        }
    }

    /// How long `tenant` is yet to wait, if it is.
    pub(crate) fn wait(&self, tenant: &TenantId) -> Option<Duration> {
        self.counted().get(tenant).and_then(Counted::left)
    }

    /// How many tenants wait now.
    pub(crate) fn waiting(&self) -> usize {
        let counted = self.counted();
        counted.values().filter_map(Counted::left).count()
    }

    pub(crate) fn forget(&self, tenant: &TenantId) {
        self.counted().remove(tenant);
    }

    fn counted(&self) -> MutexGuard<'_, HashMap<TenantId, Counted>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
