//! The permits of one share of a store's requests, and who gets the next.
//!
//! Every request takes a permit before it is sent, and gives it back when it
//! is done, so all waiting is here, in one queue. A freed permit goes to the
//! waiting tenant that holds the fewest, ties first come. So while another
//! tenant waits, none comes to hold all of a share of more than one, and a
//! lone tenant may use all of it.
//!
//! Some of a share may be kept for the shipper. No other request takes those;
//! a shipper's takes one if one is free, and otherwise waits with everyone.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;

#[derive(Debug)]
struct Waiter {
    tenant: String,
    shipper: bool,
    give: oneshot::Sender<Permit>,
}

#[derive(Debug, Default)]
struct State {
    /// Free permits any request may have.
    anyone: usize,
    /// Free permits only the shipper's may have.
    kept: usize,
    /// In order of coming.
    waiting: Vec<Waiter>,
    /// What each tenant holds now; a tenant holding none is not listed.
    held: HashMap<String, usize>,
}

impl State {
    fn put_back(&mut self, tenant: &str, kept: bool) {
        if let Some(held) = self.held.get_mut(tenant) {
            *held -= 1;
            if *held == 0 {
                self.held.remove(tenant);
            }
        }
        match kept {
            true => self.kept += 1,
            false => self.anyone += 1,
        }
    }
}

#[derive(Debug)]
pub struct Share {
    size: usize,
    state: Mutex<State>,
    /// Permits granted so far: what one waiting watches, to tell a long queue
    /// from a stuck one.
    granted: AtomicU64,
}

/// One permit, given back when dropped.
#[derive(Debug)]
pub struct Permit {
    share: Arc<Share>,
    tenant: String,
    kept: bool,
    /// Never given out, and put back already: its drop does nothing.
    void: bool,
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.void {
            return;
        }
        let mut state = self.share.lock();
        state.put_back(&self.tenant, self.kept);
        self.share.grant(&mut state);
    }
}

impl Share {
    /// `anyone` permits for every request, and `kept` more for the shipper's.
    pub fn new(anyone: usize, kept: usize) -> Arc<Self> {
        let state = State {
            anyone,
            kept,
            ..State::default()
        };
        Arc::new(Self {
            size: anyone + kept,
            state: Mutex::new(state),
            granted: AtomicU64::new(0),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// All its permits, free or held.
    pub fn size(&self) -> usize {
        self.size
    }

    /// The permits held now.
    pub fn held(&self) -> usize {
        self.lock().held.values().sum()
    }

    /// The requests waiting now.
    pub fn waiting(&self) -> usize {
        let state = self.lock();
        state.waiting.iter().filter(|w| !w.give.is_closed()).count()
    }

    /// The count of permits granted, which only rises.
    pub fn granted(&self) -> &AtomicU64 {
        &self.granted
    }

    /// A permit for a request of `tenant`, waited for in turn. One given up
    /// on while it waits takes nothing.
    pub async fn take(self: &Arc<Self>, tenant: String, shipper: bool) -> Permit {
        let (give, permit) = oneshot::channel();
        {
            let mut state = self.lock();
            state.waiting.push(Waiter {
                tenant,
                shipper,
                give,
            });
            self.grant(&mut state);
        }
        permit.await.expect("a share outlives those who wait in it")
    }

    /// As [`Self::take`], given up only once no permit at all has been
    /// granted for `stuck`: a long queue that moves is waited out. `None`
    /// once it has.
    pub async fn take_while_granting(
        self: &Arc<Self>,
        tenant: String,
        shipper: bool,
        stuck: Duration,
    ) -> Option<Permit> {
        let mut granted = self.granted.load(Ordering::Relaxed);
        let take = self.take(tenant, shipper);
        tokio::pin!(take);
        loop {
            if let Ok(permit) = tokio::time::timeout(stuck, &mut take).await {
                return Some(permit);
            }
            let now = self.granted.load(Ordering::Relaxed);
            if now == granted {
                return None;
            }
            granted = now;
        }
    }

    /// Hand out every free permit that someone waiting may have.
    fn grant(self: &Arc<Self>, state: &mut State) {
        loop {
            state.waiting.retain(|w| !w.give.is_closed());
            // A kept one goes first, leaving the rest to the others.
            let kept = state.kept > 0 && state.waiting.iter().any(|w| w.shipper);
            if !kept && state.anyone == 0 {
                return;
            }
            let next = state
                .waiting
                .iter()
                .enumerate()
                .filter(|(_, w)| !kept || w.shipper)
                // The first of the least, so that ties go first come.
                .min_by_key(|(_, w)| state.held.get(&w.tenant).copied().unwrap_or(0))
                .map(|(at, _)| at);
            let Some(next) = next else {
                return;
            };
            let waiter = state.waiting.remove(next);
            match kept {
                true => state.kept -= 1,
                false => state.anyone -= 1,
            }
            *state.held.entry(waiter.tenant.clone()).or_default() += 1;
            let permit = Permit {
                share: self.clone(),
                tenant: waiter.tenant,
                kept,
                void: false,
            };
            match waiter.give.send(permit) {
                Ok(()) => {
                    self.granted.fetch_add(1, Ordering::Relaxed);
                }
                // Given up on meanwhile: put back here, not by its drop,
                // which would take the lock held.
                Err(mut unwanted) => {
                    state.put_back(&unwanted.tenant, unwanted.kept);
                    unwanted.void = true;
                }
            }
        }
    }
}
