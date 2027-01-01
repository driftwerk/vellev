//! PROTOTYPE (DW-1113). The backup store's read permits: some kept for the
//! shipper, the rest for anyone, the shipper too, by the grant rule: a freed
//! permit goes to the waiting tenant that holds the fewest, ties first come.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;

struct Waiter {
    tenant: String,
    shipper: bool,
    told: oneshot::Sender<Grant>,
}

#[derive(Default)]
struct State {
    anyone: usize,
    kept: usize,
    /// In order of coming.
    waiting: Vec<Waiter>,
    held: HashMap<String, usize>,
    /// A fault planted: the first to come is served, whatever it holds.
    first_come: bool,
}

pub struct Share {
    state: Mutex<State>,
}

/// One permit, given back when dropped.
pub struct Grant {
    share: Arc<Share>,
    tenant: String,
    kept: bool,
}

impl Drop for Grant {
    fn drop(&mut self) {
        let mut state = self.share.state.lock().unwrap();
        if let Some(held) = state.held.get_mut(&self.tenant) {
            *held -= 1;
        }
        match self.kept {
            true => state.kept += 1,
            false => state.anyone += 1,
        }
        drop(state);
        self.share.grant();
    }
}

impl Share {
    /// As [`Self::new`], with first come planted.
    pub fn first_come(anyone: usize, kept: usize) -> Arc<Self> {
        let share = Self::new(anyone, kept);
        share.state.lock().unwrap().first_come = true;
        share
    }

    /// The permits out now.
    pub fn held(&self) -> usize {
        self.state.lock().unwrap().held.values().sum()
    }

    /// The requests waiting now.
    pub fn waiting(&self) -> usize {
        let state = self.state.lock().unwrap();
        state.waiting.iter().filter(|w| !w.told.is_closed()).count()
    }

    /// `anyone` permits for every request, and `kept` for the shipper's.
    pub fn new(anyone: usize, kept: usize) -> Arc<Self> {
        let state = State {
            anyone,
            kept,
            ..State::default()
        };
        Arc::new(Self {
            state: Mutex::new(state),
        })
    }

    pub async fn take(self: &Arc<Self>, tenant: String, shipper: bool) -> Grant {
        let (told, granted) = oneshot::channel();
        self.state.lock().unwrap().waiting.push(Waiter {
            tenant,
            shipper,
            told,
        });
        self.grant();
        granted.await.expect("a share outlives its waiters")
    }

    /// Hand out every permit that someone waiting may have.
    fn grant(self: &Arc<Self>) {
        loop {
            let (waiter, grant) = {
                let mut state = self.state.lock().unwrap();
                state.waiting.retain(|w| !w.told.is_closed());
                // The kept ones go first to the shipper, leaving the rest.
                let kept = state.kept > 0 && state.waiting.iter().any(|w| w.shipper);
                if !kept && state.anyone == 0 {
                    return;
                }
                let next = state
                    .waiting
                    .iter()
                    .enumerate()
                    .filter(|(_, w)| !kept || w.shipper)
                    // The first of the least, so ties go first come.
                    .min_by_key(|(_, w)| match state.first_come {
                        true => 0,
                        false => state.held.get(&w.tenant).copied().unwrap_or(0),
                    })
                    .map(|(i, _)| i);
                let Some(next) = next else {
                    return;
                };
                let waiter = state.waiting.remove(next);
                match kept {
                    true => state.kept -= 1,
                    false => state.anyone -= 1,
                }
                *state.held.entry(waiter.tenant.clone()).or_default() += 1;
                let grant = Grant {
                    share: self.clone(),
                    tenant: waiter.tenant.clone(),
                    kept,
                };
                (waiter, grant)
            };
            // Outside the lock: a grant nobody takes is given back here.
            drop(waiter.told.send(grant));
        }
    }
}
