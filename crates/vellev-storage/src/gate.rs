//! What grants a merge its turn: a place among the builds at once, and its
//! bytes of the node's allowance, taken together or not at all, first come
//! first served. Bytes a merge or a free holds with no turn are charged: that
//! never waits, and may pass the allowance, which then grants nothing until
//! it is back under.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use tokio::sync::oneshot;

#[derive(Debug)]
struct State {
    free: usize,
    allowance: usize,
    taken: usize,
    queue: VecDeque<(u64, usize, oneshot::Sender<Permit>)>,
    numbered: u64,
}

/// The gate: see the module.
#[derive(Debug, Clone)]
pub(crate) struct Gate(Arc<Mutex<State>>);

/// A turn: one of the builds at once, and its bytes, given up as dropped.
#[derive(Debug)]
pub(crate) struct Permit {
    gate: Gate,
    bytes: usize,
}

/// Bytes held with no turn, given up as dropped.
#[derive(Debug)]
pub(crate) struct Charge {
    gate: Gate,
    bytes: usize,
}

/// A place in the queue for a [`Permit`], given up as dropped.
#[derive(Debug)]
pub(crate) struct Ask {
    gate: Gate,
    number: u64,
    told: oneshot::Receiver<Permit>,
}

impl Gate {
    /// A gate of `at_once` turns, with no allowance.
    pub(crate) fn new(at_once: usize) -> Self {
        Self(Arc::new(Mutex::new(State {
            free: at_once,
            allowance: usize::MAX,
            taken: 0,
            queue: VecDeque::new(),
            numbered: 0,
        })))
    }

    /// Hold grants to `allowance` bytes from now on.
    pub(crate) fn allow(&self, _allowance: usize) {}

    /// Ask for a turn with `bytes`, or with the whole allowance if it is
    /// less.
    pub(crate) fn ask(&self, _bytes: usize) -> Ask {
        let (_, told) = oneshot::channel();
        Ask {
            gate: self.clone(),
            number: 0,
            told,
        }
    }

    /// Hold `bytes` with no turn, however much is held already.
    pub(crate) fn charge(&self, bytes: usize) -> Charge {
        Charge {
            gate: self.clone(),
            bytes,
        }
    }

    /// How many turns are free.
    pub(crate) fn free(&self) -> usize {
        0
    }

    /// The bytes granted and charged.
    pub(crate) fn taken(&self) -> usize {
        0
    }
}

impl Permit {
    /// Hold `bytes` from now on if that is less than it holds, or if the
    /// more of it fits now; whether it does hold as much.
    pub(crate) fn resize(&mut self, _bytes: usize) -> bool {
        false
    }

    /// Give the turn back, and go on holding `bytes`.
    pub(crate) fn give_back(self, bytes: usize) -> Charge {
        self.gate.charge(bytes)
    }
}

impl Future for Ask {
    type Output = Permit;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Permit> {
        match Pin::new(&mut self.told).poll(context) {
            Poll::Ready(Ok(permit)) => Poll::Ready(permit),
            _ => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Waker;

    fn now(ask: &mut Ask) -> Option<Permit> {
        let mut context = Context::from_waker(Waker::noop());
        match Pin::new(ask).poll(&mut context) {
            Poll::Ready(permit) => Some(permit),
            Poll::Pending => None,
        }
    }

    fn gate(at_once: usize, allowance: usize) -> Gate {
        let gate = Gate::new(at_once);
        gate.allow(allowance);
        gate
    }

    #[test]
    fn a_turn_takes_a_place_and_its_bytes_together_or_neither() {
        let gate = gate(2, 100);
        let first = now(&mut gate.ask(60)).expect("fits");
        let mut second = gate.ask(60);
        assert!(now(&mut second).is_none());
        assert_eq!((gate.free(), gate.taken()), (1, 60));
        drop(first);
        assert!(now(&mut second).is_some());
    }

    #[test]
    fn nothing_passes_the_head_of_the_queue() {
        let gate = gate(2, 100);
        let _first = now(&mut gate.ask(60)).expect("fits");
        let mut large = gate.ask(60);
        let mut small = gate.ask(10);
        assert!(now(&mut large).is_none());
        assert!(now(&mut small).is_none());
        // The head leaving lets the next be granted.
        drop(large);
        assert!(now(&mut small).is_some());
    }

    #[test]
    fn an_ask_over_the_allowance_is_granted_alone_and_no_allowance_is_no_wait() {
        let held = gate(2, 100);
        let large = now(&mut held.ask(1_000)).expect("alone");
        assert_eq!(held.taken(), 100);
        drop(large);
        let free = Gate::new(2);
        let _first = now(&mut free.ask(usize::MAX)).expect("no allowance");
        assert!(now(&mut free.ask(usize::MAX)).is_some());
    }

    #[test]
    fn a_charge_never_waits_and_holds_grants_back_until_it_is_under() {
        let gate = gate(1, 100);
        let one = gate.charge(80);
        let two = gate.charge(80);
        assert_eq!(gate.taken(), 160);
        let mut ask = gate.ask(30);
        assert!(now(&mut ask).is_none());
        drop(one);
        assert!(now(&mut ask).is_none());
        drop(two);
        assert!(now(&mut ask).is_some());
    }

    #[test]
    fn a_turn_given_back_frees_its_place_and_keeps_what_it_holds() {
        let gate = gate(1, 100);
        let first = now(&mut gate.ask(60)).expect("fits");
        let mut small = gate.ask(30);
        let kept = first.give_back(70);
        assert!(now(&mut small).is_some() == (30 + 70 <= 100));
        drop(kept);
        assert_eq!((gate.free(), gate.taken()), (1, 0));
    }

    #[test]
    fn a_turn_shrinks_at_once_and_grows_only_into_room() {
        let gate = gate(2, 100);
        let mut first = now(&mut gate.ask(60)).expect("fits");
        let _second = now(&mut gate.ask(30)).expect("fits");
        assert!(!first.resize(80));
        assert_eq!(gate.taken(), 90);
        assert!(first.resize(70));
        assert_eq!(gate.taken(), 100);
        assert!(first.resize(10));
        assert_eq!(gate.taken(), 40);
    }

    /// A place given up after its turn was sent, and never taken up, gives
    /// the turn up with it.
    #[test]
    fn a_grant_never_taken_up_is_given_back() {
        let gate = gate(1, 100);
        let ask = gate.ask(60);
        assert_eq!(gate.taken(), 60);
        drop(ask);
        assert_eq!((gate.free(), gate.taken()), (1, 0));
    }
}
