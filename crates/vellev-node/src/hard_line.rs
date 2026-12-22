//! The hard line on the process's measured memory (node memory note, §2.7,
//! decisions of 31 Oct): while what is measured is at or past it, the merge
//! planned last, short of loading back what it built, is stopped, and its
//! tenant let go if nothing else holds it. It reads what is measured, so it
//! needs no reckoning of anything.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use crate::Node;

/// What the process holds in anonymous memory, as measured.
pub trait AnonBytes: std::fmt::Debug + Send + Sync {
    /// The bytes held now, or `None` if they cannot be read, when nothing is
    /// done.
    fn anon(&self) -> Option<u64>;
}

/// See [`crate::Settings::hard_line`].
#[derive(Debug, Clone)]
pub struct HardLine {
    /// Merges are stopped while the measured bytes are at or past this.
    pub at: u64,
    /// Under this the line is armed again, to act as soon as it is met.
    pub rearm_below: u64,
    /// How often the memory is looked at.
    pub every: Duration,
    /// How long after a stop before the next, and how long a line not armed
    /// must be met without a break before it acts.
    pub settle: Duration,
    pub anon: Arc<dyn AnonBytes>,
}

impl HardLine {
    pub(crate) fn problem(&self) -> Option<String> {
        None
    }
}

/// When the line acts, from what it was told of the memory and of its stops.
#[derive(Debug)]
struct Line {
    armed: bool,
    /// Since when every look has found the line met.
    over_since: Option<Instant>,
    stopped_at: Option<Instant>,
}

impl Default for Line {
    fn default() -> Self {
        Self {
            armed: true,
            over_since: None,
            stopped_at: None,
        }
    }
}

impl Line {
    /// Whether to stop a merge now, `anon` measured, `leaving` saying that a
    /// stopped build still runs.
    fn due(&mut self, _of: &HardLine, _anon: u64, _leaving: bool, _now: Instant) -> bool {
        false
    }

    fn stopped(&mut self, _now: Instant) {}
}

/// What the watch remembers between its looks, and what it has done.
#[derive(Debug, Default)]
pub(crate) struct Watch {
    line: Mutex<Line>,
    pub(crate) stops: AtomicU64,
    pub(crate) let_go: AtomicU64,
}

impl Node {
    /// Look at the measured memory once, and stop a merge if the line says
    /// to. Says whether one was stopped. For tests; [`Node::sweeping`] has
    /// the node look of its own accord.
    #[doc(hidden)]
    pub fn check_hard_line(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Unread;

    impl AnonBytes for Unread {
        fn anon(&self) -> Option<u64> {
            None
        }
    }

    const SETTLE: Duration = Duration::from_secs(10);

    fn line() -> HardLine {
        HardLine {
            at: 100,
            rearm_below: 90,
            every: Duration::from_secs(1),
            settle: SETTLE,
            anon: Arc::new(Unread),
        }
    }

    /// Whether a fresh look at `anon`, `secs` after `start`, acts, and if it
    /// does, note the stop.
    fn acts(state: &mut Line, start: Instant, secs: u64, anon: u64) -> bool {
        acts_as(state, start, secs, anon, false)
    }

    fn acts_as(state: &mut Line, start: Instant, secs: u64, anon: u64, leaving: bool) -> bool {
        let now = start + Duration::from_secs(secs);
        let due = state.due(&line(), anon, leaving, now);
        if due {
            state.stopped(now);
        }
        due
    }

    /// H2 and H3: nothing under the line; at it, at once; the next only a
    /// settle later.
    #[test]
    fn the_line_acts_at_once_and_then_only_a_settle_apart() {
        let (mut state, start) = (Line::default(), Instant::now());
        assert!(!acts(&mut state, start, 0, 99), "acted under the line");
        assert!(acts(&mut state, start, 1, 100), "did not act at the line");
        for secs in 2..11 {
            assert!(!acts(&mut state, start, secs, 120), "acted {secs} s in");
        }
        assert!(acts(&mut state, start, 11, 120), "did not act after settle");
    }

    /// H3: after a stop, memory that settles between the two marks stops
    /// nothing, and a brief return to the line nothing either until it has
    /// lasted a settle; under the lower mark, the line is armed again.
    #[test]
    fn between_its_marks_the_line_neither_stops_nor_rearms() {
        let (mut state, start) = (Line::default(), Instant::now());
        assert!(acts(&mut state, start, 0, 100));
        for secs in 1..60 {
            assert!(!acts(&mut state, start, secs, 95), "stopped under the line");
        }
        assert!(!acts(&mut state, start, 60, 100), "a brief return acted");
        assert!(!acts(&mut state, start, 61, 95));
        assert!(!acts(&mut state, start, 62, 100));
        assert!(!acts(&mut state, start, 71, 100), "not yet a settle over");
        assert!(acts(&mut state, start, 72, 100), "over for a settle");
        assert!(!acts(&mut state, start, 83, 89));
        assert!(acts(&mut state, start, 84, 100), "armed again, did not act");
        assert!(!acts(&mut state, start, 85, 89));
        assert!(
            !acts(&mut state, start, 86, 100),
            "within a settle of a stop"
        );
    }

    /// H3: no stop while a stopped build still runs, its bytes on the way
    /// out, for at most three settles.
    #[test]
    fn a_stopped_build_still_running_holds_the_next_stop_back_for_a_while() {
        let (mut state, start) = (Line::default(), Instant::now());
        assert!(acts(&mut state, start, 0, 120));
        for secs in 1..30 {
            assert!(!acts_as(&mut state, start, secs, 120, true), "{secs} s");
        }
        assert!(acts_as(&mut state, start, 30, 120, true), "waited for good");
    }
}
