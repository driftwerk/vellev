//! The writes waiting for their vectors to be made, before they are
//! committed: how many, and how long the oldest has waited (VEL-322). A
//! write behind a busy embedding model can wait a long time, and
//! `embed_seconds` times a call only as it ends. Nothing here bounds or
//! ends a wait.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The writes of this node waiting for their vectors now.
#[derive(Debug, Default)]
pub(crate) struct EmbedWaits(Mutex<Begun>);

#[derive(Debug, Default)]
struct Begun {
    next: u64,
    /// When each began, by a number given out in that order, so the first
    /// is the oldest.
    since: BTreeMap<u64, Instant>,
}

/// The writes waiting for their vectors, as they are at one moment.
#[derive(Debug, Clone, Copy)]
pub struct WaitingForVectors {
    pub writes: usize,
    /// How long the one longest waiting has waited; zero with none waiting.
    pub oldest: Duration,
}

/// One write's wait, ended when dropped: whether its vectors were made, the
/// call failed, or the write was given up as it waited.
#[derive(Debug)]
pub(crate) struct Waiting<'a> {
    waits: &'a EmbedWaits,
    number: u64,
}

impl EmbedWaits {
    pub(crate) fn begin(&self) -> Waiting<'_> {
        let mut begun = self.0.lock().expect("embed waits lock");
        let number = begun.next;
        begun.next += 1;
        begun.since.insert(number, Instant::now());
        Waiting {
            waits: self,
            number,
        }
    }

    pub(crate) fn now(&self) -> WaitingForVectors {
        let begun = self.0.lock().expect("embed waits lock");
        WaitingForVectors {
            writes: begun.since.len(),
            oldest: (begun.since.values().next()).map_or(Duration::ZERO, Instant::elapsed),
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut begun = self.waits.0.lock().expect("embed waits lock");
        begun.since.remove(&self.number);
    }
}
