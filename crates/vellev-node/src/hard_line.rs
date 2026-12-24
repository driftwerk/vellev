//! The hard line on the process's measured memory (node memory note, §2.7,
//! decisions of 31 Oct): while what is measured is at or past it, the merge
//! planned last, short of loading back what it built, is stopped, and its
//! tenant let go if nothing else holds it. It reads what is measured, so it
//! needs no reckoning of anything.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::Instant;
use vellev_core::TenantId;
use vellev_storage::{State, StoppedPlanned};

use crate::{Inner, Lost, Node, Open, Tenant};

/// The default [`HardLine::spares_used_within`]. A load of a tenant large
/// enough to reach the line takes seconds, so one asked for this lately is
/// likely to be asked for before memory let go of has stopped being needed:
/// the one second a sweep spares a tenant is shorter than such a load.
pub const SPARES_USED_WITHIN: Duration = Duration::from_secs(10);

/// How many settles a stopped build still running holds the next stop back.
const LEAVING_AT_MOST: u32 = 3;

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
    /// Writes are refused, [`crate::NodeError::Full`], while the measured
    /// bytes are at or past this (DW-1052): below [`Self::at`], so that what
    /// flushes and merges under way still take has room.
    pub writes_at: u64,
    /// No merge is begun whose build is reckoned to take the measured bytes
    /// past this (DW-1052): stopped at [`Self::at`], one begun with no room
    /// allocates faster than it is stopped.
    pub merges_under: u64,
    /// How much more than was measured at the last stop has the line act
    /// again without waiting.
    pub rise: u64,
    /// How often the memory is looked at.
    pub every: Duration,
    /// How long after a stop before the next, and how long a line not armed
    /// must be met without a break before it acts.
    pub settle: Duration,
    /// A tenant used less than this ago has its merge stopped and is kept, as
    /// one a request holds is (DW-1052): let go, it is asked for again at
    /// once, and loading it back takes more memory than letting go has yet
    /// given back. [`SPARES_USED_WITHIN`] unless a test says otherwise.
    pub spares_used_within: Duration,
    pub anon: Arc<dyn AnonBytes>,
}

/// The room left under a [`HardLine`], for merges to be begun in.
#[derive(Debug)]
pub(crate) struct UnderTheLine(pub(crate) HardLine);

impl vellev_storage::Room for UnderTheLine {
    fn bytes(&self) -> Option<usize> {
        let left = self.0.merges_under.saturating_sub(self.0.anon.anon()?);
        Some(usize::try_from(left).unwrap_or(usize::MAX))
    }
}

impl HardLine {
    pub(crate) fn problem(&self) -> Option<String> {
        self.every
            .is_zero()
            .then(|| "a hard line looked at without a pause would never let go of a thread".into())
    }
}

/// When the line acts, from what it was told of the memory and of its stops.
#[derive(Debug, Default)]
struct Line {
    /// When the last stop was made, and the least measured since, the line
    /// at the lowest.
    stopped: Option<(Instant, u64)>,
}

impl Line {
    /// Whether to stop a merge now, `anon` measured, `leaving` saying that a
    /// stopped build still runs. At or past the line: at once, unless the
    /// last stop was less than a settle ago, or three while a stopped build
    /// runs, and memory has not climbed by [`HardLine::rise`] since it.
    fn due(&mut self, of: &HardLine, anon: u64, leaving: bool, now: Instant) -> bool {
        if let Some((_, least)) = &mut self.stopped {
            *least = (*least).min(anon.max(of.at));
        }
        if anon < of.at {
            return false;
        }
        let Some((at, least)) = self.stopped else {
            return true;
        };
        let waits = match leaving {
            true => of.settle.saturating_mul(LEAVING_AT_MOST),
            false => of.settle,
        };
        now.saturating_duration_since(at) >= waits || anon >= least.saturating_add(of.rise.max(1))
    }

    fn stopped(&mut self, anon: u64, now: Instant) {
        self.stopped = Some((now, anon));
    }
}

/// What the watch remembers between its looks, and what it has done.
#[derive(Debug, Default)]
pub(crate) struct Watch {
    line: Mutex<Line>,
    pub(crate) stops: AtomicU64,
    pub(crate) let_go: AtomicU64,
    /// The leases of the tenants let go at the line, on their way back.
    releasing: Mutex<JoinSet<()>>,
    /// When each tenant let go at the line and not opened since was let go.
    gone: Mutex<HashMap<TenantId, Instant>>,
}

impl Node {
    /// Look at the measured memory once, and stop a merge if the line says
    /// to. Says whether one was stopped. For tests; [`Node::sweeping`] has
    /// the node look of its own accord.
    #[doc(hidden)]
    pub fn check_hard_line(&self) -> bool {
        self.0.check_hard_line()
    }
}

impl Inner {
    /// Look at the memory once every [`HardLine::every`] until the node stops
    /// or is gone.
    pub(crate) fn watching_hard_line(self: &Arc<Self>) {
        let Some(every) = self.settings.hard_line.as_ref().map(|line| line.every) else {
            return;
        };
        let inner = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(inner) = inner.upgrade() else { return };
                if inner.opened().stopped {
                    return;
                }
                inner.check_hard_line();
            }
        });
    }

    fn check_hard_line(self: &Arc<Self>) -> bool {
        let Some(line) = &self.settings.hard_line else {
            return false;
        };
        let Some(anon) = line.anon.anon() else {
            return false;
        };
        let builds = &self.merge_builds;
        let leaving = builds.draining() > builds.abandoned();
        let now = Instant::now();
        let mut state = self.hard_line.line.lock().expect("hard line lock");
        if !state.due(line, anon, leaving, now) {
            return false;
        }
        let Some(taken) = self.stop_the_last_planned(line.spares_used_within) else {
            return false;
        };
        state.stopped(anon, now);
        self.hard_line.stops.fetch_add(1, Ordering::Relaxed);
        self.merges_stopped.count(Lost::LetGo);
        tracing::warn!(
            anon,
            line = line.at,
            "at the memory line: a merge is stopped"
        );
        if let Some(taken) = taken {
            self.let_go_at_the_line(taken);
        }
        // Held until here, so that a shutdown finds the release begun.
        drop(state);
        true
    }

    /// Stop the merge planned last that a stop still ends, if any, and take
    /// its tenant out of the node if nothing else holds it and its building
    /// lock is free. All under the node's lock, no tenant held meanwhile but
    /// by the node, so that a tenant held by nothing else is found so. One
    /// used less than `spares` ago is kept as a held one is.
    fn stop_the_last_planned(
        &self,
        spares: Duration,
    ) -> Option<Option<(Arc<Tenant>, vellev_storage::BuildingHeld)>> {
        let mut open = self.opened();
        let Open {
            tenants, stopped, ..
        } = &mut *open;
        if *stopped {
            return None;
        }
        let mut planned: Vec<_> = tenants
            .iter()
            .filter_map(|(id, opening)| {
                let order = opening.get()?.work.writer.planned_at()?;
                Some((order, id.clone()))
            })
            .collect();
        planned.sort_unstable_by_key(|(order, _)| std::cmp::Reverse(*order));
        for (order, id) in planned {
            let Some(opening) = tenants.get(&id) else {
                continue;
            };
            let Some(tenant) = opening.get() else {
                continue;
            };
            let unheld = Arc::strong_count(opening) == 1
                && Arc::strong_count(tenant) == 1
                && tenant.idle() >= spares;
            let building = unheld
                .then(|| tenant.work.writer.building_if_free())
                .flatten();
            match tenant.work.writer.stop_planned(order, building.is_some()) {
                StoppedPlanned::Not => continue,
                StoppedPlanned::Kept => return Some(None),
                StoppedPlanned::Closed => {
                    let tenant = tenant.clone();
                    tenants.remove(&id);
                    return Some(building.map(|building| (tenant, building)));
                }
            }
        }
        None
    }

    /// Let a tenant taken at the line go, unflushed: a flush allocates, and
    /// what it left in memory is in the log for whoever opens it next. Its
    /// lease is given up on a task of its own.
    fn let_go_at_the_line(
        self: &Arc<Self>,
        (tenant, building): (Arc<Tenant>, vellev_storage::BuildingHeld),
    ) {
        if tenant.work.read(State::unflushed) > 0 {
            self.let_go_flushes_skipped.fetch_add(1, Ordering::Relaxed);
        }
        tenant.work.spare_taken(|spares| &spares.line);
        tenant.work.hold.lose(Lost::LetGo);
        drop(building);
        self.hard_line.let_go.fetch_add(1, Ordering::Relaxed);
        tracing::info!(tenant = %tenant.id(), "let go of a tenant at the memory line");
        self.hard_line
            .gone
            .lock()
            .expect("gone lock")
            .insert(tenant.id().clone(), Instant::now());
        let lease = tenant.work.writer.lease().clone();
        let counted = !tenant.work.hold.lease_was_lost();
        drop(tenant);
        let inner = self.clone();
        let mut releasing = self.hard_line.releasing.lock().expect("releasing lock");
        while releasing.try_join_next().is_some() {}
        releasing.spawn(async move { inner.release(&lease, counted).await });
    }

    /// Say that `tenant` is being opened again, if the line let it go, and
    /// how long ago it did.
    pub(crate) fn opening_after_the_line(&self, tenant: &TenantId) {
        let gone = self
            .hard_line
            .gone
            .lock()
            .expect("gone lock")
            .remove(tenant);
        if let Some(at) = gone {
            tracing::info!(
                tenant = %tenant,
                after_ms = at.elapsed().as_millis() as u64,
                "opening again a tenant let go at the memory line"
            );
        }
    }

    /// Wait for the leases of tenants let go at the line to be given back,
    /// each bounded as any release is. For a node shutting down, which lets
    /// none go there from now on.
    pub(crate) async fn released_at_the_line(&self) {
        drop(self.hard_line.line.lock().expect("hard line lock"));
        let releasing =
            std::mem::take(&mut *self.hard_line.releasing.lock().expect("releasing lock"));
        releasing.join_all().await;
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
            writes_at: 90,
            merges_under: 100,
            rise: 5,
            every: Duration::from_secs(1),
            settle: SETTLE,
            spares_used_within: Duration::ZERO,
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
            state.stopped(anon, now);
        }
        due
    }

    /// H2 and H3: nothing under the line; at it, at once; the next only a
    /// settle later.
    #[test]
    fn the_line_acts_at_once_and_then_only_a_settle_apart() {
        let (mut state, start) = (Line::default(), Instant::now());
        assert!(!acts(&mut state, start, 0, 99), "acted under the line");
        assert!(acts(&mut state, start, 1, 110), "did not act at the line");
        for secs in 2..11 {
            assert!(!acts(&mut state, start, secs, 110), "acted {secs} s in");
        }
        assert!(acts(&mut state, start, 11, 110), "did not act after settle");
    }

    /// H3: memory resting under the line after a stop blocks nothing and
    /// keeps nothing back: the next time at the line, a settle after, it
    /// acts at once.
    #[test]
    fn memory_resting_under_the_line_stops_nothing_and_holds_nothing_back() {
        let (mut state, start) = (Line::default(), Instant::now());
        assert!(acts(&mut state, start, 0, 100));
        for secs in 1..60 {
            assert!(!acts(&mut state, start, secs, 95), "stopped under the line");
        }
        assert!(acts(&mut state, start, 60, 100), "kept back");
    }

    /// H3: a climb of `rise` past what the last stop was made at is acted on
    /// within the settle, and within the wait for a stopped build.
    #[test]
    fn a_climb_after_a_stop_is_acted_on_without_waiting() {
        for leaving in [false, true] {
            let (mut state, start) = (Line::default(), Instant::now());
            assert!(acts(&mut state, start, 0, 100));
            assert!(!acts_as(&mut state, start, 1, 104, leaving), "noise");
            assert!(acts_as(&mut state, start, 2, 105, leaving), "a climb");
            assert!(!acts_as(&mut state, start, 3, 109, leaving), "from 105");
            assert!(acts_as(&mut state, start, 4, 110, leaving));
        }
    }

    /// H3: the climb is from the least memory has been since the stop, the
    /// line at the lowest, so that one after a fall is acted on as soon.
    #[test]
    fn a_climb_after_memory_fell_is_measured_from_where_it_fell_to() {
        let (mut state, start) = (Line::default(), Instant::now());
        assert!(acts(&mut state, start, 0, 130));
        assert!(!acts(&mut state, start, 1, 60));
        assert!(
            !acts(&mut state, start, 2, 104),
            "climbed from under the line"
        );
        assert!(acts(&mut state, start, 3, 105), "kept the stop's reading");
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
