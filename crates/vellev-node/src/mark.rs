//! Noticing that the coordinator's database was restored to an earlier time
//! (DW-997).
//!
//! The coordinator keeps a counter, the mark. A **round** raises it and then
//! puts an empty object named for the value in the primary store; a **check**
//! only looks. A database whose mark is below the greatest the store names
//! is behind: it was restored to an earlier time, or lost commits. Both read
//! the store first and the database second, so that a round of another node
//! in between never looks like a restore.
//!
//! A restore to a point after the greatest mark put in the store is not
//! noticed: about the last [`MARKED_EVERY`] of a running cluster while puts
//! succeed, and as long as they have been failing if they do not. Nor is a
//! store rewound with the database.

use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use futures::future::join_all;
use tokio::sync::{watch, OnceCell};
use tokio::time::Instant;
use vellev_storage::blobs::Blobs;
use vellev_storage::coordinator::{ClusterId, Era};

use crate::{Inner, Node, NodeError, Result};

/// How often a node raises the mark.
pub const MARKED_EVERY: Duration = Duration::from_secs(10);
/// How long a request of the store for a mark is waited for.
const EACH: Duration = Duration::from_secs(5);
/// How many of the greatest marks a round leaves in the store.
const KEPT: usize = 8;
/// Under which every mark is put. No tenant's name starts with `_`.
const UNDER: &str = "_database-mark/";
/// The most old marks a round deletes, so that a backlog of them, as deletes
/// refused for a while leave, holds no round long.
const DELETED: usize = 4 * KEPT;
/// How long a node that is to restart is given to release its leases.
const RELEASED_WITHIN: Duration = Duration::from_secs(5);

/// What a round or a check found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Marked {
    /// The database is at or past every mark in the store.
    Sound,
    /// The database is behind the store.
    Behind,
    /// The database is not behind, and its era is not the one this node
    /// started with.
    Renewed,
    /// The store or the database could not be asked, or a mark not put: why.
    Unread(String),
}

/// How a step of a round went, and how long it took.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Step {
    #[default]
    NotReached,
    /// There was nothing for it to do.
    NotNeeded,
    Took(Duration),
    /// It failed, or was given up, after this long.
    Failed(Duration),
}

impl Step {
    /// The step that began at `began` and ends now.
    fn ending(began: Instant, well: bool) -> Self {
        match well {
            true => Self::Took(began.elapsed()),
            false => Self::Failed(began.elapsed()),
        }
    }
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotReached => f.write_str("not reached"),
            Self::NotNeeded => f.write_str("not needed"),
            Self::Took(took) => write!(f, "{took:?}"),
            Self::Failed(after) => write!(f, "failed after {after:?}"),
        }
    }
}

/// The steps of a round, in their order.
#[derive(Debug, Clone, Copy, Default)]
pub struct Steps {
    /// Waiting for a round already being made to end.
    pub turn: Step,
    /// Listing the marks in the store. A node's first also reads the
    /// cluster's id from the database.
    pub list: Step,
    /// Raising the mark in the database.
    pub raise: Step,
    /// Asking the database for its mark, once it is found behind.
    pub behind: Step,
    /// Putting the new mark in the store.
    pub put: Step,
    /// Deleting old marks, all together: failed if any one was not deleted.
    pub deletes: Step,
}

impl Steps {
    /// Of a node that keeps no marks.
    const NONE: Self = Self {
        turn: Step::NotNeeded,
        list: Step::NotNeeded,
        raise: Step::NotNeeded,
        behind: Step::NotNeeded,
        put: Step::NotNeeded,
        deletes: Step::NotNeeded,
    };
}

/// Why this process must end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// The database is behind: nothing is released.
    Behind,
    /// The database was renewed: the leases are released first.
    Renewed,
}

/// What a node remembers of its marks.
#[derive(Debug)]
pub(crate) struct Marks {
    /// Read once: a database restored to before it had one cannot say.
    cluster: OnceCell<ClusterId>,
    /// The era of the first sound round: the node has started once set.
    era: OnceLock<Era>,
    /// Held by a round, so that one node's do not overlap.
    round: tokio::sync::Mutex<()>,
    /// How many checks have begun, and the number and finding of the last
    /// to end.
    begun: AtomicU64,
    checked: tokio::sync::Mutex<(u64, Marked)>,
    ending: watch::Sender<Option<End>>,
    behind: AtomicBool,
    /// When a mark was last put, or when the node was made.
    put: Mutex<Instant>,
    held: AtomicBool,
}

impl Default for Marks {
    fn default() -> Self {
        Self {
            cluster: OnceCell::new(),
            era: OnceLock::new(),
            round: Default::default(),
            begun: AtomicU64::new(0),
            checked: tokio::sync::Mutex::new((0, Marked::Sound)),
            ending: watch::Sender::default(),
            behind: AtomicBool::new(false),
            put: Mutex::new(Instant::now()),
            held: AtomicBool::new(false),
        }
    }
}

/// `request` of the store, given up after [`EACH`].
async fn asked<T>(
    request: impl Future<Output = vellev_storage::Result<T>>,
) -> std::result::Result<T, String> {
    match tokio::time::timeout(EACH, request).await {
        Ok(answered) => answered.map_err(|error| error.to_string()),
        Err(_) => Err(format!("the store did not answer within {EACH:?}")),
    }
}

/// The mark `key` names under `prefix`, if it names one.
fn named(prefix: &str, key: &str) -> Option<u64> {
    let digits = key.strip_prefix(prefix)?;
    (digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

impl Inner {
    /// Where this cluster's marks are put, and those there, greatest first.
    async fn listed(&self, store: &dyn Blobs) -> std::result::Result<(String, Vec<u64>), String> {
        let cluster = self
            .marks
            .cluster
            .get_or_try_init(|| self.coordinator.cluster())
            .await
            .map_err(|error| error.to_string())?;
        let prefix = format!("{UNDER}{cluster}/");
        let listed = asked(store.list_within(&prefix, EACH)).await?;
        let mut marks: Vec<u64> = listed
            .iter()
            .filter_map(|file| named(&prefix, &file.key))
            .collect();
        marks.sort_unstable_by(|a, b| b.cmp(a));
        Ok((prefix, marks))
    }

    /// Say that the database is behind, with what it and the store hold.
    async fn found_behind(&self, stored: u64, step: &mut Step) -> Marked {
        let began = Instant::now();
        let asked = self.coordinator.mark().await;
        *step = Step::ending(began, asked.is_ok());
        let database = match asked {
            Ok(Some((mark, _))) => Some(mark),
            _ => None,
        };
        self.marks.behind.store(true, Ordering::SeqCst);
        tracing::error!(
            ?database,
            store = stored,
            "the coordinator's database is behind the store: it was restored to an earlier \
             time, or has lost commits"
        );
        Marked::Behind
    }

    /// What a database not behind, in `era`, comes to.
    fn in_era(&self, era: Era) -> Marked {
        self.marks.behind.store(false, Ordering::SeqCst);
        match self.marks.era.get() {
            Some(started) if *started != era => Marked::Renewed,
            _ => Marked::Sound,
        }
    }

    /// Have this process end for `end`. A database behind is never
    /// released from, whatever was found first.
    fn end(&self, end: End) {
        self.marks.ending.send_if_modified(|ending| {
            let takes = ending.is_none() || end == End::Behind && *ending == Some(End::Renewed);
            if takes {
                *ending = Some(end);
            }
            takes
        });
    }

    fn end_for(&self, found: &Marked) {
        match found {
            Marked::Behind => self.end(End::Behind),
            Marked::Renewed => self.end(End::Renewed),
            Marked::Sound | Marked::Unread(_) => {}
        }
    }

    async fn round(&self, steps: &mut Steps) -> Marked {
        let Some(store) = self.settings.marks.clone() else {
            *steps = Steps::NONE;
            return Marked::Sound;
        };
        let began = Instant::now();
        let _round = self.marks.round.lock().await;
        steps.turn = Step::ending(began, true);
        let started = self.marks.era.get().is_some();
        let found = self.rounding(store.as_ref(), steps).await;
        // A node yet to start is not ended: it waits to be found sound.
        if started {
            self.end_for(&found);
        }
        found
    }

    async fn rounding(&self, store: &dyn Blobs, steps: &mut Steps) -> Marked {
        let began = Instant::now();
        let listed = self.listed(store).await;
        steps.list = Step::ending(began, listed.is_ok());
        let (prefix, stored) = match listed {
            Ok(listed) => listed,
            Err(why) => return Marked::Unread(why),
        };
        let greatest = stored.first().copied().unwrap_or(0);
        let began = Instant::now();
        let raised = self.coordinator.raise_mark(greatest).await;
        steps.raise = Step::ending(began, raised.is_ok());
        let (mark, era) = match raised {
            Ok(Some(raised)) => raised,
            Ok(None) => return self.found_behind(greatest, &mut steps.behind).await,
            Err(error) => return Marked::Unread(error.to_string()),
        };
        steps.behind = Step::NotNeeded;
        let found = self.in_era(era);
        // Only after the statement that made it has committed.
        let began = Instant::now();
        let put = asked(store.put(&format!("{prefix}{mark:020}"), Bytes::new())).await;
        steps.put = Step::ending(began, put.is_ok());
        if let Err(why) = put {
            return match found {
                Marked::Renewed => Marked::Renewed,
                _ => Marked::Unread(why),
            };
        }
        *self.marks.put.lock().expect("mark lock") = Instant::now();
        if found == Marked::Sound {
            let _ = self.marks.era.set(era);
        }
        // The greatest there is never among these: one is deleted only by a
        // round that listed this many greater.
        let old: Vec<u64> = stored.into_iter().skip(KEPT).take(DELETED).collect();
        let (began, mut all) = (Instant::now(), true);
        for together in old.chunks(KEPT) {
            let deletes = together.iter().map(|mark| {
                let key = format!("{prefix}{mark:020}");
                async move {
                    let deleted = asked(store.delete(&key)).await;
                    if let Err(why) = &deleted {
                        tracing::warn!(key, why, "an old mark was not deleted");
                    }
                    deleted.is_ok()
                }
            });
            all &= join_all(deletes).await.into_iter().all(|deleted| deleted);
        }
        steps.deletes = match old.is_empty() {
            true => Step::NotNeeded,
            false => Step::ending(began, all),
        };
        found
    }

    async fn checking(&self, store: &dyn Blobs) -> Marked {
        let greatest = match self.listed(store).await {
            Ok((_, stored)) => stored.first().copied().unwrap_or(0),
            Err(why) => return Marked::Unread(why),
        };
        match self.coordinator.mark().await {
            Ok(Some((mark, era))) if mark >= greatest => self.in_era(era),
            Ok(_) => self.found_behind(greatest, &mut Step::default()).await,
            Err(error) => Marked::Unread(error.to_string()),
        }
    }

    /// A check that began after this was called: many asking at once share
    /// one.
    async fn check(&self) -> Marked {
        let Some(store) = self.settings.marks.clone() else {
            return Marked::Sound;
        };
        let asked = self.marks.begun.load(Ordering::SeqCst);
        let mut checked = self.marks.checked.lock().await;
        if checked.0 <= asked {
            let begun = self.marks.begun.fetch_add(1, Ordering::SeqCst) + 1;
            let found = self.checking(store.as_ref()).await;
            self.end_for(&found);
            *checked = (begun, found);
        }
        checked.1.clone()
    }

    /// Refuse unless the database is seen to be the one this node serves:
    /// asked before whatever takes a tenant up or deletes its files.
    pub(crate) async fn database_sound(&self) -> Result<()> {
        match self.check().await {
            Marked::Sound => Ok(()),
            Marked::Behind => Err(NodeError::DatabaseBehind),
            Marked::Renewed => Err(NodeError::DatabaseRenewed),
            // Why goes to the log: it may name the store.
            Marked::Unread(why) => {
                tracing::warn!(why, "could not check the coordinator's database");
                Err(NodeError::DatabaseUnchecked(why))
            }
        }
    }
}

impl Node {
    /// Raise the mark and put it in the store, once, and say what was
    /// found. Returns once the put has been answered or given up. A node
    /// that has had a sound round, and finds its database behind or renewed,
    /// signals that the process must end: see [`Self::ended`].
    pub async fn mark_round(&self) -> Marked {
        self.mark_round_timed().await.0
    }

    /// As [`Self::mark_round`], and how its steps went.
    pub async fn mark_round_timed(&self) -> (Marked, Steps) {
        let mut steps = Steps::default();
        let found = self.0.round(&mut steps).await;
        (found, steps)
    }

    /// Run a round every [`MARKED_EVERY`], for as long as the node runs.
    pub fn marking(&self) {
        if self.0.settings.marks.is_none() {
            return;
        }
        let inner = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(MARKED_EVERY).await;
                let Some(node) = inner.upgrade() else { return };
                if node.opened().stopped || node.marks.ending.borrow().is_some() {
                    return;
                }
                if node.marks.held.load(Ordering::SeqCst) {
                    continue;
                }
                if let Marked::Unread(why) = node.round(&mut Steps::default()).await {
                    tracing::warn!(why, "could not mark the coordinator's database");
                }
            }
        });
    }

    /// Test hook: from now on the timed task runs no round.
    #[doc(hidden)]
    pub fn hold_marking(&self) {
        self.0.marks.held.store(true, Ordering::SeqCst);
    }

    /// Why this process must end, if it must.
    pub fn ending(&self) -> Option<End> {
        *self.0.marks.ending.borrow()
    }

    /// Resolves once this process must end, and says why.
    pub async fn ended(&self) -> End {
        let mut ending = self.0.marks.ending.subscribe();
        let ended = ending.wait_for(Option::is_some).await;
        match ended.ok().and_then(|end| *end) {
            Some(end) => end,
            None => std::future::pending().await,
        }
    }

    /// What a node does before its process ends for `end`: release its
    /// leases if the database was renewed, within a few seconds, so that
    /// the process started in its place can take them at once.
    pub async fn release_to_end(&self, end: End) {
        if end == End::Renewed
            && tokio::time::timeout(RELEASED_WITHIN, self.shutdown())
                .await
                .is_err()
        {
            tracing::warn!("releasing the node's leases took too long");
        }
    }

    /// Whether the last look found the database behind the store.
    pub fn database_behind(&self) -> bool {
        self.0.marks.behind.load(Ordering::SeqCst)
    }

    /// How long since this node last put a mark, or since it was made;
    /// none for a node that keeps none.
    pub fn mark_age(&self) -> Option<Duration> {
        self.0.settings.marks.as_ref()?;
        Some(self.0.marks.put.lock().expect("mark lock").elapsed())
    }
}

#[cfg(test)]
mod tests {
    use super::named;

    #[test]
    fn only_twenty_digits_under_the_prefix_name_a_mark() {
        let prefix = "_database-mark/c/";
        let of = |name: &str| named(prefix, &format!("{prefix}{name}"));
        assert_eq!(of("00000000000000000042"), Some(42));
        for junk in [
            "42",
            "+0000000000000000042",
            "00000000000000000042.tmp",
            "junk",
            "99999999999999999999",
        ] {
            assert_eq!(of(junk), None, "{junk}");
        }
        assert_eq!(named(prefix, "other/00000000000000000042"), None);
    }
}
