//! A partition whose files are there and whose log cannot be replayed,
//! opened to be restored: nothing is applied, and only what a restore keeps
//! of the present state is read.

use std::sync::Arc;

use super::{at_once, Partition, Writer};
use crate::answers::Answers;
use crate::blobs::Blobs;
use crate::catalog::Catalog;
use crate::coordinator::{Clock, Committed, Coordinator, Lease, LogPosition};
use crate::format::{decode_head, Head, LogSegment, Manifest, Op};
use crate::{Result, StorageError};

/// More collections than are made in a millisecond.
const IDS_A_MILLISECOND: u64 = 1 << 20;

/// Where ids are given out from when not every commit made can be read: this
/// many times the time in milliseconds, past every one made before, those an
/// earlier such restore passed over to among them, whatever can still be
/// read. It relies on the clock of the node that restores not being behind
/// that of the one that gave out the last ids by more than the time between
/// them.
pub(super) fn ids_past(clock: &dyn Clock) -> u64 {
    let now = u64::try_from(clock.now().timestamp_millis()).unwrap_or_default();
    now.saturating_mul(IDS_A_MILLISECOND)
}

/// What a restore keeps of the state it replaces.
struct Carried {
    /// The last checkpoint, which the restore's follows.
    checkpoint: Option<String>,
    catalog: Catalog,
    answers: Answers,
}

impl Writer {
    /// As [`Self::open_lost`], for a partition whose files are there. The
    /// restore's checkpoint keeps what it would have kept of the replayed
    /// state: the collection ids made and left out, the requests answered
    /// and the checkpoint before. A commit that cannot be read is passed
    /// over, what it recorded not kept: see [`Self::unread`] and
    /// [`Self::checkpoint_unreached`].
    pub async fn open_unreplayed(
        blobs: Arc<dyn Blobs>,
        coordinator: Arc<dyn Coordinator>,
        lease: Lease,
        committed: &Committed,
        clock: Arc<dyn Clock>,
    ) -> Result<Self> {
        let mut writer = Self::open_lost(blobs, coordinator, lease, committed, clock).await?;
        let (carried, unread, unreached) = writer
            .partition
            .carried(writer.coordinator.as_ref(), committed)
            .await?;
        let Carried {
            checkpoint,
            catalog,
            answers,
        } = carried;
        let ids_from = match unread {
            0 => 0,
            _ => ids_past(writer.clock.as_ref()),
        };
        writer
            .partition
            .applying(|state| state.carry(checkpoint, catalog, answers, ids_from));
        writer.unread = unread;
        writer.checkpoint_unreached = unreached;
        Ok(writer)
    }

    /// How many commits [`Self::open_unreplayed`] could not read.
    pub fn unread(&self) -> usize {
        self.unread
    }

    /// Whether [`Self::open_unreplayed`] passed over a commit and reached
    /// neither a checkpoint nor the first commit: what came before is not
    /// kept, however few commits [`Self::unread`] counts.
    pub fn checkpoint_unreached(&self) -> bool {
        self.checkpoint_unreached
    }
}

impl Partition {
    /// [`Carried`] of what is `committed`, read from the logs back to the
    /// last checkpoint and those it replays, how many commits could not be
    /// read, and whether the checkpoint was not reached.
    async fn carried(
        &self,
        coordinator: &dyn Coordinator,
        committed: &Committed,
    ) -> Result<(Carried, usize, bool)> {
        let mut expected = committed.log_position;
        let mut cursor = committed.manifest.as_ref().map(|head| head.0.clone());
        let mut logs = Vec::new();
        let mut unread = 0;
        let mut read_to_the_start = false;
        let checkpoint = loop {
            let Some(key) = cursor else {
                break None;
            };
            match self.commit_read(&key, expected).await? {
                Some(Head::Manifest(manifest)) => break Some((key, manifest)),
                Some(Head::Log(mut log)) => {
                    cursor = log.prev.clone();
                    read_to_the_start = cursor.is_none();
                    // Only what is noted of it: a long tail of writes is not
                    // to be held in memory at once.
                    log.ops
                        .retain(|op| matches!(op, Op::CreateCollection { .. }));
                    logs.push(log);
                }
                // What it follows is then the coordinator's to name.
                None => {
                    unread += 1;
                    cursor = self.named_before(coordinator, expected).await?;
                }
            }
            expected = LogPosition(expected.0.saturating_sub(1));
        };
        let (key, manifest) = checkpoint.unzip();
        let (ids, left_out, answered, replayed) = match manifest {
            Some(Manifest {
                next_collection_id,
                collections,
                left_out,
                answered,
                replay,
                replay_after,
                ..
            }) => {
                let kept_out = collections
                    .into_iter()
                    .filter_map(|(id, schema)| (!schema.backup).then_some(id))
                    .chain(left_out)
                    .collect::<Vec<_>>();
                (
                    next_collection_id,
                    kept_out,
                    answered,
                    (replay, replay_after),
                )
            }
            None => Default::default(),
        };
        let mut ids = Ids {
            next: ids,
            left_out,
        };
        let mut answers = Answers::of(answered);
        let (replay, mut position) = replayed;
        for key in replay {
            position = LogPosition(position.0 + 1);
            match self.commit_read(&key, position).await? {
                Some(Head::Log(log)) => ids.note(&log),
                _ => unread += 1,
            }
        }
        for log in logs.iter().rev() {
            ids.note(log);
            for answered in &log.answered {
                answers.remember(log.position, answered.clone());
            }
        }
        let unreached = key.is_none() && unread > 0 && !read_to_the_start;
        let catalog = Catalog::restore(ids.next, Vec::new())
            .map_err(StorageError::Background)?
            .leaving_out(&ids.left_out);
        let carried = Carried {
            checkpoint: key,
            catalog,
            answers,
        };
        if unreached {
            tracing::warn!(partition = %self.key, "neither a checkpoint nor the first commit was reached: the restore keeps no collection id left out or request answered from before what was read, and its checkpoint follows none");
        }
        Ok((carried, unread, unreached))
    }

    /// The commit under `key`, made at `position`; `None`, and said, where
    /// it is missing or cannot be decoded, or work on it off the async threads
    /// panics. Any other
    /// failure, as of a store that does not answer or a file a newer release
    /// wrote, is the restore's.
    async fn commit_read(&self, key: &str, position: LogPosition) -> Result<Option<Head>> {
        let decoded: Result<Head> = async {
            let bytes = self.fetch(key).await?;
            let named = key.to_string();
            at_once(move || decode_head(&named, &bytes)).await?
        }
        .await;
        let failed = match decoded {
            Ok(head) => {
                let at = match &head {
                    Head::Log(log) => log.position,
                    Head::Manifest(manifest) => manifest.position,
                };
                match at == position {
                    true => return Ok(Some(head)),
                    false => StorageError::corrupt(key, format!("it is at {at:?}")),
                }
            }
            Err(error) => error,
        };
        let unreadable = matches!(
            failed.root(),
            StorageError::Missing { .. } | StorageError::Corrupt { .. } | StorageError::Panicked(_)
        );
        if !unreadable {
            return Err(failed);
        }
        tracing::warn!(partition = %self.key, key, ?position, error = %failed, "a commit cannot be read: what it recorded is not kept by the restore");
        Ok(None)
    }

    /// The head of the commit before the one at `position`, if the
    /// coordinator still names it.
    async fn named_before(
        &self,
        coordinator: &dyn Coordinator,
        position: LogPosition,
    ) -> Result<Option<String>> {
        let Some(before) = position.0.checked_sub(1).filter(|before| *before > 0) else {
            return Ok(None);
        };
        let after = LogPosition(before - 1);
        let points = coordinator
            .commits_after(&self.key, self.incarnation, after, 1)
            .await?;
        Ok(points
            .into_iter()
            .find(|point| point.position.0 == before)
            .map(|point| point.head.0))
    }
}

/// The collection ids made, and those left out of backups.
struct Ids {
    next: u64,
    left_out: Vec<crate::format::CollectionId>,
}

impl Ids {
    fn note(&mut self, log: &LogSegment) {
        for op in &log.ops {
            let Op::CreateCollection { id, schema } = op else {
                continue;
            };
            self.next = self.next.max(id.0.saturating_add(1));
            if !schema.backup {
                self.left_out.push(*id);
            }
        }
    }
}
