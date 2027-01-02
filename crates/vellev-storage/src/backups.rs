//! Copies of tenants in a second store, from which a tenant is put back as
//! it was when copied: in its own cluster, or in another that has lost it.
//!
//! A backup is of one tenant, taken by one cluster, and says both: the
//! tenant's lineage, which tells it from any other tenant of its name, and
//! the cluster's id. Its record lies under
//! `_backups/{tenant}/records/{lineage}/{cluster}/`, and the files it lists
//! under `_backups/{tenant}/data/{lineage}/{cluster}/`. So:
//!
//! - A tenant lists and restores from the backups of its own lineage,
//!   whichever cluster took them, and none of any other tenant of its name.
//! - A cluster writes, prunes and purges only under its own id. What
//!   another cluster took of the same tenant, as the one a cluster adopted
//!   a tenant from did, is never deleted by this one, nor are its files
//!   shared with it: each cluster copies every file it needs once, under
//!   its own id, and each backup lists the ones it needs. Files never
//!   change, so a backup costs what changed since the cluster's one before.
//! - Every record kept under a name lies under `records/`, apart from the
//!   files, so that finding them lists no file.
//! - Neither lies under `_backups/{tenant}/backups/` or
//!   `_backups/{tenant}/files/`, where the release before lineages kept
//!   what it took, so that a node of that release, pruning what lies there
//!   as its own, never lists, deletes or restores from what this one
//!   keeps, nor this one from what it kept.
//!
//! A record is written as pending before any file is copied, so that
//! pruning, which keeps every file any record beside it lists, leaves them
//! be, and then as complete once every file it lists is there. No tenant's
//! own files could lie under `_backups/`, so that even a store given as
//! both deletes none of them.
//!
//! A collection made with `backup` false is left out (DW-666): the files of
//! a partition that has one are kept as copies without it, which the
//! `lean` module makes, and a restore from them does not have the
//! collection at all. The record names it, and says for each partition
//! which ids were left out, so that a lost file is copied the same way
//! again.
//!
//! A record is trusted only so far: one naming another tenant, lineage or
//! cluster than where it lies, or a file outside the partition it names,
//! is not restored from. Nor is one that cannot be read, or that says no
//! lineage or cluster, or that a newer release wrote in a form this one
//! does not know. While a complete record that cannot be used is there, or
//! a pending one young enough to be of a backup under way, no file kept
//! beside it is deleted, as it may list any of them; an older pending one
//! is forgotten as any other is.
//!
//! Nothing looks whether a complete backup's files are still there until
//! it is restored from. One that lost a file from the store stays listed,
//! and fails only when its files are fetched back by someone who lacks
//! that one, saying which backup lacks which file. A backup taken later by
//! the same cluster that lists the file copies it back; a backup whose
//! lost file no later backup lists is never mended, and fails at restore
//! for as long as it is kept.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, SubsecRound, Utc};
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, SemaphorePermit};
use uuid::Uuid;
use vellev_core::{CollectionName, Partition as PartitionNumber, RequestId, TenantId};

use crate::blobs::{is_plain, Blobs, Layout, Listed, Local, Transfers};
use crate::coordinator::{
    Clock, ClusterId, Coordinator, Identity, Incarnation, Lineage, LogPosition, PartitionKey,
    SystemClock, TenantKey,
};
use crate::format::{CollectionId, Framed};
use crate::lean::{self, Lean};
use crate::partition::Partition;
use crate::piecewise::Attempt;
use crate::summaries::{HeldBack, Memory, Names, Summaries, Summary, Tag};
use crate::{Result, StorageError};

/// How many times a backup starts again when a file it needs is deleted
/// while it copies, as cleaning up does to what a newer head no longer
/// needs; the files of the head it then reads are never deleted.
const ATTEMPTS: usize = 3;
/// How many files are copied or read at once.
const AT_ONCE: usize = 8;
/// How many files are copied into a backup store at once, or backups planned,
/// by every copy that shares [`Places`]. Each file copied holds no more than
/// about two parts of it, however large the file is.
pub const COPIES_AT_ONCE: usize = 4;
/// How much of a file's copy on local disk is read at a time.
const LOCAL_PIECE: usize = 4 * 1024 * 1024;
/// How long a backup answers a request asked for again under the name that
/// made it, counted from when the backup was taken. As long as a restore's
/// answer is kept.
pub const REQUESTS_KEPT_FOR: Duration = Duration::from_secs(24 * 60 * 60);
/// How long a pending record is kept: longer than any backup takes.
const PENDING_KEPT: Duration = Duration::from_secs(24 * 60 * 60);
const COMPLETE: &str = ".backup.json";
const PENDING: &str = ".pending.json";
/// How many files are deleted, together, for each time the right to delete
/// them is renewed with the coordinator: each batch costs one renewal, and
/// a node that stalls just after one deletes at most this many more.
pub const DELETED_AT_ONCE: usize = 16;

/// The right to write and delete a tenant's backups: a file another backup
/// or restore needs may go only while nothing else may back the tenant up
/// or restore it. It is asked by the clock before each file is written or
/// deleted, and renewed with the coordinator before each batch of
/// [`DELETED_AT_ONCE`] deletes.
#[async_trait::async_trait]
pub trait Held: Send + Sync {
    /// Renew the right now, and say whether it is still held.
    async fn held(&self) -> Result<bool>;
    /// Whether whoever grants the right says now that it is still held:
    /// asked before a backup is recorded as complete (DW-1244). Unlike
    /// [`Self::held`], one that does not answer must not be taken for a
    /// yes, however long the right has left. Every right says for itself
    /// how it is confirmed, as [`Self::held`] may be a yes unanswered.
    async fn confirmed(&self) -> Result<bool>;
    /// Whether the right is still held as of now, without asking anyone:
    /// by the clock, so that one that ran out while its holder stalled is
    /// not taken for held.
    fn still(&self) -> bool;
}

/// `Unheld` for `tenant` unless `held` still is.
fn still(held: &dyn Held, tenant: &TenantId) -> Result<()> {
    if held.still() {
        return Ok(());
    }
    Err(StorageError::Unheld(tenant.clone()))
}

/// A tenant as the backups a cluster takes of it know it: its name, which
/// tenant of that name it is, and which cluster this is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owner {
    pub tenant: TenantId,
    pub lineage: Lineage,
    pub cluster: ClusterId,
}

impl Owner {
    pub fn new(tenant: &TenantId, identity: Identity, cluster: ClusterId) -> Self {
        Self {
            tenant: tenant.clone(),
            lineage: identity.lineage,
            cluster,
        }
    }

    /// Whether `backup` is of this tenant, whichever cluster took it.
    pub fn owns(&self, backup: &Backup) -> bool {
        backup.tenant == self.tenant && backup.lineage == self.lineage
    }

    /// Where this cluster keeps its backups of the tenant.
    fn home(&self) -> Home {
        Home {
            tenant: self.tenant.clone(),
            lineage: self.lineage,
            cluster: self.cluster,
        }
    }
}

/// Whether a backup is to hold each collection named, whatever the
/// collection's own setting says; one not named goes by its setting.
pub type Choices = BTreeMap<CollectionName, bool>;

/// The version of the records this release writes, and the newest it
/// reads. A field added to a record has a default, so that records
/// written before it still read, and releases before it read the record
/// as they did; a change those releases would misread, such as one to
/// where files are kept or what a list of them means, raises it.
/// Version 2 is that of a record that leaves something out, whose files are
/// kept under other keys than they had; any other is written as version 1.
pub const RECORD_VERSION: u32 = 2;

/// A tenant as it was when copied.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Backup {
    /// The version of the record, the first for one written before
    /// records had one.
    #[serde(default = "first_version")]
    pub version: u32,
    pub id: Uuid,
    pub tenant: TenantId,
    /// Which tenant of that name it is of.
    pub lineage: Lineage,
    /// Which cluster took it.
    pub cluster: ClusterId,
    pub taken_at: DateTime<Utc>,
    pub partitions: Vec<Taken>,
    /// The collections it left out: a restore from it does not have them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left_out: Vec<CollectionName>,
    /// Whether it leaves out something the collections' settings hold, as
    /// whoever asked for it chose. Such a one stands in for no other as
    /// backups are pruned.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub partial: bool,
    /// The tenant's keys, by the hashes of their secrets.
    #[serde(default)]
    pub keys: Vec<TenantKey>,
    /// How far back the tenant may be restored, if not the default.
    #[serde(default)]
    pub restore_window: Option<Duration>,
    /// The name of the request that made it, if it was asked for under one,
    /// so that the request asked for again is answered with this backup.
    /// Releases before it ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<Named>,
}

/// The name a backup was asked for under, and what was asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Named {
    pub id: RequestId,
    /// A digest of what the request asked for, by [`Named::of`].
    pub asked: String,
}

impl Named {
    /// The name `id` and the settings `choices` a request made it with. The
    /// digest is of the request and not of the backup that came of it, so
    /// that holding the one collection there is differs from choosing
    /// nothing. Its format is frozen: a change would refuse every name
    /// already kept: the hex of the SHA-256 of each choice in order of the
    /// collection's name, as its name, a zero byte, and one byte that is 1
    /// if it is held and 0 if it is left out.
    pub fn of(id: RequestId, choices: &Choices) -> Self {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        for (name, held) in choices {
            digest.update(name.as_str().as_bytes());
            digest.update([0, u8::from(*held)]);
        }
        let asked = digest
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        Self { id, asked }
    }
}

fn first_version() -> u32 {
    1
}

/// The version a record says it is, read before the rest of it, which a
/// newer release may have laid out otherwise.
#[derive(Deserialize)]
struct Versioned {
    #[serde(default = "first_version")]
    version: u32,
}

impl Backup {
    /// The files every partition it took is loaded from.
    pub fn files(&self) -> impl Iterator<Item = &String> {
        self.partitions.iter().flat_map(|taken| &taken.files)
    }

    /// Whether any partition it took had committed anything, which is what
    /// holding data means here: a tenant whose every object was deleted
    /// since has committed, and its backups hold data.
    pub fn holds_data(&self) -> bool {
        self.partitions.iter().any(|taken| taken.head.is_some())
    }

    /// Where the tenant's default partition was when it was taken.
    pub fn position(&self) -> LogPosition {
        self.partitions
            .iter()
            .find(|taken| taken.partition == PartitionNumber::DEFAULT)
            .map_or(LogPosition::default(), |taken| taken.position)
    }

    /// Where it and what is kept beside it lie.
    fn home(&self) -> Home {
        Home {
            tenant: self.tenant.clone(),
            lineage: self.lineage,
            cluster: self.cluster,
        }
    }
}

/// The files of a backup copied, under a pending record, that is a
/// backup once it is completed.
#[derive(Debug)]
pub struct Copied {
    backup: Backup,
}

impl Copied {
    /// The backup it is to be.
    pub fn backup(&self) -> &Backup {
        &self.backup
    }
}

/// One partition as a backup took it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Taken {
    pub partition: PartitionNumber,
    pub incarnation: Incarnation,
    pub position: LogPosition,
    pub head: Option<String>,
    /// The files it is loaded from, by their keys in the tenant's store,
    /// or, for a copy that leaves something out, by those keys marked so.
    pub files: Vec<String>,
    /// The collections whose rows its files were copied without.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left_out: Vec<CollectionId>,
}

impl Taken {
    pub fn key(&self, tenant: &TenantId) -> PartitionKey {
        PartitionKey {
            tenant: tenant.clone(),
            partition: self.partition,
        }
    }
}

/// Where the backups one cluster took of one tenant lie.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Home {
    tenant: TenantId,
    lineage: Lineage,
    cluster: ClusterId,
}

impl Home {
    fn files(&self) -> String {
        let Self {
            tenant,
            lineage,
            cluster,
        } = self;
        format!("{}data/{lineage}/{cluster}/", named(tenant))
    }

    fn records(&self) -> String {
        format!(
            "{}{}/",
            of_lineage(&self.tenant, self.lineage),
            self.cluster
        )
    }

    /// What this cluster shipped of the tenant as it was committed
    /// (DW-668): the links, spilled frames and checkpoint files of every
    /// incarnation and partition, under the layout of [`crate::link`].
    fn shipped(&self) -> String {
        format!(
            "{}ship/{}/{}/",
            named(&self.tenant),
            self.lineage,
            self.cluster
        )
    }
}

/// The places files are copied in, one a file: shared by every backup of a
/// node, so that what they hold between them is bounded.
#[derive(Debug, Clone)]
pub struct Places {
    free: Arc<Semaphore>,
    most: u32,
    /// The one copy that leaves collections out under way: it holds its
    /// partition's manifest from file to file, out of any place.
    lean: Arc<Semaphore>,
}

impl Default for Places {
    fn default() -> Self {
        Self::new(COPIES_AT_ONCE)
    }
}

impl Places {
    /// `most` places, at least one.
    pub fn new(most: usize) -> Self {
        let most = u32::try_from(most).unwrap_or(u32::MAX).max(1);
        Self {
            free: Arc::new(Semaphore::new(most as usize)),
            most,
            lean: Arc::new(Semaphore::new(1)),
        }
    }

    /// The turn to copy leaving collections out, asked for holding no
    /// place. Whoever holds a place never asks for it, so its holder's wait
    /// for places always ends.
    async fn lean_turn(&self) -> SemaphorePermit<'_> {
        let taken = self.lean.acquire().await;
        taken.expect("the turn is never closed")
    }

    /// `count` places, or every one if there are fewer, in turn: those who
    /// asked first are given theirs first, so no tenant's files keep
    /// another's waiting for good. Whoever holds some asks for no more.
    async fn take(&self, count: u32) -> SemaphorePermit<'_> {
        let taken = self.free.acquire_many(count.min(self.most)).await;
        taken.expect("the places are never closed")
    }
}

#[derive(Debug, Clone)]
pub struct Backups {
    store: Arc<dyn Blobs>,
    /// What tells when a backup is taken, and how old one is.
    clock: Arc<dyn Clock>,
    /// The keys under a files prefix as [`Self::mended`] listed them, for
    /// the sweep that follows it in the same pass to use rather than list
    /// them again (DW-667): a listing takes the store as long as the
    /// tenant has files, and a pass listed them four times.
    listed: Arc<std::sync::Mutex<Option<Listing>>>,
    /// Where each file waits to be copied.
    places: Places,
    /// What pruning remembers of the records, so as not to read them again.
    summaries: Summaries,
}

/// A listing of the files under `prefix`, and when it was made.
#[derive(Debug)]
struct Listing {
    prefix: String,
    at: std::time::Instant,
    keys: HashSet<String>,
}

/// How long a listing made by [`Backups::mended`] may serve the sweep
/// after it: the rest of one pass, which the claim keeps to the node.
const LISTING_GOOD_FOR: Duration = Duration::from_secs(60);

impl Backups {
    /// The backups kept in `store`, timed by the machine's clock.
    pub fn new(store: Arc<dyn Blobs>) -> Self {
        Self {
            store,
            clock: Arc::new(SystemClock),
            listed: Arc::default(),
            places: Places::default(),
            summaries: Summaries::default(),
        }
    }

    /// These, copying their files in `places`.
    pub fn copying_in(self, places: Places) -> Self {
        Self { places, ..self }
    }

    /// These, remembering records in `summaries`.
    pub fn remembering_in(self, summaries: Summaries) -> Self {
        Self { summaries, ..self }
    }

    /// These, timed by `clock` instead.
    pub fn timed_by(self, clock: Arc<dyn Clock>) -> Self {
        Self { clock, ..self }
    }

    /// Copy `partitions` of `owner`, as committed now, out of `primary`:
    /// one that never committed as empty, so that a restore empties it
    /// too. `None`, copying nothing, if none has committed: a backup of
    /// nothing would be the newest, and pruning would go by it. What is
    /// copied becomes a backup once it is [completed]; until then a pending
    /// record keeps pruning off its files. Nothing else may back the tenant
    /// up or prune its backups meanwhile: `held` is asked before each file
    /// is written, and nothing more is if it is not.
    ///
    /// [completed]: Self::complete
    pub async fn copy(
        &self,
        primary: &Arc<dyn Blobs>,
        coordinator: &dyn Coordinator,
        owner: &Owner,
        partitions: &[PartitionKey],
        held: &dyn Held,
    ) -> Result<Option<Copied>> {
        let choices = Choices::new();
        self.copy_choosing(primary, coordinator, owner, partitions, &choices, held)
            .await
    }

    /// [`Self::copy`], holding each collection `choices` names or leaving it
    /// out as they say, for this backup alone. Refused, copying nothing, if
    /// they name one there is not.
    pub async fn copy_choosing(
        &self,
        primary: &Arc<dyn Blobs>,
        coordinator: &dyn Coordinator,
        owner: &Owner,
        partitions: &[PartitionKey],
        choices: &Choices,
        held: &dyn Held,
    ) -> Result<Option<Copied>> {
        let request = None;
        self.copy_named(
            primary,
            coordinator,
            owner,
            partitions,
            choices,
            request,
            held,
        )
        .await
    }

    /// [`Self::copy_choosing`], for the request `request` names if one does:
    /// the backup made is kept with that name, and is answered to it
    /// asked for again: see [`Self::requested`].
    #[allow(clippy::too_many_arguments)]
    pub async fn copy_named(
        &self,
        primary: &Arc<dyn Blobs>,
        coordinator: &dyn Coordinator,
        owner: &Owner,
        partitions: &[PartitionKey],
        choices: &Choices,
        request: Option<Named>,
        held: &dyn Held,
    ) -> Result<Option<Copied>> {
        let mut attempt = 1;
        loop {
            let request = request.clone();
            match self
                .attempt(
                    primary,
                    coordinator,
                    owner,
                    partitions,
                    choices,
                    request,
                    held,
                )
                .await
            {
                Err(StorageError::Missing { key }) if attempt < ATTEMPTS => {
                    tracing::info!(tenant = %owner.tenant, key, "a file was not found while backing up; starting again");
                    attempt += 1;
                }
                copied => return copied,
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn attempt(
        &self,
        primary: &Arc<dyn Blobs>,
        coordinator: &dyn Coordinator,
        owner: &Owner,
        partitions: &[PartitionKey],
        choices: &Choices,
        request: Option<Named>,
        held: &dyn Held,
    ) -> Result<Option<Copied>> {
        // Planned in a place, which holds the newest checkpoint and one
        // commit at a time, and given back before any file is copied.
        let planned = {
            let _place = self.places.take(1).await;
            let now = self.clock.now();
            taken(primary, coordinator, owner, partitions, choices, now).await?
        };
        let Some(mut backup) = planned else {
            return Ok(None);
        };
        backup.request = request;
        let pending = record(&backup, PENDING);
        still(held, &owner.tenant)?;
        self.store.put(&pending, encoded(&backup)?).await?;
        match self.copied(primary, &backup, held).await {
            Ok(()) => Ok(Some(Copied { backup })),
            Err(error) => {
                self.forget_record(&backup, PENDING).await;
                Err(error)
            }
        }
    }

    /// Make what was `copied` a backup, if `held` is confirmed still to be:
    /// write its complete record, and forget the pending one. A node paused
    /// since it last looked may have lost the claim, and the files it
    /// reused to another's clean-up (DW-1244). Once the complete
    /// record is written the backup is made, whatever happens to `held`
    /// after. If it is not, both records go, the complete one too, as a
    /// write that failed or was given up on may have landed all the same,
    /// and pruning may take the files.
    pub async fn complete(&self, copied: Copied, held: &dyn Held) -> Result<Backup> {
        let Copied { backup } = copied;
        let confirmed = match held.confirmed().await {
            Ok(true) => still(held, &backup.tenant),
            Ok(false) => Err(StorageError::Unheld(backup.tenant.clone())),
            Err(error) => Err(error),
        };
        let completed = match confirmed {
            Ok(()) => {
                let record = encoded(&backup)?;
                self.store
                    .put(&self::record(&backup, COMPLETE), record)
                    .await
            }
            Err(unheld) => Err(unheld),
        };
        if completed.is_err() {
            self.forget_record(&backup, COMPLETE).await;
        }
        self.forget_record(&backup, PENDING).await;
        completed.map(|()| backup)
    }

    /// Forget the record of `backup` ending in `suffix`, saying so if it
    /// is left.
    async fn forget_record(&self, backup: &Backup, suffix: &str) {
        let key = record(backup, suffix);
        if let Err(error) = self.store.delete(&key).await {
            tracing::warn!(tenant = %backup.tenant, key, %error, "a backup record was left");
        }
    }

    /// Copy the files of `backup` not yet in the store, each while `held`
    /// still is, and make sure that every one it lists is there.
    async fn copied(
        &self,
        primary: &Arc<dyn Blobs>,
        backup: &Backup,
        held: &dyn Held,
    ) -> Result<()> {
        let present = self.keys(&backup.home().files()).await?;
        // The first file that cannot be copied ends it: there is no backup.
        self.copy_missing(primary, backup, held, &present, false)
            .await?;
        // Listed again: a file put may have gone from the store since, as
        // one a prune under a claim that ran out takes.
        match self.missing(backup).await?.into_iter().next() {
            Some(key) => Err(StorageError::Missing { key }),
            None => Ok(()),
        }
    }

    /// The keys in the store of the files `backup` lists that are not
    /// there.
    async fn missing(&self, backup: &Backup) -> Result<Vec<String>> {
        let prefix = &backup.home().files();
        let present = self.keys(prefix).await?;
        Ok(lacking(backup, prefix, &present))
    }

    /// Copy from `primary` the files of `backup` that are not among
    /// `present`, the keys listed under its files prefix, each while `held`
    /// still is. A file `primary` no longer has is left out, and returned.
    /// With `every`, one that fails does not keep the others from being
    /// copied; the first failure is returned once they are.
    async fn copy_missing(
        &self,
        primary: &Arc<dyn Blobs>,
        backup: &Backup,
        held: &dyn Held,
        present: &HashSet<String>,
        every: bool,
    ) -> Result<Vec<String>> {
        let prefix = &backup.home().files();
        let lacking: HashSet<String> = lacking(backup, prefix, present).into_iter().collect();
        let mut wanted = Vec::with_capacity(lacking.len());
        // Held until the copies are made, if any is to be made lean.
        let mut _turn = None;
        for taken in &backup.partitions {
            let missing: Vec<&String> = taken
                .files
                .iter()
                .filter(|key| lacking.contains(&format!("{prefix}{key}")))
                .collect();
            let lean = match missing.is_empty() || taken.left_out.is_empty() {
                true => None,
                false => {
                    if _turn.is_none() {
                        _turn = Some(self.places.lean_turn().await);
                    }
                    // Reading the manifest is reading a file whole too.
                    let _places = self.places.take(u32::MAX).await;
                    let lean = Lean::new(primary.clone(), &taken.left_out, &taken.files);
                    Some(Arc::new(lean.await?))
                }
            };
            wanted.extend(missing.into_iter().map(|key| (key.clone(), lean.clone())));
        }
        // Of the lean files here, only one asks for places at a time.
        let asking = tokio::sync::Mutex::new(());
        let asking = &asking;
        let copies = wanted.into_iter().map(|(kept, lean)| {
            let copied = format!("{prefix}{kept}");
            async move {
                let put = match &lean {
                    // Made a piece at a time, from files read more than once
                    // and a row decoded: one at a time, in every place there
                    // is, as it holds more than a plain copy does. Waiting for
                    // them all, it
                    // keeps those who ask after it waiting, but only until the
                    // files and plans that asked before it are done, and then
                    // its own one file: one lean file asks at a time on the
                    // node, and the next asks behind those who came meanwhile.
                    Some(lean) => {
                        let _one = asking.lock().await;
                        let _places = self.places.take(u32::MAX).await;
                        self.copy_lean(lean, &kept, &copied, held, &backup.tenant)
                            .await
                    }
                    None => {
                        let _place = self.places.take(1).await;
                        self.copy_file(primary, &kept, &copied, held, &backup.tenant)
                            .await
                    }
                };
                match put {
                    Ok(true) => Ok::<_, StorageError>(None),
                    // Gone from `primary`, not refused by the backup store.
                    Ok(false) => Ok(Some(copied)),
                    Err(error) => Err(error),
                }
            }
        });
        let mut copies = stream::iter(copies).buffer_unordered(AT_ONCE);
        let mut left_out = Vec::new();
        let mut failed = None;
        while let Some(copied) = copies.next().await {
            match copied {
                Ok(copied) => left_out.push(copied),
                // With the claim lost nothing more may be written.
                Err(error) if !every || matches!(error, StorageError::Unheld(_)) => {
                    return Err(error)
                }
                Err(error) => {
                    tracing::warn!(tenant = %backup.tenant, %error, "a file could not be put back");
                    failed.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failed {
            return Err(error);
        }
        Ok(left_out.into_iter().flatten().collect())
    }

    /// Copy the file under `kept` of `primary` to `copied`, a part at a time:
    /// from its copy on local disk if there is one there, and from the store
    /// if not, or if that copy does not read as one whole frame. `false` if
    /// `primary` no longer has it. An index the store holds is copied as it
    /// is: a load or restore passes over an index it cannot read, so a
    /// damaged one does not stop a backup.
    async fn copy_file(
        &self,
        primary: &Arc<dyn Blobs>,
        kept: &str,
        copied: &str,
        held: &dyn Held,
        tenant: &TenantId,
    ) -> Result<bool> {
        if let Ok(Some(local)) = primary.local(kept).await {
            let unread = AtomicBool::new(false);
            let parts = checked(local_parts(local, kept), kept, true, &unread);
            match put_file(self.store.as_ref(), copied, parts, held, tenant).await {
                Err(error) if unread.load(Ordering::SeqCst) => {
                    tracing::warn!(key = kept, %error, "a cache entry could not be copied; reading the store");
                    if matches!(error, StorageError::Corrupt { .. }) {
                        primary.forget_damaged(kept).await;
                    }
                }
                put => return put.map(|()| true),
            }
        }
        let unread = AtomicBool::new(false);
        let whole = !kept.ends_with(".index");
        let parts = checked(primary.parts(kept), kept, whole, &unread);
        match put_file(self.store.as_ref(), copied, parts, held, tenant).await {
            Err(StorageError::Missing { .. }) if unread.load(Ordering::SeqCst) => Ok(false),
            put => put.map(|()| true),
        }
    }

    /// Put under `copied` the copy `lean` makes of the file kept as `kept`,
    /// a part at a time. `false` if the primary no longer has what it is made
    /// from.
    async fn copy_lean(
        &self,
        lean: &Lean,
        kept: &str,
        copied: &str,
        held: &dyn Held,
        tenant: &TenantId,
    ) -> Result<bool> {
        let attempt = Attempt::reading_local(true);
        let put = self.put_lean(lean, kept, copied, held, tenant, &attempt);
        match put.await {
            Err(_) if attempt.local_at_fault() => {
                let attempt = Attempt::reading_local(false);
                self.put_lean(lean, kept, copied, held, tenant, &attempt)
                    .await
            }
            put => put,
        }
    }

    /// One try at [`Self::copy_lean`].
    async fn put_lean(
        &self,
        lean: &Lean,
        kept: &str,
        copied: &str,
        held: &dyn Held,
        tenant: &TenantId,
        attempt: &Arc<Attempt>,
    ) -> Result<bool> {
        let _wanted = attempt.while_wanted();
        let parts = match lean.copy_of(lean::original(kept), attempt).await {
            Ok(parts) => parts,
            Err(StorageError::Missing { .. }) => return Ok(false),
            Err(error) => return Err(error),
        };
        let unread = AtomicBool::new(false);
        let parts = parts
            .inspect_err(|_| unread.store(true, Ordering::SeqCst))
            .boxed();
        match put_file(self.store.as_ref(), copied, parts, held, tenant).await {
            Err(StorageError::Missing { .. }) if unread.load(Ordering::SeqCst) => Ok(false),
            put => put.map(|()| true),
        }
    }

    /// Put back, from `primary`, any file `backup` lists that the store
    /// lacks, as one a node that stalled past its claim deleted from under
    /// it would be, each while `held` still is. Returns the keys of those
    /// still lacking, which `primary` no longer has either.
    pub async fn mended(
        &self,
        primary: &Arc<dyn Blobs>,
        backup: &Backup,
        held: &dyn Held,
    ) -> Result<Vec<String>> {
        // None left from an earlier pass serves the sweep if this listing fails.
        *self.listed.lock().expect("listing lock") = None;
        let prefix = backup.home().files();
        let present = self.keys(&prefix).await?;
        let lacking = lacking(backup, &prefix, &present);
        if lacking.is_empty() {
            // Left for the sweep that follows to use.
            *self.listed.lock().expect("listing lock") = Some(Listing {
                prefix,
                at: std::time::Instant::now(),
                keys: present,
            });
            return Ok(lacking);
        }
        tracing::error!(tenant = %backup.tenant, backup = %backup.id, ?lacking, "a backup lacks files; copying them again");
        *self.listed.lock().expect("listing lock") = None;
        self.copy_missing(primary, backup, held, &present, true)
            .await
    }

    /// The complete backups of `owner`'s tenant, oldest first: those of its
    /// lineage, whichever cluster took them. Any whose record cannot be
    /// used is left out, and so is every backup of another tenant of its
    /// name.
    pub async fn list(&self, owner: &Owner) -> Result<Vec<Backup>> {
        let under = of_lineage(&owner.tenant, owner.lineage);
        self.complete_under(&under, &owner.tenant).await
    }

    /// The complete backup this cluster took of `owner`'s tenant under the
    /// request name `id` within [`REQUESTS_KEPT_FOR`], if there is one: the
    /// oldest if two carry it. A backup another cluster of the lineage took
    /// is not an answer to a request made of this one. Lists the tenant's
    /// records and reads those of the last day, and remembers nothing.
    pub async fn requested(&self, owner: &Owner, id: RequestId) -> Result<Option<Backup>> {
        let kept =
            chrono::Duration::from_std(REQUESTS_KEPT_FOR).unwrap_or(chrono::Duration::days(1));
        let since = self.clock.now().checked_sub_signed(kept);
        // Only the records of the last day are read: a record's key starts
        // with when its backup was taken, and a tenant keeps weeks of them.
        let under = of_lineage(&owner.tenant, owner.lineage);
        // Keys tell the time to the millisecond, rounded down: so is the
        // time before which they are not read.
        let keyed = since.map(|since| since.trunc_subsecs(3));
        let (found, _) = self
            .complete_found_since(&under, &owner.tenant, keyed)
            .await?;
        Ok(found.into_iter().map(|(_, backup)| backup).find(|backup| {
            backup.cluster == owner.cluster
                && backup.request.as_ref().is_some_and(|named| named.id == id)
                && since.is_none_or(|since| backup.taken_at >= since)
        }))
    }

    /// The complete backup of `owner`'s tenant with this id, if there is
    /// one.
    pub async fn find(&self, owner: &Owner, id: Uuid) -> Result<Option<Backup>> {
        Ok(self
            .list(owner)
            .await?
            .into_iter()
            .find(|backup| backup.id == id))
    }

    /// Every complete backup kept under the name `tenant`, of whichever
    /// tenant of that name and taken by whichever cluster, oldest first:
    /// what a cluster that has lost a tenant may take it up again from.
    pub async fn of_any(&self, tenant: &TenantId) -> Result<Vec<Backup>> {
        let under = format!("{}records/", named(tenant));
        self.complete_under(&under, tenant).await
    }

    /// The complete backups of the name `tenant` whose records lie under
    /// `prefix`, oldest first. One is taken for what it says it is only
    /// where it lies where a backup of that tenant, lineage and cluster is
    /// written; any other, and any that cannot be read, is said and left
    /// out.
    async fn complete_under(&self, prefix: &str, tenant: &TenantId) -> Result<Vec<Backup>> {
        let (found, _) = self.complete_found(prefix, tenant).await?;
        Ok(found.into_iter().map(|(_, backup)| backup).collect())
    }

    /// As [`Self::complete_under`], with the key of each record, and the
    /// keys of the complete records that could not be used, which
    /// `complete_under` says and leaves out.
    async fn complete_found(
        &self,
        prefix: &str,
        tenant: &TenantId,
    ) -> Result<(Vec<(String, Backup)>, Vec<String>)> {
        self.complete_found_since(prefix, tenant, None).await
    }

    /// As [`Self::complete_found`], reading only the records whose keys say
    /// they were written at or after `since`, if it is given; one whose key
    /// says no time is read.
    async fn complete_found_since(
        &self,
        prefix: &str,
        tenant: &TenantId,
        since: Option<DateTime<Utc>>,
    ) -> Result<(Vec<(String, Backup)>, Vec<String>)> {
        let listed = self.store.list(prefix).await?;
        let reads = listed
            .into_iter()
            .filter(|listed| listed.key.ends_with(COMPLETE))
            .filter(|listed| since.is_none_or(|since| !written_before_at(&listed.key, since)))
            .map(|listed| read(self.store.as_ref(), listed.key));
        let read: Vec<Option<(String, std::result::Result<Backup, Unusable>)>> =
            stream::iter(reads)
                .buffer_unordered(AT_ONCE)
                .try_collect()
                .await?;
        let mut found = Vec::new();
        let mut unusable = Vec::new();
        for (key, record) in read.into_iter().flatten() {
            match record.and_then(|backup| placed(&key, tenant, backup)) {
                Ok(backup) => found.push((key, backup)),
                Err(why) => {
                    tracing::error!(key, %why, "a backup record cannot be used");
                    unusable.push(key);
                }
            }
        }
        found.sort_by(by_age);
        unusable.sort();
        Ok((found, unusable))
    }

    /// What the plan of a clean-up of the shipped log (DW-668) needs of the
    /// complete backups of `owner`'s tenant: each one's id, position and
    /// files, by the key each has in the tenant's store and by the key it is
    /// kept under here, and the keys of the records that could not be used,
    /// which the plan stops at where [`Self::list`] leaves them out. Reads
    /// only.
    pub async fn kept(&self, owner: &Owner) -> Result<crate::retention::Records> {
        let under = of_lineage(&owner.tenant, owner.lineage);
        let (found, unusable) = self.complete_found(&under, &owner.tenant).await?;
        // The listing, and a read of each record.
        let reads = 1 + found.len() + unusable.len();
        let usable = found
            .into_iter()
            .map(|(_, backup)| {
                let data = backup.home().files();
                let mut files: Vec<String> = backup.files().cloned().collect();
                let stored: Vec<String> = files.iter().map(|key| format!("{data}{key}")).collect();
                files.extend(stored);
                crate::retention::Kept {
                    id: backup.id,
                    position: backup.position(),
                    files,
                }
            })
            .collect();
        Ok(crate::retention::Records {
            usable,
            unusable,
            reads,
            incomplete: false,
        })
    }

    /// As [`Self::kept`], from what `cache` already knows of the records, and
    /// reading at most `reads_at_most` of them: one listing, then a read of
    /// each record that is new, was written again, or could not be used. A
    /// listing is applied only when all of it came: if it fails, nothing is
    /// dropped and the answer is incomplete. So is it while records remain
    /// unread, and when one listed is gone when read (pruned between); that
    /// one is not unusable, and the next listing settles it. Reads only.
    pub async fn kept_cached(
        &self,
        owner: &Owner,
        cache: &mut crate::retention::RecordsCache,
        reads_at_most: usize,
    ) -> Result<crate::retention::Records> {
        use crate::retention::{ship_prefix, CachedRecord, Kept, Known};
        let under = of_lineage(&owner.tenant, owner.lineage);
        let listed = match self.store.list(&under).await {
            Ok(listed) => listed,
            Err(error) => {
                tracing::warn!(%error, "the backup records were not listed; the list kept stands");
                cache.filling = true;
                return Ok(cached_records(cache, 1, true));
            }
        };
        let listed: std::collections::BTreeMap<String, DateTime<Utc>> = listed
            .into_iter()
            .filter(|listed| listed.key.ends_with(COMPLETE))
            .map(|listed| (listed.key, listed.modified))
            .collect();
        cache.entries.retain(|key, _| listed.contains_key(key));
        let mut wanted: Vec<String> = listed
            .iter()
            .filter(|(key, modified)| match cache.entries.get(*key) {
                Some(known) => {
                    known.modified != **modified || matches!(known.known, Known::Unusable)
                }
                None => true,
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut incomplete = wanted.len() > reads_at_most;
        wanted.truncate(reads_at_most);
        let reads = 1 + wanted.len();
        let results: Vec<Asked> = stream::iter(wanted.iter().cloned().map(|key| async move {
            let got = read(self.store.as_ref(), key.clone()).await;
            (key, got)
        }))
        .buffer_unordered(AT_ONCE)
        .collect()
        .await;
        let prefix = ship_prefix(&owner.tenant);
        let mut failed = None;
        for (asked, result) in results {
            match result {
                Ok(Some((key, record))) => {
                    let modified = listed[&key];
                    let known = match record.and_then(|backup| placed(&key, &owner.tenant, backup))
                    {
                        Ok(backup) => {
                            let data = backup.home().files();
                            // Every key of a link, frame or file of a
                            // timeline is under the shipped prefix, and
                            // only those can be a candidate's: the keys
                            // of the record, and as the backup store keeps
                            // them, are looked at one by one and only
                            // those are collected, to take no more room
                            // than they need.
                            let mut files: Vec<String> = Vec::new();
                            for file in backup.files() {
                                for key in [file.clone(), format!("{data}{file}")] {
                                    if key.starts_with(&prefix) {
                                        files.push(key);
                                    }
                                }
                            }
                            files.shrink_to_fit();
                            Known::Usable(Kept {
                                id: backup.id,
                                position: backup.position(),
                                files,
                            })
                        }
                        Err(why) => {
                            tracing::error!(key, %why, "a backup record cannot be used");
                            Known::Unusable
                        }
                    };
                    cache.entries.insert(key, CachedRecord { modified, known });
                }
                // Listed and gone when read: pruned between. Not kept,
                // whatever it was, a record written again included.
                Ok(None) => {
                    cache.entries.remove(&asked);
                    incomplete = true;
                }
                Err(error) => failed = failed.or(Some(error)),
            }
        }
        cache.filling = incomplete || failed.is_some();
        if let Some(error) = failed {
            return Err(error);
        }
        Ok(cached_records(cache, reads, incomplete))
    }

    /// The records listed under `under`, by key, as the listing shows them.
    async fn listed_records(&self, under: &str) -> Result<BTreeMap<String, Tag>> {
        let listed = self.store.list(under).await?;
        Ok(listed
            .into_iter()
            .filter(|listed| listed.key.ends_with(".json"))
            .map(|listed| {
                let tag = Tag::of(&listed);
                (listed.key, tag)
            })
            .collect())
    }

    /// Read the records of `listed` that `memory` does not know as they are
    /// listed, [`AT_ONCE`] at a time, and remember those that prove
    /// themselves. What arrived before a read failed stays remembered.
    async fn read_unknown(
        &self,
        home: &Home,
        listed: &BTreeMap<String, Tag>,
        memory: &mut Memory,
    ) -> Result<ReadNow> {
        memory
            .records
            .retain(|key, (tag, _)| listed.get(key) == Some(&*tag));
        let wanted: Vec<String> = listed
            .keys()
            .filter(|key| !memory.records.contains_key(*key))
            .cloned()
            .collect();
        let store = self.store.as_ref();
        let reads = wanted.into_iter().map(|key| fetched(store, key));
        let mut reads = stream::iter(reads).buffer_unordered(AT_ONCE);
        let mut read = ReadNow::default();
        while let Some((key, got)) = reads.next().await {
            let bytes = match got {
                Ok(bytes) => bytes,
                Err(StorageError::Missing { .. }) => {
                    read.gone = true;
                    continue;
                }
                Err(error) => return Err(error),
            };
            match usable(&bytes).and_then(|backup| belonging(home, backup)) {
                Ok(backup) => {
                    let summary = Summary::of(&backup, &mut memory.names);
                    match listed.get(&key) {
                        Some(tag) if tag.proves(&bytes) => {
                            memory.records.insert(key, (tag.clone(), summary));
                        }
                        _ => read.unproven.push((key, summary)),
                    }
                }
                Err(unusable) => {
                    tracing::error!(key, %unusable, "a backup record cannot be used");
                    read.unusable.push((key, unusable));
                }
            }
        }
        Ok(read)
    }

    /// Forget the complete backups this cluster took of `owner`'s tenant
    /// over `keep` ago, save the newest, and the newest that holds
    /// anything, which one of nothing, as a release before this one could
    /// take, never stands in for; and pending ones left by a backup that
    /// never finished, of those that can be used or not; then delete the
    /// files no record left lists. What another cluster took of the tenant
    /// is left alone, records and files. Returns how many records were
    /// forgotten. Refused, deleting nothing beside it, while a complete
    /// record, or a pending one that may be of a backup under way, cannot
    /// be used. Nothing may back the tenant up meanwhile: `held` is asked
    /// so just before anything is deleted, and nothing more is if it is
    /// not.
    ///
    /// A record already known is not read again (DW-1005): see
    /// [`crate::summaries`]. Nothing is deleted in a pass in which a record
    /// listed was gone when read, a record always kept reads otherwise than
    /// before, or the records listed changed while it ran; the next pass
    /// settles it.
    ///
    /// A file no record lists goes only once `primary`, the tenant's own
    /// store, has not got it either (DW-1244): a restore names old files by
    /// the keys they had, so a later backup may list one again and reuse
    /// its copy, which a delete sent before then, under a claim since lost
    /// or given up on, could still take.
    pub async fn prune(
        &self,
        primary: &Arc<dyn Blobs>,
        owner: &Owner,
        keep: impl Into<Retention>,
        held: &dyn Held,
    ) -> Result<usize> {
        let keep = keep.into();
        let home = owner.home();
        let under = home.records();
        let mut memory = self.summaries.take(&home.tenant, &under);
        let pruned = self
            .prune_remembering(primary, &home, &under, keep, held, &mut memory)
            .await;
        self.summaries.put(&home.tenant, under, memory);
        pruned
    }

    /// [`Self::prune`], with what `memory` holds of the records in `under`.
    async fn prune_remembering(
        &self,
        primary: &Arc<dyn Blobs>,
        home: &Home,
        under: &str,
        keep: Retention,
        held: &dyn Held,
        memory: &mut Memory,
    ) -> Result<usize> {
        let now = self.clock.now();
        let listed = self.listed_records(under).await?;
        let ReadNow {
            unproven,
            unusable,
            gone,
        } = self.read_unknown(home, &listed, memory).await?;
        if !unproven.is_empty() {
            self.summaries.unproven(unproven.len());
            tracing::info!(
                tenant = %home.tenant,
                records = unproven.len(),
                "backup records whose ETag is not their MD5 are read every pass"
            );
        }
        let remembered = memory.records.iter();
        let mut found: Vec<(String, Summary)> = remembered
            .map(|(key, (_, summary))| (key.clone(), summary.clone()))
            .chain(unproven)
            .collect();
        found.sort_by(|(key, one), (other, than)| {
            oldest_first(
                (one.taken_at, key.as_str()),
                (than.taken_at, other.as_str()),
            )
        });
        let records = Records {
            usable: found,
            unusable,
        }
        .deletable(&home.tenant, now)?;
        let (found, unusable) = (records.usable, records.unusable);
        if gone {
            // What it listed is not known, and it may have been written
            // again rather than gone for good.
            self.summaries.held_back(HeldBack::Gone);
            tracing::warn!(tenant = %home.tenant, "a backup record was gone when read; nothing is pruned this pass");
            return Ok(0);
        }
        let complete = || found.iter().filter(|(key, _)| key.ends_with(COMPLETE));
        let newest = |holding: fn(&Summary) -> bool| {
            let newest = complete().rev().find(|(_, backup)| holding(backup));
            newest.map(|(key, _)| key.clone())
        };
        let mut by_time: Vec<&(String, Summary)> = complete().collect();
        by_time.sort_by_key(|(_, backup)| backup.taken_at);
        // Partial ones are thinned among themselves, so that none takes the
        // place of a whole one in a tier, and the newest whole one holding
        // anything is kept whatever its age.
        let (partial, whole): (Vec<_>, Vec<_>) = by_time
            .iter()
            .copied()
            .partition(|(_, backup)| backup.partial);
        let dropped = [whole, partial].into_iter().flat_map(|group| {
            let times: Vec<_> = group.iter().map(|(_, backup)| backup.taken_at).collect();
            let drops = keep.drops(now, &times);
            group.into_iter().zip(drops).filter(|(_, dropped)| *dropped)
        });
        let kept_whatever = [
            newest(|_| true),
            newest(|backup| backup.holds_data),
            newest(|backup| backup.holds_data && !backup.partial),
        ];
        let aged = Aged {
            now,
            dropped: dropped
                .map(|((key, _), _)| key.clone())
                .filter(|key| !kept_whatever.iter().flatten().any(|kept| kept == key))
                .collect(),
        };
        let (forgotten, kept): (Vec<_>, Vec<_>) = found.iter().partition(|record| aged.out(record));
        let forgotten: Vec<String> = forgotten
            .into_iter()
            .map(|(key, _)| key.clone())
            .chain(unusable.into_iter().map(|(key, _)| key))
            .collect();
        let mut unlisted = self
            .unlisted(home, kept.iter().map(|(_, backup)| backup), &memory.names)
            .await?;
        if !unlisted.is_empty() {
            unlisted = self.gone_from(primary, home, unlisted).await?;
        }
        if forgotten.is_empty() && unlisted.is_empty() {
            return Ok(0);
        }
        // Before anything goes: the records always kept still read as they
        // did, and the records listed are those the pass began with.
        let mut whatever: Vec<&String> = kept_whatever.iter().flatten().collect();
        whatever.sort();
        whatever.dedup();
        for key in whatever {
            let again = match self.store.get(key).await {
                Ok(bytes) => usable(&bytes)
                    .and_then(|backup| belonging(home, backup))
                    .ok(),
                Err(StorageError::Missing { .. }) => None,
                Err(error) => return Err(error),
            };
            let again = again.map(|backup| Summary::of(&backup, &mut memory.names));
            let before = found.iter().find(|(found, _)| found == key);
            if again.as_ref() != before.map(|(_, summary)| summary) {
                memory.records.remove(key);
                self.summaries.held_back(HeldBack::Differed);
                tracing::warn!(tenant = %home.tenant, key, "a backup record read otherwise than before; nothing is pruned this pass");
                return Ok(0);
            }
        }
        if self.listed_records(under).await? != listed {
            self.summaries.held_back(HeldBack::Listing);
            tracing::warn!(tenant = %home.tenant, "the backup records changed while they were pruned; nothing is pruned this pass");
            return Ok(0);
        }
        self.delete(&home.tenant, &forgotten, held).await?;
        for key in &forgotten {
            memory.records.remove(key);
        }
        self.delete(&home.tenant, &unlisted, held).await?;
        Ok(forgotten.len())
    }

    /// The files kept in `home` that none of `kept` lists.
    async fn unlisted<'a>(
        &self,
        home: &Home,
        kept: impl Iterator<Item = &'a Summary>,
        names: &Names,
    ) -> Result<Vec<String>> {
        let prefix = home.files();
        let numbers: HashSet<u32> = kept.flat_map(|backup| &backup.files).copied().collect();
        let listed: HashSet<String> = numbers
            .into_iter()
            .map(|number| format!("{prefix}{}", names.name(number)))
            .collect();
        // The listing the check just before made, if it is of these files
        // and recent: this pass has the tenant's backups to itself.
        let made = self.listed.lock().expect("listing lock").take();
        let present = match made {
            Some(made) if made.prefix == prefix && made.at.elapsed() < LISTING_GOOD_FOR => {
                made.keys
            }
            _ => self.keys(&prefix).await?,
        };
        Ok(present.difference(&listed).cloned().collect())
    }

    /// Those of `unlisted`, files kept in `home`, that `primary` has not
    /// got. It is listed only now, with what no record lists worked out and
    /// under the same claim, so that whatever a restore has named again is
    /// in it. A listing that fails, or ends part way, is an error: nothing
    /// is taken for gone by it.
    async fn gone_from(
        &self,
        primary: &Arc<dyn Blobs>,
        home: &Home,
        unlisted: Vec<String>,
    ) -> Result<Vec<String>> {
        let prefix = home.files();
        // Struck off as the listing names them: the names borrow from
        // `unlisted`, and no set of the primary's keys is built beside it.
        let gone: Vec<bool> = {
            let asked = unlisted.iter().filter_map(|key| primarys(key, &prefix));
            let mut names: HashSet<&str> = asked.collect();
            for listed in primary.list(&format!("{}/", home.tenant)).await? {
                names.remove(listed.key.as_str());
            }
            unlisted
                .iter()
                .map(|key| primarys(key, &prefix).is_some_and(|name| names.contains(name)))
                .collect()
        };
        let gone = unlisted.into_iter().zip(gone);
        Ok(gone.filter_map(|(key, gone)| gone.then_some(key)).collect())
    }

    /// Delete `keys` of `tenant`'s backups, [`DELETED_AT_ONCE`] at a time
    /// and together, each batch once `held` is renewed, and each key while
    /// it still is.
    async fn delete(&self, tenant: &TenantId, keys: &[String], held: &dyn Held) -> Result<()> {
        delete(self.store.as_ref(), tenant, keys, held).await
    }

    /// The files of `backup`, to be read by the keys they had in the
    /// tenant's store, and only read: what a restore takes them from.
    /// Refused for a backup that lists a file outside the partition it
    /// lists it for. Nothing is asked of the store until a file is read.
    pub fn source(&self, backup: &Backup) -> Result<Source> {
        lists_its_own(backup)?;
        let prefix = backup.home().files();
        Ok(Source {
            store: self.store.clone(),
            tenant: backup.tenant.clone(),
            backup: backup.id,
            kept: backup
                .files()
                .map(|key| (lean::original(key).to_string(), format!("{prefix}{key}")))
                .collect(),
        })
    }

    /// Forget `backup`, complete or pending, and leave its files, for
    /// pruning to delete once no backup lists them.
    pub async fn forget(&self, backup: &Backup) -> Result<()> {
        for key in [record(backup, COMPLETE), record(backup, PENDING)] {
            self.store.delete(&key).await?;
        }
        Ok(())
    }

    /// Whether this cluster keeps anything of `owner`'s tenant.
    pub async fn any_kept(&self, owner: &Owner) -> Result<bool> {
        Ok(!self.kept_of(owner).await?.is_empty())
    }

    /// Delete everything this cluster keeps of `owner`'s tenant, and
    /// nothing of any other tenant of its name, nor anything another
    /// cluster took of it: `held` is asked before each batch, and nothing
    /// more is deleted if it is not. Returns how many files went.
    pub async fn purge(&self, owner: &Owner, held: &dyn Held) -> Result<usize> {
        let kept = self.kept_of(owner).await?;
        self.delete(&owner.tenant, &kept, held).await?;
        Ok(kept.len())
    }

    /// The keys of everything this cluster keeps of `owner`'s tenant:
    /// records, usable or not, and files.
    async fn kept_of(&self, owner: &Owner) -> Result<Vec<String>> {
        let home = owner.home();
        let (records, files, shipped) = (home.records(), home.files(), home.shipped());
        let (records, files, shipped) =
            futures::try_join!(self.keys(&records), self.keys(&files), self.keys(&shipped))?;
        Ok(records.into_iter().chain(files).chain(shipped).collect())
    }

    async fn keys(&self, prefix: &str) -> Result<HashSet<String>> {
        Ok(self
            .store
            .list(prefix)
            .await?
            .into_iter()
            .map(|listed| listed.key)
            .collect())
    }
}

/// The name the primary would have the file kept as `key` under: a partial
/// backup keeps a file under a marked one. `None` for a key not under
/// `prefix`, which there is no name to ask for, so the file is kept.
fn primarys<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    key.strip_prefix(prefix).map(lean::original)
}

/// The keys, under `prefix`, of the files `backup` lists that are not
/// among `present`.
fn lacking(backup: &Backup, prefix: &str, present: &HashSet<String>) -> Vec<String> {
    backup
        .files()
        .map(|key| format!("{prefix}{key}"))
        .filter(|copied| !present.contains(copied))
        .collect()
}

/// Refused, naming the file, if `backup` lists one outside the partition
/// it lists it for, or by a key that is not a plain one: such a record is
/// not restored from.
fn lists_its_own(backup: &Backup) -> Result<()> {
    for taken in &backup.partitions {
        let layout = Layout(&taken.key(&backup.tenant)).prefix();
        if let Some(stray) = taken
            .files
            .iter()
            .find(|key| !(is_plain(key) && key.starts_with(&layout)))
        {
            return Err(StorageError::corrupt(
                stray,
                format!("backup {} lists it, outside {layout}", backup.id),
            ));
        }
    }
    Ok(())
}

/// The files one backup lists, read from where the cluster that took it
/// keeps them, by the keys they had in the tenant's store. A file is read
/// whole or a part at a time, as the backup store gives it; one the backup
/// lists and the store no longer has is said of the backup, as it is when
/// its files are fetched back. A key the backup does not list is not read,
/// whatever lies in the store. Nothing is written, deleted or listed
/// through it, and it keeps no copy of anything on local disk.
#[derive(Debug)]
pub struct Source {
    store: Arc<dyn Blobs>,
    tenant: TenantId,
    backup: Uuid,
    /// Where each file the backup lists is kept, by the key it had.
    kept: HashMap<String, String>,
}

impl Source {
    /// Where the file that was under `key` is kept, if the backup lists it.
    fn kept(&self, key: &str) -> Result<&String> {
        self.kept.get(key).ok_or_else(|| {
            StorageError::corrupt(key, format!("backup {} does not list it", self.backup))
        })
    }

    /// `error`, met reading the file that was under `key`, as it is said
    /// to whoever restores: that the file is missing as a fact about the
    /// backup, and anything else as it is.
    fn said(&self, key: &str, error: StorageError) -> StorageError {
        match error {
            StorageError::Missing { .. } => StorageError::BackupLacks {
                tenant: self.tenant.clone(),
                backup: self.backup,
                file: key.to_string(),
            },
            error => error,
        }
    }

    /// The refusal of anything but a read of `key`.
    fn only_read(&self, key: &str) -> StorageError {
        StorageError::Blob {
            key: key.to_string(),
            source: format!("backup {} is only read from", self.backup).into(),
        }
    }
}

#[async_trait::async_trait]
impl Blobs for Source {
    fn as_written(&self, key: &str) -> bool {
        let kept = self.kept.get(key);
        kept.is_none_or(|kept| lean::original(kept) == kept)
    }

    async fn put(&self, key: &str, _bytes: Bytes) -> Result<()> {
        Err(self.only_read(key))
    }

    async fn put_parts(&self, key: &str, _parts: BoxStream<'_, Result<Bytes>>) -> Result<()> {
        Err(self.only_read(key))
    }

    /// The whole file at once, held in memory: for the small ones, a
    /// manifest or a log. A segment, its vectors or its index is read by
    /// [`Self::parts`].
    async fn get(&self, key: &str) -> Result<Bytes> {
        let kept = self.kept(key)?;
        self.store
            .get(kept)
            .await
            .map_err(|error| self.said(key, error))
    }

    /// Refused: what a backup holds is what its record lists, and what
    /// lies beside its files in the store may be another backup's.
    async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
        Err(self.only_read(prefix))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        Err(self.only_read(key))
    }

    /// As the backup store gives the file, so that one larger than memory
    /// can be restored.
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, Result<Bytes>> {
        match self.kept(key) {
            Ok(kept) => self
                .store
                .parts(kept)
                .map_err(move |error| self.said(key, error))
                .boxed(),
            Err(unlisted) => stream::once(async { Err(unlisted) }).boxed(),
        }
    }
}

/// Put the file that comes as `parts` under `key` of `store`, if `held` still
/// is: one no larger than a part of the store's with one plain put, a larger
/// one as it comes, and then only if `held` still is once all of it has. A
/// failure of `parts`, or of `held`, leaves nothing under `key`.
async fn put_file(
    store: &dyn Blobs,
    key: &str,
    mut parts: BoxStream<'_, Result<Bytes>>,
    held: &dyn Held,
    tenant: &TenantId,
) -> Result<()> {
    let part = store.spilled_up_in_parts_of();
    let part = part.unwrap_or_else(|| Transfers::default().part_bytes);
    let (mut came, mut size) = (Vec::new(), 0);
    while size <= part {
        let Some(next) = parts.try_next().await? else {
            let file = match came.len() {
                1 => came.remove(0),
                _ => Bytes::from(came.concat()),
            };
            still(held, tenant)?;
            return store.put(key, file).await;
        };
        size += next.len();
        came.push(next);
    }
    still(held, tenant)?;
    // Asked again once the last part has come, and before the put completes.
    let last = stream::once(async move { still(held, tenant) })
        .filter_map(|held| async move { held.err().map(Err) });
    let came = stream::iter(came).map(Ok::<_, StorageError>);
    store
        .put_parts(key, came.chain(parts).chain(last).boxed())
        .await
}

/// `parts` of the file under `key`, failing at their end, if `whole`, unless
/// they were one whole frame, so that a put of them never completes otherwise.
/// `unread` is set if the file did not read: the failure is not the put's.
fn checked<'a>(
    parts: BoxStream<'a, Result<Bytes>>,
    key: &'a str,
    whole: bool,
    unread: &'a AtomicBool,
) -> BoxStream<'a, Result<Bytes>> {
    let going = Some((parts, Framed::default()));
    stream::unfold(going, move |going| async move {
        let (mut parts, mut framed) = going?;
        match parts.next().await {
            Some(Ok(part)) => {
                framed.update(&part);
                Some((Ok(part), Some((parts, framed))))
            }
            Some(Err(error)) => {
                unread.store(true, Ordering::SeqCst);
                Some((Err(error), None))
            }
            None => {
                let ended = match whole {
                    true => framed.came_whole(key),
                    false => Ok(()),
                };
                let ended = ended.inspect_err(|_| unread.store(true, Ordering::SeqCst));
                ended.err().map(|error| (Err(error), None))
            }
        }
    })
    .boxed()
}

/// The copy on local disk `local` of the file under `key`, a piece at a time.
/// It is held open from the first, so a copy evicted meanwhile still reads.
pub(crate) fn local_parts<'a>(local: Local, key: &'a str) -> BoxStream<'a, Result<Bytes>> {
    let reading = (local, None::<std::fs::File>);
    stream::try_unfold(reading, move |(local, file)| async move {
        let path = local.path.clone();
        let step = move || {
            use std::io::Read;
            let mut file = match file {
                Some(file) => file,
                None => std::fs::File::open(path)?,
            };
            let mut piece = Vec::new();
            (&mut file)
                .take(LOCAL_PIECE as u64)
                .read_to_end(&mut piece)?;
            Ok((piece, file))
        };
        let read = local.disk.run(LOCAL_PIECE, step).await;
        let (piece, file) = read.map_err(|error| StorageError::Blob {
            key: key.to_string(),
            source: error.into(),
        })?;
        Ok((!piece.is_empty()).then(|| (Bytes::from(piece), (local, Some(file)))))
    })
    .boxed()
}

/// Delete `keys` of `tenant` from `store`, [`DELETED_AT_ONCE`] at a time and
/// together, each batch once `held` is renewed, and each key while it still
/// is.
pub async fn delete(
    store: &dyn Blobs,
    tenant: &TenantId,
    keys: &[String],
    held: &dyn Held,
) -> Result<()> {
    for batch in keys.chunks(DELETED_AT_ONCE) {
        if !held.held().await? {
            return Err(StorageError::Unheld(tenant.clone()));
        }
        let deletes = batch.iter().map(|key| deleted(store, tenant, key, held));
        futures::future::try_join_all(deletes).await?;
    }
    Ok(())
}

/// Delete `key` of `tenant` from `store`, if `held` still is.
async fn deleted(store: &dyn Blobs, tenant: &TenantId, key: &str, held: &dyn Held) -> Result<()> {
    still(held, tenant)?;
    store.delete(key).await
}

/// One step of how backups are thinned as they age (DW-667): backups
/// younger than `until` are kept one to each `every`, the oldest of them,
/// or all of them when `every` is zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tier {
    pub until: Duration,
    pub every: Duration,
}

/// How long complete backups are kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Retention {
    /// Every backup younger than the age, and none older.
    Age(Duration),
    /// Backups thinned by age, none kept past the last tier's end. Tiers
    /// are in order of `until`.
    Tiers(Vec<Tier>),
}

impl From<Duration> for Retention {
    fn from(keep: Duration) -> Self {
        Self::Age(keep)
    }
}

impl Retention {
    /// Which of the complete backups taken at `times`, oldest first, are
    /// to go at `now`, not counting any that is kept whatever its age.
    pub fn drops(&self, now: DateTime<Utc>, times: &[DateTime<Utc>]) -> Vec<bool> {
        let age = |at: &DateTime<Utc>| now.signed_duration_since(*at).to_std().unwrap_or_default();
        match self {
            // A time not yet come is no age at all, so is kept.
            Self::Age(keep) => times.iter().map(|at| age(at) > *keep).collect(),
            Self::Tiers(tiers) => {
                let mut seen = HashSet::new();
                // The oldest of each stretch is the first met, oldest first.
                times
                    .iter()
                    .map(|at| {
                        let age = age(at);
                        let Some((tier, step)) =
                            tiers.iter().enumerate().find(|(_, tier)| age < tier.until)
                        else {
                            return true;
                        };
                        if step.every.is_zero() {
                            return false;
                        }
                        let stretch = at
                            .timestamp()
                            .div_euclid(step.every.as_secs().max(1) as i64);
                        !seen.insert((tier, stretch))
                    })
                    .collect()
            }
        }
    }
}

/// Which of the records a cluster keeps of a tenant have aged out.
struct Aged {
    now: DateTime<Utc>,
    /// The keys of the complete records that retention drops, but for any
    /// that is kept whatever its age.
    dropped: HashSet<String>,
}

impl Aged {
    /// Whether the record is to be forgotten: a complete one that retention
    /// drops, unless it is kept whatever its age; or a pending one left
    /// longer than any backup takes.
    fn out(&self, (key, backup): &(String, Summary)) -> bool {
        if key.ends_with(PENDING) {
            chrono::Duration::from_std(PENDING_KEPT)
                .ok()
                .and_then(|kept| self.now.checked_sub_signed(kept))
                .is_some_and(|at| backup.taken_at < at)
        } else {
            self.dropped.contains(key)
        }
    }
}

/// What a backup of `partitions` as committed now, at `now`, is to hold, or
/// nothing if none of them has committed.
async fn taken(
    primary: &Arc<dyn Blobs>,
    coordinator: &dyn Coordinator,
    owner: &Owner,
    partitions: &[PartitionKey],
    choices: &Choices,
    now: DateTime<Utc>,
) -> Result<Option<Backup>> {
    let mut taken = Vec::with_capacity(partitions.len());
    let mut left_out = Vec::new();
    let mut names = HashSet::new();
    let mut partial = false;
    for key in partitions {
        let committed = coordinator
            .committed(key)
            .await?
            .ok_or_else(|| crate::coordinator::CoordinatorError::UnknownPartition(key.clone()))?;
        let contents =
            Partition::contents(key.clone(), primary.clone(), &committed, choices).await?;
        names.extend(contents.names);
        partial |= contents.partial;
        let files = match contents.left_out.is_empty() {
            true => contents.files,
            false => {
                let marked = |key: &String| lean::marked(key, &contents.left_out, contents.as_set);
                contents.files.iter().map(marked).collect()
            }
        };
        left_out.extend(contents.left_out_names);
        taken.push(Taken {
            partition: key.partition,
            incarnation: committed.incarnation,
            position: committed.log_position,
            head: committed.manifest.as_ref().map(|head| head.0.clone()),
            files,
            left_out: contents.left_out,
        });
    }
    if !taken.iter().any(|taken| taken.head.is_some()) {
        return Ok(None);
    }
    if let Some(unknown) = choices.keys().find(|name| !names.contains(*name)) {
        return Err(StorageError::UnknownCollection(unknown.clone()));
    }
    left_out.sort();
    left_out.dedup();
    let version = match taken.iter().all(|taken| taken.left_out.is_empty()) {
        true => first_version(),
        false => RECORD_VERSION,
    };
    Ok(Some(Backup {
        version,
        id: Uuid::new_v4(),
        tenant: owner.tenant.clone(),
        lineage: owner.lineage,
        cluster: owner.cluster,
        taken_at: taken_at(now),
        partitions: taken,
        left_out,
        partial,
        keys: coordinator.keys(&owner.tenant).await?,
        restore_window: coordinator.restore_window(&owner.tenant).await?,
        request: None,
    }))
}

/// What a pass read of the records it did not remember.
#[derive(Default)]
struct ReadNow {
    /// Those usable that did not prove themselves, and so are not kept.
    unproven: Vec<(String, Summary)>,
    unusable: Vec<(String, Unusable)>,
    /// Whether one listed was gone when read.
    gone: bool,
}

/// The record under `key`, as the store gives it.
async fn fetched(store: &dyn Blobs, key: String) -> (String, Result<Bytes>) {
    let got = store.get(&key).await;
    (key, got)
}

/// The records kept in one place.
struct Records {
    /// Those this release reads that belong there, by key, oldest first.
    usable: Vec<(String, Summary)>,
    /// The others, by key, with why each cannot be used.
    unusable: Vec<(String, Unusable)>,
}

impl Records {
    /// The records, if files may be deleted around them as of `now`: when
    /// those that cannot be used are all pending ones older than
    /// [`PENDING_KEPT`], which no backup still under way left, and which
    /// may be forgotten as any other. Refused while any other record
    /// cannot be used: what it lists is not known, so no file may be
    /// deleted around it.
    fn deletable(self, tenant: &TenantId, now: DateTime<Utc>) -> Result<Records> {
        let (stale, blocking): (Vec<_>, Vec<_>) = self
            .unusable
            .into_iter()
            .partition(|(key, _)| key.ends_with(PENDING) && written_before(key, now, PENDING_KEPT));
        if blocking.is_empty() {
            return Ok(Records {
                usable: self.usable,
                unusable: stale,
            });
        }
        Err(StorageError::UnusableRecords {
            tenant: tenant.clone(),
            records: blocking
                .into_iter()
                .map(|(key, unusable)| format!("{key}: {unusable}"))
                .collect(),
        })
    }
}

/// Why a backup record cannot be used.
#[derive(Debug, thiserror::Error)]
enum Unusable {
    #[error("it cannot be read: {0}")]
    Unreadable(serde_json::Error),
    #[error("it is of version {0}, and this release reads up to {RECORD_VERSION}")]
    Version(u32),
    #[error("it names tenant {0}")]
    Tenant(TenantId),
    #[error("it is of another tenant of the name, or by another cluster, than where it lies says")]
    Misplaced,
}

/// A record asked for by its key, as it was read: gone, or what it is.
type Asked = (
    String,
    Result<Option<(String, std::result::Result<Backup, Unusable>)>>,
);

/// What `cache` holds, as the plan asks for it: the usable ones and the keys
/// of those that cannot be used, in key order.
fn cached_records(
    cache: &crate::retention::RecordsCache,
    reads: usize,
    incomplete: bool,
) -> crate::retention::Records {
    use crate::retention::Known;
    let mut records = crate::retention::Records {
        reads,
        incomplete,
        ..Default::default()
    };
    for (key, record) in &cache.entries {
        match &record.known {
            Known::Usable(kept) => records.usable.push(kept.clone()),
            Known::Unusable => records.unusable.push(key.clone()),
        }
    }
    records
}

/// `backup`, read from a record in `home`, if it belongs there.
fn belonging(home: &Home, backup: Backup) -> std::result::Result<Backup, Unusable> {
    if backup.tenant != home.tenant {
        Err(Unusable::Tenant(backup.tenant))
    } else if backup.home() != *home {
        Err(Unusable::Misplaced)
    } else {
        Ok(backup)
    }
}

/// `backup`, read from the complete record under `key` among those of the
/// name `tenant`, if that is where a backup saying what it says is written.
fn placed(key: &str, tenant: &TenantId, backup: Backup) -> std::result::Result<Backup, Unusable> {
    if &backup.tenant != tenant {
        Err(Unusable::Tenant(backup.tenant))
    } else if key != record(&backup, COMPLETE) {
        Err(Unusable::Misplaced)
    } else {
        Ok(backup)
    }
}

/// Oldest first, and by key among those taken at once.
fn oldest_first(one: (DateTime<Utc>, &str), other: (DateTime<Utc>, &str)) -> std::cmp::Ordering {
    one.cmp(&other)
}

/// [`oldest_first`], of records read.
fn by_age(
    (key, backup): &(String, Backup),
    (other, than): &(String, Backup),
) -> std::cmp::Ordering {
    oldest_first(
        (backup.taken_at, key.as_str()),
        (than.taken_at, other.as_str()),
    )
}

/// Whether the time the record under `key` starts with, in milliseconds, is
/// before `before`. One whose key says no time is not.
fn written_before_at(key: &str, before: DateTime<Utc>) -> bool {
    key.rsplit('/')
        .next()
        .and_then(|name| name.split('-').next())
        .and_then(|millis| millis.parse::<i64>().ok())
        .and_then(DateTime::from_timestamp_millis)
        .is_some_and(|written| written < before)
}

/// Whether the record under `key` was written longer than `kept` before
/// `now`, by the time its key starts with. One whose key says no time is
/// taken for written now.
fn written_before(key: &str, now: DateTime<Utc>, kept: Duration) -> bool {
    let written = key
        .rsplit('/')
        .next()
        .and_then(|name| name.split('-').next())
        .and_then(|millis| millis.parse::<i64>().ok())
        .and_then(DateTime::from_timestamp_millis);
    let before = chrono::Duration::from_std(kept)
        .ok()
        .and_then(|kept| now.checked_sub_signed(kept));
    written
        .zip(before)
        .is_some_and(|(written, before)| written < before)
}

/// The record under `key`, unless it went meanwhile: a backup this release
/// reads, or why it is not.
async fn read(
    store: &dyn Blobs,
    key: String,
) -> Result<Option<(String, std::result::Result<Backup, Unusable>)>> {
    match fetched(store, key).await {
        (key, Ok(bytes)) => Ok(Some((key, usable(&bytes)))),
        (_, Err(StorageError::Missing { .. })) => Ok(None),
        (_, Err(error)) => Err(error),
    }
}

/// The backup `record` is, or why it is not one this release can read.
fn usable(record: &[u8]) -> std::result::Result<Backup, Unusable> {
    let Versioned { version } = serde_json::from_slice(record).map_err(Unusable::Unreadable)?;
    if !(first_version()..=RECORD_VERSION).contains(&version) {
        return Err(Unusable::Version(version));
    }
    serde_json::from_slice(record).map_err(Unusable::Unreadable)
}

/// When a backup taken at `now` says it was taken: to the microsecond, as
/// a coordinator records the time a restore from it went back to, so that
/// a restore says the same time when it is made as when it is asked after.
fn taken_at(now: DateTime<Utc>) -> DateTime<Utc> {
    now.trunc_subsecs(6)
}

/// Where everything kept under the name `tenant` lies, of whichever tenant
/// of that name.
fn named(tenant: &TenantId) -> String {
    format!("_backups/{tenant}/")
}

/// Where the records of the backups of the tenant of `lineage` named
/// `tenant` lie, whichever cluster took them.
fn of_lineage(tenant: &TenantId, lineage: Lineage) -> String {
    format!("{}records/{lineage}/", named(tenant))
}

fn record(backup: &Backup, suffix: &str) -> String {
    format!(
        "{}{:020}-{}{suffix}",
        backup.home().records(),
        backup.taken_at.timestamp_millis(),
        backup.id.simple()
    )
}

fn encoded(backup: &Backup) -> Result<Bytes> {
    serde_json::to_vec_pretty(backup)
        .map(Bytes::from)
        .map_err(|error| StorageError::Encode(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_backup_says_when_it_was_taken_to_the_microsecond() {
        let fine = DateTime::<Utc>::from_timestamp(1_760_000_000, 123_456_789).unwrap();
        assert_eq!(taken_at(fine).timestamp_subsec_nanos(), 123_456_000);
        assert_eq!(taken_at(fine).timestamp(), 1_760_000_000);
    }

    fn at(hours: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(1_760_000_000 + hours * 3_600, 0).unwrap()
    }

    fn hours(hours: u64) -> Duration {
        Duration::from_secs(hours * 3_600)
    }

    fn tiers() -> Retention {
        // everything for a day; then one a day for a week; nothing after.
        Retention::Tiers(vec![
            Tier {
                until: hours(24),
                every: Duration::ZERO,
            },
            Tier {
                until: hours(24 * 7),
                every: hours(24),
            },
        ])
    }

    /// Hourly backups for ten days, the last at `at(240)`.
    fn hourly() -> Vec<DateTime<Utc>> {
        (0..=240).map(at).collect()
    }

    #[test]
    fn an_age_keeps_what_is_younger_and_drops_what_is_older() {
        let times = hourly();
        let dropped = Retention::Age(hours(48)).drops(at(240), &times);
        for (time, dropped) in times.iter().zip(dropped) {
            assert_eq!(dropped, *time < at(240 - 48), "{time}");
        }
    }

    #[test]
    fn tiers_keep_all_the_young_one_a_day_of_the_middle_and_none_of_the_old() {
        let times = hourly();
        let dropped = tiers().drops(at(240), &times);
        let age = |h: i64| 240 - h;
        let mut expected = vec![false; times.len()];
        // Past a week, none.
        for h in 0..=240i64 {
            expected[h as usize] = age(h) >= 24 * 7;
        }
        // Between a day and a week, the oldest of each day only.
        let day = |h: i64| (1_760_000_000 / 3_600 + h) / 24;
        for h in 0..=240i64 {
            if (24..24 * 7).contains(&age(h)) {
                let older_in_day =
                    (0..h).any(|o| day(o) == day(h) && (24..24 * 7).contains(&age(o)));
                expected[h as usize] = older_in_day;
            }
        }
        // The last day, all.
        assert_eq!(dropped, expected);
        assert!(dropped.iter().filter(|dropped| !**dropped).count() < 24 + 8 + 1);
    }

    #[test]
    fn what_thinning_kept_it_keeps_at_every_later_time_until_it_is_too_old() {
        let times = hourly();
        let mut was = tiers().drops(at(0), &times[..1]);
        for now in 1..=240usize {
            // Only what the earlier thinning kept is left to be thinned.
            let left: Vec<DateTime<Utc>> = times[..=now - 1]
                .iter()
                .zip(&was)
                .filter(|(_, gone)| !**gone)
                .map(|(time, _)| *time)
                .chain([times[now]])
                .collect();
            let gone = tiers().drops(at(now as i64), &left);
            let mut next = Vec::new();
            let mut at_left = 0;
            for dropped in was.iter() {
                if *dropped {
                    next.push(true);
                } else {
                    next.push(gone[at_left]);
                    at_left += 1;
                }
            }
            next.push(gone[at_left]);
            was = next;
        }
        // Thinned run by run it keeps nothing that thinning all at once
        // would not, and the same of all but what is ageing out: a day's
        // one backup goes with its day, where all at once, one that was
        // dropped for being a day's second would be kept in its place.
        let at_once = tiers().drops(at(240), &times);
        for h in 0..=240usize {
            if !was[h] {
                assert!(!at_once[h], "{h} kept, but not by one go");
            }
            if 240 - h < 24 * 6 {
                assert_eq!(was[h], at_once[h], "{h}");
            }
        }
        assert_eq!(tiers().drops(at(240), &[]), Vec::<bool>::new());
    }
}
