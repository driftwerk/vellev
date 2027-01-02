//! Answering reads on any node: from the writer where this node holds the
//! tenant, and otherwise from a copy that follows what the writer commits.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;
use tokio::time::{timeout, timeout_at, Instant};

use tokio::sync::{watch, OnceCell};
use vellev_core::{CollectionName, Embedding, NodeId, TenantId};
use vellev_embed::Embedders;
use vellev_storage::account::Account;
use vellev_storage::coordinator::{Committed, CoordinatorError, Incarnation, LogPosition};
use vellev_storage::format::FORMAT_VERSION;
use vellev_storage::timings::{EntryState, OpenKind};
use vellev_storage::{
    CaughtUp, Figures, Follower, Mutation, Observer, Partition, State, Stood, StorageError,
};

use crate::{key, Asked, Inner, Node, NodeError, Outcome, Result, Tenant};

/// How fresh a read must be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Freshness {
    /// Whatever the node has.
    Eventual,
    /// At least this far into the tenant's history.
    After(Incarnation, LogPosition),
    /// Everything committed when the read arrived.
    Strong,
}

/// The partition a read was answered from, as it was in the state the
/// read saw.
#[derive(Debug, Clone, Copy)]
pub struct Sighting<'a> {
    partition: &'a Arc<Partition>,
    /// The partition's layer generation: see [`Partition::read_layers`].
    pub generation: u64,
}

impl Sighting<'_> {
    /// A weak look at the partition, which keeps nothing in memory.
    pub fn observer(&self) -> Observer {
        self.partition.observer()
    }
}

/// What a read is answered from, and whether anything costly has been
/// done for the read so far.
#[derive(Debug)]
pub struct Reader {
    from: From,
    /// Set by whatever the read itself has the node do that costs the
    /// node, or what the node depends on, something: a call to the
    /// coordinator, the opening of a copy, a text sent to a model. What
    /// another read had begun and this one only waited for is that
    /// read's, and is not set here: each piece of work is one read's, so
    /// that what a tenant is counted for is what was done for it. A read
    /// turned away having had none of it done was no query to count; see
    /// [`Node::unread`].
    worked: AtomicBool,
    /// Until when the read waits for a writer's opening, so that one which
    /// takes a reader again waits no longer than one which does not.
    answer_by: Instant,
}

#[derive(Debug)]
enum From {
    Writer(Arc<Tenant>),
    Follower(Arc<Followed>),
}

impl Reader {
    fn new(from: From, worked: bool) -> Self {
        Self {
            from,
            worked: AtomicBool::new(worked),
            answer_by: Instant::now(),
        }
    }

    /// Whether the read is answered from a copy this node follows, and
    /// not from the tenant's writer.
    pub fn follows(&self) -> bool {
        matches!(self.from, From::Follower(_))
    }

    /// Whether both reads are answered from the very same copy of the
    /// tenant. For tests.
    #[doc(hidden)]
    pub fn same_copy(&self, other: &Reader) -> bool {
        match (&self.from, &other.from) {
            (From::Follower(this), From::Follower(that)) => Arc::ptr_eq(this, that),
            _ => false,
        }
    }

    /// Whether the read itself had anything costly done: the coordinator
    /// asked, a copy opened, or a text sent to a model. Not what it only
    /// waited for another read to have done.
    pub fn worked(&self) -> bool {
        self.worked.load(Ordering::Relaxed)
    }

    /// Wait, holding no thread, until [`Self::read`] would not have to: see
    /// [`Partition::readable`].
    async fn readable(&self) {
        match &self.from {
            From::Writer(tenant) => tenant.partition().readable().await,
            From::Follower(followed) => followed.follower.partition().readable().await,
        }
    }

    /// Run `f` against the data the reader has.
    pub fn read<T>(&self, f: impl FnOnce(&State) -> T) -> T {
        match &self.from {
            From::Writer(tenant) => tenant.read(f),
            From::Follower(followed) => {
                followed.touch();
                followed.follower.partition().read(f)
            }
        }
    }

    /// As [`Self::read`], also giving a [`Sighting`] of the partition read
    /// and its layer generation, taken in the same look at the state: for a
    /// read that may be sampled later, which must then know it is of the
    /// layers the read saw.
    pub fn read_sighted<T>(&self, f: impl FnOnce(&State, Sighting<'_>) -> T) -> T {
        let partition = match &self.from {
            From::Writer(tenant) => tenant.partition(),
            From::Follower(followed) => {
                followed.touch();
                followed.follower.partition()
            }
        };
        partition.read_layers(|state, generation| {
            f(
                state,
                Sighting {
                    partition,
                    generation,
                },
            )
        })
    }

    /// The texts `mutations` would leave to be embedded, as far as what
    /// the reader has can tell: see [`Partition::wanted`].
    pub(crate) fn wanted(&self, mutations: &[Mutation]) -> Vec<(Embedding, String)> {
        let partition = match &self.from {
            From::Writer(tenant) => tenant.partition(),
            From::Follower(followed) => followed.follower.partition(),
        };
        partition.wanted(mutations, FORMAT_VERSION)
    }

    /// As [`QueryEmbedding::vector`], with the reader held while the text is
    /// embedded: what it sends is noted on the reader.
    pub async fn query_vector(
        &self,
        collection: &CollectionName,
        text: &str,
    ) -> Result<Option<Vec<f32>>> {
        let embedded = self.query_embedding(collection)?;
        embedded.noting(text, &self.worked).await
    }

    /// What embeds a text to search `collection` with. It holds nothing of
    /// the reader's data, so that the reader can be let go while the text is
    /// embedded, which may take as long as the model does (DW-1214).
    pub fn query_embedding(&self, collection: &CollectionName) -> Result<QueryEmbedding> {
        let embedding = self.read(|state| {
            state
                .collection(collection)
                .map(|schema| schema.embedding.clone())
                .ok_or_else(|| StorageError::UnknownCollection(collection.clone()))
        })?;
        let embedders = match &self.from {
            From::Writer(tenant) => &tenant.embedders,
            From::Follower(followed) => &followed.embedders,
        };
        Ok(QueryEmbedding {
            embedding,
            embedders: embedders.clone(),
            worked: AtomicBool::new(self.worked()),
            answer_by: self.answer_by,
        })
    }
}

/// See [`Reader::query_embedding`].
#[derive(Debug)]
pub struct QueryEmbedding {
    /// The collection's embedding as the reader had it.
    pub embedding: Embedding,
    embedders: Arc<Embedders>,
    /// The reader's [`Reader::worked`], and whether the text was sent.
    worked: AtomicBool,
    /// The reader's: see [`Node::reader_again`].
    answer_by: Instant,
}

impl QueryEmbedding {
    /// The vector to search with for `text`, or `None` if the text is blank
    /// or the collection's clients supply its vectors. A text this read
    /// sends to the model is work done for it; one whose vector is kept, or
    /// is being made for another read, or that a model with a fault that
    /// stands is not asked for, is not.
    pub async fn vector(&self, text: &str) -> Result<Option<Vec<f32>>> {
        self.noting(text, &self.worked).await
    }

    async fn noting(&self, text: &str, worked: &AtomicBool) -> Result<Option<Vec<f32>>> {
        let Some(embedder) = self.embedders.embedder(&self.embedding)? else {
            return Ok(None);
        };
        // Told by the embedder at the moment it sends the text, so that
        // it is known however the asking ends, and whoever stops waiting.
        Ok(embedder.query_noting(text, worked).await?)
    }
}

/// A copy of a tenant this node follows for reads, kept up to date while
/// it is used.
#[derive(Debug)]
pub struct Followed {
    follower: Follower,
    embedders: Arc<Embedders>,
    /// How long it took to open.
    pub(crate) opened_in: Duration,
    /// Its load's account, held until the node has it among its copies.
    handover: Mutex<Option<Arc<Account>>>,
    used: Mutex<Instant>,
    /// Where on the warm list the copy stood, while it was opened by
    /// warming and nobody has read it since (see [`Node::warming`]); else
    /// [`NOT_WARMED`]. Such a copy is not counted as used.
    warmed: AtomicUsize,
    /// See [`Opening::kept`]. The last field, so that it is closed only once
    /// the copy above is freed.
    kept: Arc<watch::Sender<()>>,
}

/// See [`Followed::warmed`].
const NOT_WARMED: usize = usize::MAX;

impl Followed {
    fn touch(&self) {
        *self.used.lock().expect("use lock") = Instant::now();
        self.warmed.store(NOT_WARMED, Ordering::Relaxed);
    }

    /// Where the copy stood on the warm list, if warming opened it and
    /// nobody has read it since.
    pub(crate) fn warmed(&self) -> Option<usize> {
        let at = self.warmed.load(Ordering::Relaxed);
        (at != NOT_WARMED).then_some(at)
    }

    pub(crate) fn idle(&self) -> std::time::Duration {
        self.used.lock().expect("use lock").elapsed()
    }

    /// When the copy was last used.
    pub(crate) fn used_at(&self) -> Instant {
        *self.used.lock().expect("use lock")
    }

    /// What the copy comes to, as it was last changed.
    pub(crate) fn figures(&self) -> Figures {
        self.follower.partition().figures()
    }

    /// About how many bytes the copy takes in memory, as it was last
    /// changed: read without its lock.
    pub(crate) fn resident(&self) -> usize {
        self.follower.partition().figures().counted()
    }

    fn reached(&self, incarnation: Incarnation, position: LogPosition) -> bool {
        self.follower.partition().reached(incarnation, position)
    }
}

/// A copy being opened or open, and how many reads are asking for it
/// now: each from when it takes this from the node's copies until its
/// asking is over, counted and uncounted with the copies held, so that
/// what is seen there of one is seen together with the other.
#[derive(Debug, Default)]
pub(crate) struct Opening {
    copy: OnceCell<Arc<Followed>>,
    asking: std::sync::atomic::AtomicUsize,
    /// Shared with the copy opened here and with that copy's state, and
    /// never sent on: it closes once this and the copy are dropped and the
    /// state is freed, which is what a writer waits for before it replays
    /// (DW-1214).
    kept: Arc<watch::Sender<()>>,
    /// The copy opened here, kept by nothing: so that a writer which gives
    /// up waiting can put it back.
    made: Arc<OnceLock<Weak<Followed>>>,
    /// How many loads here have failed with others waiting, and the last
    /// one's error: see [`Self::fails`].
    failed: Mutex<(u64, Option<Arc<StorageError>>)>,
}

impl Opening {
    fn failures(&self) -> u64 {
        self.failed.lock().expect("failed lock").0
    }

    /// The error of a load that failed since there had been `joined`
    /// failures: what a read that was waiting by then is answered, rather
    /// than loading again in its turn (DW-1214).
    fn failed_since(&self, joined: u64) -> Option<NodeError> {
        let failed = self.failed.lock().expect("failed lock");
        let error = failed.1.clone().filter(|_| failed.0 > joined)?;
        Some(NodeError::LoadFailed(error))
    }

    /// Keep the error of a load for those waiting, and give the loader's.
    /// With none waiting it is left as it is.
    fn fails(&self, error: NodeError) -> NodeError {
        let NodeError::Storage(error) = error else {
            return error;
        };
        if self.asking.load(Ordering::Relaxed) <= 1 {
            return NodeError::Storage(error);
        }
        let error = Arc::new(error);
        let mut failed = self.failed.lock().expect("failed lock");
        *failed = (failed.0 + 1, Some(error.clone()));
        NodeError::LoadFailed(error)
    }

    /// The copy, once it is open.
    pub(crate) fn get(&self) -> Option<&Arc<Followed>> {
        self.copy.get()
    }

    /// The entry of a copy already open.
    fn holding(followed: Arc<Followed>) -> Self {
        Self {
            kept: followed.kept.clone(),
            made: Arc::new(OnceLock::from(Arc::downgrade(&followed))),
            copy: OnceCell::new_with(Some(followed)),
            asking: Default::default(),
            failed: Default::default(),
        }
    }
}

pub(crate) type Following = Arc<Opening>;

/// A copy taken out of those the node keeps and not yet known to be freed:
/// a writer of its tenant waits for it too (DW-1214). Nothing here keeps it.
#[derive(Debug, Clone)]
pub(crate) struct Gone {
    /// Closes as its memory is freed: see [`Opening::kept`].
    freed: watch::Receiver<()>,
    made: Arc<OnceLock<Weak<Followed>>>,
}

impl Gone {
    fn of(following: &Opening) -> Self {
        Self {
            freed: following.kept.subscribe(),
            made: following.made.clone(),
        }
    }

    fn unfreed(&self) -> bool {
        self.freed.has_changed().is_ok()
    }

    /// The copy, if anything still holds it.
    fn copy(&self) -> Option<Arc<Followed>> {
        self.made.get()?.upgrade()
    }
}

/// Held while a writer's open of a tenant sizes its backlog and waits in
/// line: no new copy of the tenant is begun, while one already open answers
/// (DW-1214). Weaker than [`Replays`]' mark, which refuses that one too.
pub(crate) struct NoNewCopy<'a> {
    node: &'a Inner,
    tenant: &'a TenantId,
}

impl Drop for NoNewCopy<'_> {
    fn drop(&mut self) {
        let mut open = self.node.opened();
        if let Some((opens, _)) = open.held_back.get_mut(self.tenant) {
            *opens -= 1;
            if *opens == 0 {
                open.held_back.remove(self.tenant);
            }
        }
    }
}

impl Inner {
    pub(crate) fn no_new_copy<'a>(&'a self, tenant: &'a TenantId) -> NoNewCopy<'a> {
        let mut open = self.opened();
        open.held_back.entry(tenant.clone()).or_default().0 += 1;
        NoNewCopy { node: self, tenant }
    }
}

/// How seldom a tenant's copy is let go for being ahead of the committed
/// state (DW-1190): once in this time, reads and polling counted together.
const REOPEN_EVERY: Duration = Duration::from_secs(60);

/// A copy let go as it was ahead of the committed state, kept for
/// [`REOPEN_EVERY`] from then, and no longer.
#[derive(Debug)]
pub(crate) struct Reopened {
    at: Instant,
    /// Whether a read refused for it within that time has been said.
    said: bool,
}

/// What came of asking to let a copy go for being ahead of the committed
/// state.
#[derive(Debug, PartialEq, Eq)]
enum LetGo {
    /// The copy was let go, and counted.
    Gone,
    /// The node no longer follows this copy: another read or sweep has
    /// replaced or dropped it. Nothing is counted.
    Replaced,
    /// One was let go for this less than a minute ago. `say` is whether to
    /// say so: once in that time.
    Within { say: bool },
}

/// Whether a committed state is below where a copy stood: the generation
/// first, and then the position.
fn below(committed: &Committed, stood: &Stood) -> bool {
    (committed.generation, committed.log_position) < (stood.generation, stood.position)
}

impl crate::Open {
    /// Forget what is older than [`REOPEN_EVERY`].
    fn prune_reopened(&mut self, now: Instant) {
        self.reopened
            .retain(|_, reopened| now.saturating_duration_since(reopened.at) < REOPEN_EVERY);
    }

    /// Let go of `followed`, the copy of `tenant`, as it is ahead of the
    /// committed state, if the node still follows this very copy and none
    /// was let go for this in the last minute. Decided and recorded under
    /// the one lock, so that two that find the same copy ahead at once let
    /// it go once.
    fn let_go_ahead(&mut self, tenant: &TenantId, followed: &Arc<Followed>, now: Instant) -> LetGo {
        self.prune_reopened(now);
        if !self.follows(tenant, followed) {
            return LetGo::Replaced;
        }
        if let Some(reopened) = self.reopened.get_mut(tenant) {
            let say = !std::mem::replace(&mut reopened.said, true);
            return LetGo::Within { say };
        }
        self.drop_copy(tenant);
        self.reopened.insert(
            tenant.clone(),
            Reopened {
                at: now,
                said: false,
            },
        );
        LetGo::Gone
    }

    /// Whether a copy of `tenant` was let go for being ahead in the last
    /// minute.
    fn let_go_lately(&mut self, tenant: &TenantId, now: Instant) -> bool {
        self.prune_reopened(now);
        self.reopened.contains_key(tenant)
    }

    /// What to wait on where no copy of `tenant` is open and none may be
    /// begun.
    fn no_copy_yet(&self, tenant: &TenantId) -> Option<watch::Receiver<()>> {
        let copy = self.followers.get(tenant).and_then(|copy| copy.get());
        let held_back = self.held_back.get(tenant).filter(|_| copy.is_none());
        held_back.map(|(_, mark)| mark.subscribe())
    }

    /// Whether `followed` is the copy of `tenant` kept.
    fn follows(&self, tenant: &TenantId, followed: &Arc<Followed>) -> bool {
        let kept = self.followers.get(tenant);
        kept.and_then(|following| following.get())
            .is_some_and(|held| Arc::ptr_eq(held, followed))
    }

    /// Take the copy of `tenant` out of those kept, remembering it for as
    /// long as it is not freed.
    pub(crate) fn drop_copy(&mut self, tenant: &TenantId) -> Option<Following> {
        let following = self.followers.remove(tenant)?;
        self.dropped.retain(|_, gone| {
            gone.retain(Gone::unfreed);
            !gone.is_empty()
        });
        let gone = Gone::of(&following);
        self.dropped.entry(tenant.clone()).or_default().push(gone);
        Some(following)
    }
}

/// The tenants whose writer on this node is replaying what it opens, or is
/// waiting for the node's copy to go before it does: no copy of one is
/// opened or begun (DW-1214).
#[derive(Debug, Default)]
pub(crate) struct Replays {
    /// Which mark each is, and what closes as it goes.
    marked: Mutex<HashMap<TenantId, (u64, watch::Sender<()>)>>,
    /// How many marks have been made.
    next: AtomicU64,
    /// By tenant, when the first opening began of those that have since
    /// given up, and when the last that only looked did.
    given_up: Mutex<HashMap<TenantId, (Instant, Option<Instant>)>>,
}

impl Replays {
    fn mark(self: &Arc<Self>, tenant: &TenantId) -> Replaying {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let mut marked = self.marked.lock().expect("replays lock");
        marked.insert(tenant.clone(), (id, watch::Sender::new(())));
        Replaying {
            replays: self.clone(),
            tenant: tenant.clone(),
            id,
        }
    }

    pub(crate) fn marks(&self) -> u64 {
        self.next.load(Ordering::Relaxed)
    }

    pub(crate) fn marked(&self, tenant: &TenantId) -> bool {
        let marked = self.marked.lock().expect("replays lock");
        marked.contains_key(tenant)
    }

    /// How long an opening of `tenant` may wait for the copy, `within` at
    /// most, and what to tell its callers to wait should it give up. A
    /// tenant's openings follow one another, each shared by those who ask
    /// while it runs, and one that waits marks the tenant, which reads wait
    /// on: none waits past `at_most` after the first that gave up began, and
    /// in the rest after that, half as long, one only looks whether the copy
    /// is free, [`LOOKS_FOR`] at most.
    fn may_wait(
        &self,
        tenant: &TenantId,
        within: Duration,
        at_most: Duration,
    ) -> (Duration, Duration) {
        let now = Instant::now();
        let given_up = self.given_up.lock().expect("given up lock");
        let Some(&(first, _)) = given_up.get(tenant) else {
            return (within, COPY_HELD_RETRY_AFTER);
        };
        let (most, rested) = (first + at_most, first + at_most + at_most / 2);
        if now >= rested {
            return (within, COPY_HELD_RETRY_AFTER);
        }
        let within = within.min(LOOKS_FOR.max(most.saturating_duration_since(now)));
        let retry_after = match now >= most {
            true => COPY_HELD_RETRY_AFTER.max(rested - now),
            false => COPY_HELD_RETRY_AFTER,
        };
        (within, retry_after)
    }

    /// Whether an opening of `tenant` in the rest looked for the copy less
    /// than [`LOOKS_APART`] ago. Another one that finds it held does not
    /// look too, and is refused at once, so that however soon one opening
    /// follows another, reads have the time between.
    fn just_looked(&self, tenant: &TenantId, at_most: Duration) -> bool {
        let now = Instant::now();
        let given_up = self.given_up.lock().expect("given up lock");
        let Some(&(first, Some(looked))) = given_up.get(tenant) else {
            return false;
        };
        let resting = now >= first + at_most && now < first + at_most + at_most / 2;
        resting && now < looked + LOOKS_APART
    }

    /// Keep `mark`, of an opening begun at `began` that gave up on the copy,
    /// for `held_for`, so that new reads wait and leave the copy to those
    /// already using it: the next try then finds it free once they end. Never
    /// past `at_most` after the first such opening began, and no new such
    /// time begins until the rest after that is over, so that reads that run
    /// on do not keep the others out.
    fn hold_off(&self, mark: Replaying, began: Instant, held_for: Duration, at_most: Duration) {
        let now = Instant::now();
        let mut given_up = self.given_up.lock().expect("given up lock");
        given_up.retain(|_, (first, _)| now < *first + at_most + at_most / 2);
        let (first, looked) = given_up.entry(mark.tenant.clone()).or_insert((began, None));
        if now >= *first + at_most {
            *looked = Some(now);
        }
        let first = *first;
        let until = (now + held_for).min(first + at_most);
        if until > now {
            tokio::spawn(async move {
                tokio::time::sleep_until(until).await;
                drop(mark);
            });
        }
    }

    /// A writer of `tenant` has had the copy go.
    fn got_in(&self, tenant: &TenantId) {
        self.given_up.lock().expect("given up lock").remove(tenant);
    }

    /// What to wait on while `tenant` is marked: it closes as the mark goes.
    fn waiting(&self, tenant: &TenantId) -> Option<watch::Receiver<()>> {
        let marked = self.marked.lock().expect("replays lock");
        marked.get(tenant).map(|(_, gone)| gone.subscribe())
    }
}

/// A tenant's mark in [`Replays`], taken off as this is dropped. A later
/// opening's mark of the same tenant is not this one, and stays.
#[derive(Debug)]
pub(crate) struct Replaying {
    replays: Arc<Replays>,
    tenant: TenantId,
    id: u64,
}

impl Drop for Replaying {
    fn drop(&mut self) {
        let mut marked = self.replays.marked.lock().expect("replays lock");
        if marked
            .get(&self.tenant)
            .is_some_and(|(id, _)| *id == self.id)
        {
            marked.remove(&self.tenant);
        }
    }
}

/// How long a writer waits for its node's copy to go before it gives up,
/// unless [`crate::Settings::copy_let_go_within`] says otherwise.
pub const COPY_LET_GO_WITHIN: Duration = Duration::from_secs(15);

/// How long new reads are held off a tenant's copy after a writer gave up on
/// it, unless [`crate::Settings::reads_held_off_for`] says otherwise: three
/// times the `Retry-After` the writer's client is told.
pub const READS_HELD_OFF_FOR: Duration = Duration::from_secs(15);

/// The longest they are held off from when a writer first gave up, unless
/// [`crate::Settings::reads_held_off_at_most`] says otherwise. The last of the
/// Rust client's four tries begins just after this, in the rest, where it only
/// looks whether the copy is free.
pub const READS_HELD_OFF_AT_MOST: Duration = Duration::from_secs(60);

/// A writer does not wait for a copy under this part of the node's bound on
/// unflushed rows: at the default bound 1/64 of the node's memory, 32 MiB at
/// 2 GiB, so that the copy and the writer together are within 1/32, which is
/// what one lot of a replay holds.
const SMALL_OF_THE_BOUND: usize = 8;

/// The same on a node with no bound, which has no memory limit of its own or
/// was told none: what a node of 2 GiB has at the default.
const SMALL_WITHOUT_A_BOUND: usize = 32 * 1024 * 1024;

/// How long an opening that is to hold no read off looks for the copy to be
/// free: long enough for what of it another thread frees.
const LOOKS_FOR: Duration = Duration::from_millis(200);

/// How long after one such opening gave up the next may look for a held copy.
const LOOKS_APART: Duration = Duration::from_secs(1);

/// The `Retry-After` of an open given up for a copy still held.
const COPY_HELD_RETRY_AFTER: Duration = Duration::from_secs(5);

fn still_opening(tenant: &TenantId) -> NodeError {
    NodeError::Opening {
        tenant: tenant.clone(),
        wait: crate::OPENING_ASKED_AGAIN,
    }
}

/// Whether a reading the node acted on found the copy unusable, so that it
/// must be opened afresh from the committed state.
fn outgrown(error: &StorageError) -> bool {
    matches!(error.root(), StorageError::Diverged { .. })
}

impl Node {
    /// Where to answer a read of `tenant` that must be `fresh`. A node that
    /// holds the tenant answers from its writer, which has everything
    /// committed; any other answers from a copy it follows, brought as far
    /// as `fresh` asks. A read never takes the tenant's lease.
    ///
    /// The read counts as one query against what the tenant may ask a
    /// second, and the reader keeps whether anything costly was done to
    /// answer it: see [`Self::unread`]. A read of a tenant the node does
    /// not serve is refused first, counted against nothing and with no
    /// copy opened.
    pub async fn reader(&self, tenant: &TenantId, fresh: Freshness) -> Result<Reader> {
        let reader = self.reader_found(tenant, fresh).await?;
        // What the caller reads next, it reads on an async thread.
        reader.readable().await;
        Ok(reader)
    }

    async fn reader_found(&self, tenant: &TenantId, fresh: Freshness) -> Result<Reader> {
        self.0.served(tenant)?;
        self.0.admit(tenant, Asked::Query, 1)?;
        let by = Instant::now() + self.0.settings.open_answer_within;
        self.answering(tenant, fresh, by).await
    }

    /// As [`Self::reader`], for a read that let its reader go while its text
    /// was embedded and takes another: the same query, so not counted
    /// against the tenant again, and waiting for a writer's opening only
    /// until the first reader would have.
    pub async fn reader_again(
        &self,
        tenant: &TenantId,
        fresh: Freshness,
        embedded: &QueryEmbedding,
    ) -> Result<Reader> {
        let worked = embedded.worked.load(Ordering::Relaxed);
        match self.answering(tenant, fresh, embedded.answer_by).await {
            Ok(reader) => {
                reader.worked.fetch_or(worked, Ordering::Relaxed);
                reader.readable().await;
                Ok(reader)
            }
            Err(error) => {
                if !worked {
                    self.0.limits.give_back(tenant, Asked::Query, 1);
                }
                Err(error)
            }
        }
    }

    /// [`Self::answered_from`] the writer or a copy, waiting while a writer
    /// of the tenant opens here, until `by` at the latest.
    async fn answering(&self, tenant: &TenantId, fresh: Freshness, by: Instant) -> Result<Reader> {
        let (mut outcome_waited, mut worked) = (false, false);
        loop {
            self.0
                .writer_opening(tenant, by, &mut outcome_waited)
                .await?;
            match self.answered_from(tenant, fresh, &mut worked).await {
                // A writer began to replay since: wait for it.
                Err(NodeError::Opening { .. }) => continue,
                answer => {
                    return answer.map(|reader| Reader {
                        answer_by: by,
                        ..reader
                    })
                }
            }
        }
    }

    /// The reader, `worked` set once anything costly was done for it.
    async fn answered_from(
        &self,
        tenant: &TenantId,
        fresh: Freshness,
        worked: &mut bool,
    ) -> Result<Reader> {
        if let Some(writer) = self.0.held(tenant) {
            writer.touch();
            let partition = writer.work.writer.partition();
            partition.readable().await;
            let current = match fresh {
                Freshness::Eventual => true,
                Freshness::After(incarnation, position) => partition.reached(incarnation, position),
                // Only an open writer whose lease no other node has taken
                // since, and which holds all that is committed, has it
                // all: one whose lease ran out, however its clock sees
                // it, may have been written past, and a closed one may
                // have committed what it never applied.
                Freshness::Strong => {
                    *worked = true;
                    let (committed, holder) = self.committed_held(tenant).await?;
                    partition.readable().await;
                    let all = !writer.work.writer.is_closed()
                        && committed.generation == writer.work.writer.lease().generation
                        && committed.incarnation == partition.incarnation()
                        && partition.read(|state| state.holds(&committed));
                    // Past what was read as committed: a commit landed since,
                    // or the database was restored and another node writes on
                    // from there, which only the holder's name tells (DW-997).
                    // The holder is the one read with the committed state, of
                    // the same moment, and no second call is made for it.
                    if all && partition.read(State::position) > committed.log_position {
                        holder.as_ref() == Some(&self.0.settings.node)
                    } else {
                        all
                    }
                }
            };
            if current {
                return Ok(Reader::new(From::Writer(writer), *worked));
            }
        }
        let (followed, opened) = self.copy_of(tenant).await?;
        *worked |= opened;
        let worked = *worked;
        let (incarnation, position) = match fresh {
            Freshness::Eventual => return Ok(Reader::new(From::Follower(followed), worked)),
            Freshness::Strong => {
                let (caught_up, _) = self.caught_up(tenant, followed).await?;
                return Ok(Reader::new(From::Follower(caught_up), true));
            }
            Freshness::After(incarnation, position) => (incarnation, position),
        };
        followed.follower.partition().readable().await;
        if followed.reached(incarnation, position) {
            return Ok(Reader::new(From::Follower(followed), worked));
        }
        let (caught_up, committed) = self.caught_up(tenant, followed).await?;
        caught_up.follower.partition().readable().await;
        if caught_up.reached(incarnation, position) {
            Ok(Reader::new(From::Follower(caught_up), true))
        } else if committed.incarnation == incarnation {
            Err(NodeError::Ahead(tenant.clone()))
        } else {
            Err(NodeError::Behind(tenant.clone()))
        }
    }

    /// A copy of `tenant` with all that is committed now, for the node's
    /// own looking: no query of the tenant's is counted for it.
    pub(crate) async fn current_copy(&self, tenant: &TenantId) -> Result<Reader> {
        let (followed, _) = self.copy_of(tenant).await?;
        let (caught_up, _) = self.caught_up(tenant, followed).await?;
        let reader = Reader::new(From::Follower(caught_up), true);
        reader.readable().await;
        Ok(reader)
    }

    /// Tell the node that the read of `tenant` it gave `reader` for was
    /// turned away unanswered, for want of a thread to read on. If
    /// the read had nothing costly done, it is counted as never asked,
    /// and is no query against what the tenant may ask a second. If it
    /// had the coordinator asked, a copy opened or a text sent to a
    /// model, that was done at the tenant's asking whatever came of it,
    /// and it stays counted: else a tenant turned away could have the
    /// node do any amount of it for nothing. A read that only waited for
    /// what another had begun, the same copy opened or the same text
    /// embedded, is not counted for it: the other is.
    pub fn unread(&self, tenant: &TenantId, reader: &Reader) {
        if !reader.worked() {
            self.0.limits.give_back(tenant, Asked::Query, 1);
        }
    }

    /// How many times a writer here has held reads off a tenant to take its
    /// copy.
    #[doc(hidden)]
    pub fn replay_marks(&self) -> u64 {
        self.0.replays.marks()
    }

    /// How many tenants no new copy may be begun of, as a writer's open of
    /// each sizes its backlog or waits in line.
    #[doc(hidden)]
    pub fn copies_held_back(&self) -> usize {
        self.0.opened().held_back.len()
    }

    /// How many tenants this node keeps copies of for reads.
    pub fn copies(&self) -> usize {
        self.0.opened().followers.len()
    }

    async fn committed(&self, tenant: &TenantId) -> Result<Committed> {
        self.0
            .coordinator
            .committed(&key(tenant))
            .await?
            .ok_or_else(|| NodeError::UnknownTenant(tenant.clone()))
    }

    /// The committed state of `tenant` and who holds its lease, read in one
    /// call of the coordinator.
    async fn committed_held(&self, tenant: &TenantId) -> Result<(Committed, Option<NodeId>)> {
        self.0
            .coordinator
            .committed_held(&key(tenant))
            .await?
            .ok_or_else(|| NodeError::UnknownTenant(tenant.clone()))
    }

    /// The copy of `tenant` this node follows, opened if this is the first
    /// read of it, and whether it was this call that opened it. Callers
    /// arriving together share one opening, which runs to its end and
    /// cleans up after itself even if they all stop waiting: it is the
    /// first's, and the others only wait for it.
    pub(crate) async fn copy_of(&self, tenant: &TenantId) -> Result<(Arc<Followed>, bool)> {
        self.copy(tenant, None).await
    }

    /// As [`Self::copy_of`], or, for warming, `warmed` with where the
    /// tenant stood on the warm list: the copy then counts as not used,
    /// unless a read shares or follows its opening.
    pub(crate) async fn copy(
        &self,
        tenant: &TenantId,
        warmed: Option<usize>,
    ) -> Result<(Arc<Followed>, bool)> {
        let (following, joined, asking, writer) = {
            let mut open = self.0.opened();
            if open.stopped {
                return Err(NodeError::Stopped);
            }
            // Under the node's lock, as the writer marks and takes.
            if self.0.replays.marked(tenant) || open.no_copy_yet(tenant).is_some() {
                return Err(still_opening(tenant));
            }
            // The writer's entry as this asks, for what is recorded.
            let writer = match open.tenants.get(tenant) {
                Some(writer) if writer.get().is_some() => Some(EntryState::Open),
                Some(_) => Some(EntryState::Opening),
                None => open.closing.has(tenant).then_some(EntryState::Closing),
            };
            let following = open.followers.entry(tenant.clone()).or_default().clone();
            following.asking.fetch_add(1, Ordering::Relaxed);
            // Beside the count, so that the read is counted as gone however
            // it ends, a panic included.
            let asking = Asking(self.0.clone(), tenant.clone(), following.clone());
            // What had failed before this read asked, and nothing after.
            let joined = following.failures();
            (following, joined, asking, writer)
        };
        let opened = Arc::new(AtomicBool::new(false));
        let (inner, id, opening) = (self.0.clone(), tenant.clone(), opened.clone());
        let followed = tokio::spawn(async move {
            let _asking = asking;
            let open = || async {
                if let Some(error) = following.failed_since(joined) {
                    return Err(error);
                }
                opening.store(true, Ordering::Relaxed);
                let partition = || key(&id).to_string();
                let span = inner.timings.opening(partition, OpenKind::Copy, writer);
                let opened = inner.following(&id, warmed, &following).await;
                match &opened {
                    Ok(copy) => {
                        let figures = copy.figures();
                        let rows = figures.clustered_rows + figures.plain_rows;
                        span.opened(rows, figures.resident as u64);
                    }
                    Err(_) => span.failed(),
                }
                opened.map_err(|error| following.fails(error))
            };
            let opened = following.copy.get_or_try_init(open).await.cloned();
            if let Ok(copy) = &opened {
                copy.handover.lock().expect("handover lock").take();
            }
            // The read is counted as gone only after this, as `_asking` goes.
            opened
        })
        .await
        .unwrap_or_else(|stopped| match stopped.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(_) => Err(NodeError::Stopped),
        })?;
        if warmed.is_none() {
            followed.touch();
        }
        self.bound();
        Ok((followed, opened.load(Ordering::Relaxed)))
    }

    /// `followed` brought up to what is committed now, or a copy opened
    /// afresh when it cannot follow there, with the committed state it
    /// was brought to.
    ///
    /// A committed state older than the copy is read once more (DW-1190): it
    /// may have been read before another catch-up moved the copy on, which is
    /// the ordinary race, or the database may have been restored to an
    /// earlier time and written on, which leaves the copy holding a history
    /// that was taken back. The second reading is compared with where the
    /// copy stood when it judged the first, never with where it is now.
    async fn caught_up(
        &self,
        tenant: &TenantId,
        followed: Arc<Followed>,
    ) -> Result<(Arc<Followed>, Committed)> {
        let committed = self.committed(tenant).await?;
        let stood = match followed.follower.catch_up_judging(&committed).await {
            Ok(CaughtUp::To(_)) => return Ok((followed, committed)),
            Ok(CaughtUp::Behind(stood)) => stood,
            Err(error) => return self.outgrown_copy(tenant, followed, committed, error).await,
        };
        let committed = self.committed(tenant).await?;
        if below(&committed, &stood) {
            return match self
                .0
                .let_go_ahead_copy(tenant, &followed, &stood, &committed, "a read")
            {
                // Let go first: a writer may be waiting for it.
                LetGo::Gone | LetGo::Replaced => {
                    drop(followed);
                    Ok((self.copy_of(tenant).await?.0, committed))
                }
                LetGo::Within { .. } => Err(NodeError::Behind(tenant.clone())),
            };
        }
        // At or above where the copy stood: the first reading was older than
        // the copy only for want of a second, so the copy follows the second.
        match followed.follower.catch_up_judging(&committed).await {
            // Behind again is the ordinary race: the copy was moved on once
            // more. It is answered from, as it was.
            Ok(_) => Ok((followed, committed)),
            Err(error) => self.outgrown_copy(tenant, followed, committed, error).await,
        }
    }

    /// What a failure to bring `followed` up to `committed` comes to: a copy
    /// that cannot follow there is let go and opened afresh.
    async fn outgrown_copy(
        &self,
        tenant: &TenantId,
        followed: Arc<Followed>,
        committed: Committed,
        error: StorageError,
    ) -> Result<(Arc<Followed>, Committed)> {
        if !outgrown(&error) {
            return Err(error.into());
        }
        self.0.forget_follower(tenant, &followed);
        // Let go first: a writer may be waiting for it.
        drop(followed);
        Ok((self.copy_of(tenant).await?.0, committed))
    }
}

impl Inner {
    /// Wait for the writer of `tenant` if it is opening on this node and no
    /// copy of it is open, so that a read opens no copy beside it (node
    /// memory note, M6a, and DW-1214): until `by`, with the node's lock not
    /// held. The outcome of one opening is waited for once, which
    /// `outcome_waited` remembers, so that opens failing one after another
    /// do not keep a read from a copy; a replay is waited for every time, and
    /// so is a writer that sizes its backlog or waits in line. It never opens
    /// a writer, so takes no lease.
    async fn writer_opening(
        &self,
        tenant: &TenantId,
        by: Instant,
        outcome_waited: &mut bool,
    ) -> Result<()> {
        let mut waited = false;
        loop {
            let (opening, replaying) = {
                let open = self.opened();
                // With a copy open already, waiting would save nothing.
                let copy = open.followers.get(tenant).and_then(|copy| copy.get());
                let opening = open
                    .tenants
                    .get(tenant)
                    .filter(|_| copy.is_none() && !*outcome_waited)
                    .and_then(|opening| opening.waiting());
                let replaying = self.replays.waiting(tenant);
                (opening, replaying.or_else(|| open.no_copy_yet(tenant)))
            };
            if let Some(mut outcome) = opening {
                *outcome_waited = true;
                let ended = outcome.wait_for(|outcome| *outcome != Outcome::Opening);
                let ended = timeout_at(by, ended).await.map(drop);
                ended.map_err(|_| still_opening(tenant))?;
            } else if let Some(mut mark) = replaying {
                let ended = timeout_at(by, mark.changed()).await.map(drop);
                ended.map_err(|_| still_opening(tenant))?;
            } else {
                break;
            }
            waited = true;
        }
        if waited {
            let failed = self.held(tenant).is_none();
            self.reads_waited[usize::from(failed)].fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Mark `tenant` as about to be replayed, and let go of the node's copy
    /// of it, waiting until nothing holds the copy and no opening of one goes
    /// on: beside the replay, its unflushed rows would be in memory twice
    /// (DW-1214). Given up after [`crate::Settings::copy_let_go_within`],
    /// with the copy put back.
    ///
    /// A copy that has all of `committed` is not waited for if it is small
    /// (see [`SMALL_OF_THE_BOUND`]): the writer is then about as small, and a
    /// read still holding the copy need not fail a write.
    pub(crate) async fn let_copy_go(
        &self,
        tenant: &TenantId,
        committed: &Committed,
    ) -> Result<Replaying> {
        let at_most = self.settings.reads_held_off_at_most;
        let from = self.settings.copy_waited_for_from.unwrap_or_else(|| {
            let limit = self.unflushed.limit();
            limit.map_or(SMALL_WITHOUT_A_BOUND, |limit| limit / SMALL_OF_THE_BOUND)
        });
        let small = |copy: &Followed| {
            // Neither takes the copy's lock: this is asked under the node's,
            // which must not wait behind a search of one tenant.
            copy.resident() < from
                && copy
                    .follower
                    .partition()
                    .reached_as_published(committed.incarnation, committed.log_position)
        };
        // Refused with no mark, and the copy left where reads find it.
        if self.replays.just_looked(tenant, at_most) && self.copy_held(tenant, small) {
            self.opens_given_up.fetch_add(1, Ordering::Relaxed);
            return Err(NodeError::CopyHeld {
                tenant: tenant.clone(),
                wait: COPY_HELD_RETRY_AFTER,
            });
        }
        let (mark, following, mut waits) = {
            let mut open = self.opened();
            let mark = self.replays.mark(tenant);
            let following = open.drop_copy(tenant);
            let waits = open.dropped.get(tenant).cloned().unwrap_or_default();
            (mark, following, waits)
        };
        waits.retain(|gone| gone.unfreed() && !gone.copy().is_some_and(|copy| small(&copy)));
        if waits.is_empty() {
            self.replays.got_in(tenant);
            return Ok(mark);
        }
        let taken = following.map(|following| {
            let gone = Gone::of(&following);
            (Arc::downgrade(&following), gone)
        });
        let began = Instant::now();
        let (within, retry_after) =
            self.replays
                .may_wait(tenant, self.settings.copy_let_go_within, at_most);
        // Nothing is sent: each ends as that copy's memory is freed.
        let freed = async {
            for gone in &mut waits {
                let _ = gone.freed.changed().await;
            }
        };
        if timeout(within, freed).await.is_ok() {
            self.replays.got_in(tenant);
            return Ok(mark);
        }
        let (still_loading, put_back) = {
            let mut open = self.opened();
            // Only the copy taken just now: one dropped before stays so.
            let back = taken.as_ref().and_then(|(opening, gone)| {
                opening
                    .upgrade()
                    .filter(|back| back.get().is_some() || back.asking.load(Ordering::Relaxed) > 0)
                    .or_else(|| Some(Arc::new(Opening::holding(gone.copy()?))))
            });
            let still_loading = back.as_ref().is_some_and(|back| back.get().is_none());
            let put_back = back.is_some();
            if let (Some(back), Some((_, gone))) = (back, taken.as_ref()) {
                if let Entry::Vacant(entry) = open.followers.entry(tenant.clone()) {
                    entry.insert(back);
                    if let Some(dropped) = open.dropped.get_mut(tenant) {
                        dropped.retain(|other| !other.freed.same_channel(&gone.freed));
                    }
                }
            }
            (still_loading, put_back)
        };
        // Nothing put back and nothing held: no read is in the way, and what
        // is left is being freed.
        let unread = !put_back && waits.iter().all(|gone| gone.copy().is_none());
        let retry_after = match unread {
            true => COPY_HELD_RETRY_AFTER,
            false => retry_after,
        };
        // Once the copy is back, for the reads that wait to find it.
        let held_for = self.settings.reads_held_off_for;
        self.replays.hold_off(mark, began, held_for, at_most);
        self.opens_given_up.fetch_add(1, Ordering::Relaxed);
        let held_by = match still_loading {
            true => "a copy still being opened",
            false => "a request holding the copy, or its memory still being freed",
        };
        tracing::warn!(
            %tenant,
            waited = ?began.elapsed(),
            held_by,
            "gave up opening the tenant: its copy did not go"
        );
        Err(NodeError::CopyHeld {
            tenant: tenant.clone(),
            wait: retry_after,
        })
    }

    /// Whether anything is seen to hold a copy of `tenant` that a writer
    /// would wait for: a read of one, or the opening of one.
    fn copy_held(&self, tenant: &TenantId, small: impl Fn(&Followed) -> bool) -> bool {
        let open = self.opened();
        let kept = open.followers.get(tenant);
        let kept = kept.is_some_and(|following| match following.get() {
            // One of these is the node's own.
            Some(copy) => Arc::strong_count(copy) > 1 && !small(copy),
            None => following.asking.load(Ordering::Relaxed) > 0,
        });
        let mut dropped = open.dropped.get(tenant).into_iter().flatten();
        kept || dropped.any(|gone| gone.copy().is_some_and(|copy| !small(&copy)))
    }

    /// The writer, if this node holds the tenant now.
    pub(crate) fn held(&self, tenant: &TenantId) -> Option<Arc<Tenant>> {
        let open = self.opened();
        let writer = open.tenants.get(tenant)?.get()?;
        writer.held().then(|| writer.clone())
    }

    async fn following(
        self: &Arc<Self>,
        tenant: &TenantId,
        warmed: Option<usize>,
        opening: &Opening,
    ) -> Result<Arc<Followed>> {
        // An opening that failed is tried again by the next caller, from
        // an entry a writer may have taken out since.
        if self.replays.marked(tenant) || self.opened().no_copy_yet(tenant).is_some() {
            return Err(still_opening(tenant));
        }
        let committed = self
            .coordinator
            .committed(&key(tenant))
            .await?
            .ok_or_else(|| NodeError::UnknownTenant(tenant.clone()))?;
        // In parts of what a writer's replay holds, where the node has a
        // bound, so that the logs are not in memory beside the rows (DW-1214).
        let (of, part) = (key(tenant), self.lot_bytes());
        let (blobs, commits) = (self.blobs.clone(), self.coordinator.clone());
        // A writer that waits for this copy to go waits for it to be freed,
        // one whose load fails among them.
        let gone = &opening.kept;
        let begun = Instant::now();
        let mut load = self.loads.of(|| {
            Box::pin(Follower::open_closing(
                of, blobs, commits, &committed, part, gone,
            ))
        });
        let account = load.account();
        let follower = (&mut load).await?;
        drop(load);
        follower.loading_into(self.loads.clone());
        self.copies_opened.fetch_add(1, Ordering::Relaxed);
        let followed = Arc::new(Followed {
            follower,
            embedders: self.embedders.clone(),
            used: Mutex::new(Instant::now()),
            opened_in: begun.elapsed(),
            handover: Mutex::new(account),
            warmed: AtomicUsize::new(warmed.unwrap_or(NOT_WARMED)),
            kept: opening.kept.clone(),
        });
        // Set once: only one opening of an entry goes through.
        let _ = opening.made.set(Arc::downgrade(&followed));
        self.bound_followers();
        self.polling(tenant.clone(), Arc::downgrade(&followed));
        Ok(followed)
    }

    /// Keep `followed` current while it is used, and let it go once it has
    /// been idle for the configured time.
    fn polling(self: &Arc<Self>, tenant: TenantId, followed: Weak<Followed>) {
        let (every, idle) = (self.settings.follow_every, self.settings.follow_idle);
        let inner = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let (Some(inner), Some(copy)) = (inner.upgrade(), followed.upgrade()) else {
                    return;
                };
                // Both under one look: a writer that took the copy out puts
                // it back under this lock, and its mark goes only after.
                let (follows, marked) = {
                    let mut open = inner.opened();
                    open.prune_reopened(Instant::now());
                    (open.follows(&tenant, &copy), inner.replays.marked(&tenant))
                };
                if !follows {
                    // A writer that took it out may put it back.
                    if marked {
                        continue;
                    }
                    return;
                }
                // Each way of letting the copy go leaves the next look to
                // end this: a writer may have taken the copy out meanwhile,
                // so that nothing was let go, and put it back.
                if copy.idle() > idle {
                    inner.forget_follower(&tenant, &copy);
                    continue;
                }
                let committed = match inner.coordinator.committed(&key(&tenant)).await {
                    Ok(Some(committed)) => committed,
                    Ok(None) | Err(CoordinatorError::UnknownPartition(_)) => {
                        inner.forget_follower(&tenant, &copy);
                        continue;
                    }
                    Err(error) => {
                        tracing::warn!(%tenant, %error, "reading the committed state failed");
                        continue;
                    }
                };
                match copy.follower.catch_up_judging(&committed).await {
                    Ok(CaughtUp::To(_)) => {}
                    // A reading older than the copy: read again, as a read
                    // does (DW-1190). Below where the copy stood, it is let go
                    // and nothing is opened: the next read does.
                    Ok(CaughtUp::Behind(stood)) => {
                        // One was let go in the last minute: none is now,
                        // whatever a second reading says, so it is not asked
                        // for. The next look is after it.
                        if inner.opened().let_go_lately(&tenant, Instant::now()) {
                            continue;
                        }
                        let again = inner.coordinator.committed(&key(&tenant)).await;
                        let committed = match again {
                            Ok(Some(committed)) => committed,
                            Ok(None) | Err(CoordinatorError::UnknownPartition(_)) => {
                                inner.forget_follower(&tenant, &copy);
                                continue;
                            }
                            Err(error) => {
                                tracing::warn!(%tenant, %error, "reading the committed state failed");
                                continue;
                            }
                        };
                        if below(&committed, &stood) {
                            inner.let_go_ahead_copy(&tenant, &copy, &stood, &committed, "polling");
                            continue;
                        }
                        // At or above: followed with that. Behind again is
                        // the ordinary race, and the next look follows.
                        match copy.follower.catch_up_judging(&committed).await {
                            Ok(_) => {}
                            Err(error) if outgrown(&error) => inner.forget_follower(&tenant, &copy),
                            Err(error) => {
                                tracing::warn!(%tenant, %error, "following the tenant failed")
                            }
                        }
                    }
                    // The last thing this turn does, so the next look follows.
                    Err(error) if outgrown(&error) => inner.forget_follower(&tenant, &copy),
                    Err(error) => {
                        tracing::warn!(%tenant, %error, "following the tenant failed")
                    }
                }
            }
        });
    }

    /// Whether `followed` is still the copy of `tenant` the node keeps.
    fn follows(&self, tenant: &TenantId, followed: &Arc<Followed>) -> bool {
        self.opened().follows(tenant, followed)
    }

    /// Let go of `followed`, the copy of `tenant` that stood at `stood`, as
    /// `committed`, read twice, is below it (DW-1190): a database restored to
    /// an earlier time and written on leaves a copy holding a history that was
    /// taken back, and nothing else tells it. Once in [`REOPEN_EVERY`] for each
    /// tenant, whoever asks, so that a coordinator that keeps answering with
    /// an earlier state cannot have the node open a copy again and again. A
    /// copy let go is counted and said; one refused within the time is said
    /// once in it. `by` is who asked.
    fn let_go_ahead_copy(
        &self,
        tenant: &TenantId,
        followed: &Arc<Followed>,
        stood: &Stood,
        committed: &Committed,
        by: &str,
    ) -> LetGo {
        let decided = self.opened().let_go_ahead(tenant, followed, Instant::now());
        let (copy_generation, copy_position) = (stood.generation.0, stood.position.0);
        let (generation, position) = (committed.generation.0, committed.log_position.0);
        match &decided {
            LetGo::Gone => {
                self.copies_reopened.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    %tenant, by, copy_generation, copy_position, generation, position,
                    "a copy for reads was ahead of the committed state, as after the \
                     coordinator's database was restored: it is let go and opened afresh"
                );
            }
            LetGo::Within { say: true } => tracing::warn!(
                %tenant, by, copy_generation, copy_position, generation, position,
                "a copy for reads is ahead of the committed state again within a minute of \
                 the last time it was let go: reads that need the committed state are \
                 refused until the minute is up"
            ),
            LetGo::Within { say: false } | LetGo::Replaced => {}
        }
        decided
    }

    /// Let go of the copy of `tenant` if it is still `followed`, so that the
    /// next read opens one afresh.
    pub(crate) fn forget_follower(&self, tenant: &TenantId, followed: &Arc<Followed>) {
        if self.follows(tenant, followed) {
            self.opened().drop_copy(tenant);
        }
    }

    /// Count one read as no longer asking for the copy of `tenant` that
    /// `following` is or was to be, and let go of an opening that failed
    /// if it is still the one kept and no other read is asking for it.
    /// One still asking is told the failure it waited on, or, having asked
    /// after it, opens the copy in its turn, and that copy must be the one
    /// kept. What is let go is remembered as a copy is: what a failed load
    /// built may still be held, and a writer waits for that (DW-1214).
    fn asked(&self, tenant: &TenantId, following: &Following) {
        let mut open = self.opened();
        let still_asked = following.asking.fetch_sub(1, Ordering::Relaxed) > 1;
        let unopened = open
            .followers
            .get(tenant)
            .is_some_and(|held| Arc::ptr_eq(held, following) && held.get().is_none());
        if unopened && !still_asked {
            open.drop_copy(tenant);
        }
    }

    /// Let go of the least recently used copies beyond the configured
    /// number, so that the copies a node keeps fit in its memory.
    fn bound_followers(&self) {
        let mut open = self.opened();
        open.prune_reopened(Instant::now());
        let most = self.settings.followers;
        let mut opened: Vec<(TenantId, std::time::Duration)> = open
            .followers
            .iter()
            .filter_map(|(tenant, following)| Some((tenant.clone(), following.get()?.idle())))
            .collect();
        let over = open.followers.len().saturating_sub(most);
        opened.sort_by_key(|(_, idle)| std::cmp::Reverse(*idle));
        for (tenant, _) in opened.into_iter().take(over) {
            open.drop_copy(&tenant);
        }
    }
}

pub(crate) type Followers = HashMap<TenantId, Following>;

/// One read asking for a copy, no longer counted once this is dropped: see
/// [`Inner::asked`].
struct Asking(Arc<Inner>, TenantId, Following);

impl Drop for Asking {
    fn drop(&mut self) {
        self.0.asked(&self.1, &self.2);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use vellev_core::{
        Bm25, Collection, CollectionName, DataType, Distance, Embedding, EmbeddingProvider, NodeId,
        Property, TenantId,
    };
    use vellev_embed::{Embedders, Settings as EmbedSettings};
    use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
    use vellev_storage::coordinator::MemoryCoordinator;
    use vellev_storage::{Mutation, StorageError};

    use crate::{Freshness, Node, NodeError, OpeningHeld, Settings};

    /// DW-1214. A read already past its wait for the writer when the tenant
    /// is marked opens no copy.
    #[tokio::test]
    async fn no_copy_is_opened_of_a_tenant_marked_as_replaying() {
        let store = object_store::memory::InMemory::new();
        let settings = Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        };
        let node = Node::new(
            Arc::new(MemoryCoordinator::default()),
            Arc::new(ObjectBlobs::new(Arc::new(store))),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        );
        let tenant = TenantId::new("acme").unwrap();
        node.create_tenant(&tenant).await.unwrap();

        let mark = node.0.replays.mark(&tenant);
        let refused = node.copy_of(&tenant).await;
        assert!(
            matches!(refused, Err(NodeError::Opening { .. })),
            "{refused:?}"
        );
        assert_eq!(node.copies(), 0);
        drop(mark);
        node.copy_of(&tenant).await.unwrap();
        assert_eq!(node.copies(), 1);
    }

    /// A node with `acme` made on it and no writer of it open or opening, so
    /// that no announced open holds a read off.
    async fn with_no_writer() -> (Node, TenantId) {
        let store = object_store::memory::InMemory::new();
        let settings = Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        };
        let node = Node::new(
            Arc::new(MemoryCoordinator::default()),
            Arc::new(ObjectBlobs::new(Arc::new(store))),
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        );
        let tenant = TenantId::new("acme").unwrap();
        node.create_tenant(&tenant).await.unwrap();
        (node, tenant)
    }

    /// A read of `tenant` on a task: whether it was answered from a copy.
    fn read_of(node: &Node, tenant: &TenantId) -> tokio::task::JoinHandle<bool> {
        let (node, tenant) = (node.clone(), tenant.clone());
        tokio::spawn(async move {
            let reader = node.reader(&tenant, Freshness::Eventual).await;
            reader.unwrap().follows()
        })
    }

    /// DW-1214. The replay's mark alone holds a read off. It must both wait
    /// in `writer_opening` and be refused a copy in `copy`: without the wait
    /// alone it would ask again without rest, answered no sooner, which only
    /// the count of reads that waited tells. More than one thread, so that
    /// such a read does not stall the test.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_mark_alone_holds_a_read_off() {
        let (node, tenant) = with_no_writer().await;
        let mark = node.0.replays.mark(&tenant);
        let read = read_of(&node, &tenant);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!read.is_finished(), "the read did not wait");
        assert_eq!(node.copies(), 0);
        drop(mark);
        assert!(read.await.unwrap(), "not read from a copy");
        assert_eq!(node.reads_waited_for_writer(), (0, 1));
    }

    /// DW-1214. So too the hold of a writer's open that sizes its backlog or
    /// waits in line.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_new_copy_alone_holds_a_read_off() {
        let (node, tenant) = with_no_writer().await;
        let held_back = node.0.no_new_copy(&tenant);
        let refused = node.copy_of(&tenant).await;
        assert!(
            matches!(refused, Err(NodeError::Opening { .. })),
            "{refused:?}"
        );
        let read = read_of(&node, &tenant);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!read.is_finished(), "the read did not wait");
        assert_eq!(node.copies(), 0);
        drop(held_back);
        assert!(read.await.unwrap(), "not read from a copy");
        assert_eq!(node.reads_waited_for_writer(), (0, 1));
    }

    /// DW-1214. The task of an opening that fails, or ends, takes the entry
    /// out, also where a caller stopped waiting before the end.
    #[tokio::test]
    async fn an_opening_every_caller_of_fails_leaves_no_entry() {
        let store = object_store::memory::InMemory::new();
        let coordinator = Arc::new(MemoryCoordinator::default());
        let blobs = Arc::new(ObjectBlobs::new(Arc::new(store)));
        let node = || {
            let settings = Settings {
                warm: None,
                ..Settings::new(NodeId::generate("node"))
            };
            Node::new(
                coordinator.clone(),
                blobs.clone(),
                Arc::new(Embedders::new(EmbedSettings::default())),
                settings,
            )
        };
        let (holder, node) = (node(), node());
        let tenant = TenantId::new("acme").unwrap();
        holder.create_tenant(&tenant).await.unwrap();
        holder.tenant(&tenant).await.unwrap();

        node.hold_openings(OpeningHeld::Waiting);
        let ask = || {
            let (node, tenant) = (node.clone(), tenant.clone());
            tokio::spawn(async move { node.tenant(&tenant).await.is_ok() })
        };
        let (first, second) = (ask(), ask());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(node.0.opened().tenants.contains_key(&tenant));
        second.abort();
        node.hold_openings(OpeningHeld::Not);
        assert!(!first.await.unwrap(), "opened beside the holder");
        // The opening's task takes it out, though a caller of it has left.
        let left = tokio::time::timeout(Duration::from_secs(10), async {
            while node.0.opened().tenants.contains_key(&tenant) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        assert!(left.await.is_ok(), "an empty entry was left");

        // So too where the task ends with the opening neither made nor failed.
        node.hold_openings(OpeningHeld::Waiting);
        let third = ask();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(node.0.opened().tenants.contains_key(&tenant));
        node.hold_openings(OpeningHeld::Dies);
        assert!(third.await.unwrap_err().is_panic());
        assert!(
            !node.0.opened().tenants.contains_key(&tenant),
            "an empty entry was left"
        );
    }

    fn notes() -> Collection {
        Collection {
            name: CollectionName::new("notes").unwrap(),
            properties: vec![Property::new("title", DataType::Text).searchable()],
            embedding: Embedding {
                provider: EmbeddingProvider::None,
                model: "stand-in".into(),
                dimensions: 2,
                query_prefix: None,
                document_prefix: None,
                properties: vec![],
            },
            distance: Distance::Cosine,
            bm25: Bm25::default(),
            access_rule: None,
            backup: true,
        }
    }

    /// A store whose next get fails once told to.
    #[derive(Debug)]
    struct FailsOnce {
        inner: ObjectBlobs,
        fails: AtomicBool,
        panics: AtomicBool,
    }

    #[async_trait]
    impl Blobs for FailsOnce {
        async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
            self.inner.put(key, bytes).await
        }
        async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
            assert!(!self.panics.swap(false, Ordering::SeqCst), "told to panic");
            if self.fails.swap(false, Ordering::SeqCst) {
                return Err(StorageError::Blob {
                    key: key.into(),
                    source: "connection reset".into(),
                });
            }
            self.inner.get(key).await
        }
        async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
            self.inner.delete(key).await
        }
    }

    /// DW-1214. A read that asks after a load has failed, while one that
    /// waited on it has yet to leave, takes over the opening: it loads in its
    /// turn, and the copy the node keeps is the one it loaded.
    #[tokio::test]
    async fn a_read_asking_while_a_waiter_leaves_a_failed_load_opens_the_copy_kept() {
        let store = Arc::new(FailsOnce {
            inner: ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new())),
            fails: AtomicBool::new(false),
            panics: AtomicBool::new(false),
        });
        let coordinator = Arc::new(MemoryCoordinator::default());
        let node = || {
            let settings = Settings {
                warm: None,
                ..Settings::new(NodeId::generate("node"))
            };
            Node::new(
                coordinator.clone(),
                store.clone(),
                Arc::new(Embedders::new(EmbedSettings::default())),
                settings,
            )
        };
        let tenant = TenantId::new("acme").unwrap();
        let writing = node();
        writing.create_tenant(&tenant).await.unwrap();
        let held = writing.tenant(&tenant).await.unwrap();
        held.write(vec![Mutation::CreateCollection(Box::new(notes()))])
            .await
            .unwrap();
        writing.shutdown().await;

        let reading = node();
        // A read counted as asking, which leaves only when told to below.
        let waiter = {
            let mut open = reading.0.opened();
            open.followers.entry(tenant.clone()).or_default().clone()
        };
        waiter.asking.fetch_add(1, Ordering::Relaxed);
        store.fails.store(true, Ordering::SeqCst);
        let first = reading.copy_of(&tenant).await;
        assert!(matches!(first, Err(NodeError::LoadFailed(_))), "{first:?}");
        let again = reading.copy_of(&tenant).await;
        assert!(again.is_ok(), "the second read did not load: {again:?}");
        let kept = reading.0.opened().followers.get(&tenant).cloned();
        assert!(
            kept.is_some_and(|kept| Arc::ptr_eq(&kept, &waiter)),
            "the second read did not take over the failed opening"
        );
        reading.0.asked(&tenant, &waiter);
        assert_eq!(reading.copies(), 1);
        let (_, opened) = reading.copy_of(&tenant).await.unwrap();
        assert!(!opened, "loaded again");
    }

    /// DW-1214. A load that panics leaves no read counted as asking, and so
    /// no opening behind.
    #[tokio::test]
    async fn a_load_that_panics_leaves_no_read_counted_as_asking() {
        let store = Arc::new(FailsOnce {
            inner: ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new())),
            fails: AtomicBool::new(false),
            panics: AtomicBool::new(false),
        });
        let coordinator = Arc::new(MemoryCoordinator::default());
        let node = || {
            let settings = Settings {
                warm: None,
                ..Settings::new(NodeId::generate("node"))
            };
            Node::new(
                coordinator.clone(),
                store.clone(),
                Arc::new(Embedders::new(EmbedSettings::default())),
                settings,
            )
        };
        let tenant = TenantId::new("acme").unwrap();
        let writing = node();
        writing.create_tenant(&tenant).await.unwrap();
        let held = writing.tenant(&tenant).await.unwrap();
        held.write(vec![Mutation::CreateCollection(Box::new(notes()))])
            .await
            .unwrap();
        writing.shutdown().await;

        let reading = node();
        store.panics.store(true, Ordering::SeqCst);
        let read = tokio::spawn({
            let (reading, tenant) = (reading.clone(), tenant.clone());
            async move { reading.copy_of(&tenant).await.map(|_| ()) }
        });
        let read = read.await;
        assert!(read.is_err_and(|read| read.is_panic()), "did not panic");
        assert!(
            !reading.0.opened().followers.contains_key(&tenant),
            "an opening no read asks for was left"
        );
        reading.copy_of(&tenant).await.unwrap();
    }

    /// A read that stops asking for an opening lets go of the one it asked
    /// for, and of no other: where another opening has since taken the place
    /// of the opening it asked for, as one let go and made again does, that
    /// one is left alone.
    #[tokio::test]
    async fn a_read_leaving_an_opening_that_another_has_taken_the_place_of_leaves_the_other() {
        let store = Arc::new(FailsOnce {
            inner: ObjectBlobs::new(Arc::new(object_store::memory::InMemory::new())),
            fails: AtomicBool::new(false),
            panics: AtomicBool::new(false),
        });
        let settings = Settings {
            warm: None,
            ..Settings::new(NodeId::generate("node"))
        };
        let reading = Node::new(
            Arc::new(MemoryCoordinator::default()),
            store,
            Arc::new(Embedders::new(EmbedSettings::default())),
            settings,
        );
        let tenant = TenantId::new("acme").unwrap();
        // The read that is leaving asked for this opening.
        let leaving = {
            let mut open = reading.0.opened();
            open.followers.entry(tenant.clone()).or_default().clone()
        };
        leaving.asking.fetch_add(1, Ordering::Relaxed);
        // Another opening, not yet opened, takes its place among the
        // node's copies. One read asks for it, which the check under test
        // does not look at: it goes by the opening the leaving read asked for.
        let kept = {
            let mut open = reading.0.opened();
            open.drop_copy(&tenant);
            open.followers.entry(tenant.clone()).or_default().clone()
        };
        kept.asking.fetch_add(1, Ordering::Relaxed);
        // What the test stands on, not what it tests.
        assert!(!Arc::ptr_eq(&leaving, &kept));

        reading.0.asked(&tenant, &leaving);

        let now = reading.0.opened().followers.get(&tenant).cloned();
        assert!(
            now.is_some_and(|now| Arc::ptr_eq(&now, &kept)),
            "the opening that took its place was let go"
        );
        assert_eq!(leaving.asking.load(Ordering::Relaxed), 0);
    }
}
