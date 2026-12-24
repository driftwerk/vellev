//! A byte budget for the cache directory (DW-986, design in
//! `vellev-notes/logs/dw-986-design.md`, revision 2).
//!
//! `CachedBlobs` keeps a copy of every file it reads or writes, and with no
//! bound its folder fills the disk. With a budget, a copy is made only where
//! there is room for it: if there is not, the entries read least recently
//! are evicted, unless they are held, and if room cannot be made the copy is
//! not made at all (the write is on the store; a fetch lends its file).
//!
//! What is held is told by a lock, so that any process on the directory can
//! tell: a column mapped on an entry holds it under a shared lock for as long
//! as it lives (see `column::Hold`), and an evictor takes the exclusive lock
//! of an entry before it takes the entry away, and goes on to the next if it
//! is refused. The cache is never the authority, so what is evicted is only
//! fetched again.
//!
//! The bound: the named entries of the folder, finished and part written, are
//! at or under the budget once the writes and fetches under way have ended.
//! Files that cannot be evicted (a merge's spills, files part written, files
//! lent because there was no room for them, and held files whose names are
//! gone) are counted inside it, so that the disk is not filled by them; while
//! they are there the cache has that much less room.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use crate::blobs::is_cache_entry;

/// How far under the budget a pass that has to evict takes the folder, so
/// that passes are amortised and a write does not make one each time.
const HEADROOM_PERCENT: u64 = 10;

/// How long after a pass that could free nothing writes skip their copy at
/// once, with no walk, rather than walk the folder each.
const NOTHING_TO_EVICT_FOR: Duration = Duration::from_secs(30);

/// How long a write waits for the first walk of the folder, which a node
/// restarted over a large cache has not made: past it the copy is skipped,
/// and the walk goes on without it.
const FIRST_WALK_WAIT: Duration = if cfg!(test) {
    Duration::from_millis(150)
} else {
    Duration::from_secs(2)
};

/// How long writes skip their copy after the folder's lock was not had in
/// time: another process is walking, and has not long to go.
const LOCK_BUSY_FOR: Duration = Duration::from_secs(5);

/// How long a writer waits for another process's pass on the folder to end.
const EVICTOR_WAIT: Duration = Duration::from_secs(5);

/// How many entries' last reads are remembered; past that they are
/// forgotten, and the entries' times of writing stand in.
const READS_KEPT: usize = 100_000;

/// How often a budget that is a share of the disk reads the disk's size.
const SHARE_READ_EVERY: Duration = Duration::from_secs(60 * 60);

/// The least a cache may be set to: below it, the setting is a slip (a bare
/// number is bytes, and `VELLEV_CACHE_MAX=64` is not 64 GiB).
const MIN_BYTES: u64 = 1 << 20;

/// How long the walk of the folder is taken to be right: other processes on
/// it write meanwhile, and what they wrote is learnt from the next walk.
const WALK_GOOD_FOR: Duration = Duration::from_secs(5 * 60);

/// The extension of the name an entry is given while it is taken away.
pub(crate) const EVICTING_MARK: &str = "evicting-";

/// The file an evictor holds, beside the entries, for as long as it runs a
/// pass on the folder.
pub(crate) const EVICT_LOCK: &str = ".evict.lock";

/// The file a node keeps beside the entries that is no entry.
const KEPT_NAMES: &[&str] = &["warm-tenants."];

/// The most the cache may take: bytes, or a share of the disk it is on.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CacheMax {
    Bytes(u64),
    /// Of the size of the file system the cache lies on, in percent, above
    /// 0 and not above 100.
    Share(f64),
}

impl CacheMax {
    /// `50%`, `64GiB`, `500 MB`, `1048576`: a number of bytes, with a unit
    /// of the 1000s (KB, MB, GB, TB) or of the 1024s (KiB, MiB, GiB, TiB),
    /// or a share of the disk. There is no "unlimited": a bound is the
    /// point of it.
    pub fn parse(text: &str) -> std::result::Result<Self, String> {
        let wrong = |why: &str| {
            format!(
                "{text:?} is not a size for the cache: {why}. Give bytes (`1073741824`), a size \
                 with a unit (`64GiB`, `500MB`) or a share of the cache's disk (`50%`)"
            )
        };
        let text = text.trim();
        if let Some(share) = text.strip_suffix('%') {
            let share: f64 = share
                .trim()
                .parse()
                .map_err(|_| wrong("the share is not a number"))?;
            return match share > 0.0 && share <= 100.0 {
                true => Ok(Self::Share(share)),
                false => Err(wrong("a share is above 0 and at most 100")),
            };
        }
        let split = text
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(text.len());
        let (number, unit) = text.split_at(split);
        let number: f64 = number
            .parse()
            .map_err(|_| wrong("it does not start with a number"))?;
        let unit = match unit.trim().to_ascii_lowercase().as_str() {
            "" | "b" => 1.0,
            "kb" => 1e3,
            "mb" => 1e6,
            "gb" => 1e9,
            "tb" => 1e12,
            "kib" | "k" => 1024.0,
            "mib" | "m" => 1024.0 * 1024.0,
            "gib" | "g" => 1024.0 * 1024.0 * 1024.0,
            "tib" | "t" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
            _ => return Err(wrong("the unit is not one it knows")),
        };
        let bytes = number * unit;
        match bytes {
            bytes if bytes.is_nan() || bytes >= u64::MAX as f64 => Err(wrong("it is no size in bytes")),
            bytes if bytes < MIN_BYTES as f64 => Err(wrong(
                "a cache of less than 1 MiB is no cache, and is taken for a slip: a bare number is bytes",
            )),
            bytes => Ok(Self::Bytes(bytes as u64)),
        }
    }

    /// The bytes it comes to for a cache in `dir`, a share being of the
    /// size of the file system `dir` lies on.
    pub fn resolve(self, dir: &Path) -> std::result::Result<u64, String> {
        match self {
            Self::Bytes(bytes) => Ok(bytes),
            Self::Share(share) => {
                let size = crate::blobs::disk_room(dir)
                    .map(|(_, size)| size)
                    .filter(|size| *size > 0)
                    .ok_or_else(|| {
                        format!(
                            "the size of the disk of the cache directory {} cannot be read, so \
                             a share of it cannot be worked out: give the cache's size in bytes \
                             (VELLEV_CACHE_MAX=64GiB)",
                            dir.display()
                        )
                    })?;
                let bytes = (size as f64 * share / 100.0) as u64;
                match bytes >= MIN_BYTES {
                    true => Ok(bytes),
                    false => Err(format!(
                        "{share}% of the cache's disk ({size} bytes) is less than 1 MiB, which is no cache: give a size in bytes, or a larger share"
                    )),
                }
            }
        }
    }
}

/// What the budget has done, for the node's metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheStats {
    /// None of the figures is known before the budget is made: 0 here is
    /// "not known", as a budget is never under 1 MiB.
    pub budget_bytes: u64,
    pub evictions: u64,
    pub evicted_bytes: u64,
    pub writes_skipped: u64,
    /// The files mapped by this process whose names are not in the folder,
    /// as of the last pass.
    pub held_unnamed_bytes: u64,
}

/// The budget most lately made in this process, which is the node's: a node
/// has one cache.
static CURRENT: Mutex<std::sync::Weak<Budget>> = Mutex::new(std::sync::Weak::new());

pub(crate) fn made_current(budget: &Arc<Budget>) {
    *CURRENT.lock().unwrap_or_else(|e| e.into_inner()) = Arc::downgrade(budget);
}

/// What the cache's budget has done in this process, if a cache with one is
/// open, for the node's metrics.
pub fn current_stats() -> Option<CacheStats> {
    let budget = CURRENT.lock().unwrap_or_else(|e| e.into_inner()).upgrade();
    budget.map(|budget| budget.stats())
}

/// The budget of one cache directory, in one process.
#[derive(Debug)]
pub(crate) struct Budget {
    dir: PathBuf,
    setting: CacheMax,
    max: AtomicU64,
    share_read: Mutex<Instant>,
    /// What the folder holds, as of the last walk, and the installs since.
    estimate: AtomicU64,
    /// What writes and fetches that have not ended may yet add.
    reserved: AtomicU64,
    /// Every byte installed, ever: what a walk did not see is what was
    /// installed while it ran.
    landed_total: AtomicU64,
    /// When the folder was last walked: not yet, until a first pass.
    walked_at: Mutex<Option<Instant>>,
    /// Looking at the room and keeping it are one step.
    admitting: Mutex<()>,
    /// How long a walk is taken to be right.
    good_for: Duration,
    /// One pass at a time in this process.
    passing: Arc<tokio::sync::Mutex<()>>,
    /// When a pass that freed nothing was last made.
    nothing_to_evict: Mutex<Option<(Instant, u64)>>,
    /// Until when writes of any size skip their copy, another process
    /// holding the folder's lock for a walk.
    lock_busy: Mutex<Option<Instant>>,
    /// When each entry was last read here, as a time of the file system's
    /// kind, to be set against the time it was written.
    reads: Mutex<HashMap<PathBuf, SystemTime>>,
    /// Of that, what mappings hold whose names are gone.
    unnamed: AtomicU64,
    evictions: AtomicU64,
    evicted_bytes: AtomicU64,
    writes_skipped: AtomicU64,
}

/// Room made for a write, kept until it ends.
#[derive(Debug)]
pub(crate) struct Reserved<'a> {
    budget: &'a Budget,
    bytes: u64,
}

impl Reserved<'_> {
    /// The write was made: it is among what the folder holds from now.
    pub(crate) fn installed(self) {
        self.budget.landed(self.bytes);
    }
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        self.budget.reserved.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// What a walk of the folder found.
#[derive(Debug, Default)]
struct Walked {
    /// Entries that may be taken away, each file once however many names it
    /// has.
    entries: Vec<Found>,
    /// Every file's bytes, each file once: entries, files part written, the
    /// lock and what else is there.
    bytes: u64,
    /// The files met, by device and inode.
    inodes: HashSet<(u64, u64)>,
}

#[derive(Debug)]
struct Found {
    path: PathBuf,
    len: u64,
    modified: SystemTime,
    inode: (u64, u64),
}

#[cfg(unix)]
fn identity(meta: &std::fs::Metadata) -> ((u64, u64), u64) {
    use std::os::unix::fs::MetadataExt;
    ((meta.dev(), meta.ino()), meta.nlink())
}

#[cfg(not(unix))]
fn identity(_: &std::fs::Metadata) -> ((u64, u64), u64) {
    ((0, 0), 1)
}

/// Every file under `dir`, directories entered, but for `skip`, the part
/// written file of the one asking for room.
fn walk(dir: &Path, skip: Option<&Path>) -> Walked {
    let mut walked = Walked::default();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(here) = pending.pop() {
        for entry in std::fs::read_dir(&here).into_iter().flatten().flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            let path = entry.path();
            if kind.is_dir() {
                pending.push(path);
                continue;
            }
            if !kind.is_file() || skip.is_some_and(|skip| skip == path) {
                continue;
            }
            let Ok(meta) = entry.metadata() else { continue };
            let (inode, links) = identity(&meta);
            if links > 1 && !walked.inodes.insert(inode) {
                continue;
            }
            walked.inodes.insert(inode);
            walked.bytes += meta.len();
            let kept = path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    KEPT_NAMES.iter().any(|kept| name.starts_with(kept)) && here == dir
                });
            if is_cache_entry(&path) && !kept {
                walked.entries.push(Found {
                    path,
                    len: meta.len(),
                    modified: meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                    inode,
                });
            }
        }
    }
    walked
}

impl Budget {
    pub(crate) fn new(dir: PathBuf, setting: CacheMax, max: u64) -> Self {
        Self {
            dir,
            setting,
            max: AtomicU64::new(max),
            share_read: Mutex::new(Instant::now()),
            estimate: AtomicU64::new(0),
            reserved: AtomicU64::new(0),
            landed_total: AtomicU64::new(0),
            walked_at: Mutex::new(None),
            admitting: Mutex::new(()),
            good_for: WALK_GOOD_FOR,
            passing: Arc::default(),
            nothing_to_evict: Mutex::new(None),
            lock_busy: Mutex::new(None),
            reads: Mutex::default(),
            unnamed: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            evicted_bytes: AtomicU64::new(0),
            writes_skipped: AtomicU64::new(0),
        }
    }

    pub(crate) fn max(&self) -> u64 {
        self.max.load(Ordering::SeqCst)
    }

    pub(crate) fn stats(&self) -> CacheStats {
        CacheStats {
            budget_bytes: self.max(),
            evictions: self.evictions.load(Ordering::SeqCst),
            evicted_bytes: self.evicted_bytes.load(Ordering::SeqCst),
            writes_skipped: self.writes_skipped.load(Ordering::SeqCst),
            held_unnamed_bytes: self.unnamed.load(Ordering::SeqCst),
        }
    }

    /// `path` was read here now.
    pub(crate) fn read(&self, path: &Path) {
        crate::account::unbooked(|| {
            let mut reads = self.reads.lock().unwrap_or_else(|e| e.into_inner());
            if reads.len() >= READS_KEPT && !reads.contains_key(path) {
                reads.clear();
            }
            reads.insert(path.to_path_buf(), SystemTime::now());
        });
    }

    /// What the walk found is what the folder holds, but for the installs
    /// made since it began, which it may not have seen.
    fn walked(&self, total: u64, landed_before: u64) {
        let since = self.landed_total().saturating_sub(landed_before);
        self.estimate
            .store(total.saturating_add(since), Ordering::SeqCst);
        *self.walked_at.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
    }

    fn landed_total(&self) -> u64 {
        self.landed_total.load(Ordering::SeqCst)
    }

    /// The bytes of the files of the folder taken since the last walk.
    pub(crate) fn landed(&self, bytes: u64) {
        self.landed_total.fetch_add(bytes, Ordering::SeqCst);
        self.estimate.fetch_add(bytes, Ordering::SeqCst);
    }

    fn reserve(&self, bytes: u64) -> Reserved<'_> {
        self.reserved.fetch_add(bytes, Ordering::SeqCst);
        Reserved {
            budget: self,
            bytes,
        }
    }

    /// Whether `need` more bytes fit, by a walk that is not old: none has
    /// been made when the node starts, whatever the folder holds, and the
    /// others on the folder write meanwhile.
    fn fits(&self, need: u64) -> bool {
        let taken = self.estimate.load(Ordering::SeqCst) + self.reserved.load(Ordering::SeqCst);
        let walked_at = *self.walked_at.lock().unwrap_or_else(|e| e.into_inner());
        // An old walk is good enough while the folder is far from full: a
        // walk is the cost of the whole folder, and is not made for a cache
        // that has room.
        let known = walked_at.is_some_and(|at| {
            at.elapsed() < self.good_for || taken.saturating_mul(10) < self.max().saturating_mul(7)
        });
        known && taken.saturating_add(need) <= self.max()
    }

    /// Room for `need`, if there is, kept for the writer in the same step.
    fn reserve_if_fits(&self, need: u64) -> Option<Reserved<'_>> {
        let _admitting = self.admitting.lock().unwrap_or_else(|e| e.into_inner());
        self.fits(need).then(|| self.reserve(need))
    }

    fn skipped(&self) -> Option<Reserved<'_>> {
        self.writes_skipped.fetch_add(1, Ordering::SeqCst);
        None
    }

    /// Room for `need` bytes about to be written, made if there is none,
    /// kept for the write until the returned reservation is dropped; or
    /// none, when it cannot be made: the copy is then not made. `own` is the
    /// file the write is writing already, which is not among what is there.
    pub(crate) async fn room_for(
        self: &Arc<Self>,
        need: u64,
        own: Option<PathBuf>,
    ) -> Option<Reserved<'_>> {
        if need > self.max() {
            return self.skipped();
        }
        if let Some(reserved) = self.reserve_if_fits(need) {
            return Some(reserved);
        }
        if self.backed_off(need) {
            return self.skipped();
        }
        let Some(passing) = self.turn().await else {
            return self.skipped();
        };
        // Another pass may have made the room while this waited.
        if let Some(reserved) = self.reserve_if_fits(need) {
            return Some(reserved);
        }
        if self.backed_off(need) {
            return self.skipped();
        }
        match self.pass_or_leave_it(need, own, passing).await {
            true => match self.reserve_if_fits(need) {
                Some(reserved) => Some(reserved),
                // Others took what was made: this one has none.
                None => self.skipped(),
            },
            false => self.skipped(),
        }
    }

    /// The turn among this process's passes. Before the folder has been
    /// walked once it is waited for only a moment.
    async fn turn(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let turn = self.passing.clone().lock_owned();
        let walked = self
            .walked_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        match walked {
            true => Some(turn.await),
            false => {
                let turn = tokio::time::timeout(FIRST_WALK_WAIT, turn).await.ok();
                if turn.is_none() {
                    self.lock_busy_for(LOCK_BUSY_FOR);
                }
                turn
            }
        }
    }

    /// [`Self::pass`], waited for only a moment while there has been no walk
    /// yet: the pass goes on, with its turn, when this stops waiting.
    async fn pass_or_leave_it(
        self: &Arc<Self>,
        need: u64,
        own: Option<PathBuf>,
        passing: tokio::sync::OwnedMutexGuard<()>,
    ) -> bool {
        let first = self
            .walked_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none();
        match first {
            true => {
                let ended = tokio::time::timeout(FIRST_WALK_WAIT, self.pass(need, own, passing))
                    .await
                    .ok();
                if ended.is_none() {
                    self.lock_busy_for(LOCK_BUSY_FOR);
                }
                ended.unwrap_or(false)
            }
            false => self.pass(need, own, passing).await,
        }
    }

    /// Writes of `need` bytes or more skip their copy for a while: those of
    /// fewer may yet be made room for.
    fn back_off(&self, need: u64) {
        let mut backoff = self
            .nothing_to_evict
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let from = match *backoff {
            Some((at, before)) if at.elapsed() < NOTHING_TO_EVICT_FOR => need.min(before),
            _ => need,
        };
        *backoff = Some((Instant::now(), from));
    }

    /// Writes of every size skip their copy for `for_how_long`: the folder's
    /// lock is not to be had, or the first walk of it is not over. Of its own
    /// beside [`Self::back_off`], which it neither replaces nor is hidden by.
    fn lock_busy_for(&self, for_how_long: Duration) {
        let mut busy = self.lock_busy.lock().unwrap_or_else(|e| e.into_inner());
        let until = Instant::now() + for_how_long;
        if busy.is_none_or(|before| before < until) {
            *busy = Some(until);
        }
    }

    fn backed_off(&self, need: u64) -> bool {
        let busy = self
            .lock_busy
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some_and(|until| Instant::now() < until);
        let backoff = self
            .nothing_to_evict
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        busy || backoff
            .is_some_and(|(at, from)| at.elapsed() < NOTHING_TO_EVICT_FOR && need >= from)
    }

    /// After a write or a fetch that landed: if the folder is over its
    /// budget (what was held then could not be taken away, or another
    /// process wrote meanwhile), bring it back under.
    pub(crate) async fn settle(self: &Arc<Self>) {
        if self.fits(0) || self.backed_off(0) {
            return;
        }
        let Some(passing) = self.turn().await else {
            return;
        };
        if !self.fits(0) && !self.backed_off(0) {
            self.pass_or_leave_it(0, None, passing).await;
        }
    }

    /// A pass over the folder: walk it, and if `need` more bytes would take
    /// it over its budget, take away entries, those read least recently
    /// first, until it is under by [`HEADROOM_PERCENT`] or, if that is more
    /// than the budget leaves `need`, just fits. True if `need` fits.
    async fn pass(
        self: &Arc<Self>,
        need: u64,
        own: Option<PathBuf>,
        passing: tokio::sync::OwnedMutexGuard<()>,
    ) -> bool {
        // On a task of its own, so that it ends, and says what it found,
        // whoever stops waiting for it: a walk of a large cache may take
        // longer than anyone will wait, and one given up is not walked
        // again from the start while it is still going (it holds the
        // folder's lock until it ends).
        let this = self.clone();
        // The turn among the passes of this process goes with the task, not
        // with whoever asked, so that a caller that gives up does not let
        // another begin a pass over the one still going.
        let task = tokio::spawn(async move {
            let _passing = passing;
            this.pass_to_its_end(need, own).await
        });
        task.await.unwrap_or(false)
    }

    async fn pass_to_its_end(&self, need: u64, own: Option<PathBuf>) -> bool {
        self.read_share();
        let Some(_locked) = self.other_processes_pass_ended().await else {
            // Another process has gone on passing for as long as this waits:
            // writes do not queue behind it each for as long.
            self.lock_busy_for(LOCK_BUSY_FOR);
            return false;
        };
        let landed_before = self.landed_total();
        let max = self.max();
        let (dir, reads) = (
            self.dir.clone(),
            self.reads.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        );
        let made =
            tokio::task::spawn_blocking(move || make_room(&dir, max, need, own.as_deref(), &reads));
        let made = match made.await {
            Ok(made) => made,
            Err(error) => {
                tracing::warn!(%error, "the cache's folder was not walked to make room in it");
                self.back_off(0);
                return false;
            }
        };
        self.walked(made.total, landed_before);
        self.unnamed.store(made.unnamed, Ordering::SeqCst);
        self.evictions.fetch_add(made.evicted, Ordering::SeqCst);
        self.evicted_bytes
            .fetch_add(made.evicted_bytes, Ordering::SeqCst);
        match made.fits {
            false => {
                self.back_off(need);
                tracing::warn!(
                    budget = max,
                    held = made.total,
                    evicted = made.evicted,
                    "the cache is at its size limit with too little that may be taken away: \
                     files are not copied into it for a while"
                );
            }
            true => {
                *self
                    .nothing_to_evict
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = None
            }
        }
        made.fits
    }

    /// The share of the disk is read again once in a while: a disk may be
    /// grown.
    fn read_share(&self) {
        let CacheMax::Share(_) = self.setting else {
            return;
        };
        let mut read = self.share_read.lock().unwrap_or_else(|e| e.into_inner());
        if read.elapsed() < SHARE_READ_EVERY {
            return;
        }
        *read = Instant::now();
        match self.setting.resolve(&self.dir) {
            Ok(max) => self.max.store(max, Ordering::SeqCst),
            Err(error) => tracing::warn!(%error, "the cache's size limit was left as it was"),
        }
    }

    /// The folder's own lock, taken so that one process at a time passes
    /// over it; waited for a while, then given up.
    async fn other_processes_pass_ended(&self) -> Option<File> {
        let began = Instant::now();
        loop {
            let dir = self.dir.clone();
            let tried = tokio::task::spawn_blocking(move || {
                std::fs::create_dir_all(&dir)?;
                let lock = File::options()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(dir.join(EVICT_LOCK))?;
                std::io::Result::Ok(match lock.try_lock() {
                    Ok(()) => Some(lock),
                    Err(_) => None,
                })
            })
            .await;
            match tried {
                Ok(Ok(Some(lock))) => return Some(lock),
                Ok(Ok(None)) if began.elapsed() < EVICTOR_WAIT => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                _ => return None,
            }
        }
    }
}

/// The bytes of files mapped here under `dir` whose inodes are not among
/// `named`.
fn unnamed_held(dir: &Path, named: &HashSet<(u64, u64)>) -> u64 {
    crate::column::held_inodes_under(dir)
        .into_iter()
        .filter(|(inode, _)| !named.contains(inode))
        .map(|(_, bytes)| bytes)
        .sum()
}

/// What a pass came to.
#[derive(Debug)]
struct Made {
    /// What the folder holds after it, held files whose names are gone
    /// included.
    total: u64,
    /// Of that, what is held by a mapping and no longer named.
    unnamed: u64,
    evicted: u64,
    evicted_bytes: u64,
    fits: bool,
}

/// Walk `dir` and take entries away, as [`Budget::pass`] says.
fn make_room(
    dir: &Path,
    max: u64,
    need: u64,
    own: Option<&Path>,
    reads: &HashMap<PathBuf, SystemTime>,
) -> Made {
    let walked = walk(dir, own);
    let unnamed = unnamed_held(dir, &walked.inodes);
    let mut total = walked.bytes + unnamed;
    let headroom = max - max / 100 * HEADROOM_PERCENT;
    let mut ceiling = if need <= headroom { headroom } else { max };
    let mut made = Made {
        total,
        unnamed,
        evicted: 0,
        evicted_bytes: 0,
        fits: total.saturating_add(need) <= max,
    };
    let over = match need {
        0 => total > max,
        _ => total.saturating_add(need) > max,
    };
    if !over {
        return made;
    }
    // What cannot be taken away, and what is held that is not an entry: if
    // that and the write do not fit, taking every entry away would still
    // leave no room, and would only empty the cache.
    let held: HashSet<(u64, u64)> = crate::column::held_inodes_under(dir)
        .into_iter()
        .map(|(inode, _)| inode)
        .collect();
    let evictable: u64 = walked
        .entries
        .iter()
        .filter(|found| !held.contains(&found.inode))
        .map(|found| found.len)
        .sum();
    if total.saturating_sub(evictable).saturating_add(need) > max {
        return made;
    }
    let mut entries = walked.entries;
    entries.sort_by(|a, b| {
        let last = |found: &Found| {
            reads
                .get(&found.path)
                .copied()
                .map_or(found.modified, |read| read.max(found.modified))
        };
        last(a).cmp(&last(b)).then_with(|| a.path.cmp(&b.path))
    });
    for found in entries {
        if total.saturating_add(need) <= ceiling {
            break;
        }
        if held.contains(&found.inode) {
            continue;
        }
        match try_evict(&found) {
            Ok(freed) => {
                total = total.saturating_sub(freed);
                made.evicted += 1;
                made.evicted_bytes += freed;
            }
            // Held by another process, most likely: what it holds is not
            // known here, so the headroom may be out of reach, and the
            // pass takes what the write needs and no more, not every
            // entry there is in the hope of it.
            Err(Refused::Held) => ceiling = max,
            Err(Refused::Gone) => {}
        }
    }
    made.total = total;
    made.fits = total.saturating_add(need) <= max;
    made
}

/// Take the entry `found` away, if nothing holds it: how many bytes it
/// freed (none, if the file has another name still), or none at all if it
/// is held, or is not what was walked any longer.
///
/// The entry is opened for writing, which a lock of NFS's kind needs, and
/// locked exclusively, which a column mapped on it, in this process or
/// another, holds off with its shared one. The path is then checked to name
/// the file locked, and the entry renamed to a name that no read finds. A
/// put may have renamed another file over the path since the check: the
/// file moved is then looked at, and put back if it is not the one locked
/// (by a link, which never replaces, and removed from the tombstone name).
/// Only then is it unlinked.
fn try_evict(found: &Found) -> Result<u64, Refused> {
    let file = File::options()
        .read(true)
        .write(true)
        .open(&found.path)
        .map_err(|_| Refused::Gone)?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Err(Refused::Held),
        Err(_) => return Err(Refused::Gone),
    }
    let locked = file.metadata().map_err(|_| Refused::Gone)?;
    let (inode, links) = identity(&locked);
    let names = |path: &Path| std::fs::metadata(path).ok().map(|meta| identity(&meta).0);
    if inode != found.inode || names(&found.path) != Some(inode) {
        return Err(Refused::Gone);
    }
    let tombstone = found
        .path
        .with_extension(format!("{EVICTING_MARK}{}", uuid::Uuid::new_v4().simple()));
    std::fs::rename(&found.path, &tombstone).map_err(|_| Refused::Gone)?;
    if names(&tombstone) != Some(inode) {
        // A put's file, moved by mistake: back where it was, unless a newer
        // one has come since, which is then the cache's copy as it stands.
        let _ = std::fs::hard_link(&tombstone, &found.path);
        let _ = std::fs::remove_file(&tombstone);
        return Err(Refused::Gone);
    }
    crate::column::forget_summed(&found.path);
    std::fs::remove_file(&tombstone).map_err(|_| Refused::Gone)?;
    Ok(if links <= 1 { locked.len() } else { 0 })
}

/// Why an entry was not taken away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refused {
    /// Locked by a column mapped on it, in another process.
    Held,
    /// Not there, not the file that was walked, or not to be had.
    Gone,
}

/// [`try_evict`], for what it freed: none if it was refused.
#[cfg(test)]
fn evict(found: &Found) -> Option<u64> {
    try_evict(found).ok()
}

/// Whether, on the file system of `dir`, files may be locked as the cache's
/// budget needs: an exclusive lock that a second open of the file is then
/// refused a shared one by, and a shared lock that one is refused an
/// exclusive one by. A file system that has no locks, or whose locks do
/// nothing, would let the budget evict what is mapped.
pub(crate) fn locks_work_in(dir: &Path) -> std::result::Result<(), String> {
    let cannot = |why: String| {
        format!(
            "the cache directory {} is on a file system where files cannot be locked ({why}). \
             The cache's size limit (VELLEV_CACHE_MAX) needs locks to tell which cached files \
             are in use, and never to take one away from under a search. Put VELLEV_CACHE_DIR on \
             a local file system with locks (ext4, xfs, tmpfs), not on NFS, or a FUSE mount that \
             has none",
            dir.display()
        )
    };
    std::fs::create_dir_all(dir).map_err(|e| cannot(format!("the directory is not made: {e}")))?;
    let probe = dir.join(format!(".lockprobe-{}", uuid::Uuid::new_v4().simple()));
    let result = (|| {
        let open = || {
            File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&probe)
        };
        let (one, other) = (
            open().map_err(|e| e.to_string())?,
            open().map_err(|e| e.to_string())?,
        );
        one.try_lock()
            .map_err(|e| format!("an exclusive lock is refused: {e}"))?;
        match other.try_lock_shared() {
            Err(std::fs::TryLockError::WouldBlock) => {}
            Ok(()) => return Err("locks are given and do not hold".to_string()),
            Err(std::fs::TryLockError::Error(e)) => return Err(e.to_string()),
        }
        // Unlocked, not closed: a process forked meanwhile holds a copy of
        // the descriptor, and the lock with it, until it execs.
        one.unlock().map_err(|e| e.to_string())?;
        other
            .try_lock_shared()
            .map_err(|e| format!("a shared lock is refused: {e}"))?;
        let third = open().map_err(|e| e.to_string())?;
        match third.try_lock() {
            Err(std::fs::TryLockError::WouldBlock) => Ok(()),
            Ok(()) => Err("locks are given and do not hold".to_string()),
            Err(std::fs::TryLockError::Error(e)) => Err(e.to_string()),
        }
    })();
    let _ = std::fs::remove_file(&probe);
    result.map_err(cannot)
}

/// Each file a search maps is held open under its lock for as long as the
/// search holds it, so a node with many tenants needs many descriptors: the
/// soft limit is raised to the hard one, which is what a process may do.
/// The limit is logged either way; what is below the need is told by the
/// error of a file that cannot be opened.
pub(crate) fn raise_open_files_limit() {
    #[cfg(unix)]
    {
        use nix::sys::resource::{getrlimit, setrlimit, Resource};
        let Ok((soft, hard)) = getrlimit(Resource::RLIMIT_NOFILE) else {
            return;
        };
        let wanted = hard.min(1 << 20);
        let now = match soft < wanted && setrlimit(Resource::RLIMIT_NOFILE, wanted, hard).is_ok() {
            true => wanted,
            false => soft,
        };
        tracing::info!(
            open_files = now,
            "the cache holds a file open for each vectors file a search maps"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blobs::{Blobs, CachedBlobs, ObjectBlobs};
    use crate::column::Column;
    use crate::format::{CollectionId, Row};
    use bytes::Bytes;
    use object_store::memory::InMemory;
    use std::sync::Arc;
    use vellev_core::{Object, ObjectId};

    fn cached_in(dir: &Path, max: u64) -> CachedBlobs {
        let store = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        CachedBlobs::new(store, dir)
            .limited_to(CacheMax::Bytes(max))
            .unwrap()
    }

    /// What is in the folder, as a walk finds it.
    fn named_bytes(dir: &Path) -> u64 {
        walk(dir, None).bytes
    }

    fn file_of(len: usize) -> Bytes {
        Bytes::from(vec![7u8; len])
    }

    fn there(dir: &Path, key: &str) -> bool {
        dir.join(key).exists()
    }

    /// A vectors frame of about `rows` * 40 bytes, that a column maps.
    fn frame(rows: usize) -> Bytes {
        let mut rows: Vec<Row> = (0..rows)
            .map(|_| Row {
                collection: CollectionId(1),
                object: Object {
                    id: ObjectId::generate(),
                    properties: Default::default(),
                    vector: Some(vec![1.0; 8]),
                },
            })
            .collect();
        Column::taken_from(&mut rows).encode()
    }

    /// Reading through a cache five times its budget leaves it at or under
    /// the budget (DW-986, "done when").
    #[tokio::test]
    async fn a_read_through_of_five_times_the_budget_ends_at_or_under() {
        let dir = tempfile::tempdir().unwrap();
        let cached = cached_in(dir.path(), 10_000);
        for i in 0..50 {
            let key = format!("t/{i}/file");
            cached.put(&key, file_of(1_000)).await.unwrap();
            assert!(named_bytes(dir.path()) <= 10_000, "over after {key}");
        }
        assert!(named_bytes(dir.path()) <= 10_000);
        // Nothing is lost: what was evicted is on the store.
        assert_eq!(cached.get("t/0/file").await.unwrap().len(), 1_000);
        let stats = cached.cache_stats().unwrap();
        assert!(stats.evictions >= 30, "{stats:?}");
        assert_eq!(stats.budget_bytes, 10_000);
    }

    /// The entries read least recently go first, a read counting as much
    /// as a write.
    #[tokio::test]
    async fn the_entry_read_least_recently_is_evicted_first() {
        let dir = tempfile::tempdir().unwrap();
        let cached = cached_in(dir.path(), 5_000);
        for key in ["a", "b", "c", "d"] {
            cached.put(key, file_of(1_000)).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        cached.local("a").await.unwrap().unwrap();
        for key in ["e", "f"] {
            cached.put(key, file_of(1_000)).await.unwrap();
        }
        assert!(there(dir.path(), "a"), "a was read last");
        assert!(!there(dir.path(), "b") && !there(dir.path(), "c"));
        assert!(there(dir.path(), "f"));
    }

    /// An entry a column is mapped on is never evicted, whatever else comes.
    #[tokio::test]
    async fn an_entry_a_column_is_mapped_on_is_never_evicted() {
        let dir = tempfile::tempdir().unwrap();
        let size = frame(40).len() as u64;
        let cached = cached_in(dir.path(), size * 5 / 2);
        cached.put("held.vectors", frame(40)).await.unwrap();
        let path = cached.local("held.vectors").await.unwrap().unwrap().path;
        let column = Column::map("held.vectors", &path).unwrap();
        for i in 0..12 {
            cached
                .put(&format!("other/{i}"), file_of(size as usize))
                .await
                .unwrap();
        }
        assert!(there(dir.path(), "held.vectors"));
        assert!(named_bytes(dir.path()) <= size * 5 / 2);
        drop(column);
        // Let go, it is an entry like another: later ones take its room.
        for i in 12..24 {
            cached
                .put(&format!("other/{i}"), file_of(size as usize))
                .await
                .unwrap();
        }
        assert!(!there(dir.path(), "held.vectors"));
    }

    /// Two caches over one directory, as two processes are: the one's
    /// evictor is told by the lock of what the other maps.
    #[tokio::test]
    async fn what_a_column_maps_is_held_against_another_cache_on_the_same_directory() {
        let dir = tempfile::tempdir().unwrap();
        let size = frame(40).len() as u64;
        let (one, other) = (
            cached_in(dir.path(), size * 5 / 2),
            cached_in(dir.path(), size * 5 / 2),
        );
        one.put("held.vectors", frame(40)).await.unwrap();
        let path = one.local("held.vectors").await.unwrap().unwrap().path;
        let _column = Column::map("held.vectors", &path).unwrap();
        for i in 0..12 {
            other
                .put(&format!("other/{i}"), file_of(size as usize))
                .await
                .unwrap();
        }
        assert!(there(dir.path(), "held.vectors"));
    }

    /// A file larger than the whole budget is not copied, and the write is
    /// on the store all the same.
    #[tokio::test]
    async fn a_file_larger_than_the_budget_makes_no_copy() {
        let dir = tempfile::tempdir().unwrap();
        let cached = cached_in(dir.path(), 1_000);
        cached.put("big", file_of(5_000)).await.unwrap();
        assert!(!there(dir.path(), "big"));
        assert!(cached.local("big").await.unwrap().is_none());
        assert_eq!(cached.cache_stats().unwrap().writes_skipped, 1);
        assert_eq!(cached.get("big").await.unwrap().len(), 5_000);
        // Fetched, it is lent for as long as it is held and kept no longer.
        let lent = cached.fetch_local("big").await.unwrap().unwrap();
        assert!(lent.path.exists());
        assert!(!there(dir.path(), "big"));
        let path = lent.path.clone();
        drop(lent);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!path.exists(), "the lent file goes with the last holder");
    }

    /// Files part written and spills are owned by other things, and are not
    /// evicted, whatever the budget.
    #[tokio::test]
    async fn files_part_written_and_spills_are_never_evicted() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("t")).unwrap();
        let partial = dir.path().join("t/x.partial-0123456789abcdef");
        let spill = dir.path().join("t/y.spill");
        std::fs::write(&partial, file_of(1_000)).unwrap();
        std::fs::write(&spill, file_of(1_000)).unwrap();
        let cached = cached_in(dir.path(), 4_000);
        for i in 0..10 {
            cached.put(&format!("t/{i}"), file_of(1_000)).await.unwrap();
        }
        assert!(partial.exists() && spill.exists());
        assert!(
            cached.cache_stats().unwrap().evictions > 0,
            "nothing was evicted"
        );
    }

    /// Several writers at once, each a quarter of the budget: the folder is
    /// at or under it when they have all ended.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn writers_at_once_end_at_or_under_the_budget() {
        let dir = tempfile::tempdir().unwrap();
        let cached = Arc::new(cached_in(dir.path(), 8_000));
        let writers: Vec<_> = (0..8)
            .map(|w| {
                let cached = cached.clone();
                tokio::spawn(async move {
                    for i in 0..6 {
                        cached
                            .put(&format!("w{w}/{i}"), file_of(2_000))
                            .await
                            .unwrap();
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.await.unwrap();
        }
        assert!(
            cached.cache_stats().unwrap().evictions > 0,
            "nothing was evicted"
        );
        assert!(
            named_bytes(dir.path()) <= 8_000,
            "{}",
            named_bytes(dir.path())
        );
        assert_eq!(
            walk(dir.path(), None).entries.len() as u64 * 2_000,
            named_bytes(dir.path())
        );
    }

    /// A file with two names is counted once, and freed only when its last
    /// name goes.
    #[tokio::test]
    async fn a_file_with_two_names_is_counted_once_and_freed_with_its_last() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("one"), file_of(1_000)).unwrap();
        std::fs::hard_link(dir.path().join("one"), dir.path().join("two")).unwrap();
        let walked = walk(dir.path(), None);
        assert_eq!(walked.bytes, 1_000);
        let mut found = walked.entries;
        found.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(evict(&found[0]), Some(0), "another name keeps the bytes");
        assert!(!there(dir.path(), "one") && there(dir.path(), "two"));
        let walked = walk(dir.path(), None);
        assert_eq!(evict(&walked.entries[0]), Some(1_000));
        assert!(!there(dir.path(), "two"));
    }

    /// A file replaced while it is mapped is held by the mapping and not
    /// named: the walk does not see it, and what the budget counts does.
    #[tokio::test]
    async fn a_replaced_entry_that_is_mapped_is_counted_while_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let cached = cached_in(dir.path(), 1_000_000);
        cached.put("k.vectors", frame(40)).await.unwrap();
        let path = cached.local("k.vectors").await.unwrap().unwrap().path;
        let column = Column::map("k.vectors", &path).unwrap();
        let size = frame(40).len() as u64;
        cached.put("k.vectors", frame(41)).await.unwrap();
        let walked = walk(dir.path(), None);
        assert_eq!(unnamed_held(dir.path(), &walked.inodes), size);
        drop(column);
        assert_eq!(unnamed_held(dir.path(), &walk(dir.path(), None).inodes), 0);
    }

    /// An entry gone between `local()` and the map is not a column: the
    /// caller reads it again.
    #[tokio::test]
    async fn an_entry_evicted_between_local_and_the_map_is_not_mapped() {
        let dir = tempfile::tempdir().unwrap();
        let cached = cached_in(dir.path(), 10_000);
        cached.put("k.vectors", frame(40)).await.unwrap();
        let path = cached.local("k.vectors").await.unwrap().unwrap().path;
        let found = walk(dir.path(), None).entries.pop().unwrap();
        assert!(evict(&found).is_some());
        assert!(Column::map("k.vectors", &path).is_err());
    }

    /// A process other than this holds an entry: the lock keeps this one's
    /// evictor off it until that process ends.
    #[test]
    fn what_another_process_maps_is_not_evicted_until_that_process_ends() {
        use std::io::{BufRead, Write};
        if let Ok(path) = std::env::var("DW986_HOLD") {
            let column = Column::map("k.vectors", Path::new(&path)).unwrap();
            println!("held");
            let _ = std::io::stdout().flush();
            let mut ended = String::new();
            let _ = std::io::stdin().lock().read_line(&mut ended);
            drop(column);
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("k.vectors");
        std::fs::write(&path, frame(40)).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "budget::tests::what_another_process_maps_is_not_evicted_until_that_process_ends",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("DW986_HOLD", &path)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut out = std::io::BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        while !line.contains("held") {
            line.clear();
            assert!(
                out.read_line(&mut line).unwrap() > 0,
                "the child held nothing"
            );
        }
        let found = walk(dir.path(), None).entries.pop().unwrap();
        assert_eq!(evict(&found), None, "evicted from under another process");
        assert!(path.exists());
        writeln!(child.stdin.take().unwrap()).unwrap();
        child.wait().unwrap();
        assert!(evict(&found).is_some(), "not evicted once it has ended");
    }

    /// A node restarted on a folder far over its budget (the cache of an
    /// unbounded node, the setting made smaller) is brought under it by the
    /// first thing it does, not once it has itself written the budget.
    #[tokio::test]
    async fn a_folder_already_over_its_budget_is_brought_under_it_by_the_first_write() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..20 {
            std::fs::write(dir.path().join(format!("old-{i}")), file_of(1_000)).unwrap();
        }
        let cached = cached_in(dir.path(), 5_000);
        cached.put("new", file_of(100)).await.unwrap();
        assert!(
            named_bytes(dir.path()) <= 5_000,
            "{}",
            named_bytes(dir.path())
        );
        assert!(there(dir.path(), "new"));
    }

    /// Reading through `get` and `fetch_local`, which is how a cache is
    /// filled in use, ends at or under the budget as writing does.
    #[tokio::test]
    async fn a_read_through_by_get_and_by_fetch_ends_at_or_under_the_budget() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        for i in 0..40 {
            store.put(&format!("t/{i}"), file_of(1_000)).await.unwrap();
        }
        let cached = CachedBlobs::new(store, dir.path())
            .limited_to(CacheMax::Bytes(8_000))
            .unwrap();
        for i in 0..20 {
            assert_eq!(cached.get(&format!("t/{i}")).await.unwrap().len(), 1_000);
            assert!(named_bytes(dir.path()) <= 8_000, "get {i}");
        }
        for i in 20..40 {
            let local = cached
                .fetch_local(&format!("t/{i}"))
                .await
                .unwrap()
                .unwrap();
            assert!(local.path.exists());
            drop(local);
            assert!(named_bytes(dir.path()) <= 8_000, "fetch {i}");
        }
        assert!(cached.cache_stats().unwrap().evictions > 0);
    }

    /// A write that is not copied takes away the copy it would have
    /// replaced: the store holds other bytes now. Here the new bytes are
    /// more than the whole budget, so that nothing is evicted to make room
    /// and no eviction can be what removes the old copy.
    #[tokio::test]
    async fn a_write_that_is_not_copied_leaves_no_copy_of_the_bytes_it_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let cached = cached_in(dir.path(), 5_000);
        cached.put("new", file_of(100)).await.unwrap();
        assert!(there(dir.path(), "new"));
        cached.put("new", file_of(9_000)).await.unwrap();
        assert!(
            !there(dir.path(), "new"),
            "a copy of bytes the store no longer holds"
        );
        assert_eq!(cached.cache_stats().unwrap().evictions, 0);
        assert_eq!(cached.get("new").await.unwrap().len(), 9_000);
    }

    /// A node's first start has no cache directory yet: a share of its disk
    /// is worked out all the same.
    #[test]
    fn a_cache_directory_not_made_yet_is_made_and_a_share_of_its_disk_taken() {
        let dir = tempfile::tempdir().unwrap();
        let there_not = dir.path().join("not/yet/there");
        let store = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
        let cached = CachedBlobs::new(store, &there_not)
            .limited_to(CacheMax::Share(50.0))
            .unwrap();
        assert!(there_not.is_dir());
        assert!(cached.cache_stats().unwrap().budget_bytes > 0);
    }

    /// Where what cannot be taken away already leaves no room, nothing that
    /// can is taken away for nothing.
    #[tokio::test]
    async fn nothing_is_evicted_for_a_write_that_could_not_fit_anyway() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("x.partial-0123456789abcdef"),
            file_of(6_000),
        )
        .unwrap();
        let cached = cached_in(dir.path(), 10_000);
        for i in 0..3 {
            cached
                .put(&format!("keep-{i}"), file_of(1_000))
                .await
                .unwrap();
        }
        cached.put("big", file_of(5_000)).await.unwrap();
        assert!(!there(dir.path(), "big"));
        for i in 0..3 {
            assert!(
                there(dir.path(), &format!("keep-{i}")),
                "keep-{i} evicted for nothing"
            );
        }
        assert_eq!(cached.cache_stats().unwrap().evictions, 0);
    }

    /// What was installed while a walk was under way, which it may not have
    /// seen, is added to what it found.
    #[test]
    fn what_was_installed_while_a_walk_was_under_way_is_not_forgotten_by_it() {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(dir.path().to_path_buf(), CacheMax::Bytes(100), 100);
        let before = budget.landed_total();
        budget.landed(20);
        budget.walked(70, before);
        assert_eq!(budget.estimate.load(Ordering::SeqCst), 90);
        // And one made before it began is in what it found.
        let before = budget.landed_total();
        budget.walked(70, before);
        assert_eq!(budget.estimate.load(Ordering::SeqCst), 70);
    }

    #[test]
    fn a_size_that_is_no_cache_is_refused_as_a_slip_of_the_hand() {
        for slip in ["1", "100", "1KB", "0.5MiB", "1000000"] {
            let error = CacheMax::parse(slip).unwrap_err();
            assert!(error.contains("1 MiB"), "{slip}: {error}");
        }
        assert!(CacheMax::parse("1MiB").is_ok());
    }

    /// What a mapping holds is not taken for room that can be made: with
    /// the rest of the folder held, the entries not held are left be for a
    /// write that could not fit whatever they were.
    #[tokio::test]
    async fn entries_are_not_evicted_for_a_write_that_what_is_held_leaves_no_room_for() {
        let dir = tempfile::tempdir().unwrap();
        let size = frame(40).len() as u64;
        let cached = cached_in(dir.path(), size * 6);
        let mut held = Vec::new();
        for i in 0..4 {
            let key = format!("held-{i}.vectors");
            cached.put(&key, frame(40)).await.unwrap();
            let path = cached.local(&key).await.unwrap().unwrap().path;
            held.push(Column::map(&key, &path).unwrap());
        }
        cached.put("loose", file_of(size as usize)).await.unwrap();
        cached.put("big", file_of(size as usize * 3)).await.unwrap();
        assert!(!there(dir.path(), "big"));
        assert!(there(dir.path(), "loose"), "evicted for nothing");
        assert_eq!(cached.cache_stats().unwrap().evictions, 0);
    }

    /// A write that cannot be made room for does not stop those that can.
    #[tokio::test]
    async fn a_write_that_cannot_fit_does_not_stop_a_small_one_that_can() {
        let dir = tempfile::tempdir().unwrap();
        let size = frame(40).len() as u64;
        let cached = cached_in(dir.path(), size * 10);
        let mut held = Vec::new();
        for i in 0..4 {
            let key = format!("held-{i}.vectors");
            cached.put(&key, frame(40)).await.unwrap();
            let path = cached.local(&key).await.unwrap().unwrap().path;
            held.push(Column::map(&key, &path).unwrap());
        }
        for i in 0..5 {
            cached
                .put(&format!("loose-{i}"), file_of(size as usize))
                .await
                .unwrap();
        }
        cached.put("big", file_of(size as usize * 7)).await.unwrap();
        assert!(!there(dir.path(), "big"));
        cached
            .put("small", file_of(size as usize * 2))
            .await
            .unwrap();
        assert!(
            there(dir.path(), "small"),
            "skipped for the back-off of another's"
        );
    }

    /// A walk that is old is made again only when the folder is nearly full:
    /// an almost empty cache does not stop its writers for a walk.
    #[test]
    fn an_old_walk_is_made_again_only_where_the_folder_is_nearly_full() {
        let dir = tempfile::tempdir().unwrap();
        let mut budget = Budget::new(dir.path().to_path_buf(), CacheMax::Bytes(100), 100);
        assert!(!budget.fits(1), "no walk yet");
        budget.good_for = Duration::ZERO;
        budget.walked(10, budget.landed_total());
        assert!(budget.fits(1), "an old walk of a nearly empty folder");
        budget.walked(80, budget.landed_total());
        assert!(!budget.fits(1), "an old walk of a nearly full one");
    }

    /// Entries read through `get` are read as much as those read by `local`.
    /// (Whole files, as a hit is a checked one: bytes that are no frame are
    /// dropped as damaged by a `get` and put again.)
    #[tokio::test]
    async fn an_entry_read_by_get_is_read_as_much_as_one_read_by_local() {
        let dir = tempfile::tempdir().unwrap();
        let size = frame(40).len() as u64;
        let cached = cached_in(dir.path(), size * 5 + 10);
        for key in ["a", "b", "c", "d"] {
            cached
                .put(&format!("{key}.vectors"), frame(40))
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        cached.get("a.vectors").await.unwrap();
        assert_eq!(cached.cache_stats().unwrap().writes_skipped, 0);
        for key in ["e", "f"] {
            cached
                .put(&format!("{key}.vectors"), frame(40))
                .await
                .unwrap();
        }
        assert!(
            there(dir.path(), "a.vectors"),
            "read by get last, evicted first"
        );
        assert!(!there(dir.path(), "b.vectors") && !there(dir.path(), "c.vectors"));
    }

    /// A pass is not given up with the caller that asked for it, nor with
    /// any bound of the disk's: it ends, with the folder under its limit and
    /// what it found noted, whoever stopped waiting.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_ends_and_says_what_it_found_though_the_caller_stops_waiting() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..4_000 {
            std::fs::write(dir.path().join(format!("f{i}")), file_of(100)).unwrap();
        }
        let budget = Arc::new(Budget::new(
            dir.path().to_path_buf(),
            CacheMax::Bytes(100_000),
            100_000,
        ));
        let asked = tokio::time::timeout(Duration::from_micros(1), budget.room_for(10, None)).await;
        let until = Instant::now() + Duration::from_secs(30);
        while budget.walked_at.lock().unwrap().is_none() && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            budget.walked_at.lock().unwrap().is_some(),
            "no walk noted ({asked:?})"
        );
        assert!(
            named_bytes(dir.path()) <= 100_000,
            "{}",
            named_bytes(dir.path())
        );
        assert!(budget.stats().evictions > 0);
    }

    /// A pass that lost the folder's lock to another process, which is
    /// walking, backs off for as long as it waited and not as long as for
    /// a folder with nothing to take away.
    #[test]
    fn a_back_off_lasts_as_long_as_it_was_told() {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(dir.path().to_path_buf(), CacheMax::Bytes(100), 100);
        budget.lock_busy_for(Duration::from_millis(50));
        assert!(budget.backed_off(1));
        std::thread::sleep(Duration::from_millis(120));
        assert!(!budget.backed_off(1));
    }

    #[test]
    fn a_share_of_a_disk_that_comes_to_no_cache_is_refused_as_a_size_is() {
        let error = CacheMax::Share(0.000_000_01)
            .resolve(Path::new("/tmp"))
            .unwrap_err();
        assert!(error.contains("1 MiB"), "{error}");
    }

    /// A back-off for the folder's lock is of its own: it neither replaces
    /// the back-off for a size, nor is it hidden by one.
    #[test]
    fn a_back_off_is_not_cut_short_by_a_shorter_one() {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(dir.path().to_path_buf(), CacheMax::Bytes(100), 100);
        budget.back_off(50);
        budget.lock_busy_for(Duration::from_millis(10));
        std::thread::sleep(Duration::from_millis(60));
        assert!(budget.backed_off(60), "the long back-off was replaced");
        assert!(
            !budget.backed_off(10),
            "and the small one was not meant to be stopped"
        );
        budget.lock_busy_for(Duration::from_secs(5));
        assert!(
            budget.backed_off(10),
            "a write of any size waits for the lock"
        );
    }

    /// A refusal that is not a lock another process holds (the file gone,
    /// another one renamed over it) is told from one that is, so that only
    /// the lock gives up the headroom.
    #[test]
    fn a_refusal_by_a_lock_is_told_from_an_entry_that_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["held", "gone"] {
            std::fs::write(dir.path().join(name), vec![0u8; 1_000]).unwrap();
        }
        let found = walk(dir.path(), None).entries;
        let of = |name: &str| found.iter().find(|f| f.path.ends_with(name)).unwrap();
        let other = File::options()
            .read(true)
            .write(true)
            .open(dir.path().join("held"))
            .unwrap();
        other.try_lock_shared().unwrap();
        assert_eq!(try_evict(of("held")), Err(Refused::Held));
        std::fs::remove_file(dir.path().join("gone")).unwrap();
        assert_eq!(try_evict(of("gone")), Err(Refused::Gone));
    }

    /// Until the folder has been walked once, a write does not wait on the
    /// walk for more than a moment: a node restarted over a large cache is
    /// not stalled by it, its copies are skipped until the walk has ended.
    #[tokio::test]
    async fn before_the_first_walk_ends_a_write_does_not_wait_for_it() {
        let dir = tempfile::tempdir().unwrap();
        let budget = Arc::new(Budget::new(
            dir.path().to_path_buf(),
            CacheMax::Bytes(100_000),
            100_000,
        ));
        let _walking = budget.passing.clone().lock_owned().await;
        let began = Instant::now();
        let room = budget.room_for(10, None).await;
        assert!(room.is_none());
        assert!(
            began.elapsed() < Duration::from_secs(5),
            "{:?}",
            began.elapsed()
        );
        // Those after it do not each wait for the walk as long.
        let began = Instant::now();
        assert!(budget.room_for(10, None).await.is_none());
        assert!(
            began.elapsed() < FIRST_WALK_WAIT / 2,
            "{:?}",
            began.elapsed()
        );
        let began = Instant::now();
        budget.settle().await;
        assert!(
            began.elapsed() < FIRST_WALK_WAIT / 2,
            "{:?}",
            began.elapsed()
        );
    }

    /// Entries another process holds are refused by the lock, and the pass
    /// then takes no more than the write needs, not as far as the headroom
    /// it would leave were they not there: a cache another process maps
    /// most of is not emptied of the rest.
    #[test]
    fn a_pass_that_is_refused_by_locks_takes_only_what_the_write_needs() {
        let dir = tempfile::tempdir().unwrap();
        let size = 1_000usize;
        let long_ago = SystemTime::now() - Duration::from_secs(1_000);
        let mut others = Vec::new();
        for i in 0..10 {
            let path = dir.path().join(format!("f{i}"));
            std::fs::write(&path, vec![0u8; size]).unwrap();
            let file = File::options().read(true).write(true).open(&path).unwrap();
            file.set_modified(long_ago + Duration::from_secs(i))
                .unwrap();
            if i < 8 {
                file.try_lock_shared().unwrap();
                others.push(file);
            }
        }
        let made = make_room(dir.path(), 10_000, 500, None, &HashMap::new());
        assert!(made.fits);
        assert_eq!(made.evicted, 1, "{} taken", made.evicted);
        assert!(
            dir.path().join("f9").exists(),
            "the newest was taken for headroom"
        );
        drop(others);
    }

    #[test]
    fn the_setting_is_bytes_a_size_or_a_share_and_never_unlimited() {
        assert_eq!(CacheMax::parse("50%"), Ok(CacheMax::Share(50.0)));
        assert_eq!(CacheMax::parse(" 12.5 % "), Ok(CacheMax::Share(12.5)));
        assert_eq!(CacheMax::parse("1048576"), Ok(CacheMax::Bytes(1_048_576)));
        assert_eq!(CacheMax::parse("64GiB"), Ok(CacheMax::Bytes(64 << 30)));
        assert_eq!(CacheMax::parse("500MB"), Ok(CacheMax::Bytes(500_000_000)));
        assert_eq!(CacheMax::parse("2 tib"), Ok(CacheMax::Bytes(2 << 40)));
        for wrong in [
            "",
            "0",
            "0%",
            "101%",
            "-1",
            "-5%",
            "unlimited",
            "none",
            "12xb",
            "GiB",
            "%",
        ] {
            let error = CacheMax::parse(wrong).unwrap_err();
            assert!(
                error.contains("not a size for the cache"),
                "{wrong}: {error}"
            );
        }
        let share = CacheMax::Share(50.0).resolve(Path::new("/tmp")).unwrap();
        let (_, size) = crate::blobs::disk_room(Path::new("/tmp")).unwrap();
        assert_eq!(share, size / 2);
    }

    #[test]
    fn a_share_of_a_disk_that_cannot_be_read_says_so_and_what_to_set() {
        let error = CacheMax::Share(50.0)
            .resolve(Path::new("/this/is/not/there"))
            .unwrap_err();
        assert!(error.contains("VELLEV_CACHE_MAX"), "{error}");
    }

    #[test]
    fn the_lock_probe_passes_where_locks_work_and_names_the_cure_where_it_cannot_run() {
        let dir = tempfile::tempdir().unwrap();
        locks_work_in(dir.path()).unwrap();
        assert!(
            std::fs::read_dir(dir.path()).unwrap().next().is_none(),
            "the probe is left"
        );
        let file = dir.path().join("a-file");
        std::fs::write(&file, b"x").unwrap();
        let error = locks_work_in(&file.join("under")).unwrap_err();
        assert!(
            error.contains("VELLEV_CACHE_DIR") && error.contains("locked"),
            "{error}"
        );
    }
}
