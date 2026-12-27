//! What a node remembers of backup records between passes (DW-1005): of
//! each, what pruning needs of it, so that a pass reads only the records it
//! does not know. A tenant is listed afresh every pass, and what is
//! remembered of a record is used only while the listing shows it as it was.
//!
//! A record is remembered only if it proved itself: the ETag the listing
//! gave it is the MD5 of the bytes read, so that any other contents are
//! listed under another ETag. A store whose ETags are something else, and a
//! record put in parts, are read every pass, as all were before.
//!
//! Between passes what is remembered takes at most what the node gives it,
//! and a tenant that does not fit is read whole every pass. The limit is on
//! what is kept: while a pass over a tenant runs, what it knows of all that
//! tenant's records is held, whatever its size, and is not counted.
//! Remembering is nothing a pass needs: forgetting only costs reads.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use chrono::{DateTime, Utc};
use md5::{Digest, Md5};
use vellev_core::TenantId;

use crate::backups::Backup;
use crate::blobs::Listed;

/// The most that is kept between passes on a node, whatever its memory budget.
const MOST_BYTES: usize = 64 * 1024 * 1024;
/// The share of a node's memory budget that may be remembered: one part in
/// this many.
const OF_BUDGET: usize = 16;
/// About what a record costs besides the letters of its key and ETag and the
/// numbers of its files: its place in a tree whose nodes may be under half
/// full, and what the allocator adds to each of its three blocks.
const RECORD: usize = 320;
/// About what a file's name costs besides its letters: it is held once, and
/// pointed to from a list and from a map, which may be under half full.
const NAME: usize = 112;
/// About what a tenant costs however few its records: the first node of its
/// tree, and its place among the tenants.
const TENANT: usize = 2048;

/// What a listing shows of a record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Tag {
    modified: DateTime<Utc>,
    etag: Option<String>,
    size: u64,
}

impl Tag {
    pub(crate) fn of(listed: &Listed) -> Self {
        Self {
            modified: listed.modified,
            etag: listed.etag.clone(),
            size: listed.size,
        }
    }

    /// Whether the ETag is the MD5 of `bytes`, quoted or not.
    pub(crate) fn proves(&self, bytes: &[u8]) -> bool {
        let md5 = format!("{:x}", Md5::digest(bytes));
        self.etag
            .as_deref()
            .is_some_and(|etag| etag.trim_matches('"').eq_ignore_ascii_case(&md5))
    }
}

/// What pruning needs of a record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Summary {
    pub(crate) taken_at: DateTime<Utc>,
    pub(crate) partial: bool,
    pub(crate) holds_data: bool,
    /// The files it lists, by their numbers in [`Names`].
    pub(crate) files: Vec<u32>,
}

impl Summary {
    pub(crate) fn of(backup: &Backup, names: &mut Names) -> Self {
        let mut files: Vec<u32> = backup.files().map(|file| names.number(file)).collect();
        files.shrink_to_fit();
        Self {
            taken_at: backup.taken_at,
            partial: backup.partial,
            holds_data: backup.holds_data(),
            files,
        }
    }
}

/// The names of the files a tenant's records list, each held once.
#[derive(Debug, Default)]
pub(crate) struct Names {
    all: Vec<Arc<str>>,
    numbers: HashMap<Arc<str>, u32>,
}

impl Names {
    fn number(&mut self, name: &str) -> u32 {
        if let Some(number) = self.numbers.get(name) {
            return *number;
        }
        let number = u32::try_from(self.all.len()).expect("fewer names than u32 holds");
        let name: Arc<str> = name.into();
        self.all.push(name.clone());
        self.numbers.insert(name, number);
        number
    }

    pub(crate) fn name(&self, number: u32) -> &str {
        &self.all[number as usize]
    }
}

/// What is remembered of one tenant's records.
#[derive(Debug, Default)]
pub(crate) struct Memory {
    pub(crate) names: Names,
    /// The records that proved themselves, by key.
    pub(crate) records: BTreeMap<String, (Tag, Summary)>,
}

impl Memory {
    /// Keep the names the records kept list, and no other.
    fn compact(&mut self) {
        let old = std::mem::take(&mut self.names);
        for (_, summary) in self.records.values_mut() {
            for file in &mut summary.files {
                *file = self.names.number(old.name(*file));
            }
        }
        self.names.all.shrink_to_fit();
    }

    /// About how many bytes it takes.
    fn bytes(&self) -> usize {
        let names = self.names.all.iter().map(|name| name.len() + NAME);
        let records = self.records.iter().map(|(key, (tag, summary))| {
            let etag = tag.etag.as_ref().map_or(0, String::len);
            RECORD + key.len() + etag + summary.files.len() * std::mem::size_of::<u32>()
        });
        TENANT + names.sum::<usize>() + records.sum::<usize>()
    }
}

/// Why a pass deleted nothing. A record gone is counted whether or not the
/// pass had anything to delete, as it stops before it knows; the others only
/// when it had.
#[derive(Debug, Clone, Copy)]
pub(crate) enum HeldBack {
    /// A record listed was gone when read.
    Gone,
    /// A record always kept no longer read as it was remembered.
    Differed,
    /// The records listed changed while the pass ran.
    Listing,
}

/// What has been remembered and not, since the node started.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    /// Passes that deleted nothing as a record was gone when read.
    pub held_back_gone: u64,
    /// Passes that deleted nothing as a record read otherwise than before.
    pub held_back_differed: u64,
    /// Passes that deleted nothing as the records changed while they ran.
    pub held_back_listing: u64,
    /// Times a tenant's records were not kept, for want of room.
    pub unfit: u64,
    /// Records read and not remembered, their ETag not being their MD5.
    pub unproven: u64,
    /// About what is remembered now, in bytes.
    pub bytes: usize,
}

/// A tenant, and where its records lie.
type Of = (TenantId, String);

#[derive(Debug)]
struct Shared {
    most: usize,
    kept: Mutex<HashMap<Of, (usize, Memory)>>,
    gone: AtomicU64,
    differed: AtomicU64,
    listing: AtomicU64,
    unfit: AtomicU64,
    unproven: AtomicU64,
}

/// What one node remembers, shared by every [`crate::backups::Backups`]
/// given it.
#[derive(Debug, Clone)]
pub struct Summaries(Arc<Shared>);

impl Default for Summaries {
    fn default() -> Self {
        Self::new(MOST_BYTES)
    }
}

impl Summaries {
    /// Keeping at most about `most` bytes between passes.
    pub fn new(most: usize) -> Self {
        Self(Arc::new(Shared {
            most,
            kept: Mutex::default(),
            gone: AtomicU64::new(0),
            differed: AtomicU64::new(0),
            listing: AtomicU64::new(0),
            unfit: AtomicU64::new(0),
            unproven: AtomicU64::new(0),
        }))
    }

    /// For a node with this memory budget, if it has one.
    pub fn within(budget: Option<usize>) -> Self {
        Self::new(budget.map_or(MOST_BYTES, |budget| (budget / OF_BUDGET).min(MOST_BYTES)))
    }

    fn kept(&self) -> MutexGuard<'_, HashMap<Of, (usize, Memory)>> {
        // What a panic left half made is at worst forgotten or read again.
        self.0.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn counts(&self) -> Counts {
        let read = |count: &AtomicU64| count.load(Ordering::Relaxed);
        Counts {
            held_back_gone: read(&self.0.gone),
            held_back_differed: read(&self.0.differed),
            held_back_listing: read(&self.0.listing),
            unfit: read(&self.0.unfit),
            unproven: read(&self.0.unproven),
            bytes: self.bytes(),
        }
    }

    /// About how many bytes are remembered now.
    pub fn bytes(&self) -> usize {
        self.kept().values().map(|(bytes, _)| bytes).sum()
    }

    /// Forget every tenant `keep` does not say yes to.
    pub fn retain(&self, keep: impl Fn(&TenantId) -> bool) {
        self.kept().retain(|(tenant, _), _| keep(tenant));
    }

    /// Forget everything, to make room for what the node needs more.
    pub fn drop_all(&self) {
        let dropped = std::mem::take(&mut *self.kept());
        if !dropped.is_empty() {
            let tenants = dropped.len() as u64;
            self.0.unfit.fetch_add(tenants, Ordering::Relaxed);
            tracing::info!(
                tenants,
                "what was remembered of backup records was dropped for the memory budget"
            );
        }
    }

    /// What is remembered of `tenant`'s records under `under`, for a pass to
    /// use and give back.
    pub(crate) fn take(&self, tenant: &TenantId, under: &str) -> Memory {
        let of = (tenant.clone(), under.to_string());
        let kept = self.kept().remove(&of);
        kept.map(|(_, memory)| memory).unwrap_or_default()
    }

    /// Keep `memory` for the next pass, if there is room for it. It has been
    /// held whole by the pass that gives it back, room or not.
    pub(crate) fn put(&self, tenant: &TenantId, under: String, mut memory: Memory) {
        // What lies under another path is of a tenant of this name that has
        // gone since, and would only take up room.
        self.kept()
            .retain(|(of, other), _| of != tenant || *other == under);
        if memory.records.is_empty() {
            return;
        }
        memory.compact();
        let bytes = memory.bytes();
        let mut kept = self.kept();
        let others: usize = kept.values().map(|(bytes, _)| bytes).sum();
        if others.saturating_add(bytes) > self.0.most {
            self.0.unfit.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                %tenant,
                bytes,
                "no room to remember a tenant's backup records; they are all read every pass"
            );
            return;
        }
        kept.insert((tenant.clone(), under), (bytes, memory));
    }

    pub(crate) fn held_back(&self, why: HeldBack) {
        let count = match why {
            HeldBack::Gone => &self.0.gone,
            HeldBack::Differed => &self.0.differed,
            HeldBack::Listing => &self.0.listing,
        };
        count.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn unproven(&self, records: usize) {
        self.0.unproven.fetch_add(records as u64, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag(etag: Option<&str>) -> Tag {
        Tag {
            modified: DateTime::<Utc>::default(),
            etag: etag.map(str::to_string),
            size: 3,
        }
    }

    #[test]
    fn only_the_md5_of_the_bytes_proves_them() {
        const ABC: &str = "900150983cd24fb0d6963f7d28e17f72";
        assert!(tag(Some(ABC)).proves(b"abc"));
        assert!(tag(Some(&format!("\"{}\"", ABC.to_uppercase()))).proves(b"abc"));
        assert!(!tag(Some(&format!("\"{ABC}-2\""))).proves(b"abc"));
        assert!(!tag(Some(ABC)).proves(b"abd"));
        assert!(!tag(Some("1a-5f-3")).proves(b"abc"));
        assert!(!tag(None).proves(b"abc"));
    }

    fn one_record() -> Memory {
        let summary = Summary {
            taken_at: DateTime::<Utc>::default(),
            partial: false,
            holds_data: true,
            files: Vec::new(),
        };
        let mut memory = Memory::default();
        memory
            .records
            .insert("key".to_string(), (tag(None), summary));
        memory
    }

    #[test]
    fn a_tenant_made_again_leaves_nothing_of_the_one_before() {
        let tenant = TenantId::new("acme").unwrap();
        let other = TenantId::new("beta").unwrap();
        let summaries = Summaries::default();
        summaries.put(&other, "other".to_string(), one_record());
        let others = summaries.bytes();
        summaries.put(&tenant, "before".to_string(), one_record());
        let both = summaries.bytes();

        summaries.put(&tenant, "after".to_string(), one_record());
        assert_eq!(summaries.bytes(), both);
        assert!(summaries.take(&tenant, "before").records.is_empty());

        // Nor when there is nothing of the new one to keep.
        summaries.put(&tenant, "again".to_string(), Memory::default());
        assert_eq!(summaries.bytes(), others);
    }

    #[test]
    fn what_a_node_may_keep_is_a_sixteenth_of_its_budget_and_no_more_than_the_most() {
        let most = |budget| Summaries::within(budget).0.most;
        assert_eq!(most(None), MOST_BYTES);
        assert_eq!(most(Some(32 * 1024 * 1024)), 2 * 1024 * 1024);
        assert_eq!(most(Some(usize::MAX)), MOST_BYTES);
    }

    #[test]
    fn a_second_tenant_there_is_no_room_for_is_not_kept() {
        let first = TenantId::new("acme").unwrap();
        let second = TenantId::new("beta").unwrap();
        let one = {
            let summaries = Summaries::default();
            summaries.put(&first, "first".to_string(), one_record());
            summaries.bytes()
        };
        // Room for one of them exactly.
        let summaries = Summaries::within(Some(one * OF_BUDGET));
        summaries.put(&first, "first".to_string(), one_record());
        summaries.put(&second, "second".to_string(), one_record());
        assert_eq!(summaries.bytes(), one);
        assert_eq!(summaries.counts().unfit, 1);
        assert!(summaries.take(&second, "second").records.is_empty());
        assert!(!summaries.take(&first, "first").records.is_empty());
    }
}
