//! What a backup that leaves collections out holds (DW-1125): no more than
//! the places files are copied in may hold between them (DW-1123), however
//! large the segment. A binary of its own, as the count is the whole
//! process's.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::AtomicU16;

use common::*;
use vellev_storage::backups::{Backups, Held, Owner, COPIES_AT_ONCE};
use vellev_storage::coordinator::{Clock, Restore};
use vellev_storage::Transfers;

struct Counting {
    now: AtomicUsize,
    peak: AtomicUsize,
}

impl Counting {
    fn added(&self, size: usize) {
        let now = self.now.fetch_add(size, Ordering::SeqCst) + size;
        self.peak.fetch_max(now, Ordering::SeqCst);
    }
}

// SAFETY: every call is the system allocator's, counted on the way.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            self.added(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        self.now.fetch_sub(layout.size(), Ordering::SeqCst);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(ptr, layout, new_size) };
        if !moved.is_null() {
            // Both are held while the old is copied into the new.
            self.added(new_size);
            self.now.fetch_sub(layout.size(), Ordering::SeqCst);
        }
        moved
    }
}

#[global_allocator]
static COUNTING: Counting = Counting {
    now: AtomicUsize::new(0),
    peak: AtomicUsize::new(0),
};

const ROWS: u32 = 4_000;
/// One row in this many is of the collection left out.
const LEFT_OUT_EVERY: u32 = 4;
const TEXT: usize = 40 * 1024;
const DIMENSIONS: usize = 4_096;

struct Holding;

#[async_trait]
impl Held for Holding {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(true)
    }
    fn still(&self) -> bool {
        true
    }
}

fn on_disk(dir: &std::path::Path) -> Arc<dyn Blobs> {
    let local = object_store::local::LocalFileSystem::new_with_prefix(dir).unwrap();
    Arc::new(ObjectBlobs::on_disk(Arc::new(local), dir))
}

fn wide(collection: &str, backup: bool) -> Mutation {
    let mut wide = schema(collection);
    wide.backup = backup;
    wide.properties = vec![Property::new("body", DataType::Text)];
    wide.embedding.dimensions = DIMENSIONS as u32;
    Mutation::CreateCollection(Box::new(wide))
}

fn collection_of(row: u32) -> &'static str {
    match row % LEFT_OUT_EVERY {
        0 => "code",
        _ => "notes",
    }
}

fn row_id(row: u32) -> ObjectId {
    ObjectId(uuid::Uuid::from_u128(u128::from(row)))
}

fn text(row: u32) -> String {
    let mut text = format!("{row}:");
    text.extend(std::iter::repeat_n('x', TEXT));
    text
}

fn vector(row: u32) -> Vec<f32> {
    (0..DIMENSIONS)
        .map(|at| (row as usize + at) as f32)
        .collect()
}

fn upsert_wide(row: u32) -> Mutation {
    Mutation::Upsert {
        collection: name(collection_of(row)),
        id: row_id(row),
        properties: json!({ "body": text(row) }).as_object().unwrap().clone(),
        vector: Some(vector(row)),
        only_if_version: None,
    }
}

#[tokio::test]
async fn a_backup_leaving_a_collection_out_holds_no_more_than_the_places_do() {
    let (tenant, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut cluster = Cluster::new().await;
    cluster.blobs = on_disk(tenant.path());
    let writer = cluster
        .writer()
        .await
        .writing_format(Arc::new(AtomicU16::new(format::FORMAT_VERSION)));
    writer
        .commit(vec![wide("notes", true), wide("code", false)])
        .await
        .unwrap();
    for from in (0..ROWS).step_by(200) {
        let rows = (from..ROWS.min(from + 200)).map(upsert_wide).collect();
        writer.commit(rows).await.unwrap();
    }
    writer.flush().await.unwrap();

    let identity = cluster.coordinator.identity(&cluster.key.tenant).await;
    let id = cluster.coordinator.cluster().await.unwrap();
    let owner = Owner::new(&cluster.key.tenant, identity.unwrap().unwrap(), id);
    let backups_store = on_disk(store.path());
    let backups = Backups::new(backups_store.clone());

    let before = COUNTING.now.load(Ordering::SeqCst);
    COUNTING.peak.store(before, Ordering::SeqCst);
    let copied = backups
        .copy(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner,
            std::slice::from_ref(&cluster.key),
            &Holding,
        )
        .await
        .unwrap()
        .expect("a partition that committed is backed up");
    let backup = backups.complete(copied, &Holding).await.unwrap();
    let held = COUNTING.peak.load(Ordering::SeqCst) - before;

    let mut segment = 0;
    let mut of_segment = 0;
    for file in &backup.partitions[0].files {
        let original = file.split(".lean").next().unwrap();
        let size = cluster.blobs.get(original).await.unwrap().len();
        println!("{file}: {size} bytes");
        if original.ends_with(".segment") {
            segment = segment.max(size);
        }
        if !original.ends_with(".log") && !original.ends_with(".manifest") {
            of_segment += size;
        }
    }
    let bound = COPIES_AT_ONCE * 2 * Transfers::default().part_bytes;
    println!(
        "held {held} bytes; bound {bound}; largest segment {segment}, \
         with its vectors and index {of_segment}"
    );

    // A row's length damaged in the segment, as the backup is mended of its
    // vectors alone, which reads the segment's rows: refused without what
    // the length claims being gathered.
    let listed = backups_store.list("_backups/").await.unwrap();
    let vectors = listed
        .iter()
        .find(|file| file.key.contains("/vectors/"))
        .expect("the vectors are kept")
        .key
        .clone();
    backups_store.delete(&vectors).await.unwrap();
    let original = backup.partitions[0]
        .files
        .iter()
        .map(|file| file.split(".lean").next().unwrap())
        .find(|file| file.ends_with(".segment"))
        .expect("there is a segment");
    let sound = cluster.blobs.get(original).await.unwrap();
    let mut damaged = sound.to_vec();
    // One bit: a string's 16-bit length marker becomes a 32-bit one, which
    // takes the two bytes after it for length too.
    let marker = damaged
        .windows(2)
        .position(|pair| pair == [0xda, 0xa0])
        .expect("a row's text");
    damaged[marker] = 0xdb;
    cluster.blobs.put(original, damaged.into()).await.unwrap();

    let before = COUNTING.now.load(Ordering::SeqCst);
    COUNTING.peak.store(before, Ordering::SeqCst);
    let mended = backups.mended(&cluster.blobs, &backup, &Holding).await;
    let held_damaged = COUNTING.peak.load(Ordering::SeqCst) - before;
    println!("held {held_damaged} bytes refusing a damaged length");
    assert!(
        matches!(mended, Err(vellev_storage::StorageError::Corrupt { .. })),
        "{mended:?}"
    );
    assert!(
        held_damaged <= bound,
        "held {held_damaged} bytes over a damaged length, over the limit of {bound}"
    );
    cluster.blobs.put(original, sound).await.unwrap();
    let lacking = backups.mended(&cluster.blobs, &backup, &Holding).await;
    assert!(lacking.unwrap().is_empty(), "mended from the sound segment");

    // The rewritten backup restores: what is left out absent, every other
    // row there as it was.
    let source: Arc<dyn Blobs> = Arc::new(backups.source(&backup).unwrap());
    let taken = &backup.partitions[0];
    let asked = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: taken.position,
        from_at: cluster.clock.now(),
    };
    let head = taken.head.clone().map(ManifestRef);
    let ready = writer
        .restore_from(source, head.as_ref(), asked, None, &Holding)
        .await
        .unwrap();
    ready.commit().await.unwrap();
    cluster.open().await.partition().read(|state| {
        assert!(state.collection(&name("code")).is_none(), "code is absent");
        for row in 0..ROWS {
            if collection_of(row) == "code" {
                continue;
            }
            let found = state
                .get(&name("notes"), row_id(row))
                .unwrap_or_else(|| panic!("row {row} is there"));
            assert_eq!(found.object.properties["body"], Value::Text(text(row)));
            let held = found.vector.or(found.object.vector.as_deref());
            assert_eq!(held, Some(vector(row).as_slice()), "row {row}'s vector");
        }
    });

    assert!(
        segment > bound,
        "a segment larger than the limit: {segment}"
    );
    assert!(
        held <= bound,
        "held {held} bytes, over the limit of {bound}"
    );
}
