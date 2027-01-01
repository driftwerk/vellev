//! Collections left out of backups (DW-666): the primary holds them as any
//! other; no file a backup keeps holds anything of them, and a restore from
//! it does not have them.

mod common;

use std::sync::atomic::AtomicU16;

use common::*;
use vellev_storage::backups::{Backup, Backups, Held, Owner, Retention, Tier};
use vellev_storage::coordinator::{Clock, Restore};
use vellev_storage::format::DEFAULT_MAX_FORMAT;
use vellev_storage::{Batch, Embedded, Merging};

/// What every object of the collection left out holds, to be looked for.
const MARK: &str = "rebuildable-marker";
const VALUE: f32 = 1234.5;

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

fn memory() -> Arc<dyn Blobs> {
    Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))
}

fn left_out(collection: &str) -> Mutation {
    Mutation::CreateCollection(Box::new(Collection {
        backup: false,
        ..schema(collection)
    }))
}

fn code(object: u8) -> Mutation {
    Mutation::Upsert {
        collection: name("code"),
        id: id(object),
        properties: json!({ "title": format!("{MARK} {object}"), "n": i64::from(object) })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![VALUE, VALUE]),
        only_if_version: None,
    }
}

async fn writer(cluster: &Cluster) -> Writer {
    cluster
        .writer()
        .await
        .writing_format(Arc::new(AtomicU16::new(format::FORMAT_VERSION)))
}

/// Notes kept and code left out: in a checkpoint's segments, and in the
/// logs after it.
async fn written(cluster: &Cluster) -> Writer {
    let writer = writer(cluster).await;
    writer
        .commit(vec![
            create("notes"),
            left_out("code"),
            upsert("notes", 1, 1),
            upsert("notes", 2, 2),
            code(1),
            code(2),
        ])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer
        .commit(vec![upsert("notes", 3, 3), code(3), delete("code", 1)])
        .await
        .unwrap();
    writer
}

async fn owner(cluster: &Cluster) -> Owner {
    let identity = cluster.coordinator.identity(&cluster.key.tenant).await;
    let id = cluster.coordinator.cluster().await.unwrap();
    Owner::new(&cluster.key.tenant, identity.unwrap().unwrap(), id)
}

async fn take(backups: &Backups, cluster: &Cluster) -> Backup {
    let copied = backups
        .copy(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner(cluster).await,
            std::slice::from_ref(&cluster.key),
            &Holding,
        )
        .await
        .unwrap()
        .expect("a partition that committed is backed up");
    backups.complete(copied, &Holding).await.unwrap()
}

/// Every file under the backups' prefix, with what it holds.
async fn kept(store: &Arc<dyn Blobs>) -> BTreeMap<String, Bytes> {
    let mut kept = BTreeMap::new();
    for listed in store.list("_backups/").await.unwrap() {
        if listed.key.contains("/data/") {
            let bytes = store.get(&listed.key).await.unwrap();
            kept.insert(listed.key, bytes);
        }
    }
    kept
}

fn holds(bytes: &[u8], found: &[u8]) -> bool {
    bytes.windows(found.len()).any(|window| window == found)
}

/// No kept file holds an object of the collection left out.
fn assert_holds_nothing_left_out(files: &BTreeMap<String, Bytes>) {
    assert!(!files.is_empty());
    for (key, bytes) in files {
        assert!(!holds(bytes, MARK.as_bytes()), "{key} holds a property");
        assert!(!holds(bytes, &VALUE.to_le_bytes()), "{key} holds a vector");
        // As a log carries a vector: msgpack's 32-bit float.
        let logged = [[0xca].as_slice(), &VALUE.to_be_bytes()].concat();
        assert!(!holds(bytes, &logged), "{key} holds a logged vector");
    }
}

/// Put `cluster`'s partition back as `backup` took it.
async fn restore(backups: &Backups, backup: &Backup, cluster: &Cluster, writer: &Writer) {
    restored(backups, backup, cluster, writer).await.unwrap();
}

/// As [`restore`], saying how it went.
async fn restored(
    backups: &Backups,
    backup: &Backup,
    cluster: &Cluster,
    writer: &Writer,
) -> vellev_storage::Result<LogPosition> {
    let source: Arc<dyn Blobs> = Arc::new(backups.source(backup).unwrap());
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
        .await?;
    ready.commit().await
}

async fn assert_restored(cluster: &Cluster) {
    cluster.open().await.partition().read(|state| {
        assert!(state.collection(&name("code")).is_none(), "code is absent");
        for object in 1..=3 {
            assert_eq!(n_of(state, "notes", object), Some(i64::from(object)));
        }
    });
}

#[tokio::test]
async fn a_collection_left_out_is_absent_after_a_restore() {
    let cluster = Cluster::new().await;
    let writer = written(&cluster).await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = take(&backups, &cluster).await;
    assert_eq!(backup.left_out, [name("code")]);
    assert_eq!(backup.version, 2);
    let files = kept(&store).await;
    assert_holds_nothing_left_out(&files);
    assert_encoded_as_whole(&files);
    // The primary holds it as before.
    cluster.open().await.partition().read(|state| {
        assert_eq!(n_of(state, "code", 2), Some(2));
    });

    // Into the same tenant, which still has the collection.
    restore(&backups, &backup, &cluster, &writer).await;
    assert_restored(&cluster).await;
    // Its name is free, and its id is not given out again.
    writer.commit(vec![create("code"), code(4)]).await.unwrap();
    cluster.open().await.partition().read(|state| {
        assert_eq!(n_of(state, "code", 4), Some(4));
        assert_eq!(n_of(state, "code", 2), None);
    });
}

#[tokio::test]
async fn a_collection_made_since_the_last_checkpoint_is_left_out_too() {
    let cluster = Cluster::new().await;
    let writer = writer(&cluster).await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer
        .commit(vec![left_out("code"), code(1), upsert("notes", 2, 2)])
        .await
        .unwrap();
    writer
        .commit(vec![code(2), upsert("notes", 3, 3)])
        .await
        .unwrap();
    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = take(&backups, &cluster).await;
    assert_eq!(backup.left_out, [name("code")]);
    assert_holds_nothing_left_out(&kept(&store).await);
    restore(&backups, &backup, &cluster, &writer).await;
    assert_restored(&cluster).await;
}

#[tokio::test]
async fn mending_puts_back_no_file_with_what_is_left_out() {
    let cluster = Cluster::new().await;
    let _writer = written(&cluster).await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = take(&backups, &cluster).await;
    let before = kept(&store).await;
    for key in before.keys() {
        store.delete(key).await.unwrap();
    }
    let lacking = backups
        .mended(&cluster.blobs, &backup, &Holding)
        .await
        .unwrap();
    assert!(lacking.is_empty(), "{lacking:?}");
    let after = kept(&store).await;
    assert_holds_nothing_left_out(&after);
    assert_eq!(after, before, "a file is derived the same each time");
}

#[tokio::test]
async fn a_file_already_kept_is_not_read_or_written_again() {
    let cluster = Cluster::new().await;
    let _writer = written(&cluster).await;
    let store = memory();
    let backups = Backups::new(store.clone());
    take(&backups, &cluster).await;
    let observed = cluster.observed();
    let primary: Arc<dyn Blobs> = observed.clone();
    let copied = backups
        .copy(
            &primary,
            cluster.coordinator.as_ref(),
            &owner(&cluster).await,
            std::slice::from_ref(&cluster.key),
            &Holding,
        )
        .await
        .unwrap()
        .unwrap();
    backups.complete(copied, &Holding).await.unwrap();
    let fetched = observed.fetched();
    assert!(
        !fetched
            .iter()
            .any(|key| key.contains("/segment/") || key.contains("/vectors/")),
        "{fetched:?}"
    );
}

#[tokio::test]
async fn with_nothing_left_out_a_backup_is_as_it_was() {
    let cluster = Cluster::new().await;
    let writer = writer(&cluster).await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = take(&backups, &cluster).await;
    assert_eq!(backup.version, 1);
    assert!(backup.left_out.is_empty());
    let record = serde_json::to_string(&backup).unwrap();
    assert!(!record.contains("left_out"), "{record}");
    for file in backup.files() {
        assert!(!file.ends_with(".lean"), "{file}");
    }
}

#[tokio::test]
async fn a_cluster_writing_an_older_format_takes_no_collection_left_out() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let refused = writer.commit(vec![left_out("code")]).await.unwrap_err();
    assert!(refused.to_string().contains("format 3"), "{refused}");
}

/// Object `n` of `collection`, for more of them than [`id`] numbers.
fn row(collection: &str, n: u32) -> Mutation {
    let left_out = collection == "code";
    let title = match left_out {
        true => format!("{MARK} {n}"),
        false => format!("row {n}"),
    };
    let angle = n as f32 * 0.001;
    Mutation::Upsert {
        collection: name(collection),
        id: ObjectId(uuid::Uuid::from_u128(u128::from(n))),
        properties: json!({ "title": title, "n": n })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(match left_out {
            true => vec![VALUE, VALUE],
            false => vec![angle.cos(), angle.sin()],
        }),
        only_if_version: None,
    }
}

#[tokio::test]
async fn the_kept_collections_index_still_serves_after_a_restore() {
    const ROWS: u32 = 4_100;
    let cluster = Cluster::new().await;
    let writer = writer(&cluster).await.merging_with(Merging {
        clustered_above: 4_000,
        ..Merging::default()
    });
    writer
        .commit(vec![create("notes"), left_out("code")])
        .await
        .unwrap();
    for from in (0..ROWS).step_by(500) {
        let batch = (from..ROWS.min(from + 500))
            .flat_map(|n| [row("notes", n), row("code", n)])
            .collect();
        writer.commit(batch).await.unwrap();
    }
    writer.flush().await.unwrap();
    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = take(&backups, &cluster).await;
    let files = kept(&store).await;
    assert_holds_nothing_left_out(&files);
    assert_encoded_as_whole(&files);
    let indexed: Vec<usize> = files
        .iter()
        .filter(|(key, _)| key.contains("/index/"))
        .map(|(key, bytes)| {
            let index: SegmentIndex = format::decode(key, Kind::Index, bytes).unwrap();
            index.vectors.len()
        })
        .collect();
    assert_eq!(indexed, [1], "one index, of the collection kept");

    restore(&backups, &backup, &cluster, &writer).await;
    cluster.open().await.partition().read(|state| {
        assert!(state.collection(&name("code")).is_none());
        assert_eq!(state.rows(), ROWS as usize);
    });
}

/// A collection dropped leaves its rows in the segments until a merge, and
/// its name nowhere in the next checkpoint: still no backup holds them.
#[tokio::test]
async fn a_collection_dropped_before_the_backup_is_still_left_out() {
    let cluster = Cluster::new().await;
    let writer = written(&cluster).await;
    writer.flush().await.unwrap();
    writer
        .commit(vec![Mutation::DropCollection(name("code"))])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = take(&backups, &cluster).await;
    assert!(backup.left_out.is_empty(), "there is none to name");
    assert_holds_nothing_left_out(&kept(&store).await);
    restore(&backups, &backup, &cluster, &writer).await;
    assert_restored(&cluster).await;
}

/// A restore into the tenant backed up, on a node that has its files on
/// disk: the copies are not the files it holds, and are not taken for them.
#[tokio::test]
async fn a_backup_after_a_restore_holds_nothing_left_out() {
    let mut cluster = Cluster::new().await;
    let cache = tempfile::tempdir().unwrap();
    cluster.blobs = Arc::new(CachedBlobs::new(cluster.blobs.clone(), cache.path()));
    let writer = written(&cluster).await;
    writer.flush().await.unwrap();
    let store = memory();
    let backups = Backups::new(store.clone());
    let first = take(&backups, &cluster).await;
    restore(&backups, &first, &cluster, &writer).await;

    let store = memory();
    let backups = Backups::new(store.clone());
    take(&backups, &cluster).await;
    assert_holds_nothing_left_out(&kept(&store).await);
}

/// How many notes [`indexed`] writes: enough for an index of their own.
const INDEXED: u32 = 4_100;

/// Notes, and one object of the collection `creates_code` makes, in one
/// segment that has an index file.
async fn indexed(writer: Writer, creates_code: Mutation) -> Writer {
    let writer = writer.merging_with(Merging {
        clustered_above: 4_000,
        ..Merging::default()
    });
    writer
        .commit(vec![create("notes"), creates_code, code(1)])
        .await
        .unwrap();
    for from in (0..INDEXED).step_by(500) {
        let batch = (from..INDEXED.min(from + 500))
            .map(|n| row("notes", n))
            .collect();
        writer.commit(batch).await.unwrap();
    }
    writer.flush().await.unwrap();
    writer
}

async fn damage_the_index(cluster: &Cluster) {
    let index = cluster.blobs.list("").await.unwrap();
    let index = index.into_iter().find(|f| f.key.contains("/index/"));
    cluster
        .blobs
        .put(&index.unwrap().key, Bytes::from_static(b"not a frame"))
        .await
        .unwrap();
}

/// An index that cannot be read is passed over, as a load passes over it.
#[tokio::test]
async fn an_index_that_cannot_be_read_does_not_fail_the_backup() {
    let cluster = Cluster::new().await;
    let writer = writer(&cluster).await;
    let writer = indexed(writer, left_out("code")).await;
    damage_the_index(&cluster).await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = take(&backups, &cluster).await;
    restore(&backups, &backup, &cluster, &writer).await;
    cluster.open().await.partition().read(|state| {
        assert_eq!(state.rows(), INDEXED as usize);
    });
}

async fn choosing(
    backups: &Backups,
    cluster: &Cluster,
    choices: &[(&str, bool)],
) -> vellev_storage::Result<Backup> {
    let choices = choices.iter().map(|(c, held)| (name(c), *held)).collect();
    let copied = backups
        .copy_choosing(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner(cluster).await,
            std::slice::from_ref(&cluster.key),
            &choices,
            &Holding,
        )
        .await?
        .expect("a partition that committed is backed up");
    backups.complete(copied, &Holding).await
}

/// VEL-85: a segment written in format 1 restores into a cluster that
/// writes format 1, though the cluster backed up has since moved to a newer
/// format, and whether or not its index could be read when it was backed up.
#[tokio::test]
async fn a_damaged_index_does_not_stop_a_restore_where_format_1_is_written() {
    let source = Cluster::new().await;
    let writes = Arc::new(AtomicU16::new(DEFAULT_MAX_FORMAT));
    let writer = source.writer().await.writing_format(writes.clone());
    let writer = indexed(writer, create("code")).await;
    writes.store(format::FORMAT_VERSION, Ordering::SeqCst);
    writer.commit(vec![row("notes", INDEXED)]).await.unwrap();

    for damaged in [false, true] {
        if damaged {
            damage_the_index(&source).await;
        }
        // A store of its own: a copy already kept is not made again.
        let store = memory();
        let backups = Backups::new(store.clone());
        let backup = choosing(&backups, &source, &[("code", false)])
            .await
            .unwrap();
        let target = Cluster::new().await;
        let writer = target.writer().await;

        let outcome = restored(&backups, &backup, &target, &writer).await;

        assert!(outcome.is_ok(), "damaged: {damaged}: {outcome:?}");
        target.open().await.partition().read(|state| {
            assert!(state.collection(&name("code")).is_none());
            assert_eq!(state.count(&name("notes")), INDEXED as usize + 1);
        });
        let files = kept(&store).await;
        let mut indexes = files.iter().filter(|(key, _)| key.contains("/index/"));
        let (key, index) = indexes.next().expect("an index file is kept");
        let index: SegmentIndex = format::decode(key, Kind::Index, index).unwrap();
        assert_eq!(index.vectors.is_empty(), damaged);
        let listed = target.blobs.list("").await.unwrap();
        assert!(listed.iter().any(|file| file.key.contains("/index/")));
        for listed in listed {
            let frame = target.blobs.get(&listed.key).await.unwrap();
            let stamp = u16::from_le_bytes([frame[5], frame[6]]);
            assert_eq!(stamp, DEFAULT_MAX_FORMAT, "{}", listed.key);
        }
    }
}

#[tokio::test]
async fn a_backup_may_hold_what_is_left_out_without_disturbing_the_others() {
    let cluster = Cluster::new().await;
    let writer = written(&cluster).await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let lean = take(&backups, &cluster).await;
    let whole = choosing(&backups, &cluster, &[("code", true)])
        .await
        .unwrap();
    assert!(whole.left_out.is_empty());
    assert_eq!(whole.version, 1);
    restore(&backups, &whole, &cluster, &writer).await;
    cluster.open().await.partition().read(|state| {
        assert_eq!(n_of(state, "code", 2), Some(2));
        assert_eq!(n_of(state, "code", 3), Some(3));
    });
    restore(&backups, &lean, &cluster, &writer).await;
    assert_restored(&cluster).await;
}

#[tokio::test]
async fn a_backup_may_leave_out_what_is_otherwise_held() {
    let cluster = Cluster::new().await;
    let writer = written(&cluster).await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let without = choosing(&backups, &cluster, &[("notes", false)])
        .await
        .unwrap();
    assert_eq!(without.left_out, [name("code"), name("notes")]);
    assert_holds_nothing_left_out(&kept(&store).await);
    // The next, taken as the settings say, holds them: its copies are not
    // taken for those.
    let after = take(&backups, &cluster).await;
    assert_eq!(after.left_out, [name("code")]);
    restore(&backups, &after, &cluster, &writer).await;
    assert_restored(&cluster).await;
    restore(&backups, &without, &cluster, &writer).await;
    cluster.open().await.partition().read(|state| {
        assert!(state.collection(&name("notes")).is_none());
        assert!(state.collection(&name("code")).is_none());
    });
}

#[tokio::test]
async fn a_choice_of_a_collection_there_is_not_copies_nothing() {
    let cluster = Cluster::new().await;
    let _writer = written(&cluster).await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let refused = choosing(&backups, &cluster, &[("nodes", false)])
        .await
        .unwrap_err();
    assert!(
        matches!(refused, StorageError::UnknownCollection(_)),
        "{refused}"
    );
    assert!(store.list("").await.unwrap().is_empty());
}

/// What a request was answered is kept for a try of it again, and an
/// increment's answer is the value it came to.
#[tokio::test]
async fn an_answer_to_a_write_of_what_is_left_out_is_not_kept() {
    let cluster = Cluster::new().await;
    let writer = written(&cluster).await;
    let count = || Batch {
        request: Some(RequestId::generate()),
        mutations: vec![Mutation::Increment {
            collection: name("code"),
            id: id(2),
            property: "score".into(),
            by: 776_656.0,
        }],
    };
    let answered = async |writer: &Writer| {
        let made = writer.commit_batches(vec![count()], Embedded::new()).await;
        assert!(made.unwrap().iter().all(Result::is_ok));
    };
    // One in the checkpoint, and one in a log after it.
    answered(&writer).await;
    writer.flush().await.unwrap();
    answered(&writer).await;
    let store = memory();
    let backups = Backups::new(store.clone());
    take(&backups, &cluster).await;
    for (key, bytes) in kept(&store).await {
        for value in [776_656.0_f64, 1_553_312.0] {
            assert!(!holds(&bytes, &value.to_be_bytes()), "{key} holds {value}");
        }
    }
}

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// A backup asked to leave out what the settings hold is not one the tenant
/// can be got back from whole: it stands in for none.
#[tokio::test]
async fn a_partial_backup_does_not_have_the_last_whole_one_pruned() {
    let cluster = Cluster::new().await;
    let _writer = written(&cluster).await;
    let backups = Backups::new(memory()).timed_by(cluster.clock.clone());
    let whole = take(&backups, &cluster).await;
    cluster.clock.advance(40 * DAY);
    choosing(&backups, &cluster, &[("notes", false)])
        .await
        .unwrap();
    let owner = owner(&cluster).await;
    backups
        .prune(&cleaned(), &owner, 35 * DAY, &Holding)
        .await
        .unwrap();
    let listed = backups.list(&owner).await.unwrap();
    assert!(listed.iter().any(|b| b.id == whole.id), "{listed:?}");
}

#[tokio::test]
async fn a_partial_backup_takes_no_whole_ones_place_in_a_tier() {
    let cluster = Cluster::new().await;
    let _writer = written(&cluster).await;
    let backups = Backups::new(memory()).timed_by(cluster.clock.clone());
    choosing(&backups, &cluster, &[("notes", false)])
        .await
        .unwrap();
    let mut taken = Vec::new();
    for _ in 0..2 {
        cluster.clock.advance(Duration::from_secs(60));
        taken.push(take(&backups, &cluster).await);
    }
    let tiers = Retention::Tiers(vec![Tier {
        until: 10 * DAY,
        every: DAY,
    }]);
    let owner = owner(&cluster).await;
    backups
        .prune(&cleaned(), &owner, tiers, &Holding)
        .await
        .unwrap();
    let listed = backups.list(&owner).await.unwrap();
    assert!(listed.iter().any(|b| b.id == taken[0].id), "{listed:?}");
}

/// A copy made a piece at a time is, byte for byte, what encoding the whole
/// of it makes: what a copy made before was, and so what one made again is.
fn assert_encoded_as_whole(files: &BTreeMap<String, Bytes>) {
    fn again<T: serde::Serialize + serde::de::DeserializeOwned>(
        kind: Kind,
        key: &str,
        file: &Bytes,
    ) {
        let value: T = format::decode(key, kind, file).unwrap();
        let version = u16::from_le_bytes([file[5], file[6]]);
        let whole = format::encode_as(kind, version, &value).unwrap();
        assert!(whole == *file, "{key} is not as it would be encoded whole");
    }
    for (key, file) in files {
        if key.contains("/segment/") {
            again::<SegmentFile>(Kind::Segment, key, file);
        } else if key.contains("/index/") {
            again::<SegmentIndex>(Kind::Index, key, file);
        } else if key.contains("/log/") {
            again::<LogSegment>(Kind::Log, key, file);
        }
    }
}

/// A file found damaged as its copy is made fails the backup, and leaves no
/// file under the copy's key.
#[tokio::test]
async fn a_damaged_segment_fails_the_backup_and_leaves_no_copy_of_it() {
    let cluster = Cluster::new().await;
    let writer = written(&cluster).await;
    writer.flush().await.unwrap();
    let files = cluster.blobs.list("").await.unwrap();
    let segment = files.into_iter().find(|f| f.key.contains("/segment/"));
    let segment = segment.unwrap().key;
    let mut damaged = cluster.blobs.get(&segment).await.unwrap().to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    cluster.blobs.put(&segment, damaged.into()).await.unwrap();

    let store = memory();
    let taken = Backups::new(store.clone())
        .copy(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner(&cluster).await,
            std::slice::from_ref(&cluster.key),
            &Holding,
        )
        .await;
    assert!(
        matches!(taken, Err(StorageError::Corrupt { .. })),
        "the damage is said"
    );
    let kept = kept(&store).await;
    assert!(kept.keys().all(|key| !key.contains(&segment)), "{kept:?}");
}

/// A copy on local disk found damaged as a copy is made of it is passed
/// over for the store's, and the backup is made.
#[tokio::test]
async fn a_damaged_copy_on_local_disk_is_read_from_the_store_instead() {
    fn damage(dir: &std::path::Path) -> usize {
        let mut damaged = 0;
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                damaged += damage(&path);
                continue;
            }
            if !path.components().any(|part| part.as_os_str() == "segment") {
                continue;
            }
            let mut file = std::fs::read(&path).unwrap();
            if let Some(last) = file.last_mut() {
                *last ^= 1;
                std::fs::write(&path, file).unwrap();
                damaged += 1;
            }
        }
        damaged
    }
    let mut cluster = Cluster::new().await;
    let cache = tempfile::tempdir().unwrap();
    cluster.blobs = Arc::new(CachedBlobs::new(cluster.blobs.clone(), cache.path()));
    let writer = written(&cluster).await;
    writer.flush().await.unwrap();
    assert!(damage(cache.path()) > 0, "there are copies on local disk");

    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = take(&backups, &cluster).await;
    let files = kept(&store).await;
    assert_holds_nothing_left_out(&files);
    assert_encoded_as_whole(&files);
    restore(&backups, &backup, &cluster, &writer).await;
    assert_restored(&cluster).await;
}
