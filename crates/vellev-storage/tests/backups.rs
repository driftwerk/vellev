//! A tenant copied to a second store, and put back from it.

mod common;

use common::*;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use vellev_storage::backups::{
    Backup, Backups, Choices, Held, Named, Owner, Places, Retention, Tier, DELETED_AT_ONCE,
    RECORD_VERSION, REQUESTS_KEPT_FOR,
};
use vellev_storage::blobs::unanswered;
use vellev_storage::coordinator::{ClusterId, Lineage, Restore};
use vellev_storage::{Merging, Query, Transfers};

/// The right to delete backup files, held or not, as a claim would say.
struct Claimed(bool);

#[async_trait]
impl Held for Claimed {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(self.0)
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(self.0)
    }
    fn still(&self) -> bool {
        self.0
    }
}

fn memory() -> Arc<dyn Blobs> {
    Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())))
}

fn ns(state: &State, objects: &[u8]) -> Vec<Option<i64>> {
    objects
        .iter()
        .map(|object| n_of(state, "notes", *object))
        .collect()
}

/// Which tenant `cluster`'s is now, as the backups the cluster takes of it
/// know it.
async fn owner(cluster: &Cluster) -> Owner {
    let identity = cluster.coordinator.identity(&cluster.key.tenant).await;
    let id = cluster.coordinator.cluster().await.unwrap();
    Owner::new(&cluster.key.tenant, identity.unwrap().unwrap(), id)
}

/// Where the records of the backups `owner`'s cluster took of it lie.
fn records(owner: &Owner) -> String {
    let Owner {
        tenant,
        lineage,
        cluster,
    } = owner;
    format!("_backups/{tenant}/records/{lineage}/{cluster}/")
}

/// Where the files of the backups `owner`'s cluster took of it lie.
fn files(owner: &Owner) -> String {
    let Owner {
        tenant,
        lineage,
        cluster,
    } = owner;
    format!("_backups/{tenant}/data/{lineage}/{cluster}/")
}

/// Whether `key` is of what `owner`'s cluster keeps of it.
fn kept_by(owner: &Owner, key: &str) -> bool {
    key.starts_with(&records(owner)) || key.starts_with(&files(owner))
}

/// A backup of `cluster`'s partition, copied and completed while `held`,
/// or why not.
async fn taken_while(
    backups: &Backups,
    cluster: &Cluster,
    held: &dyn Held,
) -> vellev_storage::Result<Option<Backup>> {
    let copied = backups
        .copy(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner(cluster).await,
            std::slice::from_ref(&cluster.key),
            held,
        )
        .await?;
    match copied {
        Some(copied) => backups.complete(copied, held).await.map(Some),
        None => Ok(None),
    }
}

async fn taken(backups: &Backups, cluster: &Cluster) -> Option<Backup> {
    taken_while(backups, cluster, &Claimed(true)).await.unwrap()
}

async fn take(backups: &Backups, cluster: &Cluster) -> Backup {
    taken(backups, cluster)
        .await
        .expect("a partition that committed is backed up")
}

#[tokio::test]
async fn a_partition_that_never_committed_is_not_backed_up() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    assert_eq!(taken(&backups, &cluster).await, None);
    assert!(keys(&store, "").await.is_empty(), "nothing is written");
}

#[tokio::test]
async fn pruning_keeps_the_newest_backup_holding_data_whatever_is_newer() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let holding = take(&backups, &cluster).await;
    let owner = owner(&cluster).await;
    let (records, files) = (records(&owner), files(&owner));
    // A backup of nothing, newer, as a release before this one could take.
    let empty = Backup {
        id: uuid::Uuid::new_v4(),
        taken_at: holding.taken_at + chrono::Duration::hours(25),
        partitions: vec![vellev_storage::backups::Taken {
            head: None,
            files: Vec::new(),
            left_out: Vec::new(),
            ..holding.partitions[0].clone()
        }],
        ..holding.clone()
    };
    let record = format!(
        "{records}{:020}-{}.backup.json",
        empty.taken_at.timestamp_millis(),
        empty.id.simple()
    );
    store
        .put(&record, Bytes::from(serde_json::to_vec(&empty).unwrap()))
        .await
        .unwrap();
    let copied = keys(&store, &files).await;

    assert_eq!(
        backups
            .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
            .await
            .unwrap(),
        0
    );
    assert_eq!(backups.list(&owner).await.unwrap(), [holding, empty]);
    assert_eq!(
        keys(&store, &files).await,
        copied,
        "the files of the newest backup holding data are kept"
    );
}

/// A record of `backup` as of `taken_at`, put in the store as another.
async fn recorded_at(
    store: &Arc<dyn Blobs>,
    owner: &Owner,
    backup: &Backup,
    taken_at: chrono::DateTime<Utc>,
    data: bool,
) -> Backup {
    let another = Backup {
        id: uuid::Uuid::new_v4(),
        taken_at,
        partitions: vec![vellev_storage::backups::Taken {
            head: if data {
                backup.partitions[0].head.clone()
            } else {
                None
            },
            files: if data {
                backup.partitions[0].files.clone()
            } else {
                Vec::new()
            },
            ..backup.partitions[0].clone()
        }],
        ..backup.clone()
    };
    let record = format!(
        "{}{:020}-{}.backup.json",
        records(owner),
        another.taken_at.timestamp_millis(),
        another.id.simple()
    );
    store
        .put(&record, Bytes::from(serde_json::to_vec(&another).unwrap()))
        .await
        .unwrap();
    another
}

#[tokio::test]
async fn tiers_thin_old_backups_but_never_the_newest_or_the_newest_holding_data() {
    let cluster = Cluster::new().await;
    let store = memory();
    written(&cluster).await;
    let first = take(&Backups::new(store.clone()), &cluster).await;
    let owner = owner(&cluster).await;
    let day = chrono::Duration::days(1);
    let older = recorded_at(&store, &owner, &first, first.taken_at - day * 2, true).await;
    let empty = recorded_at(&store, &owner, &first, first.taken_at + day, false).await;
    // A hundred days on, all of them past every tier.
    let clock = Arc::new(ManualClock::starting_at(first.taken_at + day * 100));
    let backups = Backups::new(store.clone()).timed_by(clock);
    let tiers = Retention::Tiers(vec![
        Tier {
            until: Duration::from_secs(3_600),
            every: Duration::ZERO,
        },
        Tier {
            until: Duration::from_secs(7 * 86_400),
            every: Duration::from_secs(86_400),
        },
    ]);

    assert_eq!(
        backups
            .prune(&cleaned(), &owner, tiers.clone(), &Claimed(true))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        backups.list(&owner).await.unwrap(),
        [first.clone(), empty.clone()]
    );
    assert!(!backups.list(&owner).await.unwrap().contains(&older));
    assert_eq!(
        backups
            .prune(&cleaned(), &owner, tiers, &Claimed(true))
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn tiers_keep_one_a_stretch_of_the_backups_not_yet_past_them() {
    let cluster = Cluster::new().await;
    let store = memory();
    written(&cluster).await;
    // The first taken by a fixed clock, well inside a stretch: the 30-day
    // stretches are counted from 1 January 1970, and the stretch numbered 680
    // runs from 1_762_560_000 to 1_765_152_000 (8 November to 8 December 2025,
    // 00:00 UTC). 1_763_856_000 is the middle of it, 15 days from either end,
    // and 40 hours on is still far inside. By the real time, the test failed
    // whenever a stretch ended within two hours after it began: the second
    // or third backup was then in a stretch of its own.
    let middle = chrono::DateTime::<Utc>::from_timestamp(1_763_856_000, 0).unwrap();
    let taking = Backups::new(store.clone()).timed_by(Arc::new(ManualClock::starting_at(middle)));
    let base = take(&taking, &cluster).await;
    let owner = owner(&cluster).await;
    let hour = chrono::Duration::hours(1);
    // Three taken within one stretch of a day, a day and a half back.
    let start = base.taken_at;
    let a = recorded_at(&store, &owner, &base, start + hour, true).await;
    let b = recorded_at(&store, &owner, &base, start + hour * 2, true).await;
    let c = recorded_at(&store, &owner, &base, start + hour * 3, true).await;
    let clock = Arc::new(ManualClock::starting_at(
        start + chrono::Duration::hours(40),
    ));
    let backups = Backups::new(store.clone()).timed_by(clock);
    let tiers = Retention::Tiers(vec![
        Tier {
            until: Duration::from_secs(3_600),
            every: Duration::ZERO,
        },
        Tier {
            until: Duration::from_secs(7 * 86_400),
            every: Duration::from_secs(86_400 * 30),
        },
    ]);
    let pruned = backups
        .prune(&cleaned(), &owner, tiers, &Claimed(true))
        .await
        .unwrap();
    // `c` is the newest and kept whatever; of the rest, one stretch
    // holds one: the oldest, `base`.
    assert_eq!(pruned, 2);
    assert_eq!(backups.list(&owner).await.unwrap(), [base, c]);
    let _ = (a, b);
}

async fn keys(store: &Arc<dyn Blobs>, prefix: &str) -> BTreeSet<String> {
    store
        .list(prefix)
        .await
        .unwrap()
        .into_iter()
        .map(|listed| listed.key)
        .collect()
}

/// Notes 1 and 2 in a segment, note 1 changed in memory since.
async fn written(cluster: &Cluster) -> Writer {
    let writer = cluster.writer().await;
    writer
        .commit(vec![
            create("notes"),
            upsert("notes", 1, 1),
            upsert("notes", 2, 2),
        ])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 1, 10)]).await.unwrap();
    writer
}

/// The partition of `into` put back from `backup`, through a writer of
/// its own, as a node restores one: the backup's files read by the keys
/// they had and copied in under keys of the restore's own, each while
/// `held` still is.
async fn restored_from(
    backups: &Backups,
    backup: &Backup,
    into: &Cluster,
    held: &dyn Held,
) -> vellev_storage::Result<Committed> {
    let source: Arc<dyn Blobs> = Arc::new(backups.source(backup)?);
    let writer = into.writer().await;
    let taken = &backup.partitions[0];
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: taken.position,
        from_at: backup.taken_at,
    };
    let head = taken.head.clone().map(ManifestRef);
    let ready = writer.restore_from(source, head.as_ref(), restore, None, held);
    ready.await?.commit().await?;
    Ok(into.committed().await)
}

#[tokio::test]
async fn a_backup_puts_a_tenant_back_in_a_store_that_lost_it() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let backup = take(&backups, &cluster).await;
    assert_eq!(
        backups.list(&owner(&cluster).await).await.unwrap(),
        std::slice::from_ref(&backup)
    );

    let lost = Cluster {
        blobs: memory(),
        ..Cluster::new().await
    };
    // Put back twice: each time under keys of its own, none of them one
    // the backup lists.
    for _ in 0..2 {
        let committed = restored_from(&backups, &backup, &lost, &Claimed(true));
        let committed = committed.await.unwrap();
        let follower = Follower::open(lost.key.clone(), lost.blobs.clone(), &committed)
            .await
            .unwrap();
        assert_eq!(
            follower.partition().read(|state| ns(state, &[1, 2])),
            [Some(10), Some(2)]
        );
        let there = keys(&lost.blobs, "").await;
        assert!(backup.files().all(|file| !there.contains(file)));
    }
}

#[tokio::test]
async fn each_file_is_copied_once_whatever_the_backups_that_need_it() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let writer = written(&cluster).await;
    let first = take(&backups, &cluster).await;
    let files = files(&owner(&cluster).await);
    let after_first = keys(&store, &files).await;
    assert_eq!(after_first.len(), first.partitions[0].files.len());

    writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();
    let second = take(&backups, &cluster).await;
    let after_second = keys(&store, &files).await;
    assert_eq!(
        after_second.len() - after_first.len(),
        1,
        "only the new log is copied"
    );
    assert!(second.partitions[0]
        .files
        .iter()
        .all(|key| after_second.contains(&format!("{files}{key}"))));
}

#[tokio::test]
async fn pruning_keeps_the_newest_and_every_file_a_kept_backup_lists() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let writer = written(&cluster).await;
    let first = take(&backups, &cluster).await;
    writer.flush().await.unwrap();
    writer.merge().await.unwrap();
    writer.clean(Duration::ZERO).await.unwrap();
    let second = take(&backups, &cluster).await;
    let owner = owner(&cluster).await;
    let files = files(&owner);

    assert_eq!(
        backups
            .prune(
                &cleaned(),
                &owner,
                Duration::from_secs(3_600),
                &Claimed(true)
            )
            .await
            .unwrap(),
        0
    );
    assert_eq!(backups.list(&owner).await.unwrap().len(), 2);
    assert_eq!(
        backups
            .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        backups.list(&owner).await.unwrap(),
        std::slice::from_ref(&second)
    );
    let left = keys(&store, &files).await;
    let wanted: BTreeSet<String> = second.partitions[0]
        .files
        .iter()
        .map(|key| format!("{files}{key}"))
        .collect();
    assert_eq!(left, wanted, "only what the newest needs is left");
    assert!(first.partitions[0]
        .files
        .iter()
        .any(|key| !left.contains(&format!("{files}{key}"))));
    assert_eq!(
        backups
            .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
            .await
            .unwrap(),
        0,
        "the newest is kept however old"
    );
}

/// A store in which the first read of a file reports it missing, as if
/// cleaning up had just taken it.
#[derive(Debug)]
struct Vanishing {
    inner: Arc<dyn Blobs>,
    vanished: AtomicBool,
}

#[async_trait]
impl Blobs for Vanishing {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.contains("/segment/") && !self.vanished.swap(true, Ordering::SeqCst) {
            return Err(StorageError::Missing { key: key.into() });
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

#[tokio::test]
async fn a_backup_starts_again_when_a_file_goes_while_it_copies() {
    let cluster = Cluster::new().await;
    written(&cluster).await;
    let vanishing = Cluster {
        blobs: Arc::new(Vanishing {
            inner: cluster.blobs.clone(),
            vanished: AtomicBool::new(false),
        }),
        ..cluster
    };
    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = take(&backups, &vanishing).await;
    assert_eq!(
        backups.list(&owner(&vanishing).await).await.unwrap(),
        [backup]
    );
    let records = keys(&store, &records(&owner(&vanishing).await)).await;
    assert_eq!(records.len(), 1, "no pending record is left: {records:?}");
}

/// A store that counts what is written to it.
#[derive(Debug)]
struct Counted {
    inner: Arc<dyn Blobs>,
    puts: AtomicUsize,
    /// The part size it says it takes files in; its own store's if none.
    part: Option<usize>,
}

#[async_trait]
impl Blobs for Counted {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        self.inner.put(key, bytes).await
    }
    fn spilled_up_in_parts_of(&self) -> Option<usize> {
        self.part.or_else(|| self.inner.spilled_up_in_parts_of())
    }
    /// An upload in parts is counted once it lands.
    async fn put_parts(
        &self,
        key: &str,
        parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await?;
        self.puts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_backup_writes_only_the_files_no_backup_has_copied_yet() {
    let cluster = Cluster::new().await;
    let counted = Arc::new(Counted {
        inner: memory(),
        puts: AtomicUsize::new(0),
        part: None,
    });
    let backups = Backups::new(counted.clone());
    let writer = written(&cluster).await;
    take(&backups, &cluster).await;
    writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();
    counted.puts.store(0, Ordering::SeqCst);
    take(&backups, &cluster).await;
    assert_eq!(
        counted.puts.load(Ordering::SeqCst),
        3,
        "the new log, and the record as pending and as complete"
    );
}

#[tokio::test]
async fn pruning_leaves_a_backup_under_way_and_its_files_alone() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let writer = written(&cluster).await;
    let under_way = take(&backups, &cluster).await;
    let owner = owner(&cluster).await;
    let (records, files) = (records(&owner), files(&owner));
    let complete = keys(&store, &records).await.pop_first().unwrap();
    let pending = complete.replace(".backup.json", ".pending.json");
    store
        .put(&pending, store.get(&complete).await.unwrap())
        .await
        .unwrap();
    store.delete(&complete).await.unwrap();

    writer.flush().await.unwrap();
    writer.merge().await.unwrap();
    writer.clean(Duration::ZERO).await.unwrap();
    take(&backups, &cluster).await;
    backups
        .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
        .await
        .unwrap();
    assert!(keys(&store, &records).await.contains(&pending));
    let copied = keys(&store, &files).await;
    assert!(under_way
        .files()
        .all(|key| copied.contains(&format!("{files}{key}"))));
}

#[tokio::test]
async fn records_unreadable_or_of_another_tenant_are_passed_over() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let owner = owner(&cluster).await;
    let records = records(&owner);
    store
        .put(&format!("{records}0-broken.backup.json"), Bytes::from("{"))
        .await
        .unwrap();
    let mut another = serde_json::to_value(&backup).unwrap();
    another["tenant"] = json!("beta");
    another["id"] = json!(uuid::Uuid::new_v4());
    store
        .put(
            &format!("{records}1-another.backup.json"),
            Bytes::from(serde_json::to_vec(&another).unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(
        backups.list(&owner).await.unwrap(),
        std::slice::from_ref(&backup)
    );
}

/// Two backups of a tenant, the first listing files the second does not,
/// and their store.
async fn two_backups() -> (Cluster, Arc<dyn Blobs>, Backups, Backup, Backup) {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let writer = written(&cluster).await;
    let first = take(&backups, &cluster).await;
    writer.flush().await.unwrap();
    writer.merge().await.unwrap();
    writer.clean(Duration::ZERO).await.unwrap();
    let second = take(&backups, &cluster).await;
    assert!(first
        .files()
        .any(|key| !second.files().any(|kept| kept == key)));
    (cluster, store, backups, first, second)
}

/// `backup`'s record, as JSON to be changed.
fn record_of(backup: &Backup) -> serde_json::Value {
    serde_json::to_value(backup).unwrap()
}

/// A way to make a backup's record one that cannot be used.
type Breaking = fn(serde_json::Value) -> Bytes;

#[tokio::test]
async fn pruning_deletes_nothing_while_a_record_cannot_be_used() {
    let unusable: [(&str, Breaking); 8] = [
        ("unreadable", |_| Bytes::from("{")),
        ("listing no files", |mut record| {
            record["partitions"][0]
                .as_object_mut()
                .unwrap()
                .remove("files");
            Bytes::from(serde_json::to_vec(&record).unwrap())
        }),
        ("of another tenant", |mut record| {
            record["tenant"] = json!("beta");
            Bytes::from(serde_json::to_vec(&record).unwrap())
        }),
        ("of another lineage", |mut record| {
            record["lineage"] = json!(uuid::Uuid::new_v4());
            Bytes::from(serde_json::to_vec(&record).unwrap())
        }),
        ("of no lineage", |mut record| {
            record.as_object_mut().unwrap().remove("lineage");
            Bytes::from(serde_json::to_vec(&record).unwrap())
        }),
        ("by another cluster", |mut record| {
            record["cluster"] = json!(uuid::Uuid::new_v4());
            Bytes::from(serde_json::to_vec(&record).unwrap())
        }),
        ("by no cluster", |mut record| {
            record.as_object_mut().unwrap().remove("cluster");
            Bytes::from(serde_json::to_vec(&record).unwrap())
        }),
        ("of a newer version", |mut record| {
            record["version"] = json!(RECORD_VERSION + 1);
            record["partitions"][0]["files"] = json!([]);
            record["partitions"][0]["objects"] = json!(["alpha/0/segment/elsewhere"]);
            Bytes::from(serde_json::to_vec(&record).unwrap())
        }),
    ];
    for (how, broken) in unusable {
        let (cluster, store, backups, first, second) = two_backups().await;
        let owner = owner(&cluster).await;
        let records = records(&owner);
        let unusable = format!(
            "{records}{:020}-{}.backup.json",
            Utc::now().timestamp_millis(),
            uuid::Uuid::new_v4().simple()
        );
        store
            .put(&unusable, broken(record_of(&second)))
            .await
            .unwrap();
        let before = keys(&store, "").await;

        let refused = backups
            .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
            .await
            .expect_err(how);
        assert!(
            matches!(&refused, StorageError::UnusableRecords { records, .. } if records.len() == 1 && records[0].starts_with(&unusable)),
            "{how}: {refused}"
        );
        assert_eq!(keys(&store, "").await, before, "{how}: nothing is deleted");
        assert_eq!(
            backups.list(&owner).await.unwrap(),
            [first, second],
            "{how}: the usable backups are still listed"
        );
    }
}

#[tokio::test]
async fn every_record_that_cannot_be_used_is_named() {
    let (cluster, store, backups, ..) = two_backups().await;
    let owner = owner(&cluster).await;
    let records = records(&owner);
    let unusable = ["0-broken", "1-broken"].map(|name| format!("{records}{name}.backup.json"));
    for key in &unusable {
        store.put(key, Bytes::from("{")).await.unwrap();
    }
    let refused = backups
        .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
        .await
        .unwrap_err();
    let StorageError::UnusableRecords { records, .. } = &refused else {
        panic!("{refused}");
    };
    assert_eq!(records.len(), 2, "{refused}");
    assert!(unusable
        .iter()
        .all(|key| records.iter().any(|record| record.starts_with(key))));
}

#[tokio::test]
async fn a_pending_record_that_cannot_be_used_blocks_pruning_only_while_it_may_be_under_way() {
    let (cluster, store, backups, first, second) = two_backups().await;
    let owner = owner(&cluster).await;
    let (records, files) = (records(&owner), files(&owner));
    let pending = |written: chrono::DateTime<Utc>| {
        format!(
            "{records}{:020}-{}.pending.json",
            written.timestamp_millis(),
            uuid::Uuid::new_v4().simple()
        )
    };
    let young = pending(Utc::now());
    store.put(&young, Bytes::from("{")).await.unwrap();
    let refused = backups
        .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, StorageError::UnusableRecords { records, .. } if records[0].starts_with(&young)),
        "{refused}"
    );

    store.delete(&young).await.unwrap();
    let stale = pending(Utc::now() - chrono::Duration::hours(25));
    store.put(&stale, Bytes::from("{")).await.unwrap();
    assert_eq!(
        backups
            .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
            .await
            .unwrap(),
        2,
        "the first backup and the stale record are forgotten"
    );
    assert!(!keys(&store, &stale).await.contains(&stale));
    assert_eq!(backups.list(&owner).await.unwrap(), [second]);
    let copied = keys(&store, &files).await;
    assert!(
        first
            .files()
            .any(|key| !copied.contains(&format!("{files}{key}"))),
        "what only the first listed is deleted"
    );
}

#[tokio::test]
async fn a_pending_record_that_cannot_be_used_and_says_no_time_blocks_pruning() {
    let (cluster, store, backups, ..) = two_backups().await;
    let owner = owner(&cluster).await;
    let records = records(&owner);
    let timeless = format!(
        "{records}sometime-{}.pending.json",
        uuid::Uuid::new_v4().simple()
    );
    store.put(&timeless, Bytes::from("{")).await.unwrap();
    let before = keys(&store, "").await;
    let refused = backups
        .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, StorageError::UnusableRecords { records, .. } if records[0].starts_with(&timeless)),
        "{refused}"
    );
    assert_eq!(
        keys(&store, "").await,
        before,
        "it may be of a backup under way"
    );
}

#[tokio::test]
async fn a_record_written_before_records_had_a_version_reads_as_the_first() {
    let (cluster, store, backups, first, _) = two_backups().await;
    let owner = owner(&cluster).await;
    let records = records(&owner);
    let complete = keys(&store, &records)
        .await
        .into_iter()
        .find(|key| key.contains(&first.id.simple().to_string()))
        .unwrap();
    let mut older = record_of(&first);
    let fields = older.as_object_mut().unwrap();
    for added in ["version", "keys", "restore_window"] {
        fields.remove(added);
    }
    store
        .put(&complete, Bytes::from(serde_json::to_vec(&older).unwrap()))
        .await
        .unwrap();
    let listed = backups.list(&owner).await.unwrap();
    assert_eq!(listed[0].id, first.id);
    assert_eq!(listed[0].version, 1);
    assert!(listed[0].keys.is_empty());
    assert_eq!(
        backups
            .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(true))
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn nothing_is_deleted_once_the_claim_is_lost() {
    let (cluster, store, backups, ..) = two_backups().await;
    let owner = owner(&cluster).await;
    let before = keys(&store, "").await;

    let refused = backups
        .prune(&cleaned(), &owner, Duration::ZERO, &Claimed(false))
        .await
        .unwrap_err();
    assert!(matches!(refused, StorageError::Unheld(_)), "{refused}");
    assert_eq!(keys(&store, "").await, before, "pruning deletes nothing");

    let refused = backups.purge(&owner, &Claimed(false)).await.unwrap_err();
    assert!(matches!(refused, StorageError::Unheld(_)), "{refused}");
    assert_eq!(keys(&store, "").await, before, "nor does purging");
}
/// The right to write and delete, held for so many more checks.
struct Expiring(AtomicUsize);

impl Expiring {
    fn after(checks: usize) -> Self {
        Self(AtomicUsize::new(checks))
    }
}

#[async_trait]
impl Held for Expiring {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(self.still())
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(self.still())
    }
    fn still(&self) -> bool {
        self.0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    }
}

#[tokio::test]
async fn nothing_is_written_once_the_claim_is_lost() {
    let cluster = Cluster::new().await;
    written(&cluster).await;
    let files = take(&Backups::new(memory()), &cluster)
        .await
        .files()
        .count();
    assert!(files > 1);
    let counted = Arc::new(Counted {
        inner: memory(),
        puts: AtomicUsize::new(0),
        part: None,
    });
    let backups = Backups::new(counted.clone());
    let unheld = |taken: vellev_storage::Result<Option<Backup>>| {
        matches!(taken, Err(StorageError::Unheld(_)))
    };

    // Lost once the pending record is written: no file is copied.
    assert!(unheld(
        taken_while(&backups, &cluster, &Expiring::after(1)).await
    ));
    assert_eq!(counted.puts.load(Ordering::SeqCst), 1, "the pending record");
    // Lost once every file is copied: the backup is not completed.
    counted.puts.store(0, Ordering::SeqCst);
    let lasting = Expiring::after(1 + files);
    assert!(unheld(taken_while(&backups, &cluster, &lasting).await));
    assert_eq!(
        counted.puts.load(Ordering::SeqCst),
        1 + files,
        "no complete record"
    );
    assert_eq!(backups.list(&owner(&cluster).await).await.unwrap(), []);
    let records = records(&owner(&cluster).await);
    assert!(
        keys(&counted.inner, &records).await.is_empty(),
        "nor a pending one"
    );
}

#[tokio::test]
async fn no_upload_in_parts_lands_once_the_claim_is_lost() {
    let cluster = Cluster::new().await;
    written(&cluster).await;
    let files = take(&Backups::new(memory()), &cluster)
        .await
        .files()
        .count();
    let counted = Arc::new(Counted {
        inner: memory(),
        puts: AtomicUsize::new(0),
        part: Some(32),
    });
    let backups = Backups::new(counted.clone());
    let owner = owner(&cluster).await;
    let unheld = |taken: vellev_storage::Result<Option<Backup>>| {
        matches!(taken, Err(StorageError::Unheld(_)))
    };

    // Lost once one upload has begun: none lands, only the pending record.
    assert!(unheld(
        taken_while(&backups, &cluster, &Expiring::after(2)).await
    ));
    assert_eq!(counted.puts.load(Ordering::SeqCst), 1, "the pending record");
    assert!(keys(&counted.inner, &self::files(&owner)).await.is_empty());
    // Held to the last part of the last file: every one lands, in parts.
    counted.puts.store(0, Ordering::SeqCst);
    let lasting = Expiring::after(1 + 2 * files);
    assert!(unheld(taken_while(&backups, &cluster, &lasting).await));
    assert_eq!(counted.puts.load(Ordering::SeqCst), 1 + files);
    assert_eq!(backups.list(&owner).await.unwrap(), []);
}

/// A tenant's store that takes so long to read a file from, once a backup
/// has begun to copy, that the claim is lost meanwhile.
#[derive(Debug)]
struct LosingAsRead {
    inner: Arc<dyn Blobs>,
    backups: Arc<dyn Blobs>,
    lost: Arc<AtomicBool>,
}

#[async_trait]
impl Blobs for LosingAsRead {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if !self.backups.list("_backups/").await?.is_empty() {
            self.lost.store(true, Ordering::SeqCst);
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

/// The right to write and delete, until told it is lost.
struct Until(Arc<AtomicBool>);

#[async_trait]
impl Held for Until {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(self.still())
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(self.still())
    }
    fn still(&self) -> bool {
        !self.0.load(Ordering::SeqCst)
    }
}

#[tokio::test]
async fn a_file_read_as_the_claim_was_lost_is_not_written() {
    let cluster = Cluster::new().await;
    written(&cluster).await;
    let store = memory();
    let lost = Arc::new(AtomicBool::new(false));
    let slow = Cluster {
        blobs: Arc::new(LosingAsRead {
            inner: cluster.blobs.clone(),
            backups: store.clone(),
            lost: lost.clone(),
        }),
        ..cluster
    };
    let backups = Backups::new(store.clone());
    let taken = taken_while(&backups, &slow, &Until(lost)).await;
    assert!(matches!(taken, Err(StorageError::Unheld(_))), "{taken:?}");
    assert!(
        keys(&store, "").await.is_empty(),
        "no file is written, and the pending record is forgotten"
    );
}

#[tokio::test]
async fn nothing_is_copied_from_a_backup_once_the_claim_is_lost() {
    let cluster = Cluster::new().await;
    let backups = Backups::new(memory());
    written(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let into = Cluster {
        blobs: memory(),
        ..Cluster::new().await
    };
    let lost = into.blobs.clone();
    let refused = restored_from(&backups, &backup, &into, &Expiring::after(1))
        .await
        .unwrap_err();
    assert!(matches!(refused, StorageError::Unheld(_)), "{refused}");
    assert!(
        keys(&lost, "").await.is_empty(),
        "the head is read while the claim is held, and nothing written once it is not"
    );
}

#[tokio::test]
async fn a_backup_lacking_a_file_is_mended_from_the_tenants_store_while_it_has_it() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let file = backup.files().next().unwrap().clone();
    let kept = format!("{}{file}", files(&owner(&cluster).await));

    store.delete(&kept).await.unwrap();
    let lacking = backups
        .mended(&cluster.blobs, &backup, &Claimed(true))
        .await
        .unwrap();
    assert_eq!(lacking, [] as [String; 0]);
    store.get(&kept).await.unwrap();

    store.delete(&kept).await.unwrap();
    cluster.blobs.delete(&file).await.unwrap();
    let lacking = backups
        .mended(&cluster.blobs, &backup, &Claimed(true))
        .await
        .unwrap();
    assert_eq!(lacking, [kept], "what the tenant's store lacks too");
}

/// The right to delete, renewed with the coordinator once and found lost
/// the next time.
struct RenewedOnce(AtomicUsize);

#[async_trait]
impl Held for RenewedOnce {
    async fn held(&self) -> vellev_storage::Result<bool> {
        Ok(self.0.fetch_add(1, Ordering::SeqCst) == 0)
    }
    async fn confirmed(&self) -> vellev_storage::Result<bool> {
        Ok(self.0.fetch_add(1, Ordering::SeqCst) == 0)
    }
    fn still(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn deleting_asks_the_coordinator_again_before_each_batch() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    take(&backups, &cluster).await;
    let files = files(&owner(&cluster).await);
    let before = keys(&store, &files).await.len();
    for n in 0..DELETED_AT_ONCE + 4 {
        store
            .put(&format!("{files}left/{n}"), Bytes::from("left"))
            .await
            .unwrap();
    }
    let held = RenewedOnce(AtomicUsize::new(0));
    let refused = backups
        .prune(&cleaned(), &owner(&cluster).await, Duration::ZERO, &held)
        .await
        .unwrap_err();
    assert!(matches!(refused, StorageError::Unheld(_)), "{refused}");
    assert_eq!(
        keys(&store, &files).await.len(),
        before + 4,
        "one batch went, and no more once the coordinator was asked again"
    );
}

#[tokio::test]
async fn a_partition_that_never_committed_is_backed_up_as_empty_beside_one_that_did() {
    let cluster = Cluster::new().await;
    written(&cluster).await;
    let other = PartitionKey {
        partition: PartitionNumber(1),
        ..cluster.key.clone()
    };
    cluster.coordinator.register(&other).await.unwrap();
    let backups = Backups::new(memory());
    let copied = backups
        .copy(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner(&cluster).await,
            &[other.clone(), cluster.key.clone()],
            &Claimed(true),
        )
        .await
        .unwrap()
        .unwrap();
    let backup = backups.complete(copied, &Claimed(true)).await.unwrap();
    let empty = &backup.partitions[0];
    assert_eq!((empty.partition, &empty.head), (other.partition, &None));
    assert!(empty.files.is_empty());
    assert_eq!(backup.position(), backup.partitions[1].position);
}

#[test]
fn a_backup_says_where_its_default_partition_was() {
    let taken = |partition, position| vellev_storage::backups::Taken {
        partition,
        incarnation: Incarnation(1),
        position: LogPosition(position),
        head: None,
        files: Vec::new(),
        left_out: Vec::new(),
    };
    let backup = Backup {
        version: RECORD_VERSION,
        id: uuid::Uuid::new_v4(),
        tenant: TenantId::new("acme").unwrap(),
        lineage: Lineage(uuid::Uuid::new_v4()),
        cluster: ClusterId(uuid::Uuid::new_v4()),
        taken_at: Utc::now(),
        partitions: vec![
            taken(PartitionNumber(1), 7),
            taken(PartitionNumber::DEFAULT, 3),
        ],
        left_out: Vec::new(),
        partial: false,
        keys: Vec::new(),
        restore_window: None,
        request: None,
    };
    assert_eq!(backup.position(), LogPosition(3));
}

#[tokio::test]
async fn a_backup_listing_a_file_outside_its_partition_is_not_restored() {
    let cluster = Cluster::new().await;
    let backups = Backups::new(memory());
    written(&cluster).await;
    let mut backup = take(&backups, &cluster).await;
    backup.partitions[0]
        .files
        .push("beta/0/segment/stray.segment".into());
    let refused = backups.source(&backup).unwrap_err();
    assert!(
        matches!(&refused, StorageError::Corrupt { key, .. } if key == "beta/0/segment/stray.segment"),
        "{refused}"
    );
}

/// A store that loses the first file written to it, as if a prune had
/// deleted it under a backup whose claim ran out.
#[derive(Debug)]
struct Losing {
    inner: Arc<dyn Blobs>,
    lost: AtomicBool,
}

#[async_trait]
impl Blobs for Losing {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/data/") && !self.lost.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_backup_is_complete_only_once_every_file_it_lists_is_there() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(Arc::new(Losing {
        inner: store.clone(),
        lost: AtomicBool::new(false),
    }));
    written(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let files = keys(&store, &files(&owner(&cluster).await)).await;
    assert_eq!(files.len(), backup.partitions[0].files.len());
}

/// The tenant of `cluster` removed and purged, and one of its name made.
async fn made_again(cluster: &Cluster) -> Owner {
    assert!(cluster.coordinator.remove(&cluster.key).await.unwrap());
    purge(cluster.coordinator.as_ref(), &cluster.key.tenant).await;
    cluster.coordinator.register(&cluster.key).await.unwrap();
    owner(cluster).await
}

/// The key of the complete record of `backup`, kept among `records`.
fn complete_key(records: &str, backup: &Backup) -> String {
    format!(
        "{records}{:020}-{}.backup.json",
        backup.taken_at.timestamp_millis(),
        backup.id.simple()
    )
}

const NONE: [String; 0] = [];

#[tokio::test]
async fn a_tenant_made_again_under_a_name_has_nothing_of_the_backups_of_the_one_before() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let before = owner(&cluster).await;
    let old = take(&backups, &cluster).await;
    assert_eq!((old.lineage, old.cluster), (before.lineage, before.cluster));
    let kept = keys(&store, "").await;
    assert!(
        kept.iter().all(|key| kept_by(&before, key)),
        "all of it lies under its lineage and its cluster: {kept:?}"
    );

    let again = made_again(&cluster).await;
    assert_ne!(again.lineage, before.lineage);
    assert_eq!(backups.list(&again).await.unwrap(), []);
    assert_eq!(backups.find(&again, old.id).await.unwrap(), None);
    let pruned = backups
        .prune(&cleaned(), &again, Duration::ZERO, &Claimed(true))
        .await;
    assert_eq!(pruned.unwrap(), 0);
    assert!(!backups.any_kept(&again).await.unwrap());
    let purged = backups.purge(&again, &Claimed(true)).await;
    assert_eq!(purged.unwrap(), 0);
    assert_eq!(
        keys(&store, "").await,
        kept,
        "nothing of the one before is touched"
    );

    written(&cluster).await;
    let new = take(&backups, &cluster).await;
    assert_eq!(
        backups.list(&again).await.unwrap(),
        std::slice::from_ref(&new)
    );
    assert_eq!(
        backups.list(&before).await.unwrap(),
        std::slice::from_ref(&old)
    );
    assert_eq!(
        backups.of_any(&cluster.key.tenant).await.unwrap(),
        [old.clone(), new.clone()],
        "whoever has lost a tenant sees every backup of its name"
    );

    // The one before, purged, takes nothing of the one made since with it.
    assert!(backups.any_kept(&before).await.unwrap());
    let purged = backups.purge(&before, &Claimed(true)).await;
    assert_eq!(purged.unwrap(), kept.len());
    let left = keys(&store, "").await;
    assert!(!left.is_empty() && left.iter().all(|key| kept_by(&again, key)));
    assert_eq!(
        backups.list(&again).await.unwrap(),
        std::slice::from_ref(&new)
    );
    let lacking = backups.mended(&memory(), &new, &Claimed(true)).await;
    assert_eq!(lacking.unwrap(), NONE, "every file it lists is there");
}

/// `owner`'s tenant as another cluster knows it.
fn elsewhere(owner: &Owner) -> Owner {
    Owner {
        cluster: ClusterId(uuid::Uuid::new_v4()),
        ..owner.clone()
    }
}

#[tokio::test]
async fn a_cluster_restores_from_what_another_took_of_its_tenant_and_deletes_none_of_it() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let writer = written(&cluster).await;
    // The cluster the tenant was adopted from, and this one, which took it
    // up: the same tenant, each backing it up under its own id.
    let live = owner(&cluster).await;
    let taken_live = take(&backups, &cluster).await;
    let theirs = keys(&store, "").await;
    assert!(theirs.iter().all(|key| kept_by(&live, key)));

    let drill = elsewhere(&live);
    assert_eq!(
        backups.list(&drill).await.unwrap(),
        std::slice::from_ref(&taken_live),
        "it lists what the other took of its tenant"
    );
    let lost = Cluster {
        blobs: memory(),
        ..Cluster::new().await
    };
    restored_from(&backups, &taken_live, &lost, &Claimed(true))
        .await
        .unwrap();
    writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();
    let copied = backups.copy(
        &cluster.blobs,
        cluster.coordinator.as_ref(),
        &drill,
        std::slice::from_ref(&cluster.key),
        &Claimed(true),
    );
    let copied = copied.await.unwrap().unwrap();
    let taken_drill = backups.complete(copied, &Claimed(true)).await.unwrap();
    assert_eq!(taken_drill.cluster, drill.cluster);
    let ours: BTreeSet<String> = keys(&store, "")
        .await
        .difference(&theirs)
        .cloned()
        .collect();
    assert!(
        ours.iter().all(|key| kept_by(&drill, key)),
        "every file it needs is copied under its own id, sharing none: {ours:?}"
    );
    assert_eq!(
        ours.iter().filter(|key| key.contains("/data/")).count(),
        taken_drill.files().count()
    );
    assert_eq!(
        backups.list(&live).await.unwrap(),
        [taken_live.clone(), taken_drill.clone()]
    );

    // It prunes, and purges, only what it took.
    let pruned = backups
        .prune(&cleaned(), &drill, Duration::ZERO, &Claimed(true))
        .await;
    assert_eq!(pruned.unwrap(), 0, "its newest is its one");
    assert_eq!(keys(&store, "").await.len(), theirs.len() + ours.len());
    assert!(backups.any_kept(&drill).await.unwrap());
    let purged = backups.purge(&drill, &Claimed(true)).await;
    assert_eq!(purged.unwrap(), ours.len());
    assert_eq!(keys(&store, "").await, theirs, "the other's is as it was");
    assert!(!backups.any_kept(&drill).await.unwrap());
    assert_eq!(backups.list(&live).await.unwrap(), [taken_live]);
}

#[tokio::test]
async fn a_record_that_says_no_lineage_or_cluster_is_nobodys() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let own = owner(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let tenant = &own.tenant;
    // As a release before tenants had lineages kept them: under the name
    // alone, saying neither.
    let mut before = record_of(&backup);
    for unsaid in ["lineage", "cluster"] {
        before.as_object_mut().unwrap().remove(unsaid);
    }
    let before = Bytes::from(serde_json::to_vec(&before).unwrap());
    let old = [
        complete_key(&format!("_backups/{tenant}/backups/"), &backup),
        format!("_backups/{tenant}/files/{}", backup.files().next().unwrap()),
    ];
    for key in &old {
        store.put(key, before.clone()).await.unwrap();
    }
    let kept = keys(&store, "").await;

    assert_eq!(
        backups.list(&own).await.unwrap(),
        std::slice::from_ref(&backup)
    );
    assert_eq!(
        backups.of_any(tenant).await.unwrap(),
        std::slice::from_ref(&backup),
        "it is not there to be taken up"
    );
    assert_eq!(backups.find(&own, backup.id).await.unwrap(), Some(backup));
    let pruned = backups
        .prune(&cleaned(), &own, Duration::ZERO, &Claimed(true))
        .await;
    assert_eq!(pruned.unwrap(), 0);
    assert_eq!(keys(&store, "").await, kept);
    backups.purge(&own, &Claimed(true)).await.unwrap();
    assert_eq!(
        keys(&store, "").await,
        BTreeSet::from(old),
        "nor purged with any tenant of the name"
    );
}

/// The release before lineages lists `_backups/{tenant}/backups/` and
/// `_backups/{tenant}/files/` to their ends as its own, and deletes under
/// them whatever no record it reads lists: so nothing of this release may
/// lie under either, or a node of that release, run beside this one or
/// after a rollback, prunes the files of every backup this one takes.
#[tokio::test]
async fn nothing_this_release_keeps_lies_where_the_release_before_looks() {
    let cluster = Cluster::new().await;
    let listings = Arc::new(Listings {
        inner: memory(),
        listed: std::sync::Mutex::default(),
    });
    let store: Arc<dyn Blobs> = listings.clone();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let own = owner(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let Owner {
        tenant,
        lineage,
        cluster: by,
    } = &own;
    let (before_records, before_files) = (
        format!("_backups/{tenant}/backups/"),
        format!("_backups/{tenant}/files/"),
    );
    let kept = keys(&store, &format!("_backups/{tenant}/")).await;
    assert!(!kept.is_empty());
    let record = complete_key(&records(&own), &backup);
    assert!(kept.contains(&record), "{kept:?}");
    assert!(record.starts_with(&format!("_backups/{tenant}/records/{lineage}/{by}/")));
    let file = format!("{}{}", files(&own), backup.files().next().unwrap());
    assert!(kept.contains(&file), "{kept:?}");
    assert!(file.starts_with(&format!("_backups/{tenant}/data/{lineage}/{by}/")));
    for key in &kept {
        assert!(
            !key.starts_with(&before_records) && !key.starts_with(&before_files),
            "{key} lies where the release before looks"
        );
    }
    assert!(keys(&store, &before_records).await.is_empty());
    assert!(keys(&store, &before_files).await.is_empty());

    // Nor does anything of this release look there: finding backups lists
    // the records' place alone, and pruning and purging list records and
    // files under the lineage and cluster alone.
    let (listed_records, listed_files) = (
        format!("_backups/{tenant}/records/"),
        format!("_backups/{tenant}/data/"),
    );
    listings.listed();
    backups.of_any(tenant).await.unwrap();
    assert_eq!(listings.listed(), std::slice::from_ref(&listed_records));
    backups.list(&own).await.unwrap();
    assert_eq!(listings.listed(), [format!("{listed_records}{lineage}/")]);
    backups.find(&own, backup.id).await.unwrap();
    assert_eq!(listings.listed(), [format!("{listed_records}{lineage}/")]);
    backups
        .prune(&cleaned(), &own, Duration::ZERO, &Claimed(true))
        .await
        .unwrap();
    backups.any_kept(&own).await.unwrap();
    backups.purge(&own, &Claimed(true)).await.unwrap();
    let listed = listings.listed();
    assert!(!listed.is_empty());
    for prefix in listed {
        assert!(
            prefix.starts_with(&format!("{listed_records}{lineage}/{by}/"))
                || prefix.starts_with(&format!("{listed_files}{lineage}/{by}/"))
                // What was shipped (DW-668), under the same lineage and cluster.
                || prefix.starts_with(&format!("_backups/{tenant}/ship/{lineage}/{by}/")),
            "{prefix} was listed"
        );
    }
}

/// Object storage that notes each prefix listed of it.
#[derive(Debug)]
struct Listings {
    inner: Arc<dyn Blobs>,
    listed: std::sync::Mutex<Vec<String>>,
}

impl Listings {
    /// The prefixes listed since last asked.
    fn listed(&self) -> Vec<String> {
        std::mem::take(&mut self.listed.lock().unwrap())
    }
}

#[async_trait]
impl Blobs for Listings {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.listed.lock().unwrap().push(prefix.to_string());
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_record_lying_where_it_does_not_say_is_no_backup_to_take_a_tenant_up_from() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let own = owner(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let record = Bytes::from(serde_json::to_vec(&backup).unwrap());
    let another = Owner {
        lineage: Lineage(uuid::Uuid::new_v4()),
        ..own.clone()
    };
    for misplaced in [&another, &elsewhere(&own)] {
        let misplaced = complete_key(&records(misplaced), &backup);
        store.put(&misplaced, record.clone()).await.unwrap();
    }
    let mut named = record_of(&backup);
    named["tenant"] = json!("beta");
    named["id"] = json!(uuid::Uuid::new_v4());
    let named = Bytes::from(serde_json::to_vec(&named).unwrap());
    let beside = format!("{}1-another.backup.json", records(&own));
    store.put(&beside, named).await.unwrap();

    assert_eq!(
        backups.of_any(&own.tenant).await.unwrap(),
        std::slice::from_ref(&backup)
    );
    assert_eq!(backups.list(&another).await.unwrap(), []);
    assert_eq!(backups.list(&own).await.unwrap(), [backup]);
}

/// A store in which a complete record lands, and is then said to have
/// failed: as a write the store had when the node gave up on it does.
#[derive(Debug)]
struct LandingUnsaid(Arc<dyn Blobs>);

#[async_trait]
impl Blobs for LandingUnsaid {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.0.put(key, bytes).await?;
        match key.ends_with(".backup.json") {
            true => Err(unanswered(key, Duration::from_secs(1))),
            false => Ok(()),
        }
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.0.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.0.delete(key).await
    }
}

#[tokio::test]
async fn a_backup_whose_complete_record_is_not_known_to_be_written_leaves_none() {
    let cluster = Cluster::new().await;
    written(&cluster).await;
    let store = memory();
    let backups = Backups::new(Arc::new(LandingUnsaid(store.clone())));
    let taken = taken_while(&backups, &cluster, &Claimed(true)).await;
    assert!(taken.is_err(), "{taken:?}");
    let owner = owner(&cluster).await;
    let records = keys(&store, &records(&owner)).await;
    assert!(
        records.is_empty(),
        "neither the complete record, which landed, nor the pending one: {records:?}"
    );
    assert_eq!(Backups::new(store).list(&owner).await.unwrap(), []);
}

/// A backup store that takes so long to read a file from that the claim is
/// lost meanwhile.
#[derive(Debug)]
struct LosingAsFetched {
    inner: Arc<dyn Blobs>,
    lost: Arc<AtomicBool>,
}

#[async_trait]
impl Blobs for LosingAsFetched {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        if key.contains("/data/") {
            self.lost.store(true, Ordering::SeqCst);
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

#[tokio::test]
async fn a_file_read_as_the_claim_was_lost_is_not_copied() {
    let cluster = Cluster::new().await;
    let store = memory();
    written(&cluster).await;
    let backup = take(&Backups::new(store.clone()), &cluster).await;
    let lost = Arc::new(AtomicBool::new(false));
    let slow = Backups::new(Arc::new(LosingAsFetched {
        inner: store,
        lost: lost.clone(),
    }));
    let into = Cluster {
        blobs: memory(),
        ..Cluster::new().await
    };
    let primary = into.blobs.clone();
    let refused = restored_from(&slow, &backup, &into, &Until(lost)).await;
    let refused = refused.unwrap_err();
    assert!(matches!(refused, StorageError::Unheld(_)), "{refused}");
    assert!(
        keys(&primary, "").await.is_empty(),
        "nothing read once the claim was lost is written"
    );
}

#[tokio::test]
async fn purging_asks_the_coordinator_again_before_each_batch() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    take(&backups, &cluster).await;
    let owner = owner(&cluster).await;
    for n in 0..DELETED_AT_ONCE + 4 {
        let left = format!("{}left/{n}", files(&owner));
        store.put(&left, Bytes::from("left")).await.unwrap();
    }
    let before = keys(&store, "").await.len();
    let held = RenewedOnce(AtomicUsize::new(0));
    let refused = backups.purge(&owner, &held).await.unwrap_err();
    assert!(matches!(refused, StorageError::Unheld(_)), "{refused}");
    assert_eq!(
        keys(&store, "").await.len(),
        before - DELETED_AT_ONCE,
        "one batch went, and no more once the coordinator was asked again"
    );
}

#[tokio::test(start_paused = true)]
async fn a_listing_is_given_up_once_one_answer_of_it_takes_too_long_however_long_the_whole() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let second = Duration::from_secs(1);
    let slowly = ThrottleConfig {
        wait_list_per_entry: second,
        ..ThrottleConfig::default()
    };
    let store = ObjectBlobs::new(Arc::new(ThrottledStore::new(InMemory::new(), slowly)));
    for n in 0..5 {
        let key = format!("listed/{n}");
        store.put(&key, Bytes::from("listed")).await.unwrap();
    }
    let started = tokio::time::Instant::now();
    let listed = store.list_within("listed/", second * 2).await.unwrap();
    assert_eq!(listed.len(), 5);
    assert!(
        started.elapsed() >= second * 5,
        "the whole took longer than any one answer may"
    );
    let refused = store.list_within("listed/", second / 2).await.unwrap_err();
    assert!(matches!(refused, StorageError::Blob { .. }), "{refused}");

    // A store that says nothing of how it lists is given that long for the
    // whole.
    let whole = LandingUnsaid(Arc::new(store));
    let refused = whole.list_within("listed/", second * 2).await.unwrap_err();
    assert!(matches!(refused, StorageError::Blob { .. }), "{refused}");
    assert_eq!(
        whole
            .list_within("listed/", second * 6)
            .await
            .unwrap()
            .len(),
        5
    );
}

/// A store each delete from which takes a second.
#[derive(Debug)]
struct DeletingSlowly(Arc<dyn Blobs>);

#[async_trait]
impl Blobs for DeletingSlowly {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.0.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.0.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        tokio::time::sleep(Duration::from_secs(1)).await;
        self.0.delete(key).await
    }
}

#[tokio::test(start_paused = true)]
async fn the_files_of_a_batch_are_deleted_together() {
    let store = memory();
    let gone = Owner {
        tenant: TenantId::new("acme").unwrap(),
        lineage: Lineage(uuid::Uuid::new_v4()),
        cluster: ClusterId(uuid::Uuid::new_v4()),
    };
    let batches = 3;
    for n in 0..batches * DELETED_AT_ONCE {
        let kept = format!("{}{n}", files(&gone));
        store.put(&kept, Bytes::from("kept")).await.unwrap();
    }
    let backups = Backups::new(Arc::new(DeletingSlowly(store.clone())));
    let started = tokio::time::Instant::now();
    let purged = backups.purge(&gone, &Claimed(true)).await.unwrap();
    assert_eq!(purged, batches * DELETED_AT_ONCE);
    assert!(keys(&store, "").await.is_empty());
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(batches as u64),
        "as long as one delete for each batch"
    );
}

#[tokio::test]
async fn a_backup_says_when_it_was_taken_by_its_clock_to_the_microsecond() {
    let cluster = Cluster::new().await;
    written(&cluster).await;
    // A clock to the nanosecond, as a Linux machine's is: a coordinator
    // keeps the time a restore went back to to the microsecond, and a
    // backup that said a finer one would be another time read back.
    let fine = chrono::DateTime::<Utc>::from_timestamp(1_760_000_000, 123_456_789).unwrap();
    let clock = Arc::new(ManualClock::starting_at(fine));
    let backups = Backups::new(memory()).timed_by(clock);
    let backup = take(&backups, &cluster).await;
    assert_eq!(backup.taken_at.timestamp(), 1_760_000_000);
    assert_eq!(backup.taken_at.timestamp_subsec_nanos(), 123_456_000);
    let own = owner(&cluster).await;
    assert_eq!(backups.list(&own).await.unwrap(), [backup]);
}

/// Object storage that notes everything asked of it, by what was asked
/// and of which key, and reads nothing once told to go unanswered.
#[derive(Debug)]
struct Asked {
    inner: Arc<dyn Blobs>,
    asked: std::sync::Mutex<Vec<(&'static str, String)>>,
    unanswering: AtomicBool,
    /// Whether a file read in parts goes after its first part.
    going: AtomicBool,
}

impl Asked {
    /// A store that hands a file on a thousand bytes at a time.
    fn of_small_parts() -> Arc<Self> {
        let parts = Transfers {
            part_bytes: 1_000,
            ..Transfers::default()
        };
        Arc::new(Self {
            inner: Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())).transferring(parts)),
            asked: std::sync::Mutex::default(),
            unanswering: AtomicBool::new(false),
            going: AtomicBool::new(false),
        })
    }

    /// What was asked since last asked.
    fn asked(&self) -> Vec<(&'static str, String)> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }

    fn note(&self, asked: &'static str, key: &str) {
        self.asked.lock().unwrap().push((asked, key.to_string()));
    }
}

#[async_trait]
impl Blobs for Asked {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.note("put", key);
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.note("get", key);
        if self.unanswering.load(Ordering::SeqCst) {
            return Err(unanswered(key, Duration::from_secs(1)));
        }
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.note("list", prefix);
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.note("delete", key);
        self.inner.delete(key).await
    }
    fn parts<'a>(
        &'a self,
        key: &'a str,
    ) -> futures::stream::BoxStream<'a, vellev_storage::Result<Bytes>> {
        use futures::StreamExt;
        self.note("parts", key);
        if self.unanswering.load(Ordering::SeqCst) {
            let unanswered = unanswered(key, Duration::from_secs(1));
            return futures::stream::once(async { Err(unanswered) }).boxed();
        }
        if self.going.load(Ordering::SeqCst) {
            let gone =
                futures::stream::once(async { Err(StorageError::Missing { key: key.into() }) });
            return self.inner.parts(key).take(1).chain(gone).boxed();
        }
        self.inner.parts(key)
    }
}

/// The parts `store` hands the file under `key` on in, or why not.
async fn parts_of(store: &dyn Blobs, key: &str) -> vellev_storage::Result<Vec<Bytes>> {
    use futures::TryStreamExt;
    store.parts(key).try_collect().await
}

/// The first file `backup` lists of `kind`.
fn file_of<'a>(backup: &'a Backup, kind: &str) -> &'a String {
    let of_kind = |key: &&String| key.contains(&format!("/{kind}/"));
    let found = backup.files().find(of_kind);
    found.unwrap_or_else(|| panic!("the backup lists no {kind}"))
}

/// A tenant whose backup lists a file of every kind there is: a segment
/// large enough to have an index, its vectors, the checkpoint, and a log
/// committed since.
async fn written_of_every_kind(cluster: &Cluster) -> Writer {
    let writer = cluster.writer().await.merging_with(Merging {
        clustered_above: 4_000,
        ..Merging::default()
    });
    writer.commit(vec![create("notes")]).await.unwrap();
    let rows: Vec<u32> = (0..4_100).collect();
    for batch in rows.chunks(250) {
        let row = |n: &u32| {
            let angle = (n % 8) as f32 * std::f32::consts::FRAC_PI_4 + (n % 97) as f32 * 1e-3;
            Mutation::Upsert {
                collection: name("notes"),
                id: ObjectId(uuid::Uuid::from_u128(u128::from(*n))),
                properties: json!({ "n": n }).as_object().unwrap().clone(),
                vector: Some(vec![angle.cos(), angle.sin()]),
                only_if_version: None,
            }
        };
        writer
            .commit(batch.iter().map(row).collect())
            .await
            .unwrap();
    }
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 1, 10)]).await.unwrap();
    writer
}

const KINDS: [&str; 5] = ["segment", "vectors", "index", "manifest", "log"];

#[tokio::test]
async fn a_backups_source_reads_every_file_the_backup_lists_by_the_key_it_had() {
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    written_of_every_kind(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let head = backup.partitions[0].head.as_ref().unwrap();
    assert!(
        backup.files().any(|key| key == head),
        "the head is among them"
    );
    let source = backups.source(&backup).unwrap();
    store.asked();
    for kind in KINDS {
        let key = file_of(&backup, kind);
        let written = cluster.blobs.get(key).await.unwrap();
        assert_eq!(source.get(key).await.unwrap(), written, "{key}");
        let parts = parts_of(&source, key).await.unwrap();
        assert_eq!(parts.concat(), written, "{key} in parts");
    }
    for key in backup.files() {
        let written = cluster.blobs.get(key).await.unwrap();
        assert_eq!(source.get(key).await.unwrap(), written, "{key}");
    }

    // Each was read from where the cluster that took the backup keeps it,
    // of the tenant of the backup's lineage, and nothing else was asked.
    let asked = store.asked();
    assert_eq!(asked.len(), 2 * KINDS.len() + backup.files().count());
    let kept = files(&owner(&cluster).await);
    for (asked, key) in asked {
        assert!(matches!(asked, "get" | "parts"), "{asked} {key}");
        let had = key.strip_prefix(&kept);
        let had = had.unwrap_or_else(|| panic!("{key} was read, outside {kept}"));
        assert!(backup.files().any(|listed| listed == had), "{key}");
    }
}

#[tokio::test]
async fn a_backups_source_hands_a_file_on_a_part_at_a_time_and_never_reads_it_whole() {
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    written_of_every_kind(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let source = backups.source(&backup).unwrap();
    let kept = files(&owner(&cluster).await);
    for kind in ["segment", "vectors", "index"] {
        let key = file_of(&backup, kind);
        store.asked();
        let parts = parts_of(&source, key).await.unwrap();
        assert!(parts.len() > 1, "{key} came as {} part", parts.len());
        assert!(parts.iter().all(|part| part.len() <= 1_000), "{key}");
        assert_eq!(
            store.asked(),
            [("parts", format!("{kept}{key}"))],
            "the store was asked for it in parts, and never for the whole of it"
        );
    }
}

#[tokio::test]
async fn nothing_is_written_deleted_or_listed_through_a_backups_source() {
    use futures::StreamExt;
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let source = backups.source(&backup).unwrap();
    let dyn_store: Arc<dyn Blobs> = store.clone();
    let before = keys(&dyn_store, "").await;
    store.asked();

    let listed = file_of(&backup, "segment");
    let kept = format!("{}{listed}", files(&owner(&cluster).await));
    let prefix = Layout(&cluster.key).prefix();
    let refused = |refused: StorageError, of: &str| match refused {
        StorageError::Blob { key, source } => {
            assert_eq!(key, of);
            assert!(source.to_string().contains("only read from"), "{source}");
        }
        other => panic!("{of}: {other}"),
    };
    for key in [
        listed.as_str(),
        kept.as_str(),
        "tenant-a/0/segment/new.segment",
    ] {
        refused(source.put(key, Bytes::from("x")).await.unwrap_err(), key);
        // Nor a part at a time, of which none is taken.
        let untouched = futures::stream::poll_fn(|_| -> std::task::Poll<Option<_>> {
            panic!("a part was taken");
        });
        let in_parts = source.put_parts(key, untouched.boxed()).await;
        refused(in_parts.unwrap_err(), key);
        refused(source.delete(key).await.unwrap_err(), key);
    }
    for prefix in [prefix.as_str(), "", "_backups/"] {
        refused(source.list(prefix).await.unwrap_err(), prefix);
        let within = source.list_within(prefix, Duration::from_secs(1)).await;
        refused(within.unwrap_err(), prefix);
    }
    assert_eq!(store.asked(), [], "nothing was asked of the store");
    assert_eq!(keys(&dyn_store, "").await, before);
    store.asked();

    // Nor does it keep a copy of anything on local disk, or fetch one.
    assert!(source.local(listed).await.unwrap().is_none());
    assert!(source.fetch_local(listed).await.unwrap().is_none());
    source.forget_local(&prefix).await.unwrap();
    assert_eq!(store.asked(), []);
}

#[tokio::test]
async fn a_file_a_backup_lists_and_the_store_lost_is_said_of_the_backup_however_it_is_read() {
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let source = backups.source(&backup).unwrap();
    let (lost, there) = (file_of(&backup, "segment"), file_of(&backup, "manifest"));
    let kept = format!("{}{lost}", files(&owner(&cluster).await));
    store.delete(&kept).await.unwrap();

    let lacks = |error: StorageError| match error {
        StorageError::BackupLacks {
            tenant,
            backup: id,
            file,
        } => {
            assert_eq!((tenant, id), (cluster.key.tenant.clone(), backup.id));
            assert_eq!(&file, lost, "by the key it had, not where it was kept");
        }
        other => panic!("{other}"),
    };
    lacks(source.get(lost).await.unwrap_err());
    lacks(parts_of(&source, lost).await.unwrap_err());
    assert!(source.get(there).await.is_ok());
    assert!(parts_of(&source, there).await.is_ok());

    // A store that does not answer has not lost the file: the backup is
    // not said to lack it.
    store.unanswering.store(true, Ordering::SeqCst);
    for key in [lost, there] {
        for failed in [
            source.get(key).await.unwrap_err(),
            parts_of(&source, key).await.unwrap_err(),
        ] {
            assert!(matches!(failed, StorageError::Blob { .. }), "{failed}");
        }
    }
}

#[tokio::test]
async fn a_backups_source_reads_no_file_the_backup_does_not_list() {
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    let writer = written(&cluster).await;
    let first = take(&backups, &cluster).await;
    writer.flush().await.unwrap();
    let second = take(&backups, &cluster).await;
    // A file the cluster keeps for its second backup, beside those of the
    // first, in the one place it keeps both.
    let later = second
        .files()
        .find(|key| !first.files().any(|had| had == *key));
    let later = later.expect("the second backup lists a file the first does not");
    let kept = format!("{}{later}", files(&owner(&cluster).await));
    let dyn_store: Arc<dyn Blobs> = store.clone();
    assert!(keys(&dyn_store, "").await.contains(&kept));

    let source = backups.source(&first).unwrap();
    store.asked();
    let unlisted = |error: StorageError, of: &str| match error {
        StorageError::Corrupt { key, reason } => {
            assert_eq!(key, of);
            assert_eq!(reason, format!("backup {} does not list it", first.id));
        }
        other => panic!("{of}: {other}"),
    };
    for key in [later.as_str(), kept.as_str(), "", "../x"] {
        unlisted(source.get(key).await.unwrap_err(), key);
        unlisted(parts_of(&source, key).await.unwrap_err(), key);
    }
    assert_eq!(store.asked(), [], "nothing was asked of the store");
    let written = cluster.blobs.get(later).await.unwrap();
    let second = backups.source(&second).unwrap();
    assert_eq!(second.get(later).await.unwrap(), written);
}

#[tokio::test]
async fn a_backups_source_reads_only_what_the_cluster_that_took_the_backup_keeps() {
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    // Two clusters' backups of the one tenant: each lists the same files
    // by the same keys, and keeps its own copy of each.
    let live = owner(&cluster).await;
    let taken_live = take(&backups, &cluster).await;
    let drill = elsewhere(&live);
    let copied = backups.copy(
        &cluster.blobs,
        cluster.coordinator.as_ref(),
        &drill,
        std::slice::from_ref(&cluster.key),
        &Claimed(true),
    );
    let copied = copied.await.unwrap().unwrap();
    let taken_drill = backups.complete(copied, &Claimed(true)).await.unwrap();
    let listed: Vec<&String> = taken_live.files().collect();
    assert_eq!(taken_drill.files().collect::<Vec<_>>(), listed);

    let (of_live, of_drill) = (
        backups.source(&taken_live).unwrap(),
        backups.source(&taken_drill).unwrap(),
    );
    store.asked();
    for (source, by) in [(&of_live, &live), (&of_drill, &drill)] {
        for key in &listed {
            source.get(key).await.unwrap();
            parts_of(source, key).await.unwrap();
        }
        let asked = store.asked();
        assert_eq!(asked.len(), 2 * listed.len());
        for (_, key) in asked {
            assert!(key.starts_with(&files(by)), "{key} was read");
        }
    }

    // So what one cluster's copy lost, only its own backup lacks.
    let lost = file_of(&taken_live, "segment");
    store
        .delete(&format!("{}{lost}", files(&drill)))
        .await
        .unwrap();
    assert!(of_live.get(lost).await.is_ok());
    let lacking = of_drill.get(lost).await.unwrap_err();
    assert!(
        matches!(&lacking, StorageError::BackupLacks { backup, .. } if *backup == taken_drill.id),
        "{lacking}"
    );
}

/// A file that goes from the store while it is read in parts, as one
/// pruned from under a restore whose claim ran out would: the parts that
/// came are handed on, and the backup is said to lack the file from there.
#[tokio::test]
async fn a_file_that_goes_while_it_is_read_in_parts_is_said_of_the_backup_from_there() {
    use futures::StreamExt;
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    written_of_every_kind(&cluster).await;
    let backup = take(&backups, &cluster).await;
    let source = backups.source(&backup).unwrap();
    let key = file_of(&backup, "segment");
    let whole = parts_of(&source, key).await.unwrap();
    assert!(whole.len() > 1);

    store.going.store(true, Ordering::SeqCst);
    let read: Vec<vellev_storage::Result<Bytes>> = source.parts(key).collect().await;
    assert_eq!(read.len(), 2);
    assert_eq!(read[0].as_ref().unwrap(), &whole[0]);
    assert!(
        matches!(
            &read[1],
            Err(StorageError::BackupLacks { tenant, backup: id, file })
                if *tenant == cluster.key.tenant && *id == backup.id && file == key
        ),
        "{:?}",
        read[1]
    );
}

/// A backup of two partitions, as its record would say it: the one
/// `cluster` wrote, and partition 1, which lists `also`.
async fn of_two_partitions(backups: &Backups, cluster: &Cluster, also: &[String]) -> Backup {
    let mut backup = take(backups, cluster).await;
    let second = vellev_storage::backups::Taken {
        partition: PartitionNumber(1),
        files: also.to_vec(),
        left_out: Vec::new(),
        ..backup.partitions[0].clone()
    };
    backup.partitions.push(second);
    backup
}

/// Whether a record lists only its own partitions' files, by plain keys,
/// is all that keeps what is read through a source, and what is fetched
/// back, inside the tenant: each key a record could stray by is refused
/// by both, whichever partition lists it, naming it, before anything is
/// asked of either store.
#[tokio::test]
async fn a_record_listing_a_key_that_strays_is_restored_from_by_nothing() {
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let tenant = &cluster.key.tenant;
    let primary = Arc::new(Listings {
        inner: memory(),
        listed: std::sync::Mutex::default(),
    });
    // Each with the partition whose files it is listed among.
    let strays = [
        (0, format!("{tenant}/0/../x")),
        (0, format!("{tenant}/0//x")),
        (0, format!("{tenant}/0/./x")),
        (0, format!("{tenant}/0\\x")),
        (0, format!("{tenant}/1/segment/x.segment")),
        (0, String::new()),
        (1, format!("{tenant}/0/segment/x.segment")),
        (1, format!("{tenant}/1/../0/x")),
    ];
    for (partition, stray) in strays {
        let mut backup = of_two_partitions(&backups, &cluster, &[]).await;
        backup.partitions[partition].files.push(stray.clone());
        store.asked();
        let strayed = |refused: StorageError| match refused {
            StorageError::Corrupt { key, reason } => {
                assert_eq!(key, stray);
                assert!(reason.contains(&backup.id.to_string()), "{reason}");
            }
            other => panic!("{stray:?}: {other}"),
        };
        strayed(backups.source(&backup).unwrap_err());
        assert_eq!(store.asked(), [], "{stray:?}: the backup store was asked");
        assert_eq!(
            primary.listed(),
            NONE,
            "{stray:?}: the tenant's store was listed before the record was refused"
        );
    }
}

#[tokio::test]
async fn a_backups_source_reads_the_files_of_every_partition_the_backup_lists() {
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let own = owner(&cluster).await;
    let second = format!("{}/1/segment/x.segment", cluster.key.tenant);
    let backup = of_two_partitions(&backups, &cluster, std::slice::from_ref(&second)).await;
    let held = Bytes::from(vec![7; 2_500]);
    let kept = format!("{}{second}", files(&own));
    store.put(&kept, held.clone()).await.unwrap();

    let source = backups.source(&backup).unwrap();
    store.asked();
    assert_eq!(source.get(&second).await.unwrap(), held);
    let parts = parts_of(&source, &second).await.unwrap();
    assert_eq!(parts.len(), 3);
    assert_eq!(parts.concat(), held);
    assert_eq!(store.asked(), [("get", kept.clone()), ("parts", kept)]);
    let first = file_of(&backup, "segment");
    assert!(first.starts_with(&Layout(&cluster.key).prefix()));
    assert!(source.get(first).await.is_ok(), "and those of the first");
}

/// A store that gives up the delete of one file, once: the deleter is
/// told it was lost, and the file is kept, to be deleted later.
#[derive(Debug)]
struct GivingUp {
    inner: Arc<dyn Blobs>,
    on: Mutex<Option<String>>,
    given_up: Mutex<Vec<String>>,
}

#[async_trait]
impl Blobs for GivingUp {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_parts(
        &self,
        key: &str,
        parts: futures::stream::BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        let given_up = {
            let mut on = self.on.lock().unwrap();
            let it = on.as_deref() == Some(key);
            it.then(|| on.take()).is_some()
        };
        if given_up {
            self.given_up.lock().unwrap().push(key.to_string());
            return Err(unanswered(key, Duration::from_secs(187)));
        }
        self.inner.delete(key).await
    }
}

/// DW-680, T1 for an index file, which a node test cannot make cheaply: a
/// segment large enough to have one is backed up, merged away and cleaned
/// with the delete of its index given up unanswered; the partition is put
/// back from the backup as a node does it, from the backup's files read by
/// the keys they had and copied in under keys of the restore's own, and
/// the delete lands.
/// The head opens, as it does when an index file cannot be read, and must
/// still have its index to search by.
#[tokio::test]
async fn a_late_delete_of_an_index_a_backup_lists_leaves_the_partition_restored_from_it_indexed() {
    let giving_up = Arc::new(GivingUp {
        inner: memory(),
        on: Mutex::default(),
        given_up: Mutex::default(),
    });
    let cluster = Cluster {
        blobs: giving_up.clone(),
        ..Cluster::new().await
    };
    // Merged as soon as two segments lie side by side, the large one too.
    let writer = written_of_every_kind(&cluster).await.merging_with(Merging {
        fanout: 2,
        rows: 1_000_000,
        clustered_above: 4_000,
        ..Merging::default()
    });
    let backups = Backups::new(memory());
    let backup = take(&backups, &cluster).await;
    let index = file_of(&backup, "index").clone();

    writer.commit(vec![upsert("notes", 1, 1)]).await.unwrap();
    writer.flush().await.unwrap();
    assert!(writer.merge().await.unwrap().is_some());
    *giving_up.on.lock().unwrap() = Some(index.clone());
    assert!(writer.clean(Duration::ZERO).await.is_err());
    assert_eq!(
        *giving_up.given_up.lock().unwrap(),
        std::slice::from_ref(&index)
    );

    let source: Arc<dyn Blobs> = Arc::new(backups.source(&backup).unwrap());
    let taken = &backup.partitions[0];
    let restore = Restore {
        request: RequestId::generate(),
        asked: [0; 32],
        from: taken.position,
        from_at: backup.taken_at,
    };
    let head = taken.head.clone().map(ManifestRef);
    let ready = writer.restore_from(source, head.as_ref(), restore, None, &Claimed(true));
    ready.await.unwrap().commit().await.unwrap();
    giving_up.inner.delete(&index).await.unwrap();

    let opened = cluster.open().await;
    assert_eq!(opened.partition().read(|state| ns(state, &[1])), [Some(10)]);
    let head = cluster.committed().await.manifest.unwrap().0;
    let frame = cluster.blobs.get(&head).await.unwrap();
    let manifest: Manifest = format::decode(&head, Kind::Manifest, &frame).unwrap();
    let indexed: Vec<(&String, &String)> = manifest
        .segments
        .iter()
        .filter_map(|segment| Some((segment.index.as_ref()?, &segment.key)))
        .collect();
    assert!(!indexed.is_empty(), "the head names an index file");
    for (index, segment) in indexed {
        let read = match cluster.blobs.get(index).await {
            Ok(frame) => format::decode::<SegmentIndex>(index, Kind::Index, &frame)
                .map(|stored| stored.segment == *segment),
            Err(error) => Err(error),
        };
        assert!(
            matches!(read, Ok(true)),
            "DW-680 K3: an index file the head names is not used, {index} of {segment}: {read:?}"
        );
    }
}

/// DW-667: what a backup costs the backup store. A whole pass of one
/// tenant's backup (copy, complete, make sure of it, prune) lists the
/// prefix its files are kept under, which holds every file of every backup
/// kept, three times: to see what is to be copied; to see that
/// none was lost as they were; and, after the record is complete, once for
/// both the check that none was lost since and the sweep of what no backup
/// lists. It was four: the check and the sweep each listed.
#[tokio::test]
async fn a_backup_pass_lists_the_files_it_keeps_no_more_than_three_times() {
    let cluster = Cluster::new().await;
    let store = Asked::of_small_parts();
    let backups = Backups::new(store.clone());
    let writer = written(&cluster).await;
    take(&backups, &cluster).await;
    writer.flush().await.unwrap();
    store.asked();

    let owner = owner(&cluster).await;
    let held = Claimed(true);
    let copied = backups
        .copy(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner,
            std::slice::from_ref(&cluster.key),
            &held,
        )
        .await
        .unwrap()
        .expect("a backup");
    let backup = backups.complete(copied, &held).await.unwrap();
    assert!(backups
        .mended(&cluster.blobs, &backup, &held)
        .await
        .unwrap()
        .is_empty());
    backups
        .prune(&cleaned(), &owner, Duration::from_secs(3_600), &held)
        .await
        .unwrap();
    let files = files(&owner);
    let listed = store
        .asked()
        .into_iter()
        .filter(|(asked, key)| *asked == "list" && *key == files)
        .count();
    assert!(listed == 3, "listed the files {listed} times in one pass");
}

#[tokio::test]
async fn a_purge_deletes_what_its_cluster_shipped_of_the_tenant_and_nothing_else() {
    let store = memory();
    let gone = Owner {
        tenant: TenantId::new("acme").unwrap(),
        lineage: Lineage(uuid::Uuid::new_v4()),
        cluster: ClusterId(uuid::Uuid::new_v4()),
    };
    let ship = |tenant: &str, lineage: &Lineage, cluster: &ClusterId, rest: &str| {
        format!("_backups/{tenant}/ship/{lineage}/{cluster}/{rest}")
    };
    let own = [
        ship(
            "acme",
            &gone.lineage,
            &gone.cluster,
            "3/0/links/00000000000000000007.link",
        ),
        ship("acme", &gone.lineage, &gone.cluster, "3/0/frames/a"),
        ship(
            "acme",
            &gone.lineage,
            &gone.cluster,
            "4/0/files/acme/0/segment/1.segment",
        ),
    ];
    let other_cluster = ClusterId(uuid::Uuid::new_v4());
    let other_lineage = Lineage(uuid::Uuid::new_v4());
    let kept = [
        ship(
            "acme",
            &gone.lineage,
            &other_cluster,
            "3/0/links/00000000000000000007.link",
        ),
        ship(
            "acme",
            &other_lineage,
            &gone.cluster,
            "3/0/links/00000000000000000007.link",
        ),
        ship(
            "acme-two",
            &gone.lineage,
            &gone.cluster,
            "3/0/links/00000000000000000007.link",
        ),
    ];
    for key in own.iter().chain(&kept) {
        store.put(key, Bytes::from("shipped")).await.unwrap();
    }
    let backups = Backups::new(store.clone());
    assert!(backups.any_kept(&gone).await.unwrap(), "shipped is kept");
    let purged = backups.purge(&gone, &Claimed(true)).await.unwrap();
    assert_eq!(purged, own.len());
    assert_eq!(
        keys(&store, "").await,
        kept.iter().cloned().collect::<BTreeSet<_>>(),
        "only what this cluster shipped of this tenant went"
    );
    assert!(!backups.any_kept(&gone).await.unwrap());
}

/// Bytes handed out and not yet dropped, and the most there were at once.
#[derive(Debug, Default)]
struct Live {
    now: AtomicUsize,
    most: AtomicUsize,
    /// The largest file that went to the backup store in parts.
    largest_in_parts: AtomicUsize,
    /// What was read whole, by key and size.
    read_whole: std::sync::Mutex<Vec<(String, usize)>>,
    /// How much had been read whole, and the most held, before the first
    /// write to the backup store: planning the backup.
    planned: std::sync::Mutex<Option<(usize, usize)>>,
}

/// A piece of a file, counted as held until the last of it is dropped.
struct Piece(Vec<u8>, Arc<Live>);

impl AsRef<[u8]> for Piece {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for Piece {
    fn drop(&mut self) {
        self.1.now.fetch_sub(self.0.len(), Ordering::SeqCst);
    }
}

impl Live {
    fn handed(self: &Arc<Self>, bytes: &[u8]) -> Bytes {
        let now = self.now.fetch_add(bytes.len(), Ordering::SeqCst) + bytes.len();
        self.most.fetch_max(now, Ordering::SeqCst);
        Bytes::from_owner(Piece(bytes.to_vec(), self.clone()))
    }
}

/// How much of a file one part is, as [`Weighed`] gives it.
const PIECE: usize = 64;

/// A tenant's store that counts what is read of it and still held.
#[derive(Debug)]
struct Weighed {
    inner: Arc<dyn Blobs>,
    live: Arc<Live>,
}

#[async_trait]
impl Blobs for Weighed {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        let file = self.inner.get(key).await?;
        let whole = (key.to_string(), file.len());
        self.live.read_whole.lock().unwrap().push(whole);
        Ok(self.live.handed(&file))
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, vellev_storage::Result<Bytes>> {
        let read = async move {
            let file = self.inner.get(key).await?;
            let pieces = (0..file.len()).step_by(PIECE).map(move |from| {
                let to = file.len().min(from + PIECE);
                Ok(self.live.handed(&file[from..to]))
            });
            Ok::<_, vellev_storage::StorageError>(stream::iter(pieces))
        };
        stream::once(read).try_flatten().boxed()
    }
}

/// A backup store that keeps a copy of what it is given and drops what came,
/// as one across a network does.
#[derive(Debug)]
struct Copying(Arc<dyn Blobs>, Arc<Live>);

#[async_trait]
impl Blobs for Copying {
    fn spilled_up_in_parts_of(&self) -> Option<usize> {
        Some(PIECE)
    }
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        let read = self.1.read_whole.lock().unwrap().len();
        self.1.planned.lock().unwrap().get_or_insert_with(|| {
            let now = self.1.now.load(Ordering::SeqCst);
            (read, self.1.most.swap(now, Ordering::SeqCst))
        });
        self.0.put(key, Bytes::copy_from_slice(&bytes)).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.0.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.0.delete(key).await
    }
    async fn put_parts(
        &self,
        key: &str,
        mut parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        let mut whole = Vec::new();
        while let Some(part) = parts.try_next().await? {
            whole.extend_from_slice(&part);
        }
        self.1
            .largest_in_parts
            .fetch_max(whole.len(), Ordering::SeqCst);
        self.0.put(key, whole.into()).await
    }
}

#[tokio::test]
async fn a_backup_holds_a_part_of_each_file_it_copies_however_large_the_file() {
    let cluster = Cluster::new().await;
    let writer = written(&cluster).await;
    for round in 0..8 {
        let changes = (1..=40)
            .map(|object| upsert("notes", object, round))
            .collect();
        writer.commit(changes).await.unwrap();
        writer.flush().await.unwrap();
    }
    let live = Arc::new(Live::default());
    let primary: Arc<dyn Blobs> = Arc::new(Weighed {
        inner: cluster.blobs.clone(),
        live: live.clone(),
    });
    let store = memory();
    let backups = Backups::new(Arc::new(Copying(store.clone(), live.clone())));
    let copied = backups
        .copy(
            &primary,
            cluster.coordinator.as_ref(),
            &owner(&cluster).await,
            std::slice::from_ref(&cluster.key),
            &Claimed(true),
        )
        .await
        .unwrap()
        .expect("a partition that committed is backed up");
    let backup = backups.complete(copied, &Claimed(true)).await.unwrap();

    // Four files at once, a piece of each held and one more coming.
    let bound = 4 * 2 * PIECE;
    let largest = live.largest_in_parts.load(Ordering::SeqCst);
    let most = live.most.load(Ordering::SeqCst);
    let (read, planning) = live.planned.lock().unwrap().expect("a write");
    let read_whole = live.read_whole.lock().unwrap().clone();
    println!("held at most {most} bytes copying, {planning} planning; largest file copied in parts {largest}");
    println!("read whole: {read_whole:?}, {read} of them planning");
    assert_eq!(read_whole.len(), read, "no file is read whole to copy it");
    assert!(most <= bound, "held {most} bytes at once, over {bound}");
    assert!(largest > bound, "a file larger than the bound: {largest}");

    for file in backup.partitions[0].files.iter() {
        let kept = format!("{}{file}", files(&owner(&cluster).await));
        assert_eq!(
            store.get(&kept).await.unwrap(),
            cluster.blobs.get(file).await.unwrap(),
            "{file} is copied byte for byte"
        );
    }
}

/// A tenant's store that gives each file `piece` bytes at a time, and after
/// `whole` of them either fails, once, or gives nothing more ever.
#[derive(Debug)]
struct Cut {
    inner: Arc<dyn Blobs>,
    piece: usize,
    whole: usize,
    stalls: bool,
    cut: AtomicBool,
    reached: tokio::sync::Notify,
}

impl Cut {
    fn new(inner: Arc<dyn Blobs>, piece: usize, whole: usize, stalls: bool) -> Arc<Self> {
        Arc::new(Self {
            inner,
            piece,
            whole,
            stalls,
            cut: AtomicBool::new(false),
            reached: tokio::sync::Notify::new(),
        })
    }
}

#[async_trait]
impl Blobs for Cut {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, vellev_storage::Result<Bytes>> {
        let read = async move {
            let file = self.inner.get(key).await?;
            let pieces = file.len().div_ceil(self.piece);
            let given = stream::iter(0..pieces).then(move |at| {
                let from = at * self.piece;
                let part = file.slice(from..file.len().min(from + self.piece));
                async move {
                    if at == self.whole && !self.cut.swap(true, Ordering::SeqCst) {
                        self.reached.notify_one();
                        if self.stalls {
                            std::future::pending::<()>().await;
                        }
                        return Err(unanswered(key, Duration::from_secs(1)));
                    }
                    Ok(part)
                }
            });
            Ok::<_, vellev_storage::StorageError>(given)
        };
        stream::once(read).try_flatten().boxed()
    }
}

/// One object of `bytes` bytes, in a segment of its own.
async fn one_large(cluster: &Cluster, bytes: usize) {
    let writer = written(cluster).await;
    let large = Mutation::Upsert {
        collection: name("notes"),
        id: id(3),
        properties: json!({ "title": "x".repeat(bytes), "n": 3 })
            .as_object()
            .unwrap()
            .clone(),
        vector: Some(vec![3.0, 0.5]),
        only_if_version: None,
    };
    writer.commit(vec![large]).await.unwrap();
    writer.flush().await.unwrap();
}

/// A backup of `cluster` out of `primary`, into `backups`.
async fn backed_up(
    backups: &Backups,
    primary: &Arc<dyn Blobs>,
    cluster: &Cluster,
) -> vellev_storage::Result<Backup> {
    let copied = backups
        .copy(
            primary,
            cluster.coordinator.as_ref(),
            &owner(cluster).await,
            std::slice::from_ref(&cluster.key),
            &Claimed(true),
        )
        .await?
        .expect("a partition that committed is backed up");
    backups.complete(copied, &Claimed(true)).await
}

async fn assert_copied_whole(store: &Arc<dyn Blobs>, cluster: &Cluster, backup: &Backup) {
    let under = files(&owner(cluster).await);
    for file in backup.partitions[0].files.iter() {
        assert_eq!(
            store.get(&format!("{under}{file}")).await.unwrap(),
            cluster.blobs.get(file).await.unwrap(),
            "{file} is copied byte for byte"
        );
    }
}

/// A node killed with a file part way up: nothing is under the file's key
/// but what is whole, there is no backup, and the next one finishes it.
async fn killed_part_way(store: Arc<dyn Blobs>, bytes: usize, piece: usize, whole: usize) {
    let cluster = Cluster::new().await;
    one_large(&cluster, bytes).await;
    let backups = Backups::new(store.clone());
    let cut = Cut::new(cluster.blobs.clone(), piece, whole, true);
    let primary: Arc<dyn Blobs> = cut.clone();
    let mut copying = Box::pin(backed_up(&backups, &primary, &cluster));
    tokio::select! {
        done = &mut copying => panic!("it never stopped part way: {done:?}"),
        () = cut.reached.notified() => {}
    }
    // As a kill leaves it: nothing of it runs again, to abort or tidy.
    std::mem::forget(copying);

    let owner = owner(&cluster).await;
    let after = Backups::new(store.clone());
    assert_eq!(after.list(&owner).await.unwrap(), []);
    for key in keys(&store, &files(&owner)).await {
        let file = key.strip_prefix(&files(&owner)).unwrap();
        assert_eq!(
            store.get(&key).await.unwrap(),
            cluster.blobs.get(file).await.unwrap(),
            "{file} is there, so it is whole"
        );
    }
    let backup = backed_up(&after, &cluster.blobs, &cluster).await.unwrap();
    assert_eq!(
        after.list(&owner).await.unwrap(),
        std::slice::from_ref(&backup)
    );
    assert_copied_whole(&store, &cluster, &backup).await;
}

fn in_parts_of(part_bytes: usize, store: ObjectBlobs) -> Arc<dyn Blobs> {
    Arc::new(store.transferring(Transfers {
        part_bytes,
        ..Transfers::default()
    }))
}

#[tokio::test]
async fn a_backup_killed_part_way_into_a_multipart_upload_is_not_one_and_is_finished() {
    let store = in_parts_of(256, ObjectBlobs::new(Arc::new(InMemory::new())));
    killed_part_way(store, 4_000, 64, 8).await;
}

#[tokio::test]
async fn a_backup_killed_part_way_on_local_disk_is_not_one_and_is_finished() {
    let dir = tempfile::tempdir().unwrap();
    let local = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let store = in_parts_of(256, ObjectBlobs::on_disk(Arc::new(local), dir.path()));
    killed_part_way(store, 4_000, 64, 8).await;
}

/// The S3 the tests that ask for one are given.
fn on_s3() -> ObjectBlobs {
    let from = |name: &str| std::env::var(name).expect(name);
    let s3 = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(from("VELLEV_TEST_S3_ENDPOINT"))
        .with_allow_http(true)
        .with_bucket_name(from("VELLEV_TEST_S3_BUCKET"))
        .with_region("us-east-1")
        .with_access_key_id("made-up")
        .with_secret_access_key("made-up")
        .build()
        .unwrap();
    ObjectBlobs::new(Arc::new(s3))
}

#[tokio::test]
#[ignore = "needs VELLEV_TEST_S3_ENDPOINT and VELLEV_TEST_S3_BUCKET"]
async fn a_backup_killed_part_way_on_s3_is_not_one_and_is_finished() {
    // S3 takes no part under 5 MiB but the last.
    let part = 5 * 1024 * 1024;
    let store = in_parts_of(part, on_s3());
    killed_part_way(store, 12 * 1024 * 1024, 1024 * 1024, 7).await;
}

/// DW-1244: pruning keeps what no record lists while `primary` has it, more
/// files than one page of a listing holds, and deletes what it has not got.
async fn kept_while_the_primary_has_them(primary: Arc<dyn Blobs>) {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    take(&backups, &cluster).await;
    let owner = owner(&cluster).await;
    let files = files(&owner);
    // Named apart from whatever else a bucket shared by tests holds.
    let under = format!("{}/0/left/{}", cluster.key.tenant, uuid::Uuid::new_v4());
    let left: Vec<String> = (0..1_100).map(|n| format!("{under}/{n}")).collect();
    for key in &left {
        primary.put(key, Bytes::from("left")).await.unwrap();
        let copy = format!("{files}{key}");
        store.put(&copy, Bytes::from("left")).await.unwrap();
    }
    let gone = format!("{files}{under}/gone");
    store.put(&gone, Bytes::from("left")).await.unwrap();

    backups
        .prune(&primary, &owner, Duration::ZERO, &Claimed(true))
        .await
        .unwrap();

    let kept = keys(&store, &files).await;
    let lost = left
        .iter()
        .filter(|key| !kept.contains(&format!("{files}{key}")))
        .count();
    assert_eq!(lost, 0, "deleted though the primary has them");
    assert!(!kept.contains(&gone));
    for key in &left {
        primary.delete(key).await.unwrap();
    }
}

#[tokio::test]
async fn pruning_keeps_what_the_tenants_store_has() {
    kept_while_the_primary_has_them(memory()).await;
}

#[tokio::test]
#[ignore = "needs VELLEV_TEST_S3_ENDPOINT and VELLEV_TEST_S3_BUCKET"]
async fn pruning_keeps_what_a_tenants_store_lists_in_pages_on_s3() {
    kept_while_the_primary_has_them(Arc::new(on_s3())).await;
}

#[tokio::test]
async fn a_copy_that_fails_gives_its_place_back() {
    let cluster = Cluster::new().await;
    one_large(&cluster, 4_000).await;
    let other = Cluster::new().await;
    one_large(&other, 4_000).await;
    let store = memory();
    let places = Places::new(1);
    let backups = Backups::new(store.clone()).copying_in(places);
    let failing: Arc<dyn Blobs> = Cut::new(cluster.blobs.clone(), 64, 8, false);
    backed_up(&backups, &failing, &cluster)
        .await
        .expect_err("a file that stops coming fails the backup");

    let both = async {
        tokio::join!(
            backed_up(&backups, &cluster.blobs, &cluster),
            backed_up(&backups, &other.blobs, &other),
        )
    };
    let (first, second) = tokio::time::timeout(Duration::from_secs(30), both)
        .await
        .expect("the one place is given back and taken in turn");
    assert_copied_whole(&store, &cluster, &first.unwrap()).await;
    assert_copied_whole(&store, &other, &second.unwrap()).await;
}

/// A cluster whose store keeps copies under `dir`, and what is read of the
/// store beneath them.
async fn caching(dir: &std::path::Path) -> (Cluster, Arc<Live>) {
    let mut cluster = Cluster::new().await;
    let live = Arc::new(Live::default());
    let beneath = Arc::new(Weighed {
        inner: cluster.blobs.clone(),
        live: live.clone(),
    });
    cluster.blobs = Arc::new(CachedBlobs::open(beneath, dir).await);
    (cluster, live)
}

#[tokio::test]
async fn a_backup_copies_from_the_local_copy_and_not_from_a_damaged_one() {
    let dir = tempfile::tempdir().unwrap();
    let (cluster, live) = caching(dir.path()).await;
    one_large(&cluster, 4_000).await;
    let store = memory();
    let backups = Backups::new(store.clone());
    let backup = backed_up(&backups, &cluster.blobs, &cluster).await.unwrap();
    assert_eq!(live.most.load(Ordering::SeqCst), 0, "the store is not read");
    assert_copied_whole(&store, &cluster, &backup).await;

    let file = backup.partitions[0]
        .files
        .iter()
        .find(|file| file.ends_with(".segment"))
        .expect("a segment");
    let whole = cluster.blobs.get(file).await.unwrap();
    let mut damaged = std::fs::read(dir.path().join(file)).unwrap();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(dir.path().join(file), damaged).unwrap();
    let again = memory();
    let backups = Backups::new(again.clone());
    assert!(dir.path().join(file).exists());
    let backup = backed_up(&backups, &cluster.blobs, &cluster).await.unwrap();
    assert!(live.most.load(Ordering::SeqCst) > 0, "the store is read");
    assert!(
        !dir.path().join(file).exists(),
        "the damaged copy is dropped"
    );
    let kept = format!("{}{file}", files(&owner(&cluster).await));
    assert_eq!(again.get(&kept).await.unwrap(), whole);
    assert_eq!(
        backup.partitions[0].files.len(),
        keys(&again, &files(&owner(&cluster).await)).await.len()
    );
}

/// A backup store that notes whose file each one written is, and gives the
/// other tasks a turn while it writes.
#[derive(Debug)]
struct Turns {
    inner: Arc<dyn Blobs>,
    written: std::sync::Mutex<Vec<String>>,
}

#[async_trait]
impl Blobs for Turns {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/data/") {
            self.written.lock().unwrap().push(key.to_string());
        }
        tokio::task::yield_now().await;
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_copy_dropped_part_way_gives_its_place_back() {
    let cluster = Cluster::new().await;
    one_large(&cluster, 4_000).await;
    let store = memory();
    let backups = Backups::new(store.clone()).copying_in(Places::new(1));
    let cut = Cut::new(cluster.blobs.clone(), 64, 8, true);
    let primary: Arc<dyn Blobs> = cut.clone();
    let mut copying = Box::pin(backed_up(&backups, &primary, &cluster));
    tokio::select! {
        done = &mut copying => panic!("it never stopped part way: {done:?}"),
        () = cut.reached.notified() => {}
    }
    drop(copying);

    let again = backed_up(&backups, &cluster.blobs, &cluster);
    let backup = tokio::time::timeout(Duration::from_secs(30), again)
        .await
        .expect("the one place was given back")
        .unwrap();
    assert_copied_whole(&store, &cluster, &backup).await;
}

#[tokio::test]
async fn a_tenant_with_many_files_to_copy_does_not_hold_another_out() {
    let large = Cluster::new().await;
    let writer = written(&large).await;
    for round in 0..20 {
        let change = upsert("notes", 1, round);
        writer.commit(vec![change]).await.unwrap();
        writer.flush().await.unwrap();
    }
    let small = Cluster::new().await;
    written(&small).await;
    let turns = Arc::new(Turns {
        inner: memory(),
        written: Default::default(),
    });
    let backups = Backups::new(turns.clone()).copying_in(Places::new(1));
    let (first, second) = tokio::join!(
        backed_up(&backups, &large.blobs, &large),
        backed_up(&backups, &small.blobs, &small),
    );
    first.unwrap();
    second.unwrap();

    let of_small = files(&owner(&small).await);
    let written = turns.written.lock().unwrap();
    let first_of_small = written.iter().position(|key| key.starts_with(&of_small));
    let last_of_large = written.iter().rposition(|key| !key.starts_with(&of_small));
    assert!(
        first_of_small < last_of_large,
        "{first_of_small:?} of {}, the large one's last at {last_of_large:?}",
        written.len()
    );
}

/// The plan of a backup is what it was when every commit's rows were held:
/// its files in their order, and which collections it leaves out, whatever
/// the logs since the checkpoint made and dropped.
#[tokio::test]
async fn a_backup_is_planned_by_every_commit_since_the_checkpoint() {
    for (checkpoint, choose) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("checkpoint {checkpoint}, choices {choose}");
        let cluster = Cluster::new().await;
        // Leaving a collection out takes format 3.
        let format = std::sync::atomic::AtomicU16::new(vellev_storage::format::FORMAT_VERSION);
        let writer = cluster.writer().await.writing_format(Arc::new(format));
        let without = |collection: &str| {
            let mut schema = schema(collection);
            schema.backup = false;
            Mutation::CreateCollection(Box::new(schema))
        };
        let commits = [
            vec![create("a"), without("b")],
            vec![upsert("a", 1, 1), upsert("b", 2, 2)],
            vec![create("c")],
            vec![upsert("c", 3, 3)],
            vec![Mutation::DropCollection(name("c"))],
            vec![without("c")],
            vec![upsert("c", 4, 4), Mutation::DropCollection(name("b"))],
        ];
        let mut heads = Vec::new();
        for (at, changes) in commits.into_iter().enumerate() {
            writer.commit(changes).await.unwrap();
            if checkpoint && at == 1 {
                writer.flush().await.unwrap();
                heads.clear();
            }
            let committed = cluster.coordinator.committed(&cluster.key).await;
            let head = committed.unwrap().unwrap().manifest.unwrap().0;
            heads.push(head);
        }
        let mut choices = Choices::new();
        if choose {
            choices.insert(name("a"), false);
        }
        let backups = Backups::new(memory());
        let copied = backups
            .copy_choosing(
                &cluster.blobs,
                cluster.coordinator.as_ref(),
                &owner(&cluster).await,
                std::slice::from_ref(&cluster.key),
                &choices,
                &Claimed(true),
            )
            .await
            .unwrap()
            .expect("a partition that committed is backed up");
        let backup = backups.complete(copied, &Claimed(true)).await.unwrap();

        let out: &[&str] = if choose { &["a", "c"] } else { &["c"] };
        let out: Vec<_> = out.iter().map(|collection| name(collection)).collect();
        assert_eq!(backup.left_out, out, "{case}");
        assert_eq!(backup.partial, choose, "{case}");
        let taken = &backup.partitions[0];
        // b and the second c, and a if it is chosen out.
        assert_eq!(taken.left_out.len(), 2 + usize::from(choose), "{case}");

        // The logs since the checkpoint, oldest first, last.
        let logs = &heads[usize::from(checkpoint)..];
        let before = taken.files.len() - logs.len();
        for (file, log) in taken.files[before..].iter().zip(logs) {
            assert!(file.starts_with(log.as_str()), "{case}: {file} for {log}");
        }
        match checkpoint {
            true => {
                assert!(before > 1, "{case}: a checkpoint and what it lists");
                assert!(taken.files[0].starts_with(&heads[0]), "{case}");
            }
            false => assert_eq!(before, 0, "{case}"),
        }
        // Marked as copies made under the settings, or under these choices.
        for file in &taken.files {
            let mark = &file[file.rfind(".lean").expect("a mark")..];
            assert_eq!(mark == ".lean", !choose, "{case}: {file}");
        }
    }
}

/// A backup store that answers a write of a file with "not found", as one
/// whose upload was aborted under it does.
#[derive(Debug)]
struct NotThere(Arc<dyn Blobs>);

#[async_trait]
impl Blobs for NotThere {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/data/") {
            let key = key.to_string();
            return Err(StorageError::Missing { key });
        }
        self.0.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.0.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.0.delete(key).await
    }
}

#[tokio::test]
async fn a_file_the_backup_store_answers_not_found_for_is_not_taken_as_gone() {
    let cluster = Cluster::new().await;
    written(&cluster).await;
    let store = memory();
    let backup = take(&Backups::new(store.clone()), &cluster).await;
    let under = files(&owner(&cluster).await);
    let lost = format!("{under}{}", backup.partitions[0].files[0]);
    store.delete(&lost).await.unwrap();

    let mended = Backups::new(Arc::new(NotThere(store)))
        .mended(&cluster.blobs, &backup, &Claimed(true))
        .await;
    // Told as lacking, the node would forget the backup.
    assert!(
        matches!(mended, Err(StorageError::Missing { .. })),
        "{mended:?}"
    );
}

#[tokio::test]
async fn a_damaged_index_file_does_not_stop_a_backup() {
    index_damaged_by(|frame| *frame.last_mut().unwrap() ^= 1, true).await;
}

/// The two bytes after the kind say the format (see `format`): damaged so,
/// the file reads as one a newer release wrote.
#[tokio::test]
async fn an_index_file_whose_version_byte_is_damaged_does_not_stop_a_restore() {
    index_damaged_by(|frame| frame[5] = 0xff, true).await;
}

/// A backup whose record leaves an index file out gives it as damaged.
#[tokio::test]
async fn an_index_file_the_backup_does_not_list_does_not_stop_a_restore() {
    index_damaged_by(|_| {}, false).await;
}

/// Back up and restore a partition one of whose index files `damage` has
/// been done to, and from a backup that lists it only if `listed`.
async fn index_damaged_by(damage: fn(&mut [u8]), listed: bool) {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await.merging_with(Merging {
        clustered_above: 4_000,
        ..Merging::default()
    });
    writer.commit(vec![create("notes")]).await.unwrap();
    let rows: Vec<u32> = (0..4_100).collect();
    for batch in rows.chunks(500) {
        let row = |n: &u32| Mutation::Upsert {
            collection: name("notes"),
            id: ObjectId(uuid::Uuid::from_u128(u128::from(*n) + 1)),
            properties: json!({ "n": n }).as_object().unwrap().clone(),
            // Short of a whole turn, so that no two rows are as near as
            // each other.
            vector: Some(vec![(*n as f32 * 1.5e-3).cos(), (*n as f32 * 1.5e-3).sin()]),
            only_if_version: None,
        };
        writer
            .commit(batch.iter().map(row).collect())
            .await
            .unwrap();
    }
    writer.flush().await.unwrap();
    let whole = take(&Backups::new(memory()), &cluster).await;
    let index = whole.partitions[0]
        .files
        .iter()
        .find(|file| file.ends_with(".index"))
        .expect("an index file");
    let mut damaged = cluster.blobs.get(index).await.unwrap().to_vec();
    damage(&mut damaged);
    let damaged = Bytes::from(damaged);
    cluster.blobs.put(index, damaged.clone()).await.unwrap();

    let store = memory();
    let mut backup = take(&Backups::new(store.clone()), &cluster).await;
    let kept = format!("{}{index}", files(&owner(&cluster).await));
    assert_eq!(
        backup.partitions[0].files.len(),
        whole.partitions[0].files.len()
    );
    assert_eq!(
        store.get(&kept).await.unwrap(),
        damaged,
        "as the store has it"
    );
    if !listed {
        backup.partitions[0].files.retain(|file| file != index);
    }

    // Restored, every row is there and a search by vector finds the
    // nearest.
    let lost = Cluster {
        blobs: memory(),
        ..Cluster::new().await
    };
    let backups = Backups::new(store);
    let committed = restored_from(&backups, &backup, &lost, &Claimed(true));
    let committed = committed.await.unwrap();
    let head = &committed.manifest.as_ref().expect("a checkpoint").0;
    let frame = lost.blobs.get(head).await.unwrap();
    let manifest: Manifest = format::decode(head, Kind::Manifest, &frame).unwrap();
    assert!(!manifest.segments.is_empty());
    assert!(manifest
        .segments
        .iter()
        .all(|segment| segment.index.is_none()));
    let follower = Follower::open(lost.key.clone(), lost.blobs.clone(), &committed)
        .await
        .unwrap();
    follower.partition().read(|state| {
        for n in 1..=4_100 {
            let id = ObjectId(uuid::Uuid::from_u128(n));
            assert!(state.get(&name("notes"), id).is_some(), "row {n}");
        }
        let query = Query::nearest(&[1.0, 0.0], 5);
        let hits = state.search(&name("notes"), &query).unwrap();
        let found: Vec<ObjectId> = hits.iter().map(|hit| hit.object.id).collect();
        let nearest: Vec<ObjectId> = (1..=5)
            .map(|n| ObjectId(uuid::Uuid::from_u128(n)))
            .collect();
        assert_eq!(found, nearest);
    });
}

/// A backup store that counts the writes of files under way at once.
#[derive(Debug)]
struct AtOnce {
    inner: Arc<dyn Blobs>,
    now: AtomicUsize,
    most: AtomicUsize,
}

#[async_trait]
impl Blobs for AtOnce {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if !key.contains("/data/") {
            return self.inner.put(key, bytes).await;
        }
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.now.fetch_sub(1, Ordering::SeqCst);
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn four_files_are_copied_at_once_by_every_backup_together_and_no_more() {
    let mut clusters = Vec::new();
    for _ in 0..2 {
        let cluster = Cluster::new().await;
        let writer = written(&cluster).await;
        for round in 0..10 {
            let change = upsert("notes", 1, round);
            writer.commit(vec![change]).await.unwrap();
            writer.flush().await.unwrap();
        }
        clusters.push(cluster);
    }
    let store = Arc::new(AtOnce {
        inner: memory(),
        now: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
    });
    let places = Places::default();
    let first = Backups::new(store.clone()).copying_in(places.clone());
    let second = Backups::new(store.clone()).copying_in(places);
    let (one, other) = tokio::join!(
        backed_up(&first, &clusters[0].blobs, &clusters[0]),
        backed_up(&second, &clusters[1].blobs, &clusters[1]),
    );
    one.unwrap();
    other.unwrap();
    assert_eq!(store.most.load(Ordering::SeqCst), 4);
}

/// A backup store that never answers a write of a file, and says it was
/// asked.
#[derive(Debug)]
struct Stuck {
    inner: Arc<dyn Blobs>,
    reached: tokio::sync::Notify,
}

#[async_trait]
impl Blobs for Stuck {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/data/") {
            self.reached.notify_one();
            std::future::pending::<()>().await;
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

fn stuck() -> Arc<Stuck> {
    Arc::new(Stuck {
        inner: memory(),
        reached: tokio::sync::Notify::new(),
    })
}

/// A cluster with a collection backups hold and one they leave out.
async fn leaving_out() -> Cluster {
    let cluster = Cluster::new().await;
    let format = std::sync::atomic::AtomicU16::new(vellev_storage::format::FORMAT_VERSION);
    let writer = cluster.writer().await.writing_format(Arc::new(format));
    let mut code = schema("code");
    code.backup = false;
    let changes = vec![
        create("notes"),
        Mutation::CreateCollection(Box::new(code)),
        upsert("notes", 1, 1),
        upsert("code", 2, 2),
    ];
    writer.commit(changes).await.unwrap();
    writer.flush().await.unwrap();
    cluster
}

#[tokio::test]
async fn a_copy_leaving_collections_out_takes_every_place() {
    let lean = leaving_out().await;
    let other = Cluster::new().await;
    one_large(&other, 100).await;
    let held = stuck();
    let places = Places::default();
    let first = Backups::new(held.clone()).copying_in(places.clone());
    let mut copying = Box::pin(backed_up(&first, &lean.blobs, &lean));
    tokio::select! {
        done = &mut copying => panic!("its store never answers: {done:?}"),
        () = held.reached.notified() => {}
    }

    let store = memory();
    let second = Backups::new(store.clone()).copying_in(places);
    let mut waiting = Box::pin(backed_up(&second, &other.blobs, &other));
    tokio::select! {
        biased;
        done = &mut copying => panic!("its store never answers: {done:?}"),
        done = &mut waiting => panic!("copied beside a lean copy: {done:?}"),
        () = tokio::time::sleep(Duration::from_millis(500)) => {}
    }
    drop(copying);
    let done = tokio::time::timeout(Duration::from_secs(30), waiting).await;
    done.expect("the places were given back").unwrap();
}

#[tokio::test]
async fn a_lean_copy_reads_no_manifest_before_it_has_the_places() {
    let lean = leaving_out().await;
    let other = Cluster::new().await;
    one_large(&other, 100).await;
    let store = memory();
    let backup = take(&Backups::new(store.clone()), &lean).await;
    let under = files(&owner(&lean).await);
    let lost = format!("{under}{}", backup.partitions[0].files[0]);
    store.delete(&lost).await.unwrap();

    let held = stuck();
    let places = Places::default();
    let holder = Backups::new(held.clone()).copying_in(places.clone());
    let mut holding = Box::pin(backed_up(&holder, &other.blobs, &other));
    tokio::select! {
        done = &mut holding => panic!("its store never answers: {done:?}"),
        () = held.reached.notified() => {}
    }
    // Places are held, and a lean copy waits for them all.
    let live = Arc::new(Live::default());
    let primary: Arc<dyn Blobs> = Arc::new(Weighed {
        inner: lean.blobs.clone(),
        live: live.clone(),
    });
    let backups = Backups::new(store).copying_in(places);
    let claimed = Claimed(true);
    let mut mending = Box::pin(backups.mended(&primary, &backup, &claimed));
    tokio::select! {
        biased;
        done = &mut holding => panic!("its store never answers: {done:?}"),
        done = &mut mending => panic!("mended beside a copy: {done:?}"),
        () = tokio::time::sleep(Duration::from_millis(500)) => {}
    }
    assert_eq!(
        live.read_whole.lock().unwrap().len(),
        0,
        "nothing is read yet"
    );
    drop(holding);
    let done = tokio::time::timeout(Duration::from_secs(30), mending).await;
    assert!(done
        .expect("the places were given back")
        .unwrap()
        .is_empty());
}

/// A backup store that notes in a list shared with others each file written
/// to it, and takes a while over it.
#[derive(Debug)]
struct Noted {
    inner: Arc<dyn Blobs>,
    who: &'static str,
    written: Arc<std::sync::Mutex<Vec<&'static str>>>,
    reached: tokio::sync::Notify,
}

#[async_trait]
impl Blobs for Noted {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        if key.contains("/data/") {
            self.written.lock().unwrap().push(self.who);
            self.reached.notify_one();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn a_backup_that_asks_beside_a_lean_copy_waits_for_few_of_its_files() {
    let lean = leaving_out().await;
    let format = std::sync::atomic::AtomicU16::new(vellev_storage::format::FORMAT_VERSION);
    let writer = lean.writer().await.writing_format(Arc::new(format));
    for round in 0..10 {
        let change = upsert("notes", 1, round);
        writer.commit(vec![change]).await.unwrap();
        writer.flush().await.unwrap();
    }
    let other = Cluster::new().await;
    one_large(&other, 100).await;
    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let noted = |who| {
        Arc::new(Noted {
            inner: memory(),
            who,
            written: written.clone(),
            reached: tokio::sync::Notify::new(),
        })
    };
    let (large, small) = (noted("lean"), noted("other"));
    let places = Places::default();
    let first = Backups::new(large.clone()).copying_in(places.clone());
    let second = Backups::new(small).copying_in(places);
    let (one, two) = tokio::join!(backed_up(&first, &lean.blobs, &lean), async {
        large.reached.notified().await;
        backed_up(&second, &other.blobs, &other).await
    });
    one.unwrap();
    two.unwrap();
    let written = written.lock().unwrap();
    let before = written.iter().take_while(|who| **who == "lean").count();
    assert!(written.len() > 8, "files enough to queue: {written:?}");
    // The one being written when it asked, and one more while it planned.
    assert!(before <= 2, "{before} lean files went first: {written:?}");
}

/// A mend puts back every file it can: one the tenant's store has damaged
/// does not keep the others out, and the damage is still said.
#[tokio::test]
async fn a_mend_puts_back_the_files_it_can_beside_a_damaged_one() {
    let cluster = Cluster::new().await;
    let writer = written(&cluster).await;
    for round in 0..3 {
        let change = upsert("notes", 1, round);
        writer.commit(vec![change]).await.unwrap();
        writer.flush().await.unwrap();
    }
    let store = memory();
    let backup = take(&Backups::new(store.clone()), &cluster).await;
    let under = files(&owner(&cluster).await);
    let gone: Vec<&String> = backup.partitions[0]
        .files
        .iter()
        .filter(|file| file.ends_with(".segment"))
        .take(3)
        .collect();
    assert_eq!(gone.len(), 3);
    for file in &gone {
        store.delete(&format!("{under}{file}")).await.unwrap();
    }
    let mut damaged = cluster.blobs.get(gone[0]).await.unwrap().to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    cluster.blobs.put(gone[0], damaged.into()).await.unwrap();

    // Slow to write, so the damaged one is found while the others go up.
    let slow = Arc::new(AtOnce {
        inner: store.clone(),
        now: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
    });
    let mended = Backups::new(slow)
        .mended(&cluster.blobs, &backup, &Claimed(true))
        .await;
    assert!(
        matches!(mended, Err(StorageError::Corrupt { .. })),
        "{mended:?}"
    );
    for file in &gone[1..] {
        let whole = cluster.blobs.get(file).await.unwrap();
        let put = store.get(&format!("{under}{file}")).await;
        assert!(
            matches!(&put, Ok(bytes) if *bytes == whole),
            "{file} is not put back: {put:?}"
        );
    }
}

/// A tenant's store in which the file under `key` goes once two pieces of it
/// have been read: more than a part, so that its upload has begun.
#[derive(Debug)]
struct GoneHalfway {
    inner: Arc<dyn Blobs>,
    key: String,
}

#[async_trait]
impl Blobs for GoneHalfway {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, vellev_storage::Result<Bytes>> {
        let read = async move {
            let file = self.inner.get(key).await?;
            let goes = key == self.key;
            let pieces = (0..file.len()).step_by(PIECE).map(move |from| {
                if goes && from > PIECE {
                    let key = key.to_string();
                    return Err(StorageError::Missing { key });
                }
                Ok(file.slice(from..file.len().min(from + PIECE)))
            });
            Ok::<_, vellev_storage::StorageError>(stream::iter(pieces))
        };
        stream::once(read).try_flatten().boxed()
    }
}

/// A backup store that takes a file a part at a time and answers "not
/// found" to it, as one whose upload was aborted under it does.
#[derive(Debug)]
struct NoUpload(Arc<dyn Blobs>);

#[async_trait]
impl Blobs for NoUpload {
    fn spilled_up_in_parts_of(&self) -> Option<usize> {
        Some(PIECE)
    }
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.0.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.0.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.0.delete(key).await
    }
    async fn put_parts(
        &self,
        key: &str,
        mut parts: BoxStream<'_, vellev_storage::Result<Bytes>>,
    ) -> vellev_storage::Result<()> {
        parts.try_next().await?;
        let key = key.to_string();
        Err(StorageError::Missing { key })
    }
}

/// A file of more than one part that goes from the tenant's store half way
/// is told as lacking; the same answer from the backup store is a failure,
/// not a file the tenant no longer has.
#[tokio::test]
async fn a_large_file_gone_half_way_is_lacking_only_if_the_tenants_store_says_so() {
    let cluster = Cluster::new().await;
    one_large(&cluster, 4_000).await;
    let store = in_parts_of(PIECE, ObjectBlobs::new(Arc::new(InMemory::new())));
    let backup = take(&Backups::new(store.clone()), &cluster).await;
    let file = backup.partitions[0]
        .files
        .iter()
        .find(|file| file.ends_with(".segment"))
        .expect("a segment");
    assert!(cluster.blobs.get(file).await.unwrap().len() > 2 * PIECE);
    let kept = format!("{}{file}", files(&owner(&cluster).await));
    store.delete(&kept).await.unwrap();

    let refused = Backups::new(Arc::new(NoUpload(store.clone())))
        .mended(&cluster.blobs, &backup, &Claimed(true))
        .await;
    assert!(
        matches!(refused, Err(StorageError::Missing { .. })),
        "{refused:?}"
    );

    let primary: Arc<dyn Blobs> = Arc::new(GoneHalfway {
        inner: cluster.blobs.clone(),
        key: file.clone(),
    });
    let lacking = Backups::new(store.clone())
        .mended(&primary, &backup, &Claimed(true))
        .await;
    assert!(
        matches!(&lacking, Ok(told) if told == std::slice::from_ref(&kept)),
        "not told as lacking: {lacking:?}"
    );
    assert!(matches!(
        store.get(&kept).await,
        Err(StorageError::Missing { .. })
    ));
}

/// Two backups leaving collections out copy one after the other, so the node
/// holds one manifest read for it at a time.
#[tokio::test]
async fn two_lean_copies_are_made_one_after_the_other() {
    let mut clusters = Vec::new();
    for _ in 0..2 {
        let cluster = leaving_out().await;
        let format = std::sync::atomic::AtomicU16::new(vellev_storage::format::FORMAT_VERSION);
        let writer = cluster.writer().await.writing_format(Arc::new(format));
        for round in 0..5 {
            let change = upsert("notes", 1, round);
            writer.commit(vec![change]).await.unwrap();
            writer.flush().await.unwrap();
        }
        clusters.push(cluster);
    }
    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let places = Places::default();
    let into = |who| {
        Backups::new(Arc::new(Noted {
            inner: memory(),
            who,
            written: written.clone(),
            reached: tokio::sync::Notify::new(),
        }))
        .copying_in(places.clone())
    };
    let (first, second) = (into("first"), into("second"));
    let (one, two) = tokio::join!(
        backed_up(&first, &clusters[0].blobs, &clusters[0]),
        backed_up(&second, &clusters[1].blobs, &clusters[1]),
    );
    one.unwrap();
    two.unwrap();
    let written = written.lock().unwrap();
    let turns = written.windows(2).filter(|two| two[0] != two[1]).count();
    assert!(written.len() > 8, "files enough to take turns: {written:?}");
    assert_eq!(turns, 1, "{written:?}");
}

/// A tenant's store that counts the files read from it in parts.
#[derive(Debug)]
struct Opened(Arc<dyn Blobs>, AtomicUsize);

#[async_trait]
impl Blobs for Opened {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.0.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.0.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.0.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.0.delete(key).await
    }
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, vellev_storage::Result<Bytes>> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.parts(key)
    }
}

#[tokio::test]
async fn a_mend_whose_claim_is_lost_reads_no_further_files() {
    let cluster = Cluster::new().await;
    let writer = written(&cluster).await;
    for round in 0..12 {
        let change = upsert("notes", 1, round);
        writer.commit(vec![change]).await.unwrap();
        writer.flush().await.unwrap();
    }
    let store = memory();
    let backup = take(&Backups::new(store.clone()), &cluster).await;
    let under = files(&owner(&cluster).await);
    for file in &backup.partitions[0].files {
        store.delete(&format!("{under}{file}")).await.unwrap();
    }
    let opened = Arc::new(Opened(cluster.blobs.clone(), AtomicUsize::new(0)));
    let primary: Arc<dyn Blobs> = opened.clone();
    let mended = Backups::new(store)
        .mended(&primary, &backup, &Claimed(false))
        .await;
    assert!(matches!(mended, Err(StorageError::Unheld(_))), "{mended:?}");
    // Those that had a place when the first was refused, and no more.
    let read = opened.1.load(Ordering::SeqCst);
    let lacking = backup.partitions[0].files.len();
    assert!(lacking > 12 && read <= 8, "{read} of {lacking} files read");
}

/// A backup of `cluster` taken for the request `named`.
async fn taken_named(backups: &Backups, cluster: &Cluster, named: &Named) -> Backup {
    let copied = backups
        .copy_named(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner(cluster).await,
            std::slice::from_ref(&cluster.key),
            &Choices::new(),
            Some(named.clone()),
            &Claimed(true),
        )
        .await
        .unwrap()
        .expect("a partition that committed is backed up");
    backups.complete(copied, &Claimed(true)).await.unwrap()
}

/// The digest of a request's settings is part of every record that carries a
/// name: changing it would refuse the names already kept. These are the
/// SHA-256 of nothing, of `notes` held, and of `notes` left out then `zebra`
/// held, each choice its name, a zero byte and a byte that is 1 if held.
#[test]
fn what_a_name_stands_for_is_a_frozen_digest_of_the_settings_asked() {
    let id = vellev_core::RequestId::generate();
    let choices = |asked: &[(&str, bool)]| -> Choices {
        asked
            .iter()
            .map(|(name, held)| (vellev_core::CollectionName::new(*name).unwrap(), *held))
            .collect()
    };
    let digest = |asked: &[(&str, bool)]| Named::of(id, &choices(asked)).asked;
    assert_eq!(
        digest(&[]),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        digest(&[("notes", true)]),
        "dd4c2c64603c09716d485afef0b71aab8721f4de61d436fbf83ffaefd5fefcd6"
    );
    assert_eq!(
        digest(&[("zebra", true), ("notes", false)]),
        "aec98cc5974de32792fd9f657e2c2c8f8630c4cbd9bc25707f6116c3344225d3",
        "in the order of the collections' names, whatever the order asked"
    );
    assert_ne!(digest(&[("notes", true)]), digest(&[("notes", false)]));
}

#[tokio::test]
async fn a_backup_taken_under_a_name_keeps_it_and_answers_to_it() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let owner = owner(&cluster).await;
    let id = vellev_core::RequestId::generate();
    let named = Named::of(id, &Choices::new());

    let made = taken_named(&backups, &cluster, &named).await;
    assert_eq!(made.request, Some(named.clone()));
    assert_eq!(
        backups.list(&owner).await.unwrap(),
        std::slice::from_ref(&made)
    );
    assert_eq!(backups.requested(&owner, id).await.unwrap(), Some(made));
    let other = vellev_core::RequestId::generate();
    assert_eq!(backups.requested(&owner, other).await.unwrap(), None);

    // One taken with no name carries none, and its record says none.
    let unnamed = take(&backups, &cluster).await;
    assert_eq!(unnamed.request, None);
    assert!(record_of(&unnamed).get("request").is_none());
    assert_eq!(
        backups
            .requested(&owner, id)
            .await
            .unwrap()
            .unwrap()
            .request,
        Some(named)
    );
}

/// A backup taken for the request `id`, as a record of `like`, as of
/// `taken_at`.
async fn recorded_named(
    store: &Arc<dyn Blobs>,
    owner: &Owner,
    like: &Backup,
    id: vellev_core::RequestId,
    taken_at: chrono::DateTime<Utc>,
) -> Backup {
    let named = Backup {
        request: Some(Named::of(id, &Choices::new())),
        ..like.clone()
    };
    recorded_at(store, owner, &named, taken_at, true).await
}

#[tokio::test]
async fn of_two_backups_under_one_name_the_oldest_answers() {
    let cluster = Cluster::new().await;
    let store = memory();
    let backups = Backups::new(store.clone());
    written(&cluster).await;
    let owner = owner(&cluster).await;
    let like = take(&backups, &cluster).await;
    let id = vellev_core::RequestId::generate();
    let now = like.taken_at;
    let newer = recorded_named(
        &store,
        &owner,
        &like,
        id,
        now + chrono::Duration::minutes(1),
    )
    .await;
    let older = recorded_named(
        &store,
        &owner,
        &like,
        id,
        now - chrono::Duration::minutes(1),
    )
    .await;
    assert_ne!(older.id, newer.id);
    let answered = backups.requested(&owner, id).await.unwrap();
    assert_eq!(answered.map(|backup| backup.id), Some(older.id));
}

#[tokio::test]
async fn a_backup_answers_to_its_name_for_a_day_from_when_it_was_taken() {
    let cluster = Cluster::new().await;
    let store = memory();
    written(&cluster).await;
    let backups = Backups::new(store.clone());
    let like = take(&backups, &cluster).await;
    let owner = owner(&cluster).await;
    let day = chrono::Duration::from_std(REQUESTS_KEPT_FOR).unwrap();
    let hour = chrono::Duration::hours(1);
    let (fresh, stale) = (
        vellev_core::RequestId::generate(),
        vellev_core::RequestId::generate(),
    );
    let now = like.taken_at;
    recorded_named(&store, &owner, &like, fresh, now - day + hour).await;
    recorded_named(&store, &owner, &like, stale, now - day - hour).await;

    let clock = Arc::new(vellev_storage::coordinator::ManualClock::starting_at(now));
    let backups = Backups::new(store.clone()).timed_by(clock);
    assert!(backups.requested(&owner, fresh).await.unwrap().is_some());
    assert_eq!(
        backups.requested(&owner, stale).await.unwrap(),
        None,
        "the name is free again"
    );
}

/// The day is counted to the microsecond, though the key of a record tells
/// its time to the millisecond: a record taken a little before the day ends,
/// in the millisecond its key is read in, is read, and the time it says
/// refuses it.
#[tokio::test]
async fn a_name_is_free_again_a_microsecond_past_the_day() {
    let cluster = Cluster::new().await;
    let store = memory();
    written(&cluster).await;
    let backups = Backups::new(store.clone());
    let like = take(&backups, &cluster).await;
    let owner = owner(&cluster).await;
    let day = chrono::Duration::from_std(REQUESTS_KEPT_FOR).unwrap();
    // A whole millisecond and 500 microseconds.
    let whole = Utc.with_ymd_and_hms(2027, 1, 4, 9, 0, 0).unwrap();
    let now = whole + chrono::Duration::microseconds(500);
    let (within, past) = (
        vellev_core::RequestId::generate(),
        vellev_core::RequestId::generate(),
    );
    // The same millisecond as the day's start, 300 microseconds in: 200
    // microseconds past the day, and 200 microseconds inside it.
    let at = |micros: i64| now - day + chrono::Duration::microseconds(micros);
    let kept = recorded_named(&store, &owner, &like, within, at(200)).await;
    let gone = recorded_named(&store, &owner, &like, past, at(-200)).await;
    assert_eq!(kept.taken_at, at(200), "the record keeps its microseconds");
    assert_eq!(gone.taken_at, at(-200));

    let clock = Arc::new(vellev_storage::coordinator::ManualClock::starting_at(now));
    let backups = Backups::new(store.clone()).timed_by(clock);
    let found = backups.requested(&owner, within).await.unwrap();
    assert_eq!(found.map(|backup| backup.taken_at), Some(at(200)));
    assert_eq!(
        backups.requested(&owner, past).await.unwrap(),
        None,
        "free again within the millisecond its key is read in"
    );
}

/// A store that counts the files read from it.
#[derive(Debug)]
struct Reads {
    inner: Arc<dyn Blobs>,
    gets: AtomicUsize,
}

#[async_trait]
impl Blobs for Reads {
    async fn put(&self, key: &str, bytes: Bytes) -> vellev_storage::Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn get(&self, key: &str) -> vellev_storage::Result<Bytes> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
        self.inner.delete(key).await
    }
}

/// A tenant keeps weeks of records and a client waiting out a backup asks
/// every few seconds: only the records of the day a name answers for are read.
#[tokio::test]
async fn looking_for_a_name_reads_only_the_records_of_the_last_day() {
    let cluster = Cluster::new().await;
    let reads = Arc::new(Reads {
        inner: memory(),
        gets: AtomicUsize::new(0),
    });
    let store: Arc<dyn Blobs> = reads.clone();
    written(&cluster).await;
    let backups = Backups::new(store.clone());
    let like = take(&backups, &cluster).await;
    let owner = owner(&cluster).await;
    let id = vellev_core::RequestId::generate();
    let now = like.taken_at;
    for days in 2..7 {
        let at = now - chrono::Duration::days(days);
        recorded_named(
            &store,
            &owner,
            &like,
            vellev_core::RequestId::generate(),
            at,
        )
        .await;
    }
    let fresh = recorded_named(&store, &owner, &like, id, now - chrono::Duration::hours(1)).await;

    let clock = Arc::new(vellev_storage::coordinator::ManualClock::starting_at(now));
    let backups = Backups::new(store).timed_by(clock);
    let before = reads.gets.load(Ordering::SeqCst);
    let answered = backups.requested(&owner, id).await.unwrap();
    assert_eq!(answered.map(|backup| backup.id), Some(fresh.id));
    let read = reads.gets.load(Ordering::SeqCst) - before;
    assert_eq!(read, 2, "the backup just taken and the one an hour ago");
}

/// A backup still being copied has only its pending record, and answers to
/// no name: the backup is not made until its complete record is written.
#[tokio::test]
async fn a_backup_not_yet_complete_does_not_answer_to_its_name() {
    let cluster = Cluster::new().await;
    let backups = Backups::new(memory());
    written(&cluster).await;
    let owner = owner(&cluster).await;
    let id = vellev_core::RequestId::generate();
    let copied = backups
        .copy_named(
            &cluster.blobs,
            cluster.coordinator.as_ref(),
            &owner,
            std::slice::from_ref(&cluster.key),
            &Choices::new(),
            Some(Named::of(id, &Choices::new())),
            &Claimed(true),
        )
        .await
        .unwrap()
        .expect("copied");
    assert_eq!(backups.requested(&owner, id).await.unwrap(), None);
    let made = backups.complete(copied, &Claimed(true)).await.unwrap();
    assert_eq!(backups.requested(&owner, id).await.unwrap(), Some(made));
}
